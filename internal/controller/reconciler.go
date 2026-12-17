// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/agent-substrate/substrate/pkg/proto/ateapipb"
	"github.com/google/ax/internal/model"
	"github.com/google/ax/internal/substrate"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gopkg.in/yaml.v3"
	"k8s.io/apimachinery/pkg/api/resource"
)

// ErrWaitingForCapacity means Substrate has no free worker right now.
// The caller must retry the task later, not fail it.
var ErrWaitingForCapacity = errors.New("waiting for substrate capacity")

// reasonWaitingForCapacity is the task's Ready condition reason while it
// waits. The worker's startup sweep looks for this value to find stranded
// tasks.
const reasonWaitingForCapacity = "WaitingForCapacity"

// reasonMemoryExceedsCapacity is the task's Ready condition reason when its
// effective memory limit exceeds TaskReconciler.MaxTaskMemory. This task can
// never fit any worker, so Reconcile fails it instead of asking for a retry.
const reasonMemoryExceedsCapacity = "MemoryExceedsCapacity"

// reasonCPUExceedsCapacity is the task's Ready condition reason when its
// cpu limit exceeds TaskReconciler.MaxTaskCPU (see reasonMemoryExceedsCapacity).
const reasonCPUExceedsCapacity = "CPUExceedsCapacity"

const (
	geminiSecretName = "gemini-api-secret"
	geminiSecretKey  = "GEMINI_API_KEY"
	// secretLookupTimeout bounds the Kubernetes secret lookup so a slow or
	// unreachable cluster cannot stall reconciliation.
	secretLookupTimeout = 2 * time.Second
	// templateDigestBytes is how many bytes of the spec digest go into a
	// per-task ActorTemplate name.
	templateDigestBytes = 4
	// defaultWorkspaceReadyTimeout is how long Reconcile waits for a freshly
	// resumed actor to finish workspace setup.
	defaultWorkspaceReadyTimeout = 15 * time.Second
	workspaceReadyPollInterval   = 500 * time.Millisecond
)

// SecretResolver looks up a key from a Kubernetes secret in the given namespace.
type SecretResolver func(ctx context.Context, namespace, secretName, key string) (string, error)

// TaskReconciler reconciles Task resources by provisioning and orchestrating
// sandboxed Actors on Agent Substrate.
type TaskReconciler struct {
	client                  *substrate.Client
	nativeTLSPolicy         *ateapipb.EgressPolicy
	httpClient              *http.Client
	defaultTemplate         string
	defaultTemplateAtespace string

	// SecretResolver resolves the Gemini API key for task containers. It defaults
	// to the Kubernetes secret lookup; tests replace it to avoid touching a cluster.
	SecretResolver SecretResolver

	// WorkspaceReadyTimeout bounds how long Reconcile waits for the actor's workspace
	// to report ready before recording it as still initializing.
	WorkspaceReadyTimeout time.Duration

	// DefaultTaskMemory is a Substrate quantity, for example "8Gi". Reconcile
	// books it as the memory limit for a non-supervisor task that sets no
	// spec.resources.limits.memory. An empty value disables the default: the
	// task's actor then gets no top-level memory booking. Reconcile never
	// writes this value into task.Spec. AX_TASK_YAML and the task's template
	// digest stay the same with or without this default.
	DefaultTaskMemory string
	// DefaultTaskCPU is a Substrate quantity, for example "4". Reconcile books it
	// as the cpu limit of a task that names none. Empty books none.
	DefaultTaskCPU string

	// MaxTaskMemory is the memory limit of the largest task any worker
	// can hold.
	//
	// Reconcile checks the cap before each placement, with
	// v1alpha1.ValidateTaskMemoryCap. The check uses DefaultTaskMemory as
	// the fallback for a task with no limit of its own. A task above the
	// cap fails with reason reasonMemoryExceedsCapacity, so it does not
	// wait for Substrate capacity it can never get.
	//
	// The check skips a task already in phase Running: that task already
	// holds a worker booking. A lower cap applies to it only at its next
	// suspend or resume (ax-7ku). A zero value turns the
	// check off. Zero is the default value.
	MaxTaskMemory resource.Quantity

	// MaxTaskCPU is the cpu limit of the largest task any worker can
	// hold (see MaxTaskMemory).
	//
	// No AX_DEFAULT_TASK_CPU exists, so this check uses only a task's own
	// limit. A task above the cap fails with reason
	// reasonCPUExceedsCapacity. As with MaxTaskMemory, the check applies
	// before each placement, not to a task already in phase Running.
	MaxTaskCPU resource.Quantity

	// DefaultWorkerLabels (AX_DEFAULT_WORKER_LABELS) select workers for tasks
	// without explicit worker labels, guest devices or a supervisor profile.
	DefaultWorkerLabels map[string]string
}

// effectiveWorkerLabels returns explicit worker labels if the task sets them.
// Device and supervisor selectors replace the default worker labels.
func (r *TaskReconciler) effectiveWorkerLabels(spec *v1alpha1.TaskSpec) map[string]string {
	if len(spec.GetWorkerLabels()) > 0 {
		return spec.GetWorkerLabels()
	}
	if spec.GetSupervisorProfile() != "" {
		return nil
	}
	if len(spec.GetGuestDevices()) > 0 {
		return nil
	}
	return r.DefaultWorkerLabels
}

// NewTaskReconciler creates a new TaskReconciler.
func NewTaskReconciler(client *substrate.Client, defaultTemplate, defaultTemplateAtespace string) *TaskReconciler {
	if defaultTemplate == "" {
		defaultTemplate = "default-template"
	}
	if defaultTemplateAtespace == "" {
		defaultTemplateAtespace = "ax-system"
	}
	return &TaskReconciler{
		client:                  client,
		httpClient:              &http.Client{Timeout: 2 * time.Second},
		defaultTemplate:         defaultTemplate,
		defaultTemplateAtespace: defaultTemplateAtespace,
		SecretResolver:          model.GetKubernetesSecret,
		WorkspaceReadyTimeout:   defaultWorkspaceReadyTimeout,
	}
}

// Reconcile handles the reconciliation loop for a single Task.
func (r *TaskReconciler) Reconcile(ctx context.Context, task *v1alpha1.Task, workspaces ...*v1alpha1.Workspace) (*v1alpha1.Task, error) {
	if task.Metadata == nil {
		task.Metadata = &v1alpha1.ObjectMeta{}
	}
	if task.Status == nil {
		task.Status = &v1alpha1.TaskStatus{}
	}
	atespace := task.Metadata.Atespace
	if atespace == "" {
		atespace = "default"
	}
	task.Metadata.Atespace = atespace

	if task.Spec == nil {
		task.Spec = &v1alpha1.TaskSpec{}
	}
	if task.Spec.Image == "" {
		task.Spec.Image = v1alpha1.DefaultTaskImage
	}
	if err := v1alpha1.ValidateTask(task); err != nil {
		return task, err
	}
	if err := v1alpha1.ValidateSupervisorWorkspaces(task, workspaces); err != nil {
		return task, err
	}

	if r.nativeTLSPolicy != nil && task.Spec.SupervisorProfile != "" && atespace != "fabriek-native" {
		return task, fmt.Errorf("private native policy requires atespace fabriek-native")
	}

	slog.Info("reconciling task", "name", task.Metadata.Name, "atespace", atespace, "image", task.Spec.Image)

	now := time.Now()

	// The cap gates placement. It stops a task that can never fit any
	// worker from a loop in Pending.
	//
	// A task already in phase Running holds a worker booking from an
	// earlier, passing check. This check must skip that task. A fail here
	// would set Phase=Failed while the task's Substrate actor keeps
	// running and keeps the booking (ax-7ku). The cap applies again at
	// the task's next suspend or resume.
	if task.Status.Phase != "Running" {
		// A task above MaxTaskMemory can never fit any worker. Fail it
		// now, before any Substrate call, instead of a loop in Pending.
		if err := v1alpha1.ValidateTaskMemoryCap(task, r.DefaultTaskMemory, r.MaxTaskMemory); err != nil {
			r.setNotReady(task, reasonMemoryExceedsCapacity, err.Error(), now)
			task.Status.Phase = "Failed"
			return task, err
		}

		// A task above MaxTaskCPU can never fit any worker. Fail it now,
		// before any Substrate call, instead of a loop in Pending.
		if err := v1alpha1.ValidateTaskCPUCap(task, r.MaxTaskCPU); err != nil {
			r.setNotReady(task, reasonCPUExceedsCapacity, err.Error(), now)
			task.Status.Phase = "Failed"
			return task, err
		}
	} else {
		if err := v1alpha1.ValidateTaskMemoryCap(task, r.DefaultTaskMemory, r.MaxTaskMemory); err != nil {
			slog.Warn("task above cap kept running; cap applies at next resume", "name", task.Metadata.Name, "atespace", atespace, "error", err)
		}
		if err := v1alpha1.ValidateTaskCPUCap(task, r.MaxTaskCPU); err != nil {
			slog.Warn("task above cap kept running; cap applies at next resume", "name", task.Metadata.Name, "atespace", atespace, "error", err)
		}
	}

	// 1. Ensure the Atespace exists in Substrate
	if err := r.client.EnsureAtespace(ctx, atespace); err != nil {
		r.setCondition(task, "Ready", "False", "AtespaceCreationFailed", err.Error(), now)
		task.Status.Phase = "Failed"
		return task, fmt.Errorf("ensuring atespace: %w", err)
	}

	// 2. The actor is always named after the task, so the two can be used
	// interchangeably (for example in the router's ate-target-actor header).
	// Whatever a client put in status.actor is overwritten.
	actorName := task.Metadata.Name
	task.Status.Actor = actorName
	if task.Status.Id == "" {
		task.Status.Id = fmt.Sprintf("task-%s-%d", task.Metadata.Name, now.Unix())
	}

	// 3. Ensure Actor exists on Substrate
	templateName := r.defaultTemplate
	templateAtespace := r.defaultTemplateAtespace
	if parts := strings.SplitN(templateName, "/", 2); len(parts) == 2 {
		templateAtespace = parts[0]
		templateName = parts[1]
	}

	// Prepare container environment variables (task env + credentials + specs)
	extraEnv := make(map[string]string)
	if task.Spec != nil {
		for _, e := range task.Spec.Env {
			if e.Name != "" {
				extraEnv[e.Name] = e.Value
			}
		}
	}

	if task.Spec.GetSupervisorProfile() == "" {
		if geminiKey := r.lookupGeminiKey(ctx, atespace); geminiKey != "" {
			extraEnv[geminiSecretKey] = geminiKey
		}
	}

	// Only launch configuration belongs in the template; status and suspend
	// changes must not create new golden snapshots.
	launchTask := proto.Clone(task).(*v1alpha1.Task)
	launchTask.Status = nil
	launchTask.Spec.Suspend = false
	// The container already gets spec.env as its environment, and the task
	// runner never reads it back out of AX_TASK_YAML. Copying it in would put
	// every value into this one variable, which Substrate caps at 32 KiB.
	launchTask.Spec.Env = nil
	// Capabilities belong to the template; older runners reject this field.
	launchTask.Spec.Capabilities = nil
	// The sandbox class belongs to the template too, for the same reason.
	launchTask.Spec.SandboxClass = ""
	launchTask.Spec.GuestDevices = nil
	// Worker labels only choose the worker; older runners reject this field.
	launchTask.Spec.WorkerLabels = nil
	if taskYAML, err := yaml.Marshal(launchTask); err == nil {
		extraEnv["AX_TASK_YAML"] = string(taskYAML)
	}

	// Inject the bound Workspace specs as a multi-document YAML stream.
	if wsYAML, err := marshalWorkspaces(workspaces); err == nil && wsYAML != "" {
		extraEnv["AX_WORKSPACES_YAML"] = wsYAML
	}

	// If a custom image, workspace, or extra environment is specified, provision or use a dedicated ActorTemplate
	if task.Spec != nil && (task.Spec.Image != "" || len(extraEnv) > 0) {
		slog.Info("ensuring custom ActorTemplate for task", "image", task.Spec.Image)
		customTemplateName := taskTemplateName(task.Metadata.Name, task.Spec.Image, task.Spec.Capabilities, task.Spec.GetSandboxClass(), task.Spec.GetGuestDevices(), extraEnv)

		// The default books only memory, and only when the task named none:
		// an explicit task limit always wins. This never touches task.Spec,
		// so it never changes customTemplateName's digest or AX_TASK_YAML.
		effectiveResources := task.Spec.GetResources()
		if task.Spec.GetSupervisorProfile() == "" && effectiveResources.GetLimits().GetMemory() == "" && r.DefaultTaskMemory != "" {
			effectiveResources = &v1alpha1.ResourceReqs{
				Limits: &v1alpha1.ResourceList{
					Cpu:    effectiveResources.GetLimits().GetCpu(),
					Memory: r.DefaultTaskMemory,
				},
				Requests: effectiveResources.GetRequests(),
			}
		}
		// The CPU default works the same way. A micro-VM gets one vCPU for each
		// core of the limit, and only 1 vCPU with no limit.
		if task.Spec.GetSupervisorProfile() == "" && effectiveResources.GetLimits().GetCpu() == "" && r.DefaultTaskCPU != "" {
			effectiveResources = &v1alpha1.ResourceReqs{
				Limits: &v1alpha1.ResourceList{
					Cpu:    r.DefaultTaskCPU,
					Memory: effectiveResources.GetLimits().GetMemory(),
				},
				Requests: effectiveResources.GetRequests(),
			}
		}

		tmpl, err := r.client.EnsureActorTemplateWithImage(ctx, templateAtespace, templateName, atespace, customTemplateName, task.Spec.Image, task.Spec.SupervisorProfile, task.Spec.GetSandboxClass(), task.Spec.GetGuestDevices(), effectiveResources, task.Spec.Capabilities, r.effectiveWorkerLabels(task.Spec), extraEnv)
		if err != nil {
			// The default template has neither this image nor this env, so an
			// actor made from it would not be this task: fail with the reason.
			r.setNotReady(task, "ActorTemplateCreationFailed", err.Error(), now)
			task.Status.Phase = "Failed"
			return task, fmt.Errorf("ensuring actor template: %w", err)
		}
		if tmpl != nil && tmpl.Metadata != nil {
			templateAtespace = tmpl.Metadata.Atespace
			templateName = tmpl.Metadata.Name
			slog.Info("using custom ActorTemplate for actor", "templateAtespace", templateAtespace, "templateName", templateName)
		}
	}

	// alreadySuspended is true only for an existing SUSPENDED actor.
	// A new actor still needs SuspendActor.
	actor, alreadySuspended, err := r.client.EnsureActor(ctx, atespace, actorName, templateAtespace, templateName, task.Spec.SupervisorProfile != "", task.Spec.GetSuspend())
	if err != nil {
		r.setNotReady(task, "ActorCreationFailed", err.Error(), now)
		task.Status.Phase = "Failed"
		return task, fmt.Errorf("ensuring actor: %w", err)
	}

	// 4. Suspend or Resume the Actor
	if task.Spec != nil && task.Spec.Suspend {
		if !alreadySuspended {
			slog.Info("suspending actor on Substrate", "actor", actorName)
			if err := r.client.SuspendActor(ctx, atespace, actorName); err != nil {
				r.setNotReady(task, "ActorSuspendFailed", err.Error(), now)
				task.Status.Phase = "Failed"
				return task, fmt.Errorf("suspending actor: %w", err)
			}
		}
		task.Status.WorkerIp = ""
		task.Status.Phase = "Suspended"
		r.setCondition(task, condReady, "False", "TaskSuspended", "Task is suspended", now)
		slog.Info("task successfully suspended", "name", task.Metadata.Name, "actor", actorName)
		return task, nil
	}

	if r.nativeTLSPolicy != nil && task.Spec.SupervisorProfile != "" {
		if err := r.client.EnsureNativeTLSPolicy(ctx, actor, r.nativeTLSPolicy); err != nil {
			r.setNotReady(task, "NativeEgressPolicyDenied", err.Error(), now)
			task.Status.Phase = "Failed"
			return task, fmt.Errorf("prepare native egress: %w", err)
		}
	}

	// Resume the Actor to activate container execution
	slog.Info("resuming actor on Substrate worker", "actor", actorName)
	_, workerIP, err := r.client.ResumeActor(ctx, atespace, actorName)
	if err != nil {
		if status.Code(err) == codes.ResourceExhausted {
			r.setNotReady(task, reasonWaitingForCapacity, err.Error(), now)
			task.Status.Phase = "Pending"
			return task, fmt.Errorf("%w: %s", ErrWaitingForCapacity, err.Error())
		}
		r.setNotReady(task, "ActorResumeFailed", err.Error(), now)
		task.Status.Phase = "Failed"
		return task, fmt.Errorf("resuming actor: %w", err)
	}

	task.Status.WorkerIp = workerIP
	task.Status.Phase = "Running"

	// Check if workspace setup inside the actor has completed
	// Workspace setup happens once per task. After it has completed, WorkspaceReady stays
	// True across suspend/resume cycles, so only poll while it is still initializing.
	workspaceReady := r.conditionTrue(task, condWorkspaceReady)
	if workerIP != "" && !workspaceReady {
		// Poll briefly for workspace setup completion
		pollCtx, cancel := context.WithTimeout(ctx, r.WorkspaceReadyTimeout)
		defer cancel()

		ticker := time.NewTicker(workspaceReadyPollInterval)
		defer ticker.Stop()

		checkReady := func() bool {
			_, ok := r.probeReadyz(pollCtx, workerIP, atespace, actorName, readyzStatusOK)
			return ok
		}

		// Initial check
		workspaceReady = checkReady()

		for !workspaceReady {
			select {
			case <-pollCtx.Done():
				goto DonePolling
			case <-ticker.C:
				if checkReady() {
					workspaceReady = true
					goto DonePolling
				}
			}
		}
	}
DonePolling:

	// The task is Ready only once its actor is running and the workspace inside it is set up.
	if workspaceReady {
		if !r.conditionTrue(task, condWorkspaceReady) {
			r.setCondition(task, condWorkspaceReady, "True", "SetupComplete", fmt.Sprintf("Workspace setup completed at %s", workerIP), time.Now())
		}
		r.setCondition(task, condReady, "True", "TaskRunning", "Task is running and its workspace is ready", time.Now())
	} else {
		r.setCondition(task, condWorkspaceReady, "False", "Initializing", fmt.Sprintf("Workspace is initializing at %s", workerIP), time.Now())
		r.setCondition(task, condReady, "False", "WorkspaceInitializing", "Waiting for workspace setup to complete", time.Now())
	}

	slog.Info("task successfully reconciled and running",
		"name", task.Metadata.Name,
		"actor", actorName,
		"workerIP", workerIP,
		"workspaceReady", workspaceReady,
		"phase", task.Status.Phase,
	)

	return task, nil
}

// Condition types reported on Task status.
const (
	// condReady reports whether the task as a whole is ready to do work: its actor is
	// running and the workspace inside it has finished setting up.
	condReady = "Ready"
	// condWorkspaceReady reports whether the workspace inside the actor has finished setting up.
	condWorkspaceReady = "WorkspaceReady"
)

// setNotReady marks the task's Ready condition False. WorkspaceReady is left untouched:
// workspace setup is a one-time step whose result outlives actor failures and suspends.
func (r *TaskReconciler) setNotReady(task *v1alpha1.Task, reason, message string, t time.Time) {
	r.setCondition(task, condReady, "False", reason, message, t)
}

// conditionTrue reports whether the task currently has the given condition with status True.
func (r *TaskReconciler) conditionTrue(task *v1alpha1.Task, condType string) bool {
	if task.Status == nil {
		return false
	}
	for _, c := range task.Status.Conditions {
		if c.Type == condType {
			return c.Status == "True"
		}
	}
	return false
}

func (r *TaskReconciler) setCondition(task *v1alpha1.Task, condType, status, reason, message string, t time.Time) {
	ts := timestamppb.New(t)
	for i, c := range task.Status.Conditions {
		if c.Type == condType {
			task.Status.Conditions[i].Status = status
			task.Status.Conditions[i].Reason = reason
			task.Status.Conditions[i].Message = message
			task.Status.Conditions[i].LastTransitionTime = ts
			return
		}
	}
	task.Status.Conditions = append(task.Status.Conditions, &v1alpha1.Condition{
		Type:               condType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: ts,
	})
}

// lookupGeminiKey resolves the Gemini API key for the task container, preferring the
// Kubernetes secret in the task's atespace and falling back to the controller's own
// environment. It returns "" when neither source has a value.
func (r *TaskReconciler) lookupGeminiKey(ctx context.Context, atespace string) string {
	if r.SecretResolver != nil {
		lookupCtx, cancel := context.WithTimeout(ctx, secretLookupTimeout)
		defer cancel()
		if key, err := r.SecretResolver(lookupCtx, atespace, geminiSecretName, geminiSecretKey); err == nil && key != "" {
			slog.Info("resolved GEMINI_API_KEY from kubernetes secret for actor template", "atespace", atespace)
			return key
		}
	}
	if key := os.Getenv(geminiSecretKey); key != "" {
		slog.Info("resolved GEMINI_API_KEY from controller environment for actor template")
		return key
	}
	return ""
}

// taskTemplateName derives the per-task ActorTemplate name from the task name and a
// digest of the image, capabilities, sandbox class, guest devices and container environment, so a spec change yields a new template.
func taskTemplateName(taskName, image string, capabilities []string, sandboxClass string, guestDevices []string, env map[string]string) string {
	h := sha256.New()
	h.Write([]byte(image))
	for _, c := range capabilities {
		h.Write([]byte("cap:" + c + ";"))
	}
	// Hashed only when set, so a task without one keeps its template name.
	if sandboxClass != "" {
		h.Write([]byte("sandbox:" + sandboxClass + ";"))
	}
	for _, d := range guestDevices {
		h.Write([]byte("device:" + d + ";"))
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		h.Write([]byte(k + "=" + env[k] + ";"))
	}
	return fmt.Sprintf("%s-tmpl-%x", taskName, h.Sum(nil)[:templateDigestBytes])
}

// taskTemplatePattern matches every ActorTemplate name taskTemplateName can produce
// for the given task, across all spec revisions.
func taskTemplatePattern(taskName string) *regexp.Regexp {
	return regexp.MustCompile(fmt.Sprintf("^%s-tmpl-[0-9a-f]{%d}$", regexp.QuoteMeta(taskName), 2*templateDigestBytes))
}

// ReconcileDelete deletes the task actor, then its templates without tag references.
func (r *TaskReconciler) ReconcileDelete(ctx context.Context, atespace, taskName string, actorUID ...string) error {
	if atespace == "" {
		atespace = "default"
	}
	slog.Info("deleting Substrate actor for task", "atespace", atespace, "task", taskName)
	if err := r.client.DeleteActor(ctx, atespace, taskName, actorUID...); err != nil {
		return err
	}
	// Protected templates remain with the activation receipt; a name pattern
	// cannot distinguish templates belonging to a later task incarnation.
	if len(actorUID) > 0 && actorUID[0] != "" {
		return nil
	}
	if err := r.deleteTaskTemplates(ctx, atespace, taskName); err != nil {
		slog.Warn("could not clean up actor templates for task", "task", taskName, "error", err)
	}
	return nil
}

// deleteTaskTemplates retains templates that tags reference, except their own golden tags.
// It validates the complete inventory and all candidates before the first delete.
// Template delete retries allow Substrate to finish the actor delete.
func (r *TaskReconciler) deleteTaskTemplates(ctx context.Context, atespace, taskName string) error {
	templates, err := r.client.ListActorTemplates(ctx, atespace)
	if err != nil {
		return err
	}
	pattern := taskTemplatePattern(taskName)
	var candidates []*ateapipb.ActorTemplate
	for _, tmpl := range templates {
		if pattern.MatchString(tmpl.GetMetadata().GetName()) {
			if tmpl.GetMetadata().GetUid() == "" {
				return fmt.Errorf("template cleanup requires a candidate UID")
			}
			candidates = append(candidates, tmpl)
		}
	}
	tags, err := r.client.ListTags(ctx, "")
	if err != nil {
		return fmt.Errorf("tag inventory unavailable: %s", status.Code(err))
	}
	for _, tag := range tags {
		if tag.GetMetadata().GetName() == "" || tag.GetMetadata().GetAtespace() == "" || tag.GetStatus().GetActorTemplateUid() == "" {
			return fmt.Errorf("tag inventory lacks required identity fields")
		}
	}
	var errs []error
	for _, tmpl := range candidates {
		name := tmpl.GetMetadata().GetName()
		uid := tmpl.GetMetadata().GetUid()
		retained := false
		for _, tag := range tags {
			if tag.GetStatus().GetActorTemplateUid() == uid && !(tag.GetMetadata().GetAtespace() == "ate-golden" && tag.GetMetadata().GetName() == uid) {
				retained = true
				break
			}
		}
		if retained {
			slog.Info("retaining Substrate actor template for task", "atespace", atespace, "task", taskName, "template", name, "template_uid", uid, "reason", "tag_reference")
			continue
		}
		slog.Info("deleting Substrate actor template for task", "atespace", atespace, "task", taskName, "template", name)
		var delErr error
		for attempt := 0; attempt < 5; attempt++ {
			delErr = r.client.DeleteActorTemplate(ctx, atespace, name)
			if delErr == nil || status.Code(delErr) == codes.NotFound {
				delErr = nil
				break
			}
			select {
			case <-ctx.Done():
				delErr = ctx.Err()
				break
			case <-time.After(500 * time.Millisecond):
			}
		}
		if delErr != nil {
			errs = append(errs, delErr)
		}
	}
	return errors.Join(errs...)
}

// marshalWorkspaces renders the workspaces as a multi-document YAML stream in
// order, skipping nil entries. It returns "" when there is nothing to render.
func marshalWorkspaces(workspaces []*v1alpha1.Workspace) (string, error) {
	var sb strings.Builder
	enc := yaml.NewEncoder(&sb)
	for _, ws := range workspaces {
		if ws == nil {
			continue
		}
		if err := enc.Encode(ws); err != nil {
			return "", err
		}
	}
	if err := enc.Close(); err != nil {
		return "", err
	}
	return sb.String(), nil
}
