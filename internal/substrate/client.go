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

package substrate

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/agent-substrate/substrate/pkg/proto/ateapipb"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/api/validate/content"
)

// ClientOptions configures connection to the Substrate Control API server.
type ClientOptions struct {
	Target      string
	Authority   string
	TokenFile   string
	CAFile      string
	InsecureTLS bool
	Plaintext   bool
}

type tokenAuth struct {
	tokenFile string
}

func (t tokenAuth) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	if t.tokenFile == "" {
		return nil, nil
	}
	b, err := os.ReadFile(t.tokenFile)
	if err != nil {
		return nil, fmt.Errorf("reading token file %q: %w", t.tokenFile, err)
	}
	return map[string]string{
		"authorization": "Bearer " + strings.TrimSpace(string(b)),
	}, nil
}

func (t tokenAuth) RequireTransportSecurity() bool {
	return false
}

// Client wraps the Substrate Control API client.
type Client struct {
	conn    *grpc.ClientConn
	control ateapipb.ControlClient
}

// TaskTag contains the identity of a completed task snapshot.
type TaskTag struct {
	Atespace         string
	Name             string
	UID              string
	SourceActorName  string
	ActorTemplateUID string
	CreateTime       time.Time
}

// NewClientWithOptions connects to Substrate with full TLS and auth configuration.
func NewClientWithOptions(opts ClientOptions, extraDialOpts ...grpc.DialOption) (*Client, error) {
	if opts.Target == "" {
		opts.Target = "api.ate-system.svc.cluster.local:443"
	}

	// Auto-detect token file if not specified
	if opts.TokenFile == "" {
		if envToken := os.Getenv("SUBSTRATE_TOKEN_FILE"); envToken != "" {
			opts.TokenFile = envToken
		} else if _, err := os.Stat("/var/run/secrets/ateapi/token"); err == nil {
			opts.TokenFile = "/var/run/secrets/ateapi/token"
		}
	}

	// Auto-detect CA file if not specified
	if opts.CAFile == "" {
		if envCA := os.Getenv("SUBSTRATE_CA_FILE"); envCA != "" {
			opts.CAFile = envCA
		} else if _, err := os.Stat("/run/servicedns-ca/trust-bundle.pem"); err == nil {
			opts.CAFile = "/run/servicedns-ca/trust-bundle.pem"
		} else if _, err := os.Stat("/run/servicedns-ca/ca.pem"); err == nil {
			opts.CAFile = "/run/servicedns-ca/ca.pem"
		}
	}

	dialOpts := append([]grpc.DialOption{}, extraDialOpts...)

	if opts.Plaintext {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		tlsConfig := &tls.Config{}
		if opts.InsecureTLS {
			tlsConfig.InsecureSkipVerify = true
		}
		if opts.Authority != "" {
			tlsConfig.ServerName = opts.Authority
		} else if strings.Contains(opts.Target, "api.ate-system.svc") {
			tlsConfig.ServerName = "api.ate-system.svc"
		}

		if opts.CAFile != "" {
			caCert, err := os.ReadFile(opts.CAFile)
			if err != nil {
				return nil, fmt.Errorf("reading CA file %q: %w", opts.CAFile, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(caCert) {
				return nil, fmt.Errorf("failed to parse CA certificate from %q", opts.CAFile)
			}
			tlsConfig.RootCAs = pool
		}

		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
	}

	authority := opts.Authority
	if authority == "" && strings.Contains(opts.Target, "api.ate-system.svc") {
		authority = "api.ate-system.svc"
	}
	if authority != "" {
		dialOpts = append(dialOpts, grpc.WithAuthority(authority))
	}

	if opts.TokenFile != "" {
		dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(tokenAuth{tokenFile: opts.TokenFile}))
	}

	conn, err := grpc.NewClient(opts.Target, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Substrate control service at %s: %w", opts.Target, err)
	}
	return &Client{
		conn:    conn,
		control: ateapipb.NewControlClient(conn),
	}, nil
}

// NewClient establishes a connection to the Substrate Control API server.
func NewClient(target string, opts ...grpc.DialOption) (*Client, error) {
	if len(opts) > 0 {
		if target == "" {
			target = "api.ate-system.svc.cluster.local:443"
		}
		conn, err := grpc.NewClient(target, opts...)
		if err != nil {
			return nil, fmt.Errorf("failed to connect to Substrate control service at %s: %w", target, err)
		}
		return &Client{
			conn:    conn,
			control: ateapipb.NewControlClient(conn),
		}, nil
	}

	// Auto-configure options when no explicit dial options given
	return NewClientWithOptions(ClientOptions{Target: target})
}

// Close closes the gRPC connection.
func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// EnsureAtespace creates the atespace if it does not already exist.
func (c *Client) EnsureAtespace(ctx context.Context, atespace string) error {
	req := &ateapipb.CreateAtespaceRequest{
		Atespace: &ateapipb.Atespace{
			Metadata: &ateapipb.ResourceMetadata{
				Name: atespace,
			},
		},
	}
	_, err := c.control.CreateAtespace(ctx, req)
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return fmt.Errorf("creating atespace %q: %w", atespace, err)
	}
	return nil
}

// GetActor fetches the named Actor. It returns Substrate's error unchanged,
// for example a gRPC NotFound, so a caller can classify it.
func (c *Client) GetActor(ctx context.Context, atespace, actorName string) (*ateapipb.Actor, error) {
	req := &ateapipb.GetActorRequest{
		Actor: &ateapipb.ObjectRef{
			Atespace: atespace,
			Name:     actorName,
		},
	}
	return c.control.GetActor(ctx, req)
}

// GetActorTemplate fetches an ActorTemplate by name.
func (c *Client) GetActorTemplate(ctx context.Context, atespace, templateName string) (*ateapipb.ActorTemplate, error) {
	req := &ateapipb.GetActorTemplateRequest{
		ActorTemplate: &ateapipb.ObjectRef{
			Atespace: atespace,
			Name:     templateName,
		},
	}
	return c.control.GetActorTemplate(ctx, req)
}

const (
	DefaultGuestCommand    = "/usr/local/bin/ax-task-runner"
	DefaultSnapshotsBucket = "gs://dberkov-gke-dev3/ate-env/"
)

// resourceLimitsFromReqs converts a task's resource limits to Substrate's
// top-level ateapipb.Limits form. It returns nil when resources or its
// Limits are nil or empty, so an old caller's output does not change.
func resourceLimitsFromReqs(resources *v1alpha1.ResourceReqs) []*ateapipb.Limits {
	var limits []*ateapipb.Limits
	if cpu := resources.GetLimits().GetCpu(); cpu != "" {
		limits = append(limits, &ateapipb.Limits{Name: "cpu", Quantity: cpu})
	}
	if memory := resources.GetLimits().GetMemory(); memory != "" {
		limits = append(limits, &ateapipb.Limits{Name: "memory", Quantity: memory})
	}
	return limits
}

// sandboxConfigFor maps a task's spec.sandboxClass to the Substrate sandbox
// class and the cluster-scoped SandboxConfig that supplies its binaries.
// ValidateTask rejects other values, so anything else means gVisor.
func sandboxConfigFor(sandboxClass string) *ateapipb.SandboxConfig {
	if sandboxClass == v1alpha1.SandboxClassMicroVM {
		return &ateapipb.SandboxConfig{
			SandboxClass: ateapipb.SandboxClass_SANDBOX_CLASS_MICROVM,
			ConfigName:   "microvm",
		}
	}
	return &ateapipb.SandboxConfig{
		SandboxClass: ateapipb.SandboxClass_SANDBOX_CLASS_GVISOR,
		ConfigName:   "gvisor-default",
	}
}

// BuildActorTemplate constructs a Substrate ActorTemplate based on the standard ate-env specification.
func BuildActorTemplate(atespace, name, image string, envMap map[string]string, command []string, snapshotsBucket, supervisorProfile, sandboxClass string, guestDevices []string, resources *v1alpha1.ResourceReqs, capabilities []string, workerLabels map[string]string) *ateapipb.ActorTemplate {
	if atespace == "" {
		atespace = "default"
	}
	if image == "" {
		image = v1alpha1.DefaultTaskImage
	}
	if len(command) == 0 {
		command = []string{DefaultGuestCommand}
	}
	if snapshotsBucket == "" {
		if envBucket := os.Getenv("AX_SNAPSHOTS_BUCKET"); envBucket != "" {
			snapshotsBucket = envBucket
		} else {
			snapshotsBucket = DefaultSnapshotsBucket
		}
	}

	keys := make([]string, 0, len(envMap))
	for k := range envMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var envList []*ateapipb.EnvVar
	for _, k := range keys {
		envList = append(envList, &ateapipb.EnvVar{
			Name:  k,
			Value: envMap[k],
		})
	}

	if supervisorProfile != "" {
		// The protected root supervisor owns UID changes and native scratch cleanup.
		// Task-supplied capabilities are rejected before provisioning.
		capabilities = []string{"CHOWN", "DAC_OVERRIDE", "FOWNER", "SETGID", "SETUID"}
	}
	var security *ateapipb.SecurityContext
	if len(capabilities) > 0 {
		security = &ateapipb.SecurityContext{Capabilities: &ateapipb.Capabilities{Add: capabilities}}
	}

	tmpl := &ateapipb.ActorTemplate{
		Metadata: &ateapipb.ResourceMetadata{
			Name:     name,
			Atespace: atespace,
		},
		Containers: []*ateapipb.Container{{
			Name:            "guest",
			Image:           image,
			Command:         command,
			Env:             envList,
			SecurityContext: security,
			WakeupProbe: &ateapipb.ContainerWakeupProbe{
				TimeoutSeconds: wakeupProbeTimeoutSeconds(),
				HttpGet: &ateapipb.HTTPGetAction{
					Path: "/readyz",
					Port: 80,
				},
			},
			VolumeMounts: []*ateapipb.VolumeMount{{
				Name:      "workspace",
				MountPath: "/workspace",
			}},
		}},
		Volumes: []*ateapipb.Volume{{
			Name:       "workspace",
			DurableDir: &ateapipb.DurableDirVolumeSource{},
		}},
		SnapshotConfig: &ateapipb.SnapshotConfig{
			StorageLocation: snapshotsBucket,
			OnPause:         ateapipb.SnapshotContentScope_SNAPSHOT_CONTENT_SCOPE_DATA,
			OnCommit:        ateapipb.SnapshotContentScope_SNAPSHOT_CONTENT_SCOPE_DATA,
			OnResume: &ateapipb.OnResumeConfig{
				FromData: ateapipb.ResumeSource_RESUME_SOURCE_GOLDEN,
			},
		},
		SandboxConfig: sandboxConfigFor(sandboxClass),
	}
	if limits := resourceLimitsFromReqs(resources); limits != nil {
		// Set on every task, supervisor or not: Substrate's scheduler
		// (HasRoom) and sandbox sizing both read only this top-level
		// field, never Containers[].Resources.
		tmpl.Resources = &ateapipb.Resources{Limits: limits}
	}
	if supervisorProfile != "" {
		tmpl.Containers[0].Resources = &ateapipb.Resources{Limits: []*ateapipb.Limits{
			{Name: "cpu", Quantity: resources.GetLimits().GetCpu()},
			{Name: "memory", Quantity: resources.GetLimits().GetMemory()},
		}}
		tmpl.Volumes = append(tmpl.Volumes, &ateapipb.Volume{
			Name: "fabriek-supervisor",
			SystemInfo: &ateapipb.SystemInfoVolumeSource{DataSources: []*ateapipb.SystemInfoDataSource{{
				SupervisorBootstrap: &ateapipb.SupervisorBootstrapDataSource{Profile: supervisorProfile},
			}}},
		})
		tmpl.Containers[0].VolumeMounts = append(tmpl.Containers[0].VolumeMounts, &ateapipb.VolumeMount{
			Name: "fabriek-supervisor", MountPath: "/run/substrate/fabriek-supervisor",
		})
	}
	// Add device and supervisor labels after the task's worker labels.
	selector := map[string]string{}
	maps.Copy(selector, workerLabels)
	for _, d := range guestDevices {
		selector[v1alpha1.GuestDeviceLabel(d)] = "true"
	}
	if supervisorProfile == v1alpha1.FabriekSupervisorProfile {
		selector["fabriek.dev/supervisor-profile"] = v1alpha1.FabriekSupervisorProfile
	}
	if len(selector) > 0 {
		tmpl.WorkerSelector = &ateapipb.Selector{MatchLabels: selector}
	}
	return tmpl
}

// EnsureActorTemplateWithImage creates an ActorTemplate using the specified container image and optional environment variables.
func (c *Client) EnsureActorTemplateWithImage(ctx context.Context, baseAtespace, baseTemplate, targetAtespace, targetTemplate, image, supervisorProfile, sandboxClass string, guestDevices []string, resources *v1alpha1.ResourceReqs, capabilities []string, workerLabels map[string]string, extraEnv ...map[string]string) (*ateapipb.ActorTemplate, error) {
	envMap := make(map[string]string)
	for _, envs := range extraEnv {
		for k, v := range envs {
			envMap[k] = v
		}
	}

	tmpl := BuildActorTemplate(targetAtespace, targetTemplate, image, envMap, nil, "", supervisorProfile, sandboxClass, guestDevices, resources, capabilities, workerLabels)
	existing, err := c.GetActorTemplate(ctx, targetAtespace, targetTemplate)
	if err == nil && existing != nil {
		if supervisorProfile != "" && !sameTemplateSpec(existing, tmpl) {
			return nil, fmt.Errorf("existing supervisor template differs from immutable task intent")
		}
		return existing, nil
	}
	if err != nil && status.Code(err) != codes.NotFound {
		return nil, err
	}
	req := &ateapipb.CreateActorTemplateRequest{
		ActorTemplate: tmpl,
	}
	created, err := c.control.CreateActorTemplate(ctx, req)
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return nil, fmt.Errorf("creating actor template %s/%s: %w", targetAtespace, targetTemplate, err)
	}
	if created != nil {
		if supervisorProfile != "" && !sameTemplateSpec(created, tmpl) {
			return nil, fmt.Errorf("created supervisor template differs from immutable task intent")
		}
		return created, nil
	}
	existing, err = c.GetActorTemplate(ctx, targetAtespace, targetTemplate)
	if err == nil && supervisorProfile != "" && !sameTemplateSpec(existing, tmpl) {
		return nil, fmt.Errorf("existing supervisor template differs from immutable task intent")
	}
	return existing, err
}

func sameTemplateSpec(a, b *ateapipb.ActorTemplate) bool {
	if a == nil || b == nil {
		return false
	}
	a = proto.Clone(a).(*ateapipb.ActorTemplate)
	b = proto.Clone(b).(*ateapipb.ActorTemplate)
	a.Metadata, b.Metadata = nil, nil
	a.Status, b.Status = nil, nil
	return proto.Equal(a, b)
}

// EnsureActor returns the actor for atespace and actorName.
// It creates the actor when none exists.
// suspend is true when the task asks to stay suspended.
// A suspended actor with a different template is repointed in place.
// The call clones the actor and changes only ActorTemplate.
// UpdateActor requires the current uid and a non-zero version.
// The bool is true when that actor is already SUSPENDED.
// A new actor returns false, so the caller still suspends it.
// On that path, any other state returns an error.
// An empty actor record returns an error.
// A missing uid or version returns an error.
// An empty desired template returns an error.
// Those errors do not delete the actor.
// They do not create a replacement.
func (c *Client) EnsureActor(ctx context.Context, atespace, actorName, templateAtespace, templateName string, protectedSupervisor, suspend bool) (*ateapipb.Actor, bool, error) {
	desired := &ateapipb.ObjectRef{
		Atespace: templateAtespace,
		Name:     templateName,
	}
	req := &ateapipb.CreateActorRequest{
		Actor: &ateapipb.Actor{
			Metadata: &ateapipb.ResourceMetadata{
				Atespace: atespace,
				Name:     actorName,
			},
			ActorTemplate: desired,
		},
	}
	actor, err := c.control.CreateActor(ctx, req)
	if err == nil {
		return actor, false, nil
	}
	if status.Code(err) != codes.AlreadyExists {
		return nil, false, fmt.Errorf("creating actor %s/%s: %w", atespace, actorName, err)
	}
	existing, getErr := c.control.GetActor(ctx, &ateapipb.GetActorRequest{
		Actor: &ateapipb.ObjectRef{
			Atespace: atespace,
			Name:     actorName,
		},
	})
	if suspend && getErr != nil {
		return nil, false, fmt.Errorf("template update: %w", getErr)
	}
	// gRPC delivers a nil body as an empty actor.
	if suspend && (existing == nil || (existing.GetMetadata().GetUid() == "" && existing.GetStatus() == nil && existing.GetActorTemplate() == nil)) {
		return nil, false, fmt.Errorf("template update: actor %s/%s has no record", atespace, actorName)
	}
	if getErr == nil && existing != nil {
		same := proto.Equal(existing.GetActorTemplate(), desired)
		if suspend && !same {
			if existing.GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
				return nil, false, fmt.Errorf("template update: actor %s/%s state %s", atespace, actorName, existing.GetStatus().GetState())
			}
			if existing.GetMetadata().GetUid() == "" || existing.GetMetadata().GetVersion() == 0 {
				return nil, false, fmt.Errorf("template update: actor %s/%s has no uid or version", atespace, actorName)
			}
			if templateAtespace == "" || templateName == "" {
				return nil, false, fmt.Errorf("template update: desired template is empty")
			}
			next := proto.Clone(existing).(*ateapipb.Actor)
			next.ActorTemplate = desired
			updated, upErr := c.control.UpdateActor(ctx, &ateapipb.UpdateActorRequest{Actor: next})
			if upErr != nil {
				return nil, false, fmt.Errorf("template update: %w", upErr)
			}
			// gRPC delivers a nil body as an empty actor.
			if updated == nil || updated.GetMetadata().GetUid() == "" {
				return nil, false, fmt.Errorf("template update: empty response")
			}
			slog.Info("updated suspended actor template",
				"atespace", atespace,
				"actor", actorName,
				"uid", existing.GetMetadata().GetUid(),
				"oldTemplateAtespace", existing.GetActorTemplate().GetAtespace(),
				"oldTemplateName", existing.GetActorTemplate().GetName(),
				"templateAtespace", templateAtespace,
				"templateName", templateName,
			)
			return updated, updated.GetStatus().GetState() == ateapipb.ActorState_ACTOR_STATE_SUSPENDED, nil
		}
		if suspend && existing.GetStatus().GetState() == ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
			return existing, true, nil
		}
		if protectedSupervisor {
			if !same {
				return nil, false, fmt.Errorf("existing supervisor actor references another template")
			}
			return existing, false, nil
		}
		state := existing.GetStatus().GetState()
		if state == ateapipb.ActorState_ACTOR_STATE_CRASHED {
			slog.Warn("existing actor is crashed, deleting and recreating", "actor", actorName)
			_, _ = c.control.DeleteActor(ctx, &ateapipb.DeleteActorRequest{
				Actor: &ateapipb.ObjectRef{
					Atespace: atespace,
					Name:     actorName,
				},
				AnyState: true,
			})
			state = ateapipb.ActorState_ACTOR_STATE_DELETING
		}
		if state == ateapipb.ActorState_ACTOR_STATE_DELETING {
			// Wait briefly for previous actor deletion to finalize before recreating
			for i := 0; i < 20; i++ {
				select {
				case <-ctx.Done():
					return nil, false, ctx.Err()
				case <-time.After(500 * time.Millisecond):
				}
				created, createErr := c.control.CreateActor(ctx, req)
				if createErr == nil {
					return created, false, nil
				}
				if status.Code(createErr) != codes.AlreadyExists {
					break
				}
			}
			return nil, false, fmt.Errorf("actor %s/%s is still deleting; please retry", atespace, actorName)
		}
		return existing, false, nil
	}
	return existing, false, getErr
}

// ResumeActor resumes the specified actor onto a worker and returns the worker details.
func (c *Client) ResumeActor(ctx context.Context, atespace, actorName string) (*ateapipb.Actor, string, error) {
	req := &ateapipb.ResumeActorRequest{
		Actor: &ateapipb.ObjectRef{
			Atespace: atespace,
			Name:     actorName,
		},
	}
	resp, err := c.control.ResumeActor(ctx, req)
	if err != nil {
		return nil, "", fmt.Errorf("resuming actor %s/%s: %w", atespace, actorName, err)
	}
	if resp.Actor == nil {
		return nil, "", fmt.Errorf("nil actor returned when resuming %s/%s", atespace, actorName)
	}
	var workerIP string
	if resp.Actor.Status != nil && resp.Actor.Status.WorkerAssignment != nil {
		workerIP = resp.Actor.Status.WorkerAssignment.WorkerPodIp
	}
	return resp.Actor, workerIP, nil
}

// SuspendActor suspends the specified actor, triggering state checkpointing.
func (c *Client) SuspendActor(ctx context.Context, atespace, actorName string) error {
	req := &ateapipb.SuspendActorRequest{
		Actor: &ateapipb.ObjectRef{
			Atespace: atespace,
			Name:     actorName,
		},
	}
	_, err := c.control.SuspendActor(ctx, req)
	if err != nil {
		return fmt.Errorf("suspending actor %s/%s: %w", atespace, actorName, err)
	}
	return nil
}

// DeleteActor deletes the specified actor from Substrate.
func (c *Client) DeleteActor(ctx context.Context, atespace, actorName string, actorUID ...string) error {
	if len(actorUID) > 1 {
		return fmt.Errorf("multiple actor deletion identities")
	}
	req := &ateapipb.DeleteActorRequest{
		Actor: &ateapipb.ObjectRef{
			Atespace: atespace,
			Name:     actorName,
		},
		AnyState: true,
	}
	if len(actorUID) == 1 && actorUID[0] != "" {
		req.Options = &ateapipb.DeleteOptions{Uid: actorUID[0]}
	}
	_, err := c.control.DeleteActor(ctx, req)
	if err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("deleting actor %s/%s: %w", atespace, actorName, err)
	}
	return nil
}

// listActorsPageSize is the PageSize Client.ListActors requests on every
// call. Substrate coerces values above 1000 to 1000 (ListActorsRequest's
// doc comment); 500 leaves headroom under that cap.
const listActorsPageSize = 500

// ListActors returns every Actor in atespace, paging through Substrate's
// ListActors RPC until NextPageToken is empty. An empty atespace lists
// across every atespace (ListActorsRequest's doc comment).
func (c *Client) ListActors(ctx context.Context, atespace string) ([]*ateapipb.Actor, error) {
	var actors []*ateapipb.Actor
	var pageToken string
	for {
		resp, err := c.control.ListActors(ctx, &ateapipb.ListActorsRequest{
			Atespace:  atespace,
			PageSize:  listActorsPageSize,
			PageToken: pageToken,
		})
		if err != nil {
			return nil, fmt.Errorf("listing actors in %q: %w", atespace, err)
		}
		actors = append(actors, resp.GetActors()...)
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			return actors, nil
		}
	}
}

// ListTags returns all tags. An empty atespace selects all atespaces.
// An error returns no partial inventory.
func (c *Client) ListTags(ctx context.Context, atespace string) ([]*ateapipb.Tag, error) {
	var tags []*ateapipb.Tag
	var token string
	seen := make(map[string]bool)
	for {
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}
		resp, err := c.control.ListTags(ctx, &ateapipb.ListTagsRequest{Atespace: atespace, PageSize: 500, PageToken: token})
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}
		tags = append(tags, resp.GetTags()...)
		token = resp.GetNextPageToken()
		if token == "" {
			return tags, nil
		}
		if seen[token] {
			return nil, fmt.Errorf("tag inventory repeats a page token")
		}
		seen[token] = true
	}
}

func taskTagNameValid(name string) bool {
	return len(content.IsDNS1123Label(name)) == 0
}

func taskTagInput(atespace string, names ...string) error {
	if !taskTagNameValid(atespace) || atespace == "ate-golden" {
		return status.Error(codes.InvalidArgument, "invalid task tag atespace")
	}
	for _, name := range names {
		if !taskTagNameValid(name) {
			return status.Error(codes.InvalidArgument, "invalid task tag name")
		}
	}
	return nil
}

func taskTagError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	if err == nil {
		return nil
	}
	code := status.Code(err)
	switch code {
	case codes.Canceled, codes.DeadlineExceeded, codes.NotFound, codes.AlreadyExists,
		codes.FailedPrecondition, codes.Unauthenticated, codes.PermissionDenied,
		codes.Unavailable, codes.ResourceExhausted:
	default:
		code = codes.Internal
	}
	return status.Error(code, "task tag request failed")
}

func projectTaskTag(tag *ateapipb.Tag, atespace, name, source string) (*TaskTag, error) {
	metadata, actor, state := tag.GetMetadata(), tag.GetSourceActor(), tag.GetStatus()
	bad := status.Error(codes.DataLoss, "invalid task tag response")
	if metadata.GetAtespace() != atespace || !taskTagNameValid(metadata.GetName()) || metadata.GetUid() == "" {
		return nil, bad
	}
	if actor.GetAtespace() != atespace || !taskTagNameValid(actor.GetName()) || state.GetActorTemplateUid() == "" {
		return nil, bad
	}
	if (name != "" && metadata.GetName() != name) || (source != "" && actor.GetName() != source) {
		return nil, bad
	}
	if tag.GetScope() != ateapipb.TagScope_TAG_SCOPE_ATESPACE && tag.GetScope() != ateapipb.TagScope_TAG_SCOPE_PUBLISHED {
		return nil, bad
	}
	var created time.Time
	if timestamp := metadata.GetCreateTime(); timestamp != nil {
		if timestamp.CheckValid() != nil {
			return nil, bad
		}
		created = timestamp.AsTime()
	}
	snapshot := state.GetSnapshot()
	if snapshot.GetSnapshotUri() != "" && snapshot.GetActorTemplateUid() != "" && snapshot.GetActorTemplateUid() != state.GetActorTemplateUid() {
		return nil, bad
	}
	if tag.GetScope() == ateapipb.TagScope_TAG_SCOPE_PUBLISHED {
		return nil, status.Error(codes.NotFound, "task tag not found")
	}
	if snapshot.GetSnapshotUri() == "" {
		return nil, status.Error(codes.FailedPrecondition, "task tag copy is incomplete")
	}
	return &TaskTag{
		Atespace: atespace, Name: metadata.GetName(), UID: metadata.GetUid(),
		SourceActorName: actor.GetName(), ActorTemplateUID: state.GetActorTemplateUid(), CreateTime: created,
	}, nil
}

// CreateTaskTag copies a suspended actor snapshot into one ATESPACE tag.
// The caller must hold the task operation barrier through copy completion.
// An error can leave a pending tag. This method does not retry or delete it.
func (c *Client) CreateTaskTag(ctx context.Context, atespace, actorName, tagName string) (*TaskTag, error) {
	if err := taskTagInput(atespace, actorName, tagName); err != nil {
		return nil, err
	}
	if err := taskTagError(ctx, nil); err != nil {
		return nil, err
	}
	tag, err := c.control.CreateTag(ctx, &ateapipb.CreateTagRequest{Tag: &ateapipb.Tag{
		Metadata:    &ateapipb.ResourceMetadata{Atespace: atespace, Name: tagName},
		Scope:       ateapipb.TagScope_TAG_SCOPE_ATESPACE,
		SourceActor: &ateapipb.ObjectRef{Atespace: atespace, Name: actorName},
	}})
	if err := taskTagError(ctx, err); err != nil {
		return nil, err
	}
	if tag.GetScope() != ateapipb.TagScope_TAG_SCOPE_ATESPACE {
		return nil, status.Error(codes.DataLoss, "invalid task tag response")
	}
	return projectTaskTag(tag, atespace, tagName, actorName)
}

// GetTaskTag returns a completed ATESPACE tag without storage details.
func (c *Client) GetTaskTag(ctx context.Context, atespace, tagName string) (*TaskTag, error) {
	if err := taskTagInput(atespace, tagName); err != nil {
		return nil, err
	}
	if err := taskTagError(ctx, nil); err != nil {
		return nil, err
	}
	tag, err := c.control.GetTag(ctx, &ateapipb.GetTagRequest{Tag: &ateapipb.ObjectRef{Atespace: atespace, Name: tagName}})
	if err := taskTagError(ctx, err); err != nil {
		return nil, err
	}
	return projectTaskTag(tag, atespace, tagName, "")
}

// ListTaskTags returns all completed ATESPACE tags in one explicit atespace.
// An error returns no partial result. The raw cleanup inventory stays unchanged.
func (c *Client) ListTaskTags(ctx context.Context, atespace string) ([]*TaskTag, error) {
	if err := taskTagInput(atespace); err != nil {
		return nil, err
	}
	tags, err := c.ListTags(ctx, atespace)
	if err := taskTagError(ctx, err); err != nil {
		return nil, err
	}
	var result []*TaskTag
	for _, tag := range tags {
		value, err := projectTaskTag(tag, atespace, "", "")
		if status.Code(err) == codes.NotFound || status.Code(err) == codes.FailedPrecondition {
			continue
		}
		if err != nil {
			return nil, err
		}
		result = append(result, value)
	}
	if err := taskTagError(ctx, nil); err != nil {
		return nil, err
	}
	return result, nil
}

// ListActorTemplates returns all ActorTemplates in the given atespace.
func (c *Client) ListActorTemplates(ctx context.Context, atespace string) ([]*ateapipb.ActorTemplate, error) {
	resp, err := c.control.ListActorTemplates(ctx, &ateapipb.ListActorTemplatesRequest{Atespace: atespace})
	if err != nil {
		return nil, fmt.Errorf("listing actor templates in %s: %w", atespace, err)
	}
	if resp.GetNextPageToken() != "" {
		slog.Warn("actor template listing was truncated", "atespace", atespace)
	}
	return resp.GetActorTemplates(), nil
}

// DeleteActorTemplate deletes the specified ActorTemplate. A missing template is not an error.
func (c *Client) DeleteActorTemplate(ctx context.Context, atespace, templateName string) error {
	req := &ateapipb.DeleteActorTemplateRequest{
		ActorTemplate: &ateapipb.ObjectRef{
			Atespace: atespace,
			Name:     templateName,
		},
	}
	_, err := c.control.DeleteActorTemplate(ctx, req)
	if err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("deleting actor template %s/%s: %w", atespace, templateName, err)
	}
	return nil
}

// wakeupProbeTimeoutSeconds is how long Substrate waits for the guest /readyz
// at actor start. AX_WAKEUP_PROBE_TIMEOUT_SECONDS overrides the 30 s default
// for slow guests, such as microVMs under nested virtualization.
func wakeupProbeTimeoutSeconds() int32 {
	if n, err := strconv.ParseInt(os.Getenv("AX_WAKEUP_PROBE_TIMEOUT_SECONDS"), 10, 32); err == nil && n > 0 {
		return int32(n)
	}
	return 30
}
