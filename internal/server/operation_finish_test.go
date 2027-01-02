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

package server_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/substrate"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var taskMethods = []string{"CreateTask", "DeleteTask", "SuspendTask", "ResumeTask"}

// prepare returns the name of a task that method can act on.
func prepare(t *testing.T, srv *server.Server, method, suffix string) string {
	t.Helper()
	name := strings.ToLower(method) + "-" + suffix
	if method != "CreateTask" {
		call(t, srv, "CreateTask", name)
	}
	return name
}

// captureLog returns the log records of the rest of the test.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &buf
}

func warnings(log *bytes.Buffer) []string {
	var out []string
	for line := range strings.Lines(log.String()) {
		if strings.Contains(line, "task operation") {
			out = append(out, line)
		}
	}
	return out
}

func TestTaskDispatchDeadline(t *testing.T) {
	forEachStore(t, func(t *testing.T, open func(*testing.T) backend) {
		for _, method := range taskMethods {
			t.Run(method, func(t *testing.T) {
				r := newRig(t)
				srv, st := r.server(open)
				name := prepare(t, srv, method, "deadline")
				st.dispatchErr = fmt.Errorf("zqdeadline: %w", context.DeadlineExceeded)
				log := captureLog(t)
				err := taskCalls[method](t.Context(), srv, name)
				want := codes.Unavailable
				if method == "DeleteTask" {
					want = codes.DeadlineExceeded
				}
				if status.Code(err) != want || strings.Contains(status.Convert(err).Message(), "zqdeadline") {
					t.Errorf("%s = %v, want a masked %v", method, err, want)
				}
				if !strings.Contains(log.String(), "zqdeadline") {
					t.Error("log has no dispatch deadline fault")
				}
			})
		}
	})
}

func TestTaskOperationWrites(t *testing.T) {
	forEachStore(t, func(t *testing.T, open func(*testing.T) backend) {
		ctx := context.Background()
		conflict := fmt.Errorf("operation zqtoken: %w", store.ErrTaskConflict)
		broken := errors.New("database is down")

		t.Run("same operation", func(t *testing.T) {
			r := newRig(t)
			srv, st := r.server(open)
			for _, method := range taskMethods {
				call(t, srv, method, prepare(t, srv, method, "token"))
			}
			if len(st.untokened) != 0 {
				t.Errorf("calls without the admitted operation: %v", st.untokened)
			}
		})

		// A refused dispatch or write is a conflict. Other errors keep their code.
		for _, method := range taskMethods {
			for _, tc := range []struct {
				name string
				fail func(st *spyStore, err error)
			}{
				{"write", func(st *spyStore, err error) { st.writeErr = err }},
				{"dispatch", func(st *spyStore, err error) { st.dispatchErr = err }},
			} {
				for _, cause := range []struct {
					name string
					err  error
					want codes.Code
				}{{"conflict", conflict, codes.FailedPrecondition}, {"database", broken, codes.Internal}} {
					t.Run(method+" "+tc.name+" "+cause.name, func(t *testing.T) {
						r := newRig(t)
						srv, st := r.server(open)
						name := prepare(t, srv, method, tc.name+"-"+cause.name)
						tc.fail(st, cause.err)
						log := captureLog(t)
						err := taskCalls[method](ctx, srv, name)
						if tc.name == "dispatch" && cause.name == "database" {
							if strings.Contains(status.Convert(err).Message(), broken.Error()) {
								t.Errorf("%s discloses the dispatch fault: %v", method, err)
							}
							if !strings.Contains(log.String(), broken.Error()) {
								t.Errorf("%s log has no dispatch fault", method)
							}
						}
						if status.Code(err) != cause.want {
							t.Errorf("%s = %v, want %v", method, err, cause.want)
						}
						// The text of a conflict can name the operation token.
						if strings.Contains(fmt.Sprint(err), "zqtoken") {
							t.Errorf("%s discloses the store's text: %v", method, err)
						}
					})
				}
			}
		}

		// The later writes of a method are separate sites.
		t.Run("router", func(t *testing.T) {
			r := newRig(t)
			srv, st := r.server(open)
			name := prepare(t, srv, "ResumeTask", "router")
			st.dispatchErr, st.dispatches = conflict, 1
			if err := taskCalls["ResumeTask"](ctx, srv, name); status.Code(err) != codes.FailedPrecondition {
				t.Errorf("ResumeTask = %v, want FailedPrecondition", err)
			}
		})
		t.Run("template cleanup", func(t *testing.T) {
			r := newRig(t)
			srv, st := r.server(open)
			name := prepare(t, srv, "DeleteTask", "template")
			task := storedTask(t, st, name)
			task.Status.AteTemplate = nil
			must(t, st.backend.SaveTask(ctx, task))
			r.on("ListActorTemplates", func(string, func() (any, error)) (any, error) {
				return templates(name+"-tmpl-00000000")(nil, nil, nil)
			})
			st.dispatchErr, st.dispatches = conflict, 1
			n := r.rec.len()
			if err := taskCalls["DeleteTask"](ctx, srv, name); status.Code(err) != codes.FailedPrecondition {
				t.Errorf("DeleteTask = %v, want FailedPrecondition", err)
			}
			if got := count(r.rec.since(n), "control:DeleteActorTemplate"); got != 0 {
				t.Errorf("template deletes sent = %d, want 0", got)
			}
			storedTask(t, st, name)
		})
		// The request can end at the same time as the refusal. That must not
		// hide the conflict.
		for _, tc := range []struct {
			method  string
			allowed int // dispatches before the refused one
		}{
			{"ResumeTask", 2}, // the resume RPC and the push, then the readiness GET
			{"DeleteTask", 1}, // the actor delete, then the first template
		} {
			t.Run(tc.method+" refusal as the request ends", func(t *testing.T) {
				r := newRig(t)
				srv, st := r.server(open)
				name := prepare(t, srv, tc.method, "ended")
				if tc.method == "DeleteTask" {
					task := storedTask(t, st, name)
					task.Status.AteTemplate = nil
					must(t, st.backend.SaveTask(ctx, task))
					r.on("ListActorTemplates", func(string, func() (any, error)) (any, error) {
						return templates(name+"-tmpl-00000000", name+"-tmpl-11111111")(nil, nil, nil)
					})
				}
				reqCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				after := 0
				st.dispatchErr, st.dispatches = conflict, tc.allowed
				st.onRefuse = func() {
					after = r.rec.len()
					cancel()
				}
				if err := taskCalls[tc.method](reqCtx, srv, name); status.Code(err) != codes.FailedPrecondition {
					t.Errorf("%s = %v, want FailedPrecondition", tc.method, err)
				}
				if st.refused != 1 {
					t.Errorf("refused dispatches = %d, want 1", st.refused)
				}
				events := r.rec.since(after)
				if n := requests(events) + count(events, "write"); n != 0 {
					t.Errorf("sends and writes after the refusal = %d, want 0: %v", n, events)
				}
				task := storedTask(t, st, name)
				if tc.method == "DeleteTask" && task.Metadata.DeleteTime == nil {
					t.Error("deleteTime is gone")
				}
			})
		}

		t.Run("record removal", func(t *testing.T) {
			r := newRig(t)
			srv, st := r.server(open)
			name := prepare(t, srv, "DeleteTask", "record")
			r.on("DeleteActor", func(_ string, next func() (any, error)) (any, error) {
				st.mu.Lock()
				st.writeErr = conflict
				st.mu.Unlock()
				return next()
			})
			if err := taskCalls["DeleteTask"](ctx, srv, name); status.Code(err) != codes.FailedPrecondition {
				t.Errorf("DeleteTask = %v, want FailedPrecondition", err)
			}
		})

		t.Run("clear delete time", func(t *testing.T) {
			r := newRig(t)
			srv, st := r.server(open)
			name := prepare(t, srv, "ResumeTask", "marked")
			task := storedTask(t, st, name)
			task.Metadata.DeleteTime = timestamppb.Now()
			must(t, st.backend.SaveTask(ctx, task))
			st.writeErr = conflict
			if err := taskCalls["ResumeTask"](ctx, srv, name); status.Code(err) != codes.FailedPrecondition {
				t.Errorf("ResumeTask = %v, want FailedPrecondition", err)
			}
		})

		// A Workspace without its tag makes CreateTask build the snapshot again.
		untagged := func(t *testing.T, r *rig, runner *testSetupRunner) (*server.Server, *spyStore, *v1alpha1.CreateTaskRequest) {
			st := &spyStore{backend: open(t), rec: r.rec}
			wsm := controller.NewWorkspaceManager(r.sub.Client(), controller.WorkspaceManagerOptions{
				Locker: r.locker, Store: st, SetupRunner: runner,
			})
			tm := newTestTaskManager(r.sub)
			tm.WorkspaceManager = wsm
			srv := server.NewServer(st, tm, server.Options{Locker: r.locker, WorkspaceManager: wsm})
			// A PostgreSQL store keeps the Workspace of an earlier run.
			wsName := "tag-" + uuid.NewString()
			_, err := srv.CreateWorkspace(ctx, &v1alpha1.CreateWorkspaceRequest{Workspace: &v1alpha1.Workspace{
				Metadata: &v1alpha1.ObjectMeta{Name: wsName},
				Spec:     &v1alpha1.WorkspaceSpec{Profile: prewarmProfile, Setup: &v1alpha1.WorkspaceSetup{Commands: []string{"true"}}},
			}})
			must(t, err)
			tags, err := r.sub.Client().ListTags(ctx, "default")
			must(t, err)
			for _, tag := range tags {
				must(t, r.sub.Client().DeleteTag(ctx, "default", tag.GetMetadata().GetName()))
			}
			req := createRequest("tagged-" + wsName)
			req.Task.Spec = &v1alpha1.TaskSpec{Workspace: &v1alpha1.WorkspaceRef{Name: wsName}}
			return srv, st, req
		}

		t.Run("workspace tag", func(t *testing.T) {
			r := newRig(t)
			var tracked atomic.Bool
			srv, st, req := untagged(t, r, &testSetupRunner{fn: func(ctx context.Context, _, _ string) error {
				tracked.Store(substrate.DispatcherFrom(ctx) != nil)
				return nil
			}})
			// The build is a part of CreateTask, so the loss of the task during
			// it stops each later send.
			var n int
			r.on("SuspendActor", func(_ string, next func() (any, error)) (any, error) {
				st.mu.Lock()
				st.dispatchErr = conflict
				st.mu.Unlock()
				n = r.rec.len()
				return next()
			})
			if _, err := srv.CreateTask(ctx, req); status.Code(err) != codes.FailedPrecondition {
				t.Errorf("CreateTask = %v, want FailedPrecondition", err)
			}
			if !tracked.Load() {
				t.Error("the setup runner got no dispatcher")
			}
			if n == 0 {
				t.Fatal("the build sent no SuspendActor")
			}
			after := r.rec.since(n)
			if got := count(after, "control:CreateTag"); got != 0 {
				t.Errorf("tags sent after the loss = %d, want 0", got)
			}
			// The cleanup of the setup actor is outside the operation. A new
			// setup actor would be a second delete.
			if got := count(after, "control:DeleteActor"); got != 1 {
				t.Errorf("setup actor cleanups = %d, want 1 (%v)", got, after)
			}
		})

		t.Run("workspace tag lost reply", func(t *testing.T) {
			r := newRig(t)
			srv, st, req := untagged(t, r, &testSetupRunner{})
			log := captureLog(t)
			finished := count(r.rec.since(0), "finish")
			// The second setup attempt succeeds, and does not settle the first.
			r.loseReply("SuspendActor", codes.Internal)
			if _, err := srv.CreateTask(ctx, req); err != nil {
				t.Errorf("CreateTask = %v, want success", err)
			}
			if got := count(r.rec.since(0), "finish") - finished; got != 0 || len(warnings(log)) != 1 {
				t.Errorf("finishes = %d, warnings = %q, want 0 and 1", got, warnings(log))
			}
			if len(st.untokened) != 0 {
				t.Errorf("calls without the admitted operation: %v", st.untokened)
			}
		})

		t.Run("failed create", func(t *testing.T) {
			for _, tc := range []struct {
				name    string
				lostAck bool
				cancel  bool
				deletes int
			}{
				{name: "save fails", deletes: 1},
				{name: "request cancelled", cancel: true, deletes: 1},
				// The task is stored, so its actor must stay.
				{name: "save acknowledgement lost", lostAck: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					r := newRig(t)
					srv, st := r.server(open)
					name := "failed-" + strings.ReplaceAll(tc.name, " ", "-")
					st.writeErr, st.lostAck = broken, tc.lostAck
					ctx, cancel := context.WithCancel(ctx)
					defer cancel()
					if tc.cancel {
						r.on("SuspendActor", func(_ string, next func() (any, error)) (any, error) {
							res, err := next()
							cancel()
							return res, err
						})
					}
					if err := taskCalls["CreateTask"](ctx, srv, name); err == nil {
						t.Fatal("CreateTask succeeded")
					}
					if got := count(r.rec.since(0), "control:DeleteActor"); got != tc.deletes {
						t.Errorf("cleanup deletes = %d, want %d", got, tc.deletes)
					}
					if len(st.untokened) != 0 {
						t.Errorf("calls without the admitted operation: %v", st.untokened)
					}
				})
			}
			t.Run("stale owner", func(t *testing.T) {
				r := newRig(t)
				srv, st := r.server(open)
				// The atespace and the template are sent before the refusal.
				st.dispatchErr, st.dispatches = conflict, 3
				if err := taskCalls["CreateTask"](ctx, srv, "failed-stale"); status.Code(err) != codes.FailedPrecondition {
					t.Errorf("CreateTask = %v, want FailedPrecondition", err)
				}
				if got := count(r.rec.since(0), "control:DeleteActor"); got != 0 {
					t.Errorf("cleanup deletes = %d, want 0", got)
				}
			})
		})
	})
}

func TestTaskOperationFinish(t *testing.T) {
	forEachStore(t, func(t *testing.T, open func(*testing.T) backend) {
		ctx := context.Background()
		for _, method := range taskMethods {
			for _, tc := range []struct {
				name string
				set  func(r *rig, st *spyStore)
				// rpc is the call that method makes first, which the cases fail.
				finishes, warnings int
				// cancel ends the request context before Finish.
				cancel bool
			}{
				{name: "success", finishes: 1},
				{name: "request cancelled", set: func(_ *rig, st *spyStore) { st.dispatchErr = store.ErrTaskConflict }, finishes: 1, cancel: true},
				{name: "definitive error", set: func(r *rig, _ *spyStore) { r.fail(firstCall[method], codes.InvalidArgument) }, finishes: 1},
				{name: "unknown result", set: func(r *rig, _ *spyStore) { r.fail(firstCall[method], codes.Internal) }, warnings: 1},
				{name: "finish fails", set: func(_ *rig, st *spyStore) { st.finishErr = errors.New("database is down") }, finishes: 1, warnings: 1},
			} {
				t.Run(method+" "+tc.name, func(t *testing.T) {
					r := newRig(t)
					srv, st := r.server(open)
					name := prepare(t, srv, method, strings.ReplaceAll(tc.name, " ", "-"))
					log := captureLog(t)
					if tc.set != nil {
						tc.set(r, st)
					}
					n, begun := r.rec.len(), len(st.begun)
					st.finishLimit = 0
					ctx, cancel := context.WithCancel(ctx)
					defer cancel()
					if tc.cancel {
						st.onRefuse = cancel
					}
					_ = taskCalls[method](ctx, srv, name)
					if tc.cancel && ctx.Err() == nil {
						t.Fatal("the request context is live")
					}
					ctx = context.Background()
					events := r.rec.since(n)
					if got := count(events, "finish"); got != tc.finishes {
						t.Errorf("Finish calls = %d, want %d", got, tc.finishes)
					}
					if tc.finishes > 0 {
						if slices.Index(events, "finish") > slices.Index(events, "unlock") {
							t.Errorf("events = %v, want Finish before unlock", events)
						}
						if st.finishLimit <= 4*time.Second || st.finishLimit > 5*time.Second {
							t.Errorf("time for Finish = %v, want 5s", st.finishLimit)
						}
					}
					got := warnings(log)
					if tc.cancel {
						// The handler also logs the refused dispatch.
						got = slices.DeleteFunc(got, func(line string) bool {
							return !strings.Contains(line, `msg="could not finish task operation"`)
						})
					}
					if len(got) != tc.warnings {
						t.Fatalf("warnings = %v, want %d", got, tc.warnings)
					}
					op := st.begun[begun]
					for _, line := range got {
						for _, attr := range []string{"atespace=default", "task=" + name, "token=" + op.Token, "method=" + method} {
							if !strings.Contains(line, attr) {
								t.Errorf("warning lacks %s: %s", attr, line)
							}
						}
					}
					// An operation that did not finish keeps its record: a write
					// without its token fails.
					stored, err := st.backend.GetTask(ctx, "default", name)
					if err != nil {
						return
					}
					err = st.backend.SaveTask(ctx, stored)
					if want := tc.warnings > 0; errors.Is(err, store.ErrTaskConflict) != want {
						t.Errorf("write without the token = %v, want a conflict %v", err, want)
					}
				})
			}
		}
	})
}

var firstCall = map[string]string{
	"CreateTask": "CreateActor", "DeleteTask": "DeleteActor", "SuspendTask": "SuspendActor", "ResumeTask": "ResumeActor",
}
