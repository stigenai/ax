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
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/internal/telemetry"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const orphanTemplate = "ax-0123456789abcdef"

func TestOrphanActors_Rule(t *testing.T) {
	for _, tc := range []struct {
		label, space, name, template, templateSpace, taskSpace string
		age                                                    int
		deleting                                               bool
		want                                                   string
	}{
		{"old", "default", "x", orphanTemplate, "default", "", 16, false, "1"},
		{"deleting", "default", "x", orphanTemplate, "default", "", 16, true, "1"},
		{"no time", "default", "x", orphanTemplate, "default", "", 0, false, "1"},
		{"other space", "other", "x", orphanTemplate, "other", "", 16, false, "1"},
		{"young", "default", "x", orphanTemplate, "default", "", 14, false, "0"},
		{"stored", "default", "x", orphanTemplate, "default", "default", 16, false, "0"},
		{"setup", "default", "ax-ws-setup-x", orphanTemplate, "default", "", 16, false, "0"},
		{"external", "default", "x", "my-template", "default", "", 16, false, "0"},
		{"short", "default", "x", orphanTemplate[:18], "default", "", 16, false, "0"},
		{"long", "default", "x", orphanTemplate + "0", "default", "", 16, false, "0"},
		{"uppercase", "default", "x", "ax-0123456789ABCDEF", "default", "", 16, false, "0"},
		{"template space", "default", "x", orphanTemplate, "other", "", 16, false, "0"},
		{"no template", "default", "x", "", "", "", 16, false, "0"},
		{"task space", "default", "x", orphanTemplate, "default", "other", 16, false, "1"},
	} {
		t.Run(tc.label, func(t *testing.T) {
			sub := substratetest.NewServer(t)
			st := memory.NewStore()
			actor := &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{Atespace: tc.space, Name: tc.name}}
			if tc.template != "" {
				actor.ActorTemplate = &ateapipb.ObjectRef{Atespace: tc.templateSpace, Name: tc.template}
			}
			if tc.age != 0 {
				actor.Metadata.CreateTime = timestamppb.New(time.Now().Add(-time.Duration(tc.age) * time.Minute))
			}
			if tc.deleting {
				actor.Status = &ateapipb.ActorStatus{State: ateapipb.ActorState_ACTOR_STATE_DELETING}
			}
			sub.SetActor(actor)
			if tc.taskSpace != "" {
				if err := st.SaveTask(context.Background(), &v1alpha1.Task{
					Metadata: &v1alpha1.ObjectMeta{Atespace: tc.taskSpace, Name: tc.name},
				}); err != nil {
					t.Fatal(err)
				}
			}
			value := orphanMetrics(t)
			startOrphanWatch(t, server.NewServer(st, newTestTaskManager(sub)), time.Hour)
			waitOrphanValue(t, value, tc.want)
		})
	}
}

type orphanStore struct {
	store.Store
	get func(context.Context) error
}

func (s orphanStore) GetTask(ctx context.Context, space, name string) (*v1alpha1.Task, error) {
	if err := s.get(ctx); err != nil {
		return nil, err
	}
	return s.Store.GetTask(ctx, space, name)
}

func seedOrphan(sub *substratetest.Server) *ateapipb.Actor {
	a := &ateapipb.Actor{
		Metadata:      &ateapipb.ResourceMetadata{Atespace: "default", Name: "x", Uid: "first"},
		ActorTemplate: &ateapipb.ObjectRef{Atespace: "default", Name: orphanTemplate},
	}
	sub.SetActor(a)
	return a
}

func TestOrphanActors_ConfirmsActor(t *testing.T) {
	for _, action := range []string{"delete", "replace", "keep"} {
		t.Run(action, func(t *testing.T) {
			sub := substratetest.NewServer(t)
			a := seedOrphan(sub)
			want := "0"
			if action == "keep" {
				want = "1"
			}
			st := orphanStore{Store: memory.NewStore(), get: func(ctx context.Context) error {
				switch action {
				case "delete":
					_, err := sub.DeleteActor(ctx, &ateapipb.DeleteActorRequest{
						Actor: &ateapipb.ObjectRef{Atespace: "default", Name: "x"},
					})
					if err != nil {
						t.Error(err)
					}
				case "replace":
					a.Metadata.Uid = "second"
					sub.SetActor(a)
				}
				return store.ErrNotFound
			}}
			value := orphanMetrics(t)
			startOrphanWatch(t, server.NewServer(st, newTestTaskManager(sub)), time.Hour)
			waitOrphanValue(t, value, want)
		})
	}
}

type orphanLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *orphanLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *orphanLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func captureOrphanLog(t *testing.T) *orphanLog {
	t.Helper()
	l := &orphanLog{}
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(l, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return l
}

func TestOrphanActors_ErrorRemovesValue(t *testing.T) {
	fault := status.Error(codes.Internal, "test fault")
	for _, tc := range []struct {
		name string
		errs substratetest.Errors
	}{
		{"list", substratetest.Errors{ListActors: fault}},
		{"store", substratetest.Errors{}},
		{"confirm", substratetest.Errors{GetActor: fault}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sub := substratetest.NewServer(t)
			seedOrphan(sub)
			var fail atomic.Bool
			st := orphanStore{Store: memory.NewStore(), get: func(context.Context) error {
				if fail.Load() {
					return fault
				}
				return nil
			}}
			log := captureOrphanLog(t)
			value := orphanMetrics(t)
			startOrphanWatch(t, server.NewServer(st, newTestTaskManager(sub)), 10*time.Millisecond)
			waitOrphanValue(t, value, "1")
			sub.SetErrors(tc.errs)
			fail.Store(tc.name == "store")
			waitOrphanValue(t, value, "absent")
			if !strings.Contains(log.String(), `level=WARN msg="orphan actor check failed"`) {
				t.Error("check error did not log a warning")
			}
			sub.SetErrors(substratetest.Errors{})
			fail.Store(false)
			waitOrphanValue(t, value, "1")
		})
	}

	t.Run("first check", func(t *testing.T) {
		sub := substratetest.NewServer(t)
		seedOrphan(sub)
		entered, release := make(chan struct{}), make(chan struct{})
		st := orphanStore{Store: memory.NewStore(), get: func(ctx context.Context) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}}
		value := orphanMetrics(t)
		startOrphanWatch(t, server.NewServer(st, newTestTaskManager(sub)), time.Hour)
		awaitOrphanSignal(t, entered)
		if got := value(); got != "absent" {
			t.Errorf("gauge during first check = %q, want absent", got)
		}
		close(release)
		waitOrphanValue(t, value, "1")
	})
}

func awaitOrphanSignal(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out for watch signal")
	}
}

func TestOrphanActors_StopsWithContext(t *testing.T) {
	for _, active := range []bool{false, true} {
		name := "idle"
		if active {
			name = "active"
		}
		t.Run(name, func(t *testing.T) {
			sub := substratetest.NewServer(t)
			seedOrphan(sub)
			entered := make(chan struct{})
			st := orphanStore{Store: memory.NewStore(), get: func(ctx context.Context) error {
				if active {
					close(entered)
					<-ctx.Done()
					return ctx.Err()
				}
				return nil
			}}
			log := captureOrphanLog(t)
			value := orphanMetrics(t)
			cancel, done := startOrphanWatch(t, server.NewServer(st, newTestTaskManager(sub)), time.Hour)
			if active {
				awaitOrphanSignal(t, entered)
			} else {
				waitOrphanValue(t, value, "1")
			}
			cancel()
			awaitOrphanSignal(t, done)
			if strings.Contains(log.String(), "orphan actor check failed") {
				t.Error("cancel logged a check failure")
			}
		})
	}
}

func orphanMetrics(t *testing.T) func() string {
	t.Helper()
	t.Setenv("OTEL_TRACES_EXPORTER", "none")
	t.Setenv("OTEL_METRICS_EXPORTER", "prometheus")
	t.Setenv("OTEL_LOGS_EXPORTER", "none")
	p, err := telemetry.Init(context.Background(), "ax-server")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
		otel.SetMeterProvider(noop.NewMeterProvider())
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
	})
	return func() string {
		rec := httptest.NewRecorder()
		p.MetricsHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
		for line := range strings.SplitSeq(rec.Body.String(), "\n") {
			if strings.HasPrefix(line, "ax_actors_without_task{") {
				_, value, _ := strings.Cut(line, "} ")
				return value
			}
		}
		return "absent"
	}
}

func startOrphanWatch(t *testing.T, srv *server.Server, interval time.Duration) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.WatchOrphanActors(ctx, interval)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("watch did not stop")
		}
	})
	return cancel, done
}

func waitOrphanValue(t *testing.T, value func() string, want string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		got := value()
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("orphan gauge = %q, want %q", got, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestOrphanActors_LockLossIsCounted(t *testing.T) {
	for _, tc := range []struct {
		name string
		age  time.Duration
		want string
	}{{"old", time.Hour, "1"}, {"young", 0, "0"}} {
		t.Run(tc.name, func(t *testing.T) {
			st := &failSaveTaskStore{Store: memory.NewStore(), failSave: true}
			sub := substratetest.NewServer(t)
			locker := newLosingLocker()
			st.onSave = func() { locker.lose("task") }
			srv := server.NewServer(st, newTestTaskManager(sub), server.Options{Locker: locker})
			_, err := srv.CreateTask(context.Background(), &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
				Metadata: &v1alpha1.ObjectMeta{Name: "task"},
				Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: "alpine"}},
			}})
			if err == nil {
				t.Fatal("CreateTask succeeded after lock loss")
			}
			actor, ok := sub.Actor("default", "task")
			if !ok {
				t.Fatal("actor is absent after lock loss")
			}
			actor.Metadata.CreateTime = timestamppb.New(time.Now().Add(-tc.age))
			sub.SetActor(actor)
			deletes := sub.DeleteActorCalls()
			log := captureOrphanLog(t)
			value := orphanMetrics(t)
			startOrphanWatch(t, srv, time.Hour)
			waitOrphanValue(t, value, tc.want)
			const warning = `level=WARN msg="actor has no stored task"`
			lines := log.String()
			if tc.want == "1" {
				if strings.Count(lines, warning) != 1 || !strings.Contains(lines, warning+" atespace=default actor=task ") {
					t.Error("expected one warning for default/task")
				}
			} else if strings.Contains(lines, warning) {
				t.Error("young actor logged a warning")
			}
			if _, ok := sub.Actor("default", "task"); !ok || sub.DeleteActorCalls() != deletes {
				t.Fatal("watch deleted the actor")
			}
		})
	}
}
