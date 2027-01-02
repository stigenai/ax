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
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/lock"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/store/postgres"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type backend interface {
	store.Store
	store.TaskOperator
	store.SnapshotReserver
}

// forEachStore runs test on memory and on PostgreSQL. Each call of open gives
// one more handle on the same data: for PostgreSQL, a pool of its own.
func forEachStore(t *testing.T, test func(t *testing.T, open func(t *testing.T) backend)) {
	t.Run("memory", func(t *testing.T) {
		shared := memory.NewStore()
		test(t, func(*testing.T) backend { return shared })
	})
	t.Run("postgres", func(t *testing.T) {
		dsn := os.Getenv("AX_TEST_POSTGRES_URL")
		if dsn == "" {
			t.Skip("AX_TEST_POSTGRES_URL not set")
		}
		// A schema of its own keeps other test packages out of these tables.
		ctx := context.Background()
		conn, err := pgx.Connect(ctx, dsn)
		must(t, err)
		schema := "server_" + strings.ReplaceAll(uuid.NewString(), "-", "")
		_, err = conn.Exec(ctx, "CREATE SCHEMA "+schema)
		must(t, err)
		t.Cleanup(func() {
			if _, err := conn.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
				t.Error(err)
			}
			_ = conn.Close(ctx)
		})
		u, err := url.Parse(dsn)
		must(t, err)
		q := u.Query()
		q.Set("search_path", schema)
		u.RawQuery = q.Encode()
		test(t, func(t *testing.T) backend {
			st, err := postgres.Open(ctx, u.String(), postgres.Options{})
			must(t, err)
			t.Cleanup(func() { _ = st.Close() })
			return st
		})
	})
}

// recorder keeps the order of store calls, Control mutations and router requests.
type recorder struct {
	mu     sync.Mutex
	events []string
}

func (r *recorder) add(event string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
}

// since returns the events after the first n.
func (r *recorder) since(n int) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events[n:])
}

func (r *recorder) len() int { return len(r.since(0)) }

func count(events []string, prefix string) int {
	n := 0
	for _, e := range events {
		if strings.HasPrefix(e, prefix) {
			n++
		}
	}
	return n
}

// requests returns the number of Control mutations and router requests.
func requests(events []string) int {
	return count(events, "control:") + count(events, "router:")
}

// effects returns the events that change the task, Substrate or the runner.
func effects(events []string) []string {
	return slices.DeleteFunc(slices.Clone(events), func(e string) bool {
		return !strings.HasPrefix(e, "control:") && !strings.HasPrefix(e, "router:") && e != "write" && e != "finish"
	})
}

// spyStore records the calls that the server makes to the store.
type spyStore struct {
	backend
	rec      *recorder
	mu       sync.Mutex
	beginErr error
	begun    []store.TaskOperation

	// writeErr fails each task write. With lostAck the write takes effect first.
	writeErr error
	lostAck  bool
	// dispatchErr fails each dispatch after the first dispatches.
	dispatchErr error
	dispatches  int
	onRefuse    func() // runs before dispatchErr returns
	refused     int    // dispatches that got dispatchErr
	finishErr   error
	finishLimit time.Duration // time that Finish got, if its context was live
	untokened   []string      // writes and dispatches without the admitted token
	lastWrite   string
}

// check records a call that does not carry the admitted operation.
func (s *spyStore) check(ctx context.Context, what string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	op, ok := store.TaskOperationFrom(ctx)
	if !ok || len(s.begun) == 0 || op != s.begun[len(s.begun)-1] {
		s.untokened = append(s.untokened, what)
	}
}

func (s *spyStore) write(ctx context.Context, what string, write func() error) error {
	s.rec.add("write")
	s.check(ctx, what)
	s.mu.Lock()
	s.lastWrite = what
	fail, lostAck := s.writeErr, s.lostAck
	s.mu.Unlock()
	if fail != nil && !lostAck {
		return fail
	}
	if err := write(); err != nil {
		return err
	}
	return fail
}

func (s *spyStore) DispatchTaskOperation(ctx context.Context, op store.TaskOperation) error {
	s.check(ctx, "Dispatch")
	s.mu.Lock()
	fail, onRefuse := s.dispatchErr, s.onRefuse
	if fail != nil && s.dispatches > 0 {
		s.dispatches--
		fail = nil
	}
	if fail != nil {
		s.refused++
	}
	s.mu.Unlock()
	if fail != nil {
		if onRefuse != nil {
			onRefuse()
		}
		return fail
	}
	return s.backend.DispatchTaskOperation(ctx, op)
}

func (s *spyStore) GetTask(ctx context.Context, atespace, name string) (*v1alpha1.Task, error) {
	s.rec.add("read")
	return s.backend.GetTask(ctx, atespace, name)
}

func (s *spyStore) BeginTaskOperation(ctx context.Context, op store.TaskOperation) error {
	s.rec.add("begin")
	s.mu.Lock()
	s.begun = append(s.begun, op)
	err := s.beginErr
	s.mu.Unlock()
	if err != nil {
		// A store can name the token in its error.
		return fmt.Errorf("operation %s: %w", op.Token, err)
	}
	return s.backend.BeginTaskOperation(ctx, op)
}

func (s *spyStore) FinishTaskOperation(ctx context.Context, op store.TaskOperation) error {
	s.rec.add("finish")
	s.mu.Lock()
	fail := s.finishErr
	if deadline, ok := ctx.Deadline(); ok && ctx.Err() == nil {
		s.finishLimit = time.Until(deadline)
	}
	s.mu.Unlock()
	if fail != nil {
		return fail
	}
	return s.backend.FinishTaskOperation(ctx, op)
}

func (s *spyStore) SaveTask(ctx context.Context, task *v1alpha1.Task) error {
	return s.write(ctx, "SaveTask", func() error { return s.backend.SaveTask(ctx, task) })
}

func (s *spyStore) UpdateTaskStatus(ctx context.Context, atespace, name string, st *v1alpha1.TaskStatus) error {
	return s.write(ctx, "UpdateTaskStatus", func() error { return s.backend.UpdateTaskStatus(ctx, atespace, name, st) })
}

func (s *spyStore) DeleteTask(ctx context.Context, atespace, name string) error {
	return s.write(ctx, "DeleteTask", func() error { return s.backend.DeleteTask(ctx, atespace, name) })
}

// lossyLocker is a lock that its holder can lose, as a lease can.
type lossyLocker struct {
	lock.Locker
	rec  *recorder
	mu   sync.Mutex
	last func(cancel bool) // of the latest task lock
}

func (l *lossyLocker) Lock(ctx context.Context, kind, atespace, name string) (context.Context, func(), error) {
	_, unlock, err := l.Locker.Lock(ctx, kind, atespace, name)
	if err != nil {
		return nil, nil, err
	}
	held, end := lock.WithLease(ctx)
	release := sync.OnceFunc(func() {
		if kind == "task" && l.rec != nil {
			l.rec.add("unlock")
		}
		unlock()
	})
	if kind == "task" {
		if l.rec != nil {
			l.rec.add("lock")
		}
		l.mu.Lock()
		l.last = func(cancel bool) {
			if cancel {
				end(lock.ErrLockLost)
			}
			release()
		}
		l.mu.Unlock()
	}
	return held, func() { end(nil); release() }, nil
}

// lose gives the latest task lock to the next caller. Without cancel, its
// holder does not learn of the loss.
func (l *lossyLocker) lose(cancel bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.last(cancel)
}

// rig is the Substrate, router and lock that the servers of one test share.
type rig struct {
	t      *testing.T
	sub    *substratetest.Server
	router *httptest.Server
	locker *lossyLocker
	rec    *recorder
	mu     sync.Mutex
	hooks  map[string][]substratetest.Interceptor // by method; each runs one time
}

func newRig(t *testing.T) *rig {
	r := &rig{
		t:      t,
		sub:    substratetest.NewServer(t),
		locker: &lossyLocker{Locker: lock.NewMemoryLocker()},
		rec:    &recorder{},
		hooks:  map[string][]substratetest.Interceptor{},
	}
	r.locker.rec = r.rec
	r.router = httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		r.rec.add("router:" + req.Method)
	}))
	t.Cleanup(r.router.Close)
	r.sub.SetInterceptor(func(method string, next func() (any, error)) (any, error) {
		if !strings.HasPrefix(method, "Get") && !strings.HasPrefix(method, "List") {
			r.rec.add("control:" + method)
		}
		r.mu.Lock()
		var h substratetest.Interceptor
		if queue := r.hooks[method]; len(queue) > 0 {
			h, r.hooks[method] = queue[0], queue[1:]
		}
		r.mu.Unlock()
		if h != nil {
			return h(method, next)
		}
		return next()
	})
	return r
}

// on makes h run in place of the next call of method that has no hook.
func (r *rig) on(method string, h substratetest.Interceptor) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hooks[method] = append(r.hooks[method], h)
}

// fail makes the next call of method fail without effect.
func (r *rig) fail(method string, code codes.Code) {
	r.on(method, func(string, func() (any, error)) (any, error) { return nil, status.Error(code, "injected") })
}

// loseReply makes the next call of method take effect and its reply get lost.
func (r *rig) loseReply(method string, code codes.Code) {
	r.on(method, func(_ string, next func() (any, error)) (any, error) {
		if _, err := next(); err != nil {
			return nil, err
		}
		return nil, status.Error(code, "reply lost")
	})
}

// server returns a new ax-server on its own handle of the store.
func (r *rig) server(open func(*testing.T) backend) (*server.Server, *spyStore) {
	st := &spyStore{backend: open(r.t), rec: r.rec}
	tm := newTestTaskManager(r.sub)
	tm.RouterURL = r.router.URL
	return server.NewServer(st, tm, server.Options{Locker: r.locker}), st
}

func wait[T any](t *testing.T, what string, ch <-chan T) (v T) {
	t.Helper()
	select {
	case v = <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out: %s", what)
	}
	return v
}

// lateReply ends a delayed call. res and err are its result if it took effect
// before the delay, and next lets it take effect now.
type lateReply func(res any, err error, next func() (any, error)) (any, error)

func lateAbort(any, error, func() (any, error)) (any, error) {
	return nil, status.Error(codes.Aborted, "late")
}

func lateApply(_ any, _ error, next func() (any, error)) (any, error) { return next() }

func lateResult(res any, err error, _ func() (any, error)) (any, error) { return res, err }

// delayed starts call and holds it at its next Control call of method. before
// says if that call takes effect before the delay. release ends the delay with
// reply and returns what call returned.
func (r *rig) delayed(method string, before bool, reply lateReply, call func() error) (release func() error) {
	reached, gate, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	open := sync.OnceFunc(func() { close(gate) })
	r.t.Cleanup(open)
	r.on(method, func(_ string, next func() (any, error)) (any, error) {
		var res any
		var err error
		if before {
			res, err = next()
		}
		close(reached)
		<-gate
		return reply(res, err, next)
	})
	go func() { done <- call() }()
	wait(r.t, "the delayed "+method, reached)
	return func() error {
		open()
		return wait(r.t, "the released call", done)
	}
}

// templates replies to a delayed template list with templates of these names.
func templates(names ...string) lateReply {
	return func(_ any, err error, _ func() (any, error)) (any, error) {
		resp := &ateapipb.ListActorTemplatesResponse{}
		for _, name := range names {
			resp.ActorTemplates = append(resp.ActorTemplates, &ateapipb.ActorTemplate{
				Metadata: &ateapipb.ResourceMetadata{Atespace: "default", Name: name},
			})
		}
		return resp, err
	}
}

func createRequest(name string) *v1alpha1.CreateTaskRequest {
	return &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: name},
		Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: "alpine"}},
	}}
}

// taskCalls are the four methods that change a task.
var taskCalls = map[string]func(context.Context, *server.Server, string) error{
	"CreateTask": func(ctx context.Context, s *server.Server, name string) error {
		_, err := s.CreateTask(ctx, createRequest(name))
		return err
	},
	"DeleteTask": func(ctx context.Context, s *server.Server, name string) error {
		_, err := s.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Name: name})
		return err
	},
	"SuspendTask": func(ctx context.Context, s *server.Server, name string) error {
		_, err := s.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{Name: name})
		return err
	},
	"ResumeTask": func(ctx context.Context, s *server.Server, name string) error {
		_, err := s.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Name: name})
		return err
	},
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func call(t *testing.T, s *server.Server, method, name string) {
	t.Helper()
	if err := taskCalls[method](context.Background(), s, name); err != nil {
		t.Fatalf("%s %s: %v", method, name, err)
	}
}

func storedTask(t *testing.T, st backend, name string) *v1alpha1.Task {
	t.Helper()
	task, err := st.GetTask(context.Background(), "default", name)
	if err != nil {
		t.Fatalf("stored task %s: %v", name, err)
	}
	return task
}

func assertStored(t *testing.T, st backend, want *v1alpha1.Task) {
	t.Helper()
	got, err := st.GetTask(context.Background(), "default", want.GetMetadata().GetName())
	if err != nil || !proto.Equal(got, want) {
		t.Errorf("stored task = (%v, %v)\nwant %v", got, err, want)
	}
}

func reservation(task *v1alpha1.Task) store.SnapshotReservation {
	return store.SnapshotReservation{
		Atespace: "default", TaskName: task.GetMetadata().GetName(), TaskUID: task.GetMetadata().GetUid(),
		OperationID: uuid.NewString(), TagName: "tag", ActorUID: "actor",
		TemplateAtespace: "default", TemplateName: "template", TemplateUID: "uid",
	}
}

// reserve claims the task for a snapshot, and removes the claim again. The
// task must not be in deletion, which is a different cause to refuse it.
func reserve(t *testing.T, st backend, name string) error {
	t.Helper()
	task := storedTask(t, st, name)
	if task.GetMetadata().GetDeleteTime() != nil {
		t.Fatalf("task %s is in deletion, so it is not eligible", name)
	}
	r := reservation(task)
	if err := st.ReserveSnapshot(context.Background(), r); err != nil {
		return err
	}
	return st.AbortSnapshotReservation(context.Background(), "default", name, r.TaskUID, r.OperationID)
}

func assertReservationDenied(t *testing.T, st backend, name, when string) {
	t.Helper()
	if err := reserve(t, st, name); !errors.Is(err, store.ErrTaskConflict) {
		t.Errorf("ReserveSnapshot %s = %v, want ErrTaskConflict", when, err)
	}
}

func TestTaskOperationAdmission(t *testing.T) {
	forEachStore(t, func(t *testing.T, open func(*testing.T) backend) {
		ctx := context.Background()
		for _, method := range []string{"CreateTask", "DeleteTask", "SuspendTask", "ResumeTask"} {
			t.Run(method, func(t *testing.T) {
				r := newRig(t)
				srv, st := r.server(open)
				create := method == "CreateTask"
				// seed returns the name of a task that method can act on.
				seed := func(t *testing.T, suffix string) string {
					t.Helper()
					name := strings.ToLower(method) + "-" + suffix
					if !create {
						call(t, srv, "CreateTask", name)
					}
					return name
				}
				// run calls method and returns what it recorded.
				run := func(name string) ([]string, []store.TaskOperation, error) {
					n, ops := r.rec.len(), len(st.begun)
					err := taskCalls[method](ctx, srv, name)
					return r.rec.since(n), st.begun[ops:], err
				}
				checkAdmitted := func(t *testing.T, name, uid string) {
					t.Helper()
					events, ops, err := run(name)
					must(t, err)
					if len(ops) != 1 {
						t.Fatalf("Begin calls = %d, want 1 (events %v)", len(ops), events)
					}
					op := ops[0]
					if op.Atespace != "default" || op.TaskName != name || op.Absent != create || op.TaskUID != uid {
						t.Errorf("operation = %+v, want default/%s, absent %v, UID %q", op, name, create, uid)
					}
					if _, err := uuid.Parse(op.Token); err != nil {
						t.Errorf("token %q is not a UUID: %v", op.Token, err)
					}
					begin := slices.Index(events, "begin")
					lock, read := slices.Index(events, "lock"), slices.Index(events, "read")
					if lock < 0 || read < lock || begin < read {
						t.Errorf("events = %v, want the lock, the stored read, then Begin", events)
					}
					if before := effects(events[:begin]); len(before) > 0 {
						t.Errorf("effects before Begin: %v", before)
					}
					if count(events, "finish") != 1 {
						t.Errorf("events = %v, want one Finish", events)
					}
				}
				t.Run("admitted", func(t *testing.T) {
					name := seed(t, "ok")
					uid := ""
					if !create {
						uid = storedTask(t, st, name).GetMetadata().GetUid()
					}
					checkAdmitted(t, name, uid)
				})
				t.Run("fresh token", func(t *testing.T) {
					name := seed(t, "fresh")
					var tokens []string
					for range 2 {
						_, ops, err := run(name)
						must(t, err)
						if len(ops) != 1 {
							t.Fatalf("Begin calls = %d, want 1", len(ops))
						}
						tokens = append(tokens, ops[0].Token)
						// Make the same call of the same name possible again.
						switch method {
						case "CreateTask":
							call(t, srv, "DeleteTask", name)
						case "DeleteTask":
							call(t, srv, "CreateTask", name)
						}
					}
					if tokens[0] == tokens[1] {
						t.Errorf("two %s calls used the token %q", method, tokens[0])
					}
				})
				if !create {
					t.Run("legacy task without UID", func(t *testing.T) {
						name := seed(t, "legacy")
						task := storedTask(t, st, name)
						task.Metadata.Uid = ""
						must(t, st.backend.SaveTask(ctx, task))
						checkAdmitted(t, name, "")
					})
				}
				for _, tc := range []struct {
					name string
					err  error
					want codes.Code
				}{
					{"conflict", store.ErrTaskConflict, codes.FailedPrecondition},
					{"database", errors.New("database is down"), codes.Internal},
				} {
					t.Run(tc.name, func(t *testing.T) {
						name := seed(t, tc.name)
						log := captureLog(t)
						st.beginErr = tc.err
						defer func() { st.beginErr = nil }()
						events, ops, err := run(name)
						if status.Code(err) != tc.want {
							t.Errorf("%s = %v, want %v", method, err, tc.want)
						}
						if len(ops) != 1 {
							t.Fatalf("Begin calls = %d, want 1", len(ops))
						}
						// The log is the only record of the cause.
						got := warnings(log)
						if len(got) != 1 {
							t.Fatalf("warnings = %q, want one", got)
						}
						for _, field := range []string{"level=WARN", "atespace=default", "task=" + name, "method=" + method, tc.err.Error()} {
							if !strings.Contains(got[0], field) {
								t.Errorf("warning %q does not have %q", got[0], field)
							}
						}
						if strings.Contains(fmt.Sprint(err), ops[0].Token) {
							t.Errorf("error discloses the token: %v", err)
						}
						if got := effects(events); len(got) > 0 {
							t.Errorf("effects after a refused Begin: %v", got)
						}
					})
				}
				t.Run("refused before admission", func(t *testing.T) {
					name, want := "Not_Valid", codes.InvalidArgument
					if !create {
						name, want = "absent", codes.NotFound
					}
					_, ops, err := run(name)
					if status.Code(err) != want || len(ops) != 0 {
						t.Errorf("%s %q = %v with %d Begin calls, want %v and none", method, name, err, len(ops), want)
					}
					if create {
						call(t, srv, "CreateTask", "duplicate")
						_, ops, err := run("duplicate")
						if status.Code(err) != codes.FailedPrecondition || len(ops) != 0 {
							t.Errorf("duplicate CreateTask = %v with %d Begin calls, want FailedPrecondition and none", err, len(ops))
						}
					}
				})
				t.Run("another key and reads", func(t *testing.T) {
					held := strings.ToLower(method) + "-held"
					call(t, srv, "CreateTask", held)
					r.loseReply("ResumeActor", codes.Internal)
					_ = taskCalls["ResumeTask"](ctx, srv, held)
					name := seed(t, "other")
					if _, _, err := run(name); err != nil {
						t.Errorf("%s of another task = %v", method, err)
					}
					ops := len(st.begun)
					_, err := srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Name: held})
					must(t, err)
					_, err = srv.ListTasks(ctx, &v1alpha1.ListTasksRequest{Atespace: "default"})
					must(t, err)
					if len(st.begun) != ops {
						t.Errorf("reads made %d Begin calls", len(st.begun)-ops)
					}
				})
			})
		}
	})
}

// checkLostReply runs method with a lost reply of rpc: alone, and before a
// retry that succeeds. then does later operations that succeed. They cannot
// settle the lost attempt, so no server can reserve the task of that name.
func checkLostReply(t *testing.T, open func(*testing.T) backend, rpc, method string, then func(t *testing.T, srv *server.Server, st backend, name string)) {
	for _, tc := range []struct {
		name     string
		code     codes.Code
		attempts int
	}{
		{"lost reply", codes.Internal, 1},
		{"lost reply and retry success", codes.Unavailable, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			srv, st := r.server(open)
			name := fmt.Sprintf("%s-%d", strings.ToLower(method), tc.attempts)
			call(t, srv, "CreateTask", name)
			r.loseReply(rpc, tc.code)
			n := r.rec.len()
			err := taskCalls[method](context.Background(), srv, name)
			if (err == nil) != (tc.attempts == 2) {
				t.Fatalf("%s = %v", method, err)
			}
			if got := count(r.rec.since(n), "control:"+rpc); got != tc.attempts {
				t.Fatalf("%s attempts = %d, want %d", rpc, got, tc.attempts)
			}
			then(t, srv, st, name)
			assertReservationDenied(t, st, name, "after the later success")
			_, restarted := r.server(open)
			assertReservationDenied(t, restarted, name, "after a restart")
		})
	}
}

func TestSnapshotConcurrentResumeDelete(t *testing.T) {
	forEachStore(t, func(t *testing.T, open func(*testing.T) backend) {
		ctx := context.Background()
		for _, tc := range []struct {
			name   string
			cancel bool
			reply  lateReply
		}{
			{"cancelled holder", true, lateAbort},
			{"stale retry", false, lateAbort},
			{"stale success", false, lateApply},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := newRig(t)
				a, _ := r.server(open)
				b, st := r.server(open)
				name := strings.ReplaceAll(tc.name, " ", "-")
				call(t, a, "CreateTask", name)
				r.fail("DeleteActor", codes.Internal)
				if err := taskCalls["DeleteTask"](ctx, b, name); err == nil {
					t.Fatal("DeleteTask succeeded, want the injected error")
				}

				release := r.delayed("ResumeActor", false, tc.reply, func() error { return taskCalls["ResumeTask"](ctx, a, name) })
				r.locker.lose(tc.cancel)
				r.fail("DeleteActor", codes.Internal)
				if err := taskCalls["DeleteTask"](ctx, b, name); status.Code(err) != codes.Internal {
					t.Fatalf("successor DeleteTask = %v, want the injected error", err)
				}
				want := storedTask(t, st, name)
				if want.GetMetadata().GetDeleteTime() == nil {
					t.Fatal("successor deleteTime is not set")
				}

				n := r.rec.len()
				err := release()
				if err == nil {
					t.Error("stale ResumeTask succeeded")
				}
				if !tc.cancel && status.Code(err) != codes.FailedPrecondition {
					t.Errorf("stale ResumeTask = %v, want FailedPrecondition", err)
				}
				if events := r.rec.since(n); requests(events) != 0 {
					t.Errorf("stale requests after release: %v", events)
				}
				assertStored(t, st, want)
				// The successor is still the current operation of the name, so a
				// write without its token must fail.
				if err := st.backend.SaveTask(ctx, want); !errors.Is(err, store.ErrTaskConflict) {
					t.Errorf("SaveTask without the successor token = %v, want ErrTaskConflict", err)
				}

				call(t, b, "ResumeTask", name)
				if got := storedTask(t, st, name).GetMetadata().GetDeleteTime(); got != nil {
					t.Errorf("deleteTime after an explicit resume = %v, want nil", got)
				}
			})
		}
		checkLostReply(t, open, "ResumeActor", "ResumeTask", func(t *testing.T, srv *server.Server, _ backend, name string) {
			call(t, srv, "ResumeTask", name)
		})
		t.Run("settled and reserved", func(t *testing.T) {
			r := newRig(t)
			srv, st := r.server(open)
			call(t, srv, "CreateTask", "settled")
			call(t, srv, "ResumeTask", "settled")
			if err := reserve(t, st, "settled"); err != nil {
				t.Fatalf("ReserveSnapshot after settled operations = %v", err)
			}
			task := storedTask(t, st, "settled")
			must(t, st.ReserveSnapshot(ctx, reservation(task)))
			for _, method := range []string{"DeleteTask", "SuspendTask", "ResumeTask"} {
				n := r.rec.len()
				if err := taskCalls[method](ctx, srv, "settled"); status.Code(err) != codes.FailedPrecondition {
					t.Errorf("%s of a reserved task = %v, want FailedPrecondition", method, err)
				}
				if got := effects(r.rec.since(n)); len(got) > 0 {
					t.Errorf("%s of a reserved task had effects: %v", method, got)
				}
			}
			assertStored(t, st, task)
		})
	})
}

func TestSnapshotTaskRecreation(t *testing.T) {
	forEachStore(t, func(t *testing.T, open func(*testing.T) backend) {
		ctx := context.Background()
		for _, tc := range []struct {
			name, method, rpc string
			before            bool
			reply             lateReply
		}{
			{"stale dispatch", "DeleteTask", "DeleteActor", false, lateAbort},
			{"stale update", "ResumeTask", "ResumeActor", true, lateResult},
			// The Control reply is a success, so only the status write is left.
			{"stale status write", "SuspendTask", "SuspendActor", true, lateResult},
			// New tasks share a template, so these two run as legacy tasks,
			// which have templates of their own.
			{"stale template removal", "DeleteTask", "ListActorTemplates", true, templates("stale-template-removal-tmpl-00000000")},
			// With no template in the reply, only the record is left to remove.
			{"stale record removal", "DeleteTask", "ListActorTemplates", true, templates()},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := newRig(t)
				a, ast := r.server(open)
				b, st := r.server(open)
				name := strings.ReplaceAll(tc.name, " ", "-")
				call(t, a, "CreateTask", name)
				task := storedTask(t, st, name)
				old := task.GetMetadata().GetUid()
				if tc.rpc == "ListActorTemplates" {
					task.Status.AteTemplate = nil
					must(t, st.backend.SaveTask(ctx, task))
				}

				release := r.delayed(tc.rpc, tc.before, tc.reply, func() error { return taskCalls[tc.method](ctx, a, name) })
				r.locker.lose(false)
				call(t, b, "DeleteTask", name)
				call(t, b, "CreateTask", name)
				want := storedTask(t, st, name)
				if uid := want.GetMetadata().GetUid(); uid == "" || uid == old {
					t.Fatalf("replacement UID = %q, old %q", uid, old)
				}

				n := r.rec.len()
				if err := release(); status.Code(err) != codes.FailedPrecondition {
					t.Errorf("stale %s = %v, want FailedPrecondition", tc.method, err)
				}
				events := r.rec.since(n)
				if requests(events) != 0 {
					t.Errorf("stale requests after release: %v", events)
				}
				if tc.name == "stale status write" && (count(events, "write") != 1 || ast.lastWrite != "UpdateTaskStatus") {
					t.Errorf("stale writes = %v, last %s, want one UpdateTaskStatus", events, ast.lastWrite)
				}
				assertStored(t, st, want)
				if _, ok := r.sub.Actor("default", name); !ok {
					t.Error("the replacement actor is gone")
				}
			})
		}
		checkLostReply(t, open, "DeleteActor", "DeleteTask", func(t *testing.T, srv *server.Server, st backend, name string) {
			// A failed delete leaves the task, which a second delete removes.
			if _, err := st.GetTask(ctx, "default", name); err == nil {
				call(t, srv, "DeleteTask", name)
			}
			call(t, srv, "CreateTask", name)
		})
	})
}
