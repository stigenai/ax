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

package substrate_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/substrate"
	"github.com/google/ax/internal/substrate/substratetest"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var errSuperseded = errors.New("superseded")

// fakeControl counts the mutations that reach a fake Substrate. replies gives
// the errors that the next calls of a method return after they take effect.
type fakeControl struct {
	*substratetest.Server
	mu      sync.Mutex
	sent    []string
	replies map[string][]error
	onSend  func(n int) // runs before the nth mutation
}

func newFakeControl(t *testing.T) *fakeControl {
	f := &fakeControl{Server: substratetest.NewServer(t), replies: map[string][]error{}}
	f.SetInterceptor(func(method string, next func() (any, error)) (any, error) {
		f.mu.Lock()
		if !strings.HasPrefix(method, "Get") && !strings.HasPrefix(method, "List") {
			f.sent = append(f.sent, method)
			if f.onSend != nil {
				f.onSend(len(f.sent))
			}
		}
		var reply error
		if q := f.replies[method]; len(q) > 0 {
			reply, f.replies[method] = q[0], q[1:]
		}
		f.mu.Unlock()
		res, err := next()
		if reply != nil {
			return nil, reply
		}
		return res, err
	})
	return f
}

func (f *fakeControl) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sent)
}

// admitUpTo returns a Dispatcher that admits n attempts and refuses the rest.
func admitUpTo(n int) (*substrate.Dispatcher, *int) {
	asked := new(int)
	return substrate.NewDispatcher(func(context.Context) error {
		*asked++
		if *asked > n {
			return errSuperseded
		}
		return nil
	}), asked
}

func setActor(f *fakeControl, state ateapipb.ActorState) {
	f.SetActor(&ateapipb.Actor{
		Metadata: &ateapipb.ResourceMetadata{Atespace: "default", Name: "task"},
		Status:   &ateapipb.ActorStatus{State: state},
	})
}

// grpc-go sends a refused stream again inside one call, which also needs a
// dispatch.
func TestTaskOperationResend(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	got := substratetest.RefuseStreams(t, l, 0)
	client, err := substrate.NewClientWithOptions(substrate.ClientOptions{Target: l.Addr().String(), Plaintext: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	d, asked := admitUpTo(1)
	err = client.SuspendActor(substrate.WithDispatcher(context.Background(), d), "default", "task")
	if !errors.Is(err, substrate.ErrDispatchRefused) {
		t.Errorf("SuspendActor = %v, want a refused dispatch", err)
	}
	if got.Load() != 1 || *asked != 2 {
		t.Errorf("sends = %d, dispatches = %d, want 1 and 2", got.Load(), *asked)
	}
	// The peer did not process the only send, so nothing can take effect.
	if call := d.UncertainCall(); call != "" {
		t.Errorf("uncertain call = %q, want none", call)
	}
}

// A retry policy can come from DNS. gRPC must not retry a processed call,
// because the result of the first send stays unknown.
func TestTaskOperationPolicyRetry(t *testing.T) {
	const policy = `{"methodConfig":[{"name":[{"service":"substrate.ateapi.v1.Control"}],"retryPolicy":{
		"maxAttempts":2,"initialBackoff":"0.01s","maxBackoff":"0.01s","backoffMultiplier":1,
		"retryableStatusCodes":["UNAVAILABLE","RESOURCE_EXHAUSTED"]}}]}`
	// start serves a fake that answers the first send of each call with code,
	// after it processed the request.
	start := func(t *testing.T, code codes.Code) (*substratetest.Server, *substrate.Client, *atomic.Int32) {
		fake := substratetest.NewServer(t)
		setActor(&fakeControl{Server: fake}, ateapipb.ActorState_ACTOR_STATE_RUNNING)
		sends := new(atomic.Int32)
		srv := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			res, err := next(ctx, req)
			if sends.Add(1) == 1 {
				return nil, status.Error(code, "injected")
			}
			return res, err
		}))
		ateapipb.RegisterControlServer(srv, fake)
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = srv.Serve(l) }()
		t.Cleanup(srv.Stop)
		client, err := substrate.NewClientWithOptions(substrate.ClientOptions{Target: l.Addr().String(), Plaintext: true},
			grpc.WithDefaultServiceConfig(policy))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		return fake, client, sends
	}
	// Only a tracked mutation loses the policy retries. The client does not
	// retry RESOURCE_EXHAUSTED itself.
	tracked := func() context.Context {
		d, _ := admitUpTo(100)
		return substrate.WithDispatcher(context.Background(), d)
	}
	for _, tc := range []struct {
		name string
		call func(*substrate.Client) error
	}{
		{"untracked read", func(c *substrate.Client) error {
			_, err := c.GetTag(context.Background(), "default", "tag")
			return err
		}},
		{"tracked read", func(c *substrate.Client) error {
			_, err := c.GetTag(tracked(), "default", "tag")
			return err
		}},
		{"untracked mutation", func(c *substrate.Client) error {
			return c.DeleteTag(context.Background(), "default", "tag")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake, client, sends := start(t, codes.ResourceExhausted)
			setActor(&fakeControl{Server: fake}, ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
			if _, err := fake.CreateTag(context.Background(), &ateapipb.CreateTagRequest{Tag: &ateapipb.Tag{
				Metadata:    &ateapipb.ResourceMetadata{Atespace: "default", Name: "tag"},
				SourceActor: &ateapipb.ObjectRef{Atespace: "default", Name: "task"},
			}}); err != nil {
				t.Fatal(err)
			}
			if err := tc.call(client); err != nil {
				t.Errorf("call = %v, want the policy retry to succeed", err)
			}
			if got := sends.Load(); got != 2 {
				t.Errorf("sends = %d, want 2", got)
			}
		})
	}
	for _, tc := range []struct {
		name  string
		admit int
		err   error
	}{
		{name: "retry succeeds", admit: 2},
		{name: "retry refused", admit: 1, err: substrate.ErrDispatchRefused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, client, sends := start(t, codes.Unavailable)
			d, asked := admitUpTo(tc.admit)
			err := client.SuspendActor(substrate.WithDispatcher(context.Background(), d), "default", "task")
			if !errors.Is(err, tc.err) {
				t.Errorf("SuspendActor = %v, want %v", err, tc.err)
			}
			if got := int(sends.Load()); got != tc.admit || *asked != 2 {
				t.Errorf("sends = %d, dispatches = %d, want %d and 2", got, *asked, tc.admit)
			}
			if got := d.UncertainCall(); got != "SuspendActor" {
				t.Errorf("uncertain call = %q, want SuspendActor", got)
			}
		})
	}
}

func TestTaskOperationUnary(t *testing.T) {
	// Each code of a sent call either settles it or leaves it unknown.
	settled := map[codes.Code]bool{
		codes.OK: true, codes.InvalidArgument: true, codes.NotFound: true, codes.AlreadyExists: true,
		codes.FailedPrecondition: true, codes.PermissionDenied: true, codes.Unauthenticated: true,
		codes.Unimplemented: true, codes.ResourceExhausted: true,
	}
	for code := codes.OK; code <= codes.Unauthenticated; code++ {
		t.Run(code.String(), func(t *testing.T) {
			f := newFakeControl(t)
			setActor(f, ateapipb.ActorState_ACTOR_STATE_RUNNING)
			if code != codes.OK {
				f.replies["SuspendActor"] = []error{status.Error(code, "injected")}
			}
			d, asked := admitUpTo(100)
			_ = f.Client().SuspendActor(substrate.WithDispatcher(context.Background(), d), "default", "task")
			want := "SuspendActor"
			if settled[code] {
				want = ""
			}
			// A retry that succeeds does not settle the attempt before it.
			if got := d.UncertainCall(); got != want {
				t.Errorf("uncertain call = %q, want %q", got, want)
			}
			if *asked != f.count() {
				t.Errorf("dispatches = %d, sends = %d", *asked, f.count())
			}
		})
	}

	t.Run("reads", func(t *testing.T) {
		f := newFakeControl(t)
		setActor(f, ateapipb.ActorState_ACTOR_STATE_RUNNING)
		d, asked := admitUpTo(0)
		ctx := substrate.WithDispatcher(context.Background(), d)
		if _, err := f.Client().GetActor(ctx, "default", "task"); err != nil {
			t.Errorf("GetActor = %v", err)
		}
		if _, err := f.Client().ListActors(ctx, "default"); err != nil {
			t.Errorf("ListActors = %v", err)
		}
		if *asked != 0 {
			t.Errorf("reads asked for %d dispatches", *asked)
		}
	})

	t.Run("without dispatcher", func(t *testing.T) {
		f := newFakeControl(t)
		d, asked := admitUpTo(0)
		ctx := substrate.WithDispatcher(substrate.WithDispatcher(context.Background(), d), nil)
		if err := f.Client().EnsureAtespace(ctx, "default"); err != nil {
			t.Fatal(err)
		}
		if *asked != 0 || f.count() != 1 {
			t.Errorf("dispatches = %d, sends = %d, want 0 and 1", *asked, f.count())
		}
	})

	// Every mutation path stops at the first refused attempt.
	ensureActor := func(ctx context.Context, c *substrate.Client) error {
		_, err := c.EnsureActor(ctx, "default", "task", "default", "template")
		return err
	}
	for _, tc := range []struct {
		name  string
		setup func(f *fakeControl)
		call  func(ctx context.Context, c *substrate.Client) error
		sends int // when each attempt is admitted
	}{
		{
			name: "retry",
			setup: func(f *fakeControl) {
				setActor(f, ateapipb.ActorState_ACTOR_STATE_RUNNING)
				f.replies["SuspendActor"] = []error{status.Error(codes.Unavailable, "injected")}
			},
			call:  func(ctx context.Context, c *substrate.Client) error { return c.SuspendActor(ctx, "default", "task") },
			sends: 2,
		},
		{
			name: "deleting actor",
			setup: func(f *fakeControl) {
				setActor(f, ateapipb.ActorState_ACTOR_STATE_DELETING)
				// The actor is gone when the third create arrives.
				f.onSend = func(n int) {
					if n == 3 {
						_, _ = f.DeleteActor(context.Background(), &ateapipb.DeleteActorRequest{Actor: &ateapipb.ObjectRef{Atespace: "default", Name: "task"}})
					}
				}
			},
			call:  ensureActor,
			sends: 3,
		},
		{
			name: "crashed actor",
			setup: func(f *fakeControl) {
				setActor(f, ateapipb.ActorState_ACTOR_STATE_CRASHED)
				f.replies["RevertActor"] = []error{status.Error(codes.FailedPrecondition, "no snapshot")}
			},
			call:  ensureActor,
			sends: 4,
		},
		{
			name: "create setup",
			call: func(ctx context.Context, c *substrate.Client) error {
				if err := c.EnsureAtespace(ctx, "default"); err != nil {
					return err
				}
				if err := ensureActor(ctx, c); err != nil {
					return err
				}
				return c.EnsureActorEgressPolicy(ctx, "default", "task", nil)
			},
			sends: 3,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for allowed := 0; allowed <= tc.sends; allowed++ {
				f := newFakeControl(t)
				if tc.setup != nil {
					tc.setup(f)
				}
				d, _ := admitUpTo(allowed)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				err := tc.call(substrate.WithDispatcher(ctx, d), f.Client())
				if allowed < tc.sends {
					if !errors.Is(err, errSuperseded) || !errors.Is(err, substrate.ErrDispatchRefused) {
						t.Errorf("admitted %d: err = %v, want a refused dispatch", allowed, err)
					}
				} else if err != nil {
					t.Errorf("admitted %d: err = %v", allowed, err)
				}
				if got := f.count(); got != allowed {
					t.Errorf("admitted %d: sends = %d (%v)", allowed, got, f.sent)
				}
				// A refused attempt was not sent, so it leaves nothing unknown.
				if allowed == 0 && d.UncertainCall() != "" {
					t.Errorf("uncertain after a refusal: %q", d.UncertainCall())
				}
			}
		})
	}
}

func TestTaskOperationDeleteWait(t *testing.T) {
	for _, tc := range []struct {
		name      string
		delete    error // reply of DeleteActor
		gets      []error
		wantErr   bool
		uncertain bool
	}{
		{name: "gone at once"},
		{name: "gone after polls", gets: []error{status.Error(codes.Internal, "injected"), status.Error(codes.Internal, "injected")}},
		{name: "no actor", delete: status.Error(codes.NotFound, "no actor")},
		{name: "immediate failure", gets: repeat(status.Error(codes.Internal, "injected"), 1000), wantErr: true, uncertain: true},
		{name: "poll failure", gets: append([]error{status.Error(codes.Internal, "first")}, repeat(status.Error(codes.PermissionDenied, "injected"), 1000)...), wantErr: true, uncertain: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeControl(t)
			setActor(f, ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
			if tc.delete != nil {
				f.replies["DeleteActor"] = []error{tc.delete}
			}
			f.replies["GetActor"] = tc.gets
			d, _ := admitUpTo(100)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			err := f.Client().DeleteActor(substrate.WithDispatcher(ctx, d), "default", "task")
			if (err != nil) != tc.wantErr {
				t.Fatalf("DeleteActor = %v, want error %v", err, tc.wantErr)
			}
			if got := d.UncertainCall() != ""; got != tc.uncertain {
				t.Errorf("uncertain = %v, want %v", got, tc.uncertain)
			}
		})
	}
}

// Close must stop both connections, so a closed client sends nothing.
func TestClientClose(t *testing.T) {
	f := newFakeControl(t)
	client := f.Client()
	if err := client.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	if err := client.EnsureAtespace(context.Background(), "default"); err == nil {
		t.Error("untracked EnsureAtespace after Close = nil, want an error")
	}
	d, _ := admitUpTo(1)
	if err := client.EnsureAtespace(substrate.WithDispatcher(context.Background(), d), "default"); err == nil {
		t.Error("tracked EnsureAtespace after Close = nil, want an error")
	}
	if got := f.count(); got != 0 {
		t.Errorf("sends after Close = %d, want 0", got)
	}
}

func repeat(err error, n int) []error {
	out := make([]error, n)
	for i := range out {
		out[i] = err
	}
	return out
}
