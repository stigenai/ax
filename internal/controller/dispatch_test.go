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

package controller_test

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/substrate"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

var errSuperseded = errors.New("superseded")

// admitUpTo returns a Dispatcher that admits n attempts and refuses the rest.
func admitUpTo(n int) *substrate.Dispatcher {
	var mu sync.Mutex
	return substrate.NewDispatcher(func(context.Context) error {
		mu.Lock()
		defer mu.Unlock()
		if n--; n < 0 {
			return errSuperseded
		}
		return nil
	})
}

// routerReply is one reply of the fake router. Status 0 drops the connection.
type routerReply struct {
	status int
	marker string
}

type fakeRouter struct {
	mu      sync.Mutex
	sent    []string
	replies map[string][]routerReply // by method; then 200
}

func (f *fakeRouter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.sent = append(f.sent, r.Method+" "+r.URL.Path)
	reply := routerReply{status: http.StatusOK}
	if q := f.replies[r.Method]; len(q) > 0 {
		reply, f.replies[r.Method] = q[0], q[1:]
	}
	f.mu.Unlock()
	if reply.status == 0 {
		panic(http.ErrAbortHandler)
	}
	if reply.marker != "" {
		w.Header().Set("X-AX-Runner", reply.marker)
	}
	if reply.status == http.StatusTemporaryRedirect {
		w.Header().Set("Location", "/elsewhere")
	}
	w.WriteHeader(reply.status)
}

// createdTask returns a task that a new TaskManager created.
func createdTask(t *testing.T) (*controller.TaskManager, *v1alpha1.Task) {
	t.Helper()
	tm := controller.NewTaskManager(substratetest.NewServer(t).Client())
	tm.WorkspaceReadyTimeout = 5 * time.Second
	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "task", Atespace: "default"},
		Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: "alpine"}},
	}
	if err := tm.Create(context.Background(), task, nil, nil); err != nil {
		t.Fatal(err)
	}
	return tm, task
}

// resume creates a task and resumes it through a router that gives replies,
// with dispatcher d. A nil d tracks nothing.
func resume(t *testing.T, replies map[string][]routerReply, d *substrate.Dispatcher) (*fakeRouter, error) {
	t.Helper()
	router := &fakeRouter{replies: replies}
	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)
	tm, task := createdTask(t)
	tm.RouterURL = srv.URL
	ctx := context.Background()
	if d != nil {
		ctx = substrate.WithDispatcher(ctx, d)
	}
	return router, tm.Resume(ctx, task, nil)
}

func TestTaskOperationRouter(t *testing.T) {
	const push, ready = "POST " + v1alpha1.RunnerTaskPath, "GET /readyz"

	// The wait for the workspace can end while a dispatch is in progress. That
	// is not a refusal, so the resume succeeds.
	t.Run("wait ends in a dispatch", func(t *testing.T) {
		var calls atomic.Int32
		d := substrate.NewDispatcher(func(ctx context.Context) error {
			if calls.Add(1) <= 2 { // ResumeActor and the push
				return nil
			}
			<-ctx.Done()
			return ctx.Err()
		})
		if _, err := resume(t, nil, d); err != nil {
			t.Errorf("Resume = %v, want success", err)
		}
	})

	// One admission is for ResumeActor. The rest are for the router.
	for _, tc := range []struct {
		name    string
		replies map[string][]routerReply
		admit   int
		want    []string
	}{
		{name: "push refused", admit: 1},
		{name: "push retry refused", replies: map[string][]routerReply{"POST": {{status: 503}}}, admit: 2, want: []string{push}},
		{name: "readiness refused", admit: 2, want: []string{push}},
		{name: "readiness retry refused", replies: map[string][]routerReply{"GET": {{status: 503, marker: "1"}}}, admit: 3, want: []string{push, ready}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router, err := resume(t, tc.replies, admitUpTo(tc.admit))
			if !errors.Is(err, errSuperseded) || !errors.Is(err, substrate.ErrDispatchRefused) {
				t.Errorf("Resume = %v, want a refused dispatch", err)
			}
			if !slices.Equal(router.sent, tc.want) {
				t.Errorf("sent = %v, want %v", router.sent, tc.want)
			}
		})
	}

	for _, tc := range []struct {
		name      string
		reply     routerReply
		uncertain bool
		refused   bool // the push fails for good
	}{
		{name: "200", reply: routerReply{status: 200}},
		{name: "202", reply: routerReply{status: 202}},
		{name: "299", reply: routerReply{status: 299}},
		{name: "400", reply: routerReply{status: 400}, refused: true},
		{name: "408", reply: routerReply{status: 408}, uncertain: true, refused: true},
		{name: "429", reply: routerReply{status: 429}, refused: true},
		{name: "499", reply: routerReply{status: 499}, refused: true},
		{name: "101", reply: routerReply{status: 101}, uncertain: true},
		{name: "300", reply: routerReply{status: 300}, uncertain: true},
		{name: "redirect", reply: routerReply{status: 307}, uncertain: true},
		{name: "399", reply: routerReply{status: 399}, uncertain: true},
		{name: "500", reply: routerReply{status: 500}, uncertain: true},
		{name: "dropped connection", reply: routerReply{}, uncertain: true},
		{name: "503", reply: routerReply{status: 503}, uncertain: true},
		{name: "503 with a wrong marker", reply: routerReply{status: 503, marker: "true"}, uncertain: true},
		{name: "503 from the runner", reply: routerReply{status: 503, marker: "1"}},
		{name: "408 from the runner", reply: routerReply{status: 408, marker: "1"}, refused: true},
	} {
		for _, method := range []string{"POST", "GET"} {
			t.Run(method+" "+tc.name, func(t *testing.T) {
				d := admitUpTo(100)
				router, err := resume(t, map[string][]routerReply{method: {tc.reply}}, d)
				if got := d.UncertainCall() != ""; got != tc.uncertain {
					t.Errorf("uncertain = %v (%q), want %v", got, d.UncertainCall(), tc.uncertain)
				}
				// Only a push gives up on a refusal. A later success does not
				// settle an unknown attempt.
				if wantErr := tc.refused && method == "POST"; (err != nil) != wantErr {
					t.Errorf("Resume = %v, want error %v", err, wantErr)
				}
				if slices.Contains(router.sent, "GET /elsewhere") || slices.Contains(router.sent, "POST /elsewhere") {
					t.Errorf("the client followed a redirect: %v", router.sent)
				}
			})
		}
	}

	// The router offers HTTP/2, where a client can send a refused stream again
	// by itself. No dispatch permits that send.
	for _, tc := range []struct {
		name  string
		ok    int32 // requests that succeed before the router refuses
		admit int
	}{
		{name: "POST", ok: 0, admit: 2},
		{name: "GET", ok: 1, admit: 3},
	} {
		t.Run("refused stream "+tc.name, func(t *testing.T) {
			certs := httptest.NewTLSServer(nil)
			defer certs.Close()
			l, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
				Certificates: certs.TLS.Certificates,
				NextProtos:   []string{"h2", "http/1.1"},
			})
			if err != nil {
				t.Fatal(err)
			}
			got := substratetest.RefuseStreams(t, l, tc.ok)
			tm, task := createdTask(t)
			tm.RouterURL = "https://" + l.Addr().String()
			for _, transport := range controller.ProbeTransports(tm) {
				transport.TLSClientConfig.InsecureSkipVerify = true
			}
			err = tm.Resume(substrate.WithDispatcher(context.Background(), admitUpTo(tc.admit)), task, nil)
			if !errors.Is(err, substrate.ErrDispatchRefused) {
				t.Errorf("Resume = %v, want a refused dispatch", err)
			}
			if sends := got.Load() - tc.ok; sends != 1 {
				t.Errorf("refused sends = %d, want 1", sends)
			}
		})
	}

	// A redirect sends a request that no dispatch permitted. Only a tracked
	// request refuses it.
	for _, method := range []string{"POST", "GET"} {
		for _, tracked := range []bool{true, false} {
			t.Run(fmt.Sprintf("setup redirect %s tracked=%v", method, tracked), func(t *testing.T) {
				router := &fakeRouter{replies: map[string][]routerReply{method: {{status: 307}}}}
				srv := httptest.NewServer(router)
				defer srv.Close()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if tracked {
					ctx = substrate.WithDispatcher(ctx, admitUpTo(100))
				}
				if err := newTestSetupRunner(srv.URL).RunSetup(ctx, "default", "setup-1", setupWorkspace()); err != nil {
					t.Fatalf("RunSetup = %v", err)
				}
				want := 1
				if tracked {
					want = 0
				}
				got := 0
				for _, sent := range router.sent {
					if strings.HasSuffix(sent, " /elsewhere") {
						got++
					}
				}
				if got != want {
					t.Errorf("redirected sends = %d, want %d (%v)", got, want, router.sent)
				}
			})
		}
	}

	t.Run("setup refused", func(t *testing.T) {
		for admit, want := range []int{0, 1} {
			router := &fakeRouter{}
			srv := httptest.NewServer(router)
			defer srv.Close()
			ctx := substrate.WithDispatcher(context.Background(), admitUpTo(admit))
			err := newTestSetupRunner(srv.URL).RunSetup(ctx, "default", "setup-1", setupWorkspace())
			if !errors.Is(err, substrate.ErrDispatchRefused) || len(router.sent) != want {
				t.Errorf("admitted %d: RunSetup = %v, sent %v", admit, err, router.sent)
			}
		}
	})

	t.Run("redirect limit", func(t *testing.T) {
		var sends atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sends.Add(1)
			http.Redirect(w, r, "/again", http.StatusTemporaryRedirect)
		}))
		defer srv.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		r := newTestSetupRunner(srv.URL)
		r.AcceptTimeout, r.PollInterval = time.Second, 2*time.Second
		if err := r.RunSetup(ctx, "default", "setup-1", setupWorkspace()); err == nil {
			t.Error("RunSetup succeeded")
		}
		if got := sends.Load(); got != 10 {
			t.Errorf("sends = %d, want 10", got)
		}
	})

	// HTTP/2 sends a refused stream again by itself, so only an untracked
	// request uses it. One client serves both, and its untracked use must not
	// change what a later tracked request offers.
	t.Run("protocol", func(t *testing.T) {
		var protocol atomic.Int32
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			protocol.Store(int32(r.ProtoMajor))
		}))
		srv.EnableHTTP2 = true
		srv.StartTLS()
		defer srv.Close()
		tm, task := createdTask(t)
		tm.RouterURL = srv.URL
		for _, transport := range controller.ProbeTransports(tm) {
			transport.TLSClientConfig.InsecureSkipVerify = true
		}
		for _, tc := range []struct {
			name string
			ctx  context.Context
			want int32
		}{
			{name: "untracked", ctx: context.Background(), want: 2},
			{name: "tracked", ctx: substrate.WithDispatcher(context.Background(), admitUpTo(100)), want: 1},
		} {
			if err := tm.Resume(tc.ctx, task, nil); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if got := protocol.Load(); got != tc.want {
				t.Errorf("%s: HTTP/%d, want HTTP/%d", tc.name, got, tc.want)
			}
		}
	})

	t.Run("untracked", func(t *testing.T) {
		router, err := resume(t, nil, nil)
		if err != nil || !slices.Equal(router.sent, []string{push, ready}) {
			t.Errorf("Resume = %v, sent %v", err, router.sent)
		}
	})
}
