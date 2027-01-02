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
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

type fakeGatewayStore struct {
	gw    *v1alpha1.Gateway
	err   error
	calls int
}

func (f *fakeGatewayStore) GetGateway(context.Context, string, string) (*v1alpha1.Gateway, error) {
	f.calls++
	return f.gw, f.err
}

type setupGatewayFixture struct {
	setup        *fakeSetupRunner
	createdCalls atomic.Int32
	sawPolicy    atomic.Bool
	create       func(name string) error
}

// newSetupGatewayFixture returns a TaskManager whose tasks mount a Workspace
// with setup commands and, when gatewayName is set, a setup Gateway.
func newSetupGatewayFixture(t *testing.T, gateways controller.GatewayStore, gatewayName string) *setupGatewayFixture {
	t.Helper()
	sub := substratetest.NewServer(t)
	f := &setupGatewayFixture{}
	sub.SetInterceptor(func(method string, next func() (any, error)) (any, error) {
		if method == "CreateActor" {
			f.createdCalls.Add(1)
		}
		return next()
	})
	f.setup = &fakeSetupRunner{fn: func(_ context.Context, atespace, actor string) error {
		_, ok := sub.EgressPolicy(atespace, actor)
		f.sawPolicy.Store(ok)
		return nil
	}}
	manager := controller.NewTaskManager(sub.Client())
	manager.GatewayStore = gateways
	manager.WorkspaceManager = controller.NewWorkspaceManager(sub.Client(), controller.WorkspaceManagerOptions{SetupRunner: f.setup})
	ws := &v1alpha1.Workspace{
		Metadata: &v1alpha1.ObjectMeta{Name: "ws", Atespace: "default", Uid: "uid-ws"},
		Spec: &v1alpha1.WorkspaceSpec{
			Profile: testProfile(),
			Setup:   &v1alpha1.WorkspaceSetup{Commands: []string{"npm ci"}},
		},
	}
	if gatewayName != "" {
		ws.Spec.Setup.Gateway = &v1alpha1.GatewayRef{Name: gatewayName}
	}
	f.create = func(name string) error {
		return manager.Create(t.Context(), &v1alpha1.Task{Metadata: &v1alpha1.ObjectMeta{Name: name, Atespace: "default"}}, ws, nil)
	}
	return f
}

func (f *setupGatewayFixture) requireNothingCreated(t *testing.T) {
	t.Helper()
	if created, ran := f.createdCalls.Load(), f.setup.calls.Load(); created != 0 || ran != 0 {
		t.Errorf("CreateActor calls = %d, RunSetup calls = %d, want 0 and 0", created, ran)
	}
}

func TestTaskManager_SetupGateway(t *testing.T) {
	gw := &v1alpha1.Gateway{Spec: &v1alpha1.GatewaySpec{Egress: []*ateapipb.EgressRule{{
		Https: &ateapipb.HttpsRule{Hostnames: []string{"registry.npmjs.org"}},
	}}}}

	t.Run("cold build with a store fault", func(t *testing.T) {
		var logs bytes.Buffer
		old := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
		t.Cleanup(func() { slog.SetDefault(old) })

		f := newSetupGatewayFixture(t, &fakeGatewayStore{err: errors.New("zqgatewayfault")}, "gw")
		err := f.create("t1")
		if err == nil || !strings.Contains(err.Error(), `getting gateway "gw": store error`) {
			t.Fatalf("Create = %v, want the store error", err)
		}
		if strings.Contains(err.Error(), "zqgatewayfault") {
			t.Errorf("Create = %v, must not hold the store's text", err)
		}
		if got := strings.Count(logs.String(), "zqgatewayfault"); got != 1 {
			t.Errorf("WARN records with the cause = %d, want 1: %s", got, logs.String())
		}
		f.requireNothingCreated(t)
	})

	t.Run("cold build with a missing Gateway", func(t *testing.T) {
		f := newSetupGatewayFixture(t, &fakeGatewayStore{err: fmt.Errorf("lookup: %w", store.ErrNotFound)}, "gw")
		err := f.create("t1")
		if !errors.Is(err, controller.ErrSetupGatewayNotFound) {
			t.Fatalf("Create = %v, want ErrSetupGatewayNotFound", err)
		}
		if !strings.Contains(err.Error(), `gateway "gw" not found in atespace "default"`) || strings.Contains(err.Error(), "lookup:") {
			t.Errorf("Create = %q", err)
		}
		f.requireNothingCreated(t)
	})

	t.Run("cold build with no GatewayStore", func(t *testing.T) {
		f := newSetupGatewayFixture(t, nil, "gw")
		if err := f.create("t1"); err == nil {
			t.Fatal("Create succeeded, want an error")
		}
		f.requireNothingCreated(t)
	})

	t.Run("warm tag needs no Gateway", func(t *testing.T) {
		gateways := &fakeGatewayStore{gw: gw}
		f := newSetupGatewayFixture(t, gateways, "gw")
		if err := f.create("t1"); err != nil {
			t.Fatalf("Create(cold): %v", err)
		}
		for i, fault := range []error{errors.New("zqgatewayfault"), store.ErrNotFound} {
			gateways.gw, gateways.err = nil, fault
			if err := f.create(fmt.Sprintf("warm-%d", i)); err != nil {
				t.Errorf("Create(warm, %v): %v", fault, err)
			}
		}
		if got := f.setup.calls.Load(); got != 1 {
			t.Errorf("RunSetup calls = %d, want 1", got)
		}
	})

	t.Run("cold build binds the setup Gateway", func(t *testing.T) {
		f := newSetupGatewayFixture(t, &fakeGatewayStore{gw: gw}, "gw")
		if err := f.create("t1"); err != nil {
			t.Fatalf("Create: %v", err)
		}
		if !f.sawPolicy.Load() {
			t.Error("setup actor had no egress policy during RunSetup")
		}
	})

	t.Run("cold build with no setup Gateway", func(t *testing.T) {
		gateways := &fakeGatewayStore{err: errors.New("zqgatewayfault")}
		f := newSetupGatewayFixture(t, gateways, "")
		if err := f.create("t1"); err != nil {
			t.Fatalf("Create: %v", err)
		}
		if gateways.calls != 0 || f.setup.calls.Load() != 1 {
			t.Errorf("GetGateway calls = %d, RunSetup calls = %d, want 0 and 1", gateways.calls, f.setup.calls.Load())
		}
	})
}
