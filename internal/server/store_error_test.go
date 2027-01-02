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
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/lock"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const sweepSentinel = "zqsentinel"

func TestSubstrateFaultText(t *testing.T) {
	r := newRig(t)
	srv, _ := r.server(func(*testing.T) backend { return memory.NewStore() })
	substrateErr := status.Error(codes.Internal, "substrate failure")
	for _, method := range []string{"SuspendTask", "DeleteTask"} {
		name := prepare(t, srv, method, "substrate")
		r.sub.SetErrors(substratetest.Errors{SuspendActor: substrateErr, DeleteActor: substrateErr})
		err := taskCalls[method](t.Context(), srv, name)
		r.sub.SetErrors(substratetest.Errors{})
		if status.Code(err) != codes.Internal || !strings.Contains(status.Convert(err).Message(), "substrate failure") {
			t.Errorf("%s = %v, want the Substrate fault", method, err)
		}
	}
	srv, sub := newPrewarmWorkspaceTestServer(t, &testSetupRunner{})
	_, err := srv.CreateWorkspace(t.Context(), &v1alpha1.CreateWorkspaceRequest{Workspace: &v1alpha1.Workspace{
		Metadata: &v1alpha1.ObjectMeta{Name: "workspace"},
		Spec:     &v1alpha1.WorkspaceSpec{Profile: prewarmProfile, Setup: &v1alpha1.WorkspaceSetup{Commands: []string{"true"}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	sub.SetErrors(substratetest.Errors{DeleteTag: substrateErr})
	_, err = srv.DeleteWorkspace(t.Context(), &v1alpha1.DeleteWorkspaceRequest{Name: "workspace"})
	if status.Code(err) != codes.Internal || !strings.Contains(status.Convert(err).Message(), "substrate failure") {
		t.Errorf("DeleteWorkspace = %v, want the Substrate fault", err)
	}
}

func TestLockDeadlineText(t *testing.T) {
	locker := lock.NewMemoryLocker()
	_, unlock, err := locker.Lock(t.Context(), "model", "default", "model")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	srv := server.NewServer(memory.NewStore(), newTestTaskManager(substratetest.NewServer(t)), server.Options{Locker: locker})
	ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	defer cancel()
	_, err = srv.DeleteModel(ctx, &v1alpha1.DeleteModelRequest{Name: "model"})
	if status.Code(err) != codes.Aborted || status.Convert(err).Message() != "locking model default/model: context deadline exceeded" {
		t.Errorf("DeleteModel = %v, want the lock deadline", err)
	}
}

type sweepFault struct {
	remaining int
	method    string
}

func (f *sweepFault) hit(method string) error {
	f.remaining--
	if f.remaining == 0 {
		f.method = method
		return errors.New(sweepSentinel)
	}
	return nil
}

type sweepStore struct {
	store.Store
	fault *sweepFault
}

func (s sweepStore) BeginTaskOperation(ctx context.Context, op store.TaskOperation) error {
	if err := s.fault.hit("BeginTaskOperation"); err != nil {
		return err
	}
	return s.Store.BeginTaskOperation(ctx, op)
}

func (s sweepStore) DispatchTaskOperation(ctx context.Context, op store.TaskOperation) error {
	if err := s.fault.hit("DispatchTaskOperation"); err != nil {
		return err
	}
	return s.Store.DispatchTaskOperation(ctx, op)
}

func (s sweepStore) FinishTaskOperation(ctx context.Context, op store.TaskOperation) error {
	if err := s.fault.hit("FinishTaskOperation"); err != nil {
		return err
	}
	return s.Store.FinishTaskOperation(ctx, op)
}

func (s sweepStore) SaveTask(ctx context.Context, task *v1alpha1.Task) error {
	if err := s.fault.hit("SaveTask"); err != nil {
		return err
	}
	return s.Store.SaveTask(ctx, task)
}

func (s sweepStore) GetTask(ctx context.Context, atespace, name string) (*v1alpha1.Task, error) {
	if err := s.fault.hit("GetTask"); err != nil {
		return nil, err
	}
	return s.Store.GetTask(ctx, atespace, name)
}

func (s sweepStore) ListTasks(ctx context.Context, atespace string, limit, offset int64) ([]*v1alpha1.Task, error) {
	if err := s.fault.hit("ListTasks"); err != nil {
		return nil, err
	}
	return s.Store.ListTasks(ctx, atespace, limit, offset)
}

func (s sweepStore) ListTaskNamesByWorkspace(ctx context.Context, atespace, workspace string, limit int64) ([]string, error) {
	if err := s.fault.hit("ListTaskNamesByWorkspace"); err != nil {
		return nil, err
	}
	return s.Store.ListTaskNamesByWorkspace(ctx, atespace, workspace, limit)
}

func (s sweepStore) ListTaskNamesByGateway(ctx context.Context, atespace, gateway string, limit int64) ([]string, error) {
	if err := s.fault.hit("ListTaskNamesByGateway"); err != nil {
		return nil, err
	}
	return s.Store.ListTaskNamesByGateway(ctx, atespace, gateway, limit)
}

func (s sweepStore) ListWorkspaceNamesBySetupGateway(ctx context.Context, atespace, gateway string, limit int64) ([]string, error) {
	if err := s.fault.hit("ListWorkspaceNamesBySetupGateway"); err != nil {
		return nil, err
	}
	return s.Store.ListWorkspaceNamesBySetupGateway(ctx, atespace, gateway, limit)
}

func (s sweepStore) UpdateTaskStatus(ctx context.Context, atespace, name string, status *v1alpha1.TaskStatus) error {
	if err := s.fault.hit("UpdateTaskStatus"); err != nil {
		return err
	}
	return s.Store.UpdateTaskStatus(ctx, atespace, name, status)
}

func (s sweepStore) DeleteTask(ctx context.Context, atespace, name string) error {
	if err := s.fault.hit("DeleteTask"); err != nil {
		return err
	}
	return s.Store.DeleteTask(ctx, atespace, name)
}

func (s sweepStore) SaveWorkspace(ctx context.Context, ws *v1alpha1.Workspace) error {
	if err := s.fault.hit("SaveWorkspace"); err != nil {
		return err
	}
	return s.Store.SaveWorkspace(ctx, ws)
}

func (s sweepStore) GetWorkspace(ctx context.Context, atespace, name string) (*v1alpha1.Workspace, error) {
	if err := s.fault.hit("GetWorkspace"); err != nil {
		return nil, err
	}
	return s.Store.GetWorkspace(ctx, atespace, name)
}

func (s sweepStore) ListWorkspaces(ctx context.Context, atespace string, limit, offset int64) ([]*v1alpha1.Workspace, error) {
	if err := s.fault.hit("ListWorkspaces"); err != nil {
		return nil, err
	}
	return s.Store.ListWorkspaces(ctx, atespace, limit, offset)
}

func (s sweepStore) UpdateWorkspaceStatus(ctx context.Context, atespace, name string, status *v1alpha1.WorkspaceStatus) error {
	if err := s.fault.hit("UpdateWorkspaceStatus"); err != nil {
		return err
	}
	return s.Store.UpdateWorkspaceStatus(ctx, atespace, name, status)
}

func (s sweepStore) DeleteWorkspace(ctx context.Context, atespace, name string) error {
	if err := s.fault.hit("DeleteWorkspace"); err != nil {
		return err
	}
	return s.Store.DeleteWorkspace(ctx, atespace, name)
}

func (s sweepStore) SaveGateway(ctx context.Context, gw *v1alpha1.Gateway) error {
	if err := s.fault.hit("SaveGateway"); err != nil {
		return err
	}
	return s.Store.SaveGateway(ctx, gw)
}

func (s sweepStore) GetGateway(ctx context.Context, atespace, name string) (*v1alpha1.Gateway, error) {
	if err := s.fault.hit("GetGateway"); err != nil {
		return nil, err
	}
	return s.Store.GetGateway(ctx, atespace, name)
}

func (s sweepStore) ListGateways(ctx context.Context, atespace string) ([]*v1alpha1.Gateway, error) {
	if err := s.fault.hit("ListGateways"); err != nil {
		return nil, err
	}
	return s.Store.ListGateways(ctx, atespace)
}

func (s sweepStore) DeleteGateway(ctx context.Context, atespace, name string) error {
	if err := s.fault.hit("DeleteGateway"); err != nil {
		return err
	}
	return s.Store.DeleteGateway(ctx, atespace, name)
}

func (s sweepStore) SaveModel(ctx context.Context, model *v1alpha1.Model) error {
	if err := s.fault.hit("SaveModel"); err != nil {
		return err
	}
	return s.Store.SaveModel(ctx, model)
}

func (s sweepStore) GetModel(ctx context.Context, atespace, name string) (*v1alpha1.Model, error) {
	if err := s.fault.hit("GetModel"); err != nil {
		return nil, err
	}
	return s.Store.GetModel(ctx, atespace, name)
}

func (s sweepStore) ListModels(ctx context.Context, atespace string) ([]*v1alpha1.Model, error) {
	if err := s.fault.hit("ListModels"); err != nil {
		return nil, err
	}
	return s.Store.ListModels(ctx, atespace)
}

func (s sweepStore) DeleteModel(ctx context.Context, atespace, name string) error {
	if err := s.fault.hit("DeleteModel"); err != nil {
		return err
	}
	return s.Store.DeleteModel(ctx, atespace, name)
}

type sweepLocker struct {
	lock.Locker
	fault *sweepFault
}

func (l sweepLocker) Lock(ctx context.Context, kind, space, name string) (context.Context, func(), error) {
	if err := l.fault.hit("Lock"); err != nil {
		return nil, nil, err
	}
	return l.Locker.Lock(ctx, kind, space, name)
}

func (l sweepLocker) RLock(ctx context.Context, kind, space, name string) (context.Context, func(), error) {
	if err := l.fault.hit("RLock"); err != nil {
		return nil, nil, err
	}
	return l.Locker.RLock(ctx, kind, space, name)
}

func TestStoreFaultSweep(t *testing.T) {
	ctx := t.Context()
	covered := make(map[string]bool)
	handlers := map[string]bool{}
	iface := reflect.TypeFor[v1alpha1.AXServer]()
	for i := 0; i < iface.NumMethod(); i++ {
		method := iface.Method(i)
		if !method.IsExported() {
			continue
		}
		handlers[method.Name] = true
		t.Run(method.Name, func(t *testing.T) {
			for n := 1; ; n++ {
				if !sweepCall(t, ctx, method, n, covered) {
					break
				}
			}
		})
	}
	if len(handlers) != 19 {
		t.Errorf("covered %d RPCs, want 19", len(handlers))
	}
	for _, iface := range []reflect.Type{reflect.TypeFor[store.Store](), reflect.TypeFor[lock.Locker]()} {
		for i := 0; i < iface.NumMethod(); i++ {
			method := iface.Method(i).Name
			if method != "Close" && !covered[method] {
				t.Errorf("no fault reached %s", method)
			}
		}
	}
}

func sweepCall(t *testing.T, ctx context.Context, method reflect.Method, n int, covered map[string]bool) (fired bool) {
	t.Helper()
	t.Run(fmt.Sprint(n), func(t *testing.T) {
		sub := substratetest.NewServer(t)
		st := memory.NewStore()
		fault := &sweepFault{}
		wrapped := sweepStore{st, fault}
		locker := sweepLocker{lock.NewMemoryLocker(), fault}
		mgr := controller.NewWorkspaceManager(sub.Client(), controller.WorkspaceManagerOptions{
			Locker: locker, Store: wrapped, SetupRunner: &testSetupRunner{},
		})
		srv := server.NewServer(wrapped, newTestTaskManager(sub), server.Options{Locker: locker, WorkspaceManager: mgr})
		meta := func(name string) *v1alpha1.ObjectMeta { return &v1alpha1.ObjectMeta{Name: name} }
		gw := &v1alpha1.Gateway{Metadata: meta("gateway"), Spec: &v1alpha1.GatewaySpec{}}
		ws := &v1alpha1.Workspace{Metadata: meta("workspace"), Spec: &v1alpha1.WorkspaceSpec{
			Profile: prewarmProfile, Setup: &v1alpha1.WorkspaceSetup{Commands: []string{"true"}},
		}}
		model := &v1alpha1.Model{Metadata: meta("model"), Spec: &v1alpha1.ModelSpec{Provider: "google", Model: "gemini-3.8-flash"}}
		task := &v1alpha1.Task{Metadata: meta("task"), Spec: &v1alpha1.TaskSpec{
			Profile: prewarmProfile, Workspace: &v1alpha1.WorkspaceRef{Name: "workspace"}, Gateway: &v1alpha1.GatewayRef{Name: "gateway"},
		}}
		must := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		if method.Name != "CreateGateway" {
			_, err := srv.CreateGateway(ctx, &v1alpha1.CreateGatewayRequest{Gateway: gw})
			must(err)
		}
		if method.Name != "CreateWorkspace" {
			_, err := srv.CreateWorkspace(ctx, &v1alpha1.CreateWorkspaceRequest{Workspace: ws})
			must(err)
		}
		if method.Name == "DeleteModel" || method.Name == "GetModel" {
			_, err := srv.UpdateModel(ctx, &v1alpha1.UpdateModelRequest{Model: model})
			must(err)
		}
		switch method.Name {
		case "GetTask", "ListTasks", "SuspendTask", "ResumeTask", "DeleteTask":
			_, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: task})
			must(err)
			if method.Name == "ResumeTask" {
				saved, err := st.GetTask(ctx, "default", "task")
				must(err)
				saved.Metadata.DeleteTime = timestamppb.Now()
				must(st.SaveTask(ctx, saved))
			}
		}
		ws.Spec.Setup.Gateway = &v1alpha1.GatewayRef{Name: "gateway"}
		req := reflect.New(method.Type.In(1).Elem())
		for name, value := range map[string]any{"Task": task, "Workspace": ws, "Model": model, "Gateway": gw, "Name": strings.ToLower(strings.TrimPrefix(strings.TrimPrefix(strings.TrimPrefix(strings.TrimPrefix(method.Name, "Get"), "Delete"), "Resume"), "Suspend"))} {
			if field := req.Elem().FieldByName(name); field.IsValid() {
				field.Set(reflect.ValueOf(value))
			}
		}
		log := captureLog(t)
		fault.remaining = n
		result := reflect.ValueOf(srv).MethodByName(method.Name).Call([]reflect.Value{reflect.ValueOf(ctx), req})
		var err error
		if !result[1].IsNil() {
			err = result[1].Interface().(error)
		}
		if fault.method == "" {
			must(err)
			return
		}
		fired = true
		covered[fault.method] = true
		want := codes.Internal
		switch fault.method {
		case "Lock", "RLock":
			want = codes.Aborted
		case "FinishTaskOperation":
			want = codes.OK
		}
		if method.Name == "CreateWorkspace" && fault.method == "Lock" && n > 1 {
			want = codes.FailedPrecondition
		}
		if status.Code(err) != want {
			t.Errorf("%s = %v, want %v", fault.method, err, want)
		}
		if strings.Contains(status.Convert(err).Message(), sweepSentinel) || strings.Contains(fmt.Sprint(result[0].Interface()), sweepSentinel) {
			t.Errorf("%s exposes fault: %v, %v", fault.method, result[0].Interface(), err)
		}
		if !strings.Contains(log.String(), sweepSentinel) {
			t.Errorf("%s has no fault log", fault.method)
		}
	})
	return fired
}
