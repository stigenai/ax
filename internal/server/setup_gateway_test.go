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
)

// failingGatewayStore returns err from GetGateway when err is set.
type failingGatewayStore struct {
	store.Store
	err error
}

func (f *failingGatewayStore) GetGateway(ctx context.Context, atespace, name string) (*v1alpha1.Gateway, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.Store.GetGateway(ctx, atespace, name)
}

func TestDeleteGateway_SetupWorkspace(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	srv := server.NewServer(st, newTestTaskManager(substratetest.NewServer(t)))
	if _, err := srv.CreateGateway(ctx, &v1alpha1.CreateGatewayRequest{Gateway: &v1alpha1.Gateway{
		Metadata: &v1alpha1.ObjectMeta{Name: "gw"},
		Spec:     &v1alpha1.GatewaySpec{},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.CreateWorkspace(ctx, &v1alpha1.CreateWorkspaceRequest{Workspace: &v1alpha1.Workspace{
		Metadata: &v1alpha1.ObjectMeta{Name: "ws"},
		Spec: &v1alpha1.WorkspaceSpec{
			Profile: prewarmProfile,
			Setup: &v1alpha1.WorkspaceSetup{
				Commands: []string{"true"},
				Gateway:  &v1alpha1.GatewayRef{Name: "gw"},
			},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	req := &v1alpha1.DeleteGatewayRequest{Name: "gw"}
	for i := range 60 {
		ws := &v1alpha1.Workspace{Metadata: &v1alpha1.ObjectMeta{Name: fmt.Sprintf("other-%02d", i)}}
		switch i % 3 {
		case 0:
			ws.Spec = &v1alpha1.WorkspaceSpec{Setup: &v1alpha1.WorkspaceSetup{}}
		case 1:
			ws.Spec = &v1alpha1.WorkspaceSpec{Setup: &v1alpha1.WorkspaceSetup{Gateway: &v1alpha1.GatewayRef{Name: "other"}}}
		}
		if err := st.SaveWorkspace(ctx, ws); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.SaveWorkspace(ctx, &v1alpha1.Workspace{
		Metadata: &v1alpha1.ObjectMeta{Name: "external", Atespace: "other"},
		Spec:     &v1alpha1.WorkspaceSpec{Setup: &v1alpha1.WorkspaceSetup{Gateway: &v1alpha1.GatewayRef{Name: "gw"}}},
	}); err != nil {
		t.Fatal(err)
	}
	for _, state := range []*v1alpha1.WorkspaceStatus{
		nil,
		{Phase: v1alpha1.WorkspacePhaseReady},
		{Phase: v1alpha1.WorkspacePhaseFailed},
		{Phase: v1alpha1.WorkspacePhasePreparing},
	} {
		if err := st.UpdateWorkspaceStatus(ctx, "default", "ws", state); err != nil {
			t.Fatal(err)
		}
		if _, err := srv.DeleteGateway(ctx, req); status.Code(err) != codes.FailedPrecondition ||
			!strings.Contains(err.Error(), `"ws"`) || !strings.Contains(err.Error(), `"gw"`) {
			t.Fatalf("DeleteGateway with workspace status %v = %v, want FailedPrecondition with gateway gw and workspace ws", state, err)
		}
		if _, err := st.GetGateway(ctx, "default", "gw"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := srv.DeleteWorkspace(ctx, &v1alpha1.DeleteWorkspaceRequest{Name: "ws"}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.DeleteGateway(ctx, req); err != nil {
		t.Fatal(err)
	}
}

type setupGatewayTestStore struct {
	store.Store
	queryErr   error
	beforeSave func(context.Context)
}

func (s *setupGatewayTestStore) ListWorkspaceNamesBySetupGateway(ctx context.Context, atespace, gateway string, limit int64) ([]string, error) {
	if s.queryErr != nil {
		return nil, s.queryErr
	}
	return s.Store.ListWorkspaceNamesBySetupGateway(ctx, atespace, gateway, limit)
}

func (s *setupGatewayTestStore) SaveWorkspace(ctx context.Context, ws *v1alpha1.Workspace) error {
	if s.beforeSave != nil {
		s.beforeSave(ctx)
	}
	return s.Store.SaveWorkspace(ctx, ws)
}

func TestDeleteGateway_SetupWorkspaceQueryFault(t *testing.T) {
	ctx := t.Context()
	st := &setupGatewayTestStore{Store: memory.NewStore(), queryErr: errors.New("query fault")}
	srv := server.NewServer(st, newTestTaskManager(substratetest.NewServer(t)))
	if err := st.SaveGateway(ctx, &v1alpha1.Gateway{Metadata: &v1alpha1.ObjectMeta{Name: "gw"}}); err != nil {
		t.Fatal(err)
	}
	_, err := srv.DeleteGateway(ctx, &v1alpha1.DeleteGatewayRequest{Name: "gw"})
	if status.Code(err) != codes.Internal || status.Convert(err).Message() != "listing workspaces: store error" {
		t.Fatalf("DeleteGateway = %v, want Internal query fault", err)
	}
	if _, err := st.GetGateway(ctx, "default", "gw"); err != nil {
		t.Fatal(err)
	}
}

func TestCreateWorkspace_CoordinatesWithDeleteGateway(t *testing.T) {
	for _, tc := range []struct {
		name string
		want codes.Code
	}{
		{"delete before lock", codes.FailedPrecondition},
		{"lock fault", codes.Aborted},
		{"delete during save", codes.OK},
		{"no setup gateway", codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			st := &setupGatewayTestStore{Store: memory.NewStore()}
			locker := &hookLocker{Locker: lock.NewMemoryLocker()}
			srv := server.NewServer(st, newTestTaskManager(substratetest.NewServer(t)), server.Options{Locker: locker})
			gw := &v1alpha1.Gateway{Metadata: &v1alpha1.ObjectMeta{Name: "gw"}}
			if err := st.SaveGateway(ctx, gw); err != nil {
				t.Fatal(err)
			}
			del := &v1alpha1.DeleteGatewayRequest{Name: "gw"}
			locker.beforeRLock = func(kind string) error {
				if kind != "gateway" {
					return nil
				}
				switch tc.name {
				case "delete before lock":
					if _, err := srv.DeleteGateway(ctx, del); err != nil {
						t.Fatal(err)
					}
				case "lock fault":
					return errors.New("lock fault")
				case "no setup gateway":
					t.Fatal("workspace without a setup gateway took the gateway lock")
				}
				return nil
			}
			if tc.name == "delete during save" {
				st.beforeSave = func(ctx context.Context) {
					ctx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
					defer cancel()
					if _, err := srv.DeleteGateway(ctx, del); status.Code(err) != codes.Aborted {
						t.Fatalf("DeleteGateway during SaveWorkspace = %v, want Aborted", err)
					}
				}
			}
			ws := &v1alpha1.Workspace{
				Metadata: &v1alpha1.ObjectMeta{Name: "ws"},
				Spec:     &v1alpha1.WorkspaceSpec{Profile: prewarmProfile},
			}
			if tc.name != "no setup gateway" {
				ws.Spec.Setup = &v1alpha1.WorkspaceSetup{Commands: []string{"true"}, Gateway: &v1alpha1.GatewayRef{Name: "gw"}}
			}
			_, err := srv.CreateWorkspace(ctx, &v1alpha1.CreateWorkspaceRequest{Workspace: ws})
			if status.Code(err) != tc.want {
				t.Fatalf("CreateWorkspace = %v, want %v", err, tc.want)
			}
			if tc.name == "delete before lock" && status.Convert(err).Message() != `gateway "gw" not found in atespace "default"` {
				t.Fatal(err)
			}
			if tc.want != codes.OK {
				if _, err := st.GetWorkspace(ctx, "default", "ws"); !errors.Is(err, store.ErrNotFound) {
					t.Fatalf("GetWorkspace = %v, want ErrNotFound", err)
				}
			}
			if tc.name == "delete during save" {
				if _, err := srv.DeleteGateway(ctx, del); status.Code(err) != codes.FailedPrecondition {
					t.Fatalf("DeleteGateway after SaveWorkspace = %v, want FailedPrecondition", err)
				}
			}
		})
	}
}

func TestCreateTask_SetupGateway(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fault    error // nil deletes the Gateway
		wantCode codes.Code
		wantText string
	}{
		{"deleted Gateway", nil, codes.FailedPrecondition, `gateway "gw" not found in atespace "default"`},
		{"store fault", errors.New("zqgatewayfault"), codes.Internal, `getting gateway "gw": store error`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			sub := substratetest.NewServer(t)
			st := &failingGatewayStore{Store: memory.NewStore()}
			manager := newTestTaskManager(sub)
			manager.GatewayStore = st
			manager.WorkspaceManager = controller.NewWorkspaceManager(sub.Client(), controller.WorkspaceManagerOptions{
				Store:       st,
				SetupRunner: &testSetupRunner{},
			})
			srv := server.NewServer(st, manager, server.Options{WorkspaceManager: manager.WorkspaceManager})

			if _, err := srv.CreateGateway(ctx, &v1alpha1.CreateGatewayRequest{Gateway: &v1alpha1.Gateway{
				Metadata: &v1alpha1.ObjectMeta{Name: "gw"},
				Spec:     &v1alpha1.GatewaySpec{},
			}}); err != nil {
				t.Fatalf("CreateGateway: %v", err)
			}
			if _, err := srv.CreateWorkspace(ctx, &v1alpha1.CreateWorkspaceRequest{Workspace: &v1alpha1.Workspace{
				Metadata: &v1alpha1.ObjectMeta{Name: "ws"},
				Spec: &v1alpha1.WorkspaceSpec{
					Profile: prewarmProfile,
					Setup: &v1alpha1.WorkspaceSetup{
						Commands: []string{"true"},
						Gateway:  &v1alpha1.GatewayRef{Name: "gw"},
					},
				},
			}}); err != nil {
				t.Fatalf("CreateWorkspace: %v", err)
			}
			if tc.fault != nil {
				st.err = tc.fault
			} else if err := st.DeleteGateway(ctx, "default", "gw"); err != nil {
				t.Fatalf("remove stored Gateway: %v", err)
			}

			// A profile override has no snapshot tag yet, so the build is cold.
			_, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
				Metadata: &v1alpha1.ObjectMeta{Name: "t1"},
				Spec: &v1alpha1.TaskSpec{
					Workspace: &v1alpha1.WorkspaceRef{Name: "ws"},
					Profile:   &v1alpha1.Profile{Image: "ghcr.io/org/other@sha256:def"},
				},
			}})
			if status.Code(err) != tc.wantCode || !strings.Contains(status.Convert(err).Message(), tc.wantText) {
				t.Fatalf("CreateTask = %v, want %v with %q", err, tc.wantCode, tc.wantText)
			}
			if strings.Contains(err.Error(), "zqgatewayfault") {
				t.Errorf("CreateTask = %v, must not hold the store's text", err)
			}
			if _, err := st.GetTask(ctx, "default", "t1"); !errors.Is(err, store.ErrNotFound) {
				t.Errorf("GetTask = %v, want no stored task", err)
			}
		})
	}
}
