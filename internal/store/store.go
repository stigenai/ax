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

package store

import (
	"context"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/google/ax/pkg/apis/v1alpha1"
)

var (
	ErrNotFound = errors.New("resource not found")
	// ErrTaskConflict reports incompatible task state, operation ownership, or snapshot reservation.
	ErrTaskConflict = errors.New("task operation conflict")
)

// SnapshotPhaseReserved is the phase of a new snapshot reservation.
const SnapshotPhaseReserved = "reserved"

// SnapshotReservation is one claim on a task for a snapshot. It is internal
// state and is not part of the Task resource.
type SnapshotReservation struct {
	Atespace         string
	TaskName         string
	TaskUID          string
	OperationID      string
	TagName          string
	ActorUID         string
	TemplateAtespace string
	TemplateName     string
	TemplateUID      string
	// Phase is set by the store.
	Phase string
}

// Complete reports whether r has a permitted value in each identity field.
func (r SnapshotReservation) Complete() bool {
	return ValidIdentity(r.Atespace, r.TaskName, r.TaskUID, r.OperationID, r.TagName,
		r.ActorUID, r.TemplateAtespace, r.TemplateName, r.TemplateUID)
}

// ValidIdentity reports whether each value can identify a reservation: not
// empty, in UTF-8 and without NUL. PostgreSQL cannot keep other values, so no
// store accepts them.
func ValidIdentity(values ...string) bool {
	for _, v := range values {
		if v == "" || !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
			return false
		}
	}
	return true
}

// TaskOperation identifies one ordinary operation on a task name.
type TaskOperation struct {
	Atespace, TaskName string
	Absent             bool
	TaskUID            string
	Token              string
}

const (
	TaskOperationPhaseAdmitted   = "admitted"
	TaskOperationPhaseDispatched = "dispatched"
)

func (op TaskOperation) Validate() error {
	if !ValidIdentity(op.Atespace, op.TaskName, op.Token) ||
		(op.TaskUID != "" && (op.Absent || !ValidIdentity(op.TaskUID))) {
		return errors.New("task operation: invalid identity")
	}
	return nil
}

type TaskOperator interface {
	BeginTaskOperation(ctx context.Context, op TaskOperation) error
	DispatchTaskOperation(ctx context.Context, op TaskOperation) error
	// FinishTaskOperation requires proof that no attempt can take effect later.
	FinishTaskOperation(ctx context.Context, op TaskOperation) error
}

type taskOperationKey struct{}

func WithTaskOperation(ctx context.Context, op TaskOperation) context.Context {
	return context.WithValue(ctx, taskOperationKey{}, op)
}

func TaskOperationFrom(ctx context.Context) (TaskOperation, bool) {
	op, ok := ctx.Value(taskOperationKey{}).(TaskOperation)
	return op, ok
}

// SnapshotReserver reserves tasks for snapshots. While a task has a
// reservation, SaveTask, UpdateTaskStatus and DeleteTask of that task return
// ErrTaskConflict.
type SnapshotReserver interface {
	// ReserveSnapshot claims a live task. The caller must set all fields
	// except Phase, with a new OperationID for each attempt. Each value must
	// pass ValidIdentity. It returns
	// ErrNotFound if the task does not exist. It returns ErrTaskConflict if the
	// UID does not agree, the task is in deletion or the task has a claim.
	ReserveSnapshot(ctx context.Context, r SnapshotReservation) error
	// GetSnapshotReservation returns ErrNotFound if the task has no claim.
	GetSnapshotReservation(ctx context.Context, atespace, name string) (SnapshotReservation, error)
	// AbortSnapshotReservation removes a claim in phase reserved. It returns
	// ErrNotFound if the task has no claim, and ErrTaskConflict if the UID,
	// operation ID or phase does not agree.
	AbortSnapshotReservation(ctx context.Context, atespace, name, taskUID, operationID string) error
}

// TODO(jbd): Better pagination.

// Store defines the storage interface for AX resources.
type Store interface {
	TaskOperator

	SaveTask(ctx context.Context, task *v1alpha1.Task) error
	GetTask(ctx context.Context, atespace, name string) (*v1alpha1.Task, error)
	ListTasks(ctx context.Context, atespace string, limit, offset int64) ([]*v1alpha1.Task, error)
	// ListTaskNamesByWorkspace returns the names of tasks in atespace binding
	// workspace. A limit <= 0 returns all matching task names.
	ListTaskNamesByWorkspace(ctx context.Context, atespace, workspace string, limit int64) ([]string, error)
	// ListTaskNamesByGateway returns the names of tasks in atespace binding
	// gateway. A limit <= 0 returns all matching task names.
	ListTaskNamesByGateway(ctx context.Context, atespace, gateway string, limit int64) ([]string, error)

	// ListWorkspaceNamesBySetupGateway returns Workspace names in one atespace.
	// An empty gateway yields no names. A nonpositive limit returns all matches.
	ListWorkspaceNamesBySetupGateway(ctx context.Context, atespace, gateway string, limit int64) ([]string, error)
	UpdateTaskStatus(ctx context.Context, atespace, name string, status *v1alpha1.TaskStatus) error
	DeleteTask(ctx context.Context, atespace, name string) error

	SaveWorkspace(ctx context.Context, ws *v1alpha1.Workspace) error
	GetWorkspace(ctx context.Context, atespace, name string) (*v1alpha1.Workspace, error)
	ListWorkspaces(ctx context.Context, atespace string, limit, offset int64) ([]*v1alpha1.Workspace, error)
	UpdateWorkspaceStatus(ctx context.Context, atespace, name string, status *v1alpha1.WorkspaceStatus) error
	DeleteWorkspace(ctx context.Context, atespace, name string) error

	SaveGateway(ctx context.Context, gw *v1alpha1.Gateway) error
	GetGateway(ctx context.Context, atespace, name string) (*v1alpha1.Gateway, error)
	ListGateways(ctx context.Context, atespace string) ([]*v1alpha1.Gateway, error)
	DeleteGateway(ctx context.Context, atespace, name string) error

	SaveModel(ctx context.Context, model *v1alpha1.Model) error
	GetModel(ctx context.Context, atespace, name string) (*v1alpha1.Model, error)
	ListModels(ctx context.Context, atespace string) ([]*v1alpha1.Model, error)
	// DeleteModel returns ErrNotFound if the model does not exist.
	DeleteModel(ctx context.Context, atespace, name string) error

	Close() error
}
