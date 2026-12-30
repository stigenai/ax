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

package memory_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

func TestTaskOperationBegin(t *testing.T) {
	ctx := context.Background()
	s := memory.NewStore()
	ops, ok := any(s).(store.TaskOperator)
	if !ok {
		t.Fatal("memory store has no task operation API")
	}
	op := store.TaskOperation{Atespace: "default", TaskName: "task", Absent: true, Token: "first"}
	if err := ops.BeginTaskOperation(ctx, op); err != nil {
		t.Fatal(err)
	}
	task := &v1alpha1.Task{Metadata: &v1alpha1.ObjectMeta{Name: "task", Uid: "uid"}}
	if err := s.SaveTask(ctx, task); !errors.Is(err, store.ErrTaskConflict) {
		t.Fatalf("bare save: %v", err)
	}
	if err := ops.DispatchTaskOperation(ctx, op); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveTask(store.WithTaskOperation(ctx, op), task); err != nil {
		t.Fatal(err)
	}
	if err := ops.DispatchTaskOperation(ctx, op); !errors.Is(err, store.ErrTaskConflict) {
		t.Fatalf("dispatch after create: %v", err)
	}
}

func TestTaskOperationBlocksReservation(t *testing.T) {
	ctx := context.Background()
	s := memory.NewStore()
	ops, ok := any(s).(store.TaskOperator)
	if !ok {
		t.Fatal("memory store has no task operation API")
	}
	task := &v1alpha1.Task{Metadata: &v1alpha1.ObjectMeta{Name: "task", Uid: "uid"}}
	if err := s.SaveTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	first := store.TaskOperation{Atespace: "default", TaskName: "task", TaskUID: "uid", Token: "first"}
	second := first
	second.Token = "second"
	reservation := claim("default", "task", "uid", "capture")
	if err := ops.BeginTaskOperation(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := ops.DispatchTaskOperation(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := ops.BeginTaskOperation(ctx, second); err != nil {
		t.Fatal(err)
	}
	if err := ops.DispatchTaskOperation(ctx, first); !errors.Is(err, store.ErrTaskConflict) {
		t.Fatalf("stale dispatch: %v", err)
	}
	if err := s.DeleteTask(store.WithTaskOperation(ctx, first), "", "task"); !errors.Is(err, store.ErrTaskConflict) {
		t.Fatalf("stale delete: %v", err)
	}
	if err := ops.FinishTaskOperation(ctx, second); err != nil {
		t.Fatal(err)
	}
	if err := s.ReserveSnapshot(ctx, reservation); !errors.Is(err, store.ErrTaskConflict) {
		t.Fatalf("reservation with unresolved dispatch: %v", err)
	}
	if err := ops.FinishTaskOperation(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := s.ReserveSnapshot(ctx, reservation); err != nil {
		t.Fatal(err)
	}
	if err := ops.BeginTaskOperation(ctx, first); !errors.Is(err, store.ErrTaskConflict) {
		t.Fatalf("begin with reservation: %v", err)
	}
}

func TestTaskOperationRace(t *testing.T) {
	for range 50 {
		ctx := context.Background()
		s := memory.NewStore()
		ops, ok := any(s).(store.TaskOperator)
		if !ok {
			t.Fatal("memory store has no task operation API")
		}
		op := store.TaskOperation{Atespace: "default", TaskName: "task", Absent: true, Token: "token"}
		task := &v1alpha1.Task{Metadata: &v1alpha1.ObjectMeta{Name: "task", Uid: "uid"}}
		start := make(chan struct{})
		results := make(chan error, 2)
		go func() {
			<-start
			results <- ops.BeginTaskOperation(ctx, op)
		}()
		go func() {
			<-start
			results <- s.SaveTask(ctx, task)
		}()
		close(start)
		first, second := <-results, <-results
		if !((first == nil && errors.Is(second, store.ErrTaskConflict)) ||
			(second == nil && errors.Is(first, store.ErrTaskConflict))) {
			t.Fatalf("begin and bare save: %v, %v", first, second)
		}
	}
}

func TestTaskOperationValidation(t *testing.T) {
	ctx := context.Background()
	s := memory.NewStore()
	ops, ok := any(s).(store.TaskOperator)
	if !ok {
		t.Fatal("memory store has no task operation API")
	}
	valid := store.TaskOperation{Atespace: "default", TaskName: "task", Token: "token"}
	for _, change := range []func(*store.TaskOperation){
		func(op *store.TaskOperation) { op.Atespace = "" },
		func(op *store.TaskOperation) { op.TaskName = "\x00" },
		func(op *store.TaskOperation) { op.Token = "\xff" },
		func(op *store.TaskOperation) { op.TaskUID = "\x00" },
		func(op *store.TaskOperation) { op.Absent, op.TaskUID = true, "uid" },
	} {
		op := valid
		change(&op)
		for _, call := range []func(context.Context, store.TaskOperation) error{
			ops.BeginTaskOperation, ops.DispatchTaskOperation, ops.FinishTaskOperation,
			func(ctx context.Context, op store.TaskOperation) error {
				return s.DeleteTask(store.WithTaskOperation(ctx, op), "", "task")
			},
		} {
			if err := call(ctx, op); err == nil || !strings.HasPrefix(err.Error(), "task operation:") {
				t.Fatalf("invalid operation: %v", err)
			}
		}
	}
}
