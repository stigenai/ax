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
	"github.com/google/ax/internal/store/storetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestTaskOperations(t *testing.T) {
	storetest.TaskOperations(t, func(*testing.T) (storetest.Backend, storetest.Backend) {
		s := memory.NewStore()
		return s, s
	})
}

func TestTaskOperationCanceled(t *testing.T) {
	ctx := context.Background()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	s := memory.NewStore()
	op := store.TaskOperation{Atespace: "default", TaskName: "task", Absent: true, Token: "owner"}
	if err := s.BeginTaskOperation(canceled, op); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled begin: %v", err)
	}
	if err := s.BeginTaskOperation(ctx, op); err != nil {
		t.Fatal(err)
	}
	if err := s.DispatchTaskOperation(canceled, op); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled dispatch: %v", err)
	}
	if err := s.FinishTaskOperation(canceled, op); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled finish: %v", err)
	}
	if err := s.BeginTaskOperation(ctx, op); !errors.Is(err, store.ErrTaskConflict) {
		t.Fatalf("canceled finish removed the token: %v", err)
	}
	next := op
	next.Token = "next"
	if err := s.BeginTaskOperation(ctx, next); err != nil {
		t.Fatal(err)
	}
	if err := s.BeginTaskOperation(ctx, op); err != nil {
		t.Fatalf("canceled dispatch retained the superseded token: %v", err)
	}
}

func TestTaskOperationRejectsReplacement(t *testing.T) {
	ctx := context.Background()
	s := memory.NewStore()
	task := &v1alpha1.Task{Metadata: &v1alpha1.ObjectMeta{Name: "task", Uid: "original"}}
	if err := s.SaveTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	op := store.TaskOperation{Atespace: "default", TaskName: "task", TaskUID: "original", Token: "owner"}
	if err := s.BeginTaskOperation(ctx, op); err != nil {
		t.Fatal(err)
	}
	s.ReplaceTaskForTest("default", "task", &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "task", Uid: "replacement"},
	})
	changed := op
	changed.TaskUID = "replacement"
	if err := s.DispatchTaskOperation(ctx, changed); !errors.Is(err, store.ErrTaskConflict) {
		t.Errorf("dispatch with the replacement UID: %v", err)
	}
	if err := s.DeleteTask(store.WithTaskOperation(ctx, changed), "", "task"); !errors.Is(err, store.ErrTaskConflict) {
		t.Errorf("delete with the replacement UID: %v", err)
	}
	if err := s.DispatchTaskOperation(ctx, op); !errors.Is(err, store.ErrTaskConflict) {
		t.Errorf("dispatch after replacement: %v", err)
	}
	if err := s.SaveTask(store.WithTaskOperation(ctx, op), task); !errors.Is(err, store.ErrTaskConflict) {
		t.Errorf("save after replacement: %v", err)
	}
}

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

func TestTaskOperationDispatch(t *testing.T) {
	ctx := context.Background()
	s := memory.NewStore()
	task := &v1alpha1.Task{Metadata: &v1alpha1.ObjectMeta{Name: "task", Uid: "uid"}}
	if err := s.SaveTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	op := store.TaskOperation{Atespace: "default", TaskName: "task", TaskUID: "uid", Token: "owner"}
	if err := s.BeginTaskOperation(ctx, op); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*store.TaskOperation){
		"key":    func(other *store.TaskOperation) { other.TaskName = "other" },
		"token":  func(other *store.TaskOperation) { other.Token = "other" },
		"UID":    func(other *store.TaskOperation) { other.TaskUID = "other" },
		"absent": func(other *store.TaskOperation) { other.Absent, other.TaskUID = true, "" },
	} {
		t.Run(name, func(t *testing.T) {
			other := op
			change(&other)
			if err := s.DispatchTaskOperation(ctx, other); !errors.Is(err, store.ErrTaskConflict) {
				t.Fatalf("dispatch: got %v, want conflict", err)
			}
		})
	}
	for range 2 {
		if err := s.DispatchTaskOperation(ctx, op); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.FinishTaskOperation(ctx, op); err != nil {
		t.Fatal(err)
	}
	if err := s.DispatchTaskOperation(ctx, op); !errors.Is(err, store.ErrTaskConflict) {
		t.Fatalf("dispatch after finish: got %v, want conflict", err)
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

func TestTaskOperationReservationRace(t *testing.T) {
	ctx := context.Background()
	for range 50 {
		s := memory.NewStore()
		task := &v1alpha1.Task{Metadata: &v1alpha1.ObjectMeta{Name: "task", Uid: "uid"}}
		if err := s.SaveTask(ctx, task); err != nil {
			t.Fatal(err)
		}
		op := store.TaskOperation{Atespace: "default", TaskName: "task", TaskUID: "uid", Token: "op"}
		start := make(chan struct{})
		results := make(chan error, 2)
		go func() {
			<-start
			results <- s.BeginTaskOperation(ctx, op)
		}()
		go func() {
			<-start
			results <- s.ReserveSnapshot(ctx, claim("default", "task", "uid", "capture"))
		}()
		close(start)
		first, second := <-results, <-results
		if first != nil {
			first, second = second, first
		}
		if first != nil || !errors.Is(second, store.ErrTaskConflict) {
			t.Fatalf("Begin and ReserveSnapshot: got %v and %v, want one success and one conflict", first, second)
		}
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
		if first != nil {
			first, second = second, first
		}
		if first != nil || !errors.Is(second, store.ErrTaskConflict) {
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

func TestTaskOperationWrites(t *testing.T) {
	ctx := context.Background()
	s := memory.NewStore()
	var ops store.TaskOperator = s
	task := &v1alpha1.Task{Metadata: &v1alpha1.ObjectMeta{Name: "task", Uid: "old"}}
	if err := s.SaveTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	resume := store.TaskOperation{Atespace: "default", TaskName: "task", TaskUID: "old", Token: "resume"}
	remove := resume
	remove.Token = "delete"
	if err := ops.BeginTaskOperation(ctx, resume); err != nil {
		t.Fatal(err)
	}
	if err := ops.DispatchTaskOperation(ctx, resume); err != nil {
		t.Fatal(err)
	}
	if err := ops.BeginTaskOperation(ctx, remove); err != nil {
		t.Fatal(err)
	}
	deleting, err := s.GetTask(ctx, "", "task")
	if err != nil {
		t.Fatal(err)
	}
	deleting.Metadata.DeleteTime = timestamppb.Now()
	deleteCtx := store.WithTaskOperation(ctx, remove)
	if err := s.SaveTask(deleteCtx, deleting); err != nil {
		t.Fatal(err)
	}
	staleCtx := store.WithTaskOperation(ctx, resume)
	for _, write := range []func() error{
		func() error { return s.SaveTask(staleCtx, task) },
		func() error { return s.UpdateTaskStatus(staleCtx, "", "task", &v1alpha1.TaskStatus{}) },
	} {
		if err := write(); !errors.Is(err, store.ErrTaskConflict) {
			t.Fatalf("stale completion: %v", err)
		}
	}
	got, err := s.GetTask(ctx, "", "task")
	if err != nil || !got.GetMetadata().GetDeleteTime().AsTime().Equal(deleting.Metadata.DeleteTime.AsTime()) {
		t.Fatalf("delete time changed: %v, %v", got, err)
	}
	if err := s.DeleteTask(deleteCtx, "", "task"); err != nil {
		t.Fatal(err)
	}
	create := store.TaskOperation{Atespace: "default", TaskName: "task", Absent: true, Token: "create"}
	if err := ops.BeginTaskOperation(ctx, create); err != nil {
		t.Fatal(err)
	}
	task.Metadata.Uid = "new"
	if err := s.SaveTask(store.WithTaskOperation(ctx, create), task); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteTask(staleCtx, "", "task"); !errors.Is(err, store.ErrTaskConflict) {
		t.Fatalf("stale delete after recreation: %v", err)
	}
	got, err = s.GetTask(ctx, "", "task")
	if err != nil || got.GetMetadata().GetUid() != "new" {
		t.Fatalf("recreated task changed: %v, %v", got, err)
	}
}
