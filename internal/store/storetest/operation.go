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

// Package storetest has the tests that each store backend must pass.
package storetest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Backend is a store with task admission.
type Backend interface {
	store.Store
	store.SnapshotReserver
	store.TaskOperator
}

func task(name, uid string) *v1alpha1.Task {
	return &v1alpha1.Task{Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: name, Uid: uid}}
}

func operation(token string) store.TaskOperation {
	return store.TaskOperation{Atespace: "default", TaskName: "task", TaskUID: "uid", Token: token}
}

func create(token string) store.TaskOperation {
	op := operation(token)
	op.Absent, op.TaskUID = true, ""
	return op
}

func reservation() store.SnapshotReservation {
	return store.SnapshotReservation{
		Atespace: "default", TaskName: "task", TaskUID: "uid", OperationID: "capture", TagName: "tag", ActorUID: "actor",
		TemplateAtespace: "templates", TemplateName: "template", TemplateUID: "template-uid",
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func conflict(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, store.ErrTaskConflict) {
		t.Errorf("%s = %v; want ErrTaskConflict", what, err)
	}
}

// writes are the three task writes of the name "task".
func writes(s store.Store, uid string) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"SaveTask": func(ctx context.Context) error { return s.SaveTask(ctx, task("task", uid)) },
		"UpdateTaskStatus": func(ctx context.Context) error {
			return s.UpdateTaskStatus(ctx, "", "task", &v1alpha1.TaskStatus{Actor: "changed"})
		},
		"DeleteTask": func(ctx context.Context) error { return s.DeleteTask(ctx, "", "task") },
	}
}

// TaskOperations tests ordinary task admission. open returns two handles on one
// empty store.
func TaskOperations(t *testing.T, open func(t *testing.T) (a, b Backend)) {
	ctx := context.Background()

	t.Run("Validation", func(t *testing.T) {
		s, _ := open(t)
		for name, change := range map[string]func(*store.TaskOperation){
			"no atespace":     func(op *store.TaskOperation) { op.Atespace = "" },
			"no name":         func(op *store.TaskOperation) { op.TaskName = "" },
			"no token":        func(op *store.TaskOperation) { op.Token = "" },
			"NUL name":        func(op *store.TaskOperation) { op.TaskName = "\x00" },
			"bad UTF-8 token": func(op *store.TaskOperation) { op.Token = "\xff" },
			"NUL UID":         func(op *store.TaskOperation) { op.TaskUID = "\x00" },
			"absent with UID": func(op *store.TaskOperation) { op.Absent = true },
		} {
			op := operation("token")
			change(&op)
			calls := writes(s, "uid")
			calls["Begin"] = func(context.Context) error { return s.BeginTaskOperation(ctx, op) }
			calls["Dispatch"] = func(context.Context) error { return s.DispatchTaskOperation(ctx, op) }
			calls["Finish"] = func(context.Context) error { return s.FinishTaskOperation(ctx, op) }
			for call, run := range calls {
				if err := run(store.WithTaskOperation(ctx, op)); err == nil || !strings.HasPrefix(err.Error(), "task operation: ") {
					t.Errorf("%s with %s = %v; want a validation error", call, name, err)
				}
			}
		}
		if tasks, err := s.ListTasks(ctx, "", 0, 0); err != nil || len(tasks) != 0 {
			t.Errorf("tasks = %v, %v; want none", tasks, err)
		}
	})

	t.Run("Begin", func(t *testing.T) {
		s, other := open(t)
		present := create("present")
		present.Absent = false
		conflict(t, "Begin(present) on an absent name", s.BeginTaskOperation(ctx, present))
		must(t, s.BeginTaskOperation(ctx, create("a")))
		conflict(t, "a used token", other.BeginTaskOperation(ctx, create("a")))
		must(t, other.BeginTaskOperation(ctx, create("b")))
		conflict(t, "Dispatch of a superseded token", s.DispatchTaskOperation(ctx, create("a")))
		// Each Begin removes the admitted row before it, so the token is free.
		must(t, s.BeginTaskOperation(ctx, create("a")))
		must(t, s.BeginTaskOperation(ctx, create("b")))
		must(t, s.SaveTask(store.WithTaskOperation(ctx, create("b")), task("task", "uid")))
		conflict(t, "Dispatch after create", s.DispatchTaskOperation(ctx, create("b")))
		must(t, s.FinishTaskOperation(ctx, create("b")))

		wrong := operation("c")
		wrong.TaskUID = "other"
		conflict(t, "wrong UID", s.BeginTaskOperation(ctx, wrong))
		wrong.TaskUID = ""
		conflict(t, "no UID", s.BeginTaskOperation(ctx, wrong))
		conflict(t, "absent on a stored task", s.BeginTaskOperation(ctx, create("c")))
		deleting := task("task", "uid")
		deleting.Metadata.DeleteTime = timestamppb.Now()
		must(t, s.SaveTask(ctx, deleting))
		must(t, s.BeginTaskOperation(ctx, operation("c")))

		must(t, s.SaveTask(ctx, task("no-uid", "")))
		noUID := store.TaskOperation{Atespace: "default", TaskName: "no-uid", Token: "c"}
		must(t, s.BeginTaskOperation(ctx, noUID))
	})

	t.Run("Dispatch", func(t *testing.T) {
		s, other := open(t)
		must(t, s.SaveTask(ctx, task("task", "uid")))
		op := operation("owner")
		conflict(t, "Dispatch before Begin", s.DispatchTaskOperation(ctx, op))
		must(t, s.BeginTaskOperation(ctx, op))
		for name, change := range map[string]func(*store.TaskOperation){
			"atespace": func(op *store.TaskOperation) { op.Atespace = "other" },
			"name":     func(op *store.TaskOperation) { op.TaskName = "other" },
			"token":    func(op *store.TaskOperation) { op.Token = "other" },
			"UID":      func(op *store.TaskOperation) { op.TaskUID = "other" },
			"absent":   func(op *store.TaskOperation) { op.Absent, op.TaskUID = true, "" },
		} {
			wrong := op
			change(&wrong)
			conflict(t, "Dispatch with another "+name, s.DispatchTaskOperation(ctx, wrong))
		}
		must(t, s.DispatchTaskOperation(ctx, op))
		must(t, other.DispatchTaskOperation(ctx, op))
		must(t, other.BeginTaskOperation(ctx, operation("next")))
		conflict(t, "Dispatch after a new owner", s.DispatchTaskOperation(ctx, op))
		must(t, other.FinishTaskOperation(ctx, operation("next")))
		conflict(t, "Dispatch after the new owner finished", s.DispatchTaskOperation(ctx, op))
		conflict(t, "Dispatch of a finished token", s.DispatchTaskOperation(ctx, operation("next")))
	})

	t.Run("Writes", func(t *testing.T) {
		s, other := open(t)
		must(t, s.BeginTaskOperation(ctx, create("create")))
		for name, write := range writes(other, "uid") {
			conflict(t, "bare "+name+" on a held absent name", write(ctx))
		}
		held := store.WithTaskOperation(ctx, create("create"))
		must(t, s.DeleteTask(held, "", "task"))
		if err := s.UpdateTaskStatus(held, "", "task", &v1alpha1.TaskStatus{}); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("UpdateTaskStatus on an absent name = %v; want ErrNotFound", err)
		}
		must(t, s.DispatchTaskOperation(ctx, create("create")))
		must(t, s.SaveTask(held, task("task", "uid")))
		for name, write := range writes(s, "uid") {
			conflict(t, name+" after the create", write(held))
		}

		resume, remove := operation("resume"), operation("remove")
		must(t, s.BeginTaskOperation(ctx, resume))
		must(t, s.DispatchTaskOperation(ctx, resume))
		conflict(t, "SaveTask with a new UID", s.SaveTask(store.WithTaskOperation(ctx, resume), task("task", "new")))
		must(t, s.SaveTask(ctx, task("other", "uid")))
		conflict(t, "SaveTask of another name", s.SaveTask(store.WithTaskOperation(ctx, resume), task("other", "uid")))
		foreign := task("task", "uid")
		foreign.Metadata.Atespace = "foreign"
		must(t, other.SaveTask(ctx, foreign))
		replacement := proto.CloneOf(foreign)
		replacement.Status = &v1alpha1.TaskStatus{Actor: "changed"}
		conflict(t, "SaveTask in another atespace", other.SaveTask(store.WithTaskOperation(ctx, resume), replacement))
		got, err := other.GetTask(ctx, "foreign", "task")
		must(t, err)
		if !proto.Equal(got, foreign) {
			t.Errorf("foreign task = %v; want %v", got, foreign)
		}
		must(t, other.BeginTaskOperation(ctx, remove))
		deleting := task("task", "uid")
		deleting.Metadata.DeleteTime = timestamppb.Now()
		must(t, other.SaveTask(store.WithTaskOperation(ctx, remove), deleting))
		unchanged := func(want *v1alpha1.Task) {
			t.Helper()
			got, err := s.GetTask(ctx, "", "task")
			if err != nil || got.Metadata.Uid != want.Metadata.Uid || got.GetStatus().GetActor() != "" ||
				!proto.Equal(got.Metadata.DeleteTime, want.Metadata.DeleteTime) {
				t.Errorf("task = %v, %v; want %v", got, err, want)
			}
		}
		for _, token := range []store.TaskOperation{resume, operation("unknown")} {
			for name, write := range writes(s, "uid") {
				conflict(t, name+" of "+token.Token, write(store.WithTaskOperation(ctx, token)))
			}
		}
		for name, write := range writes(s, "uid") {
			conflict(t, "bare "+name, write(ctx))
		}
		unchanged(deleting)

		must(t, other.DeleteTask(store.WithTaskOperation(ctx, remove), "", "task"))
		must(t, other.FinishTaskOperation(ctx, remove))
		must(t, other.BeginTaskOperation(ctx, create("again")))
		must(t, other.SaveTask(store.WithTaskOperation(ctx, create("again")), task("task", "new")))
		must(t, other.FinishTaskOperation(ctx, create("again")))
		for name, write := range writes(s, "uid") {
			conflict(t, "stale "+name+" after recreation", write(store.WithTaskOperation(ctx, resume)))
		}
		unchanged(task("task", "new"))
		// The dispatched row of resume is not current, so it does not stop a bare write.
		must(t, s.UpdateTaskStatus(ctx, "", "task", &v1alpha1.TaskStatus{Actor: "bare"}))
	})

	t.Run("Reservation", func(t *testing.T) {
		s, other := open(t)
		if err := s.ReserveSnapshot(ctx, reservation()); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("ReserveSnapshot of an absent task = %v; want ErrNotFound", err)
		}
		must(t, s.SaveTask(ctx, task("task", "uid")))
		first, second := operation("first"), operation("second")
		must(t, s.BeginTaskOperation(ctx, first))
		conflict(t, "ReserveSnapshot with an admitted row", other.ReserveSnapshot(ctx, reservation()))
		must(t, s.DispatchTaskOperation(ctx, first))
		conflict(t, "ReserveSnapshot with a dispatched row", other.ReserveSnapshot(ctx, reservation()))
		must(t, other.BeginTaskOperation(ctx, second))
		must(t, other.DispatchTaskOperation(ctx, second))
		must(t, other.FinishTaskOperation(ctx, second))
		must(t, other.FinishTaskOperation(ctx, second))
		conflict(t, "ReserveSnapshot with a superseded row", other.ReserveSnapshot(ctx, reservation()))
		must(t, s.FinishTaskOperation(ctx, first))
		must(t, other.ReserveSnapshot(ctx, reservation()))
		conflict(t, "Begin with a reservation", s.BeginTaskOperation(ctx, first))
		must(t, other.AbortSnapshotReservation(ctx, "default", "task", "uid", "capture"))
		must(t, s.BeginTaskOperation(ctx, first))
	})

	t.Run("Keys", func(t *testing.T) {
		s, _ := open(t)
		for _, key := range [][2]string{{"a", "b/c"}, {"a/b", "c"}, {"a", "b:c"}, {"a:b", "c"}} {
			must(t, s.BeginTaskOperation(ctx, store.TaskOperation{Atespace: key[0], TaskName: key[1], Absent: true, Token: "same"}))
		}
	})

	t.Run("Canceled", func(t *testing.T) {
		s, _ := open(t)
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		op := create("op")
		for pass := range 2 {
			for name, call := range map[string]func(context.Context, store.TaskOperation) error{
				"Begin": s.BeginTaskOperation, "Dispatch": s.DispatchTaskOperation, "Finish": s.FinishTaskOperation,
			} {
				if err := call(canceled, op); !errors.Is(err, context.Canceled) {
					t.Errorf("%s = %v; want context.Canceled", name, err)
				}
			}
			if pass == 0 {
				must(t, s.BeginTaskOperation(ctx, op))
			} else {
				conflict(t, "Begin after canceled Finish", s.BeginTaskOperation(ctx, op))
			}
		}
		must(t, s.BeginTaskOperation(ctx, create("replacement")))
		must(t, s.BeginTaskOperation(ctx, op))
		must(t, s.DispatchTaskOperation(ctx, op))
	})

	t.Run("Race", func(t *testing.T) {
		a, b := open(t)
		race := func(x, y func() error) (error, error) {
			start, result := make(chan struct{}), make(chan error, 1)
			go func() {
				<-start
				result <- y()
			}()
			close(start)
			err := x()
			return err, <-result
		}
		oneWins := func(what string, x, y error) {
			t.Helper()
			if (x == nil) == (y == nil) || !errors.Is(errors.Join(x, y), store.ErrTaskConflict) {
				t.Fatalf("%s: %v, %v; want one success and one conflict", what, x, y)
			}
		}
		for round := range 50 {
			name := fmt.Sprint("task-", round)
			op := store.TaskOperation{Atespace: "default", TaskName: name, Absent: true, Token: "create"}
			x, y := race(func() error { return a.BeginTaskOperation(ctx, op) },
				func() error { return b.SaveTask(ctx, task(name, "uid")) })
			oneWins("Begin and a bare create", x, y)
			if x == nil {
				must(t, a.FinishTaskOperation(ctx, op))
				must(t, b.SaveTask(ctx, task(name, "uid")))
			}

			op.Absent, op.TaskUID, op.Token = false, "uid", "first"
			next := op
			next.Token = "second"
			x, y = race(func() error { return a.BeginTaskOperation(ctx, op) },
				func() error { return b.BeginTaskOperation(ctx, next) })
			must(t, errors.Join(x, y))
			x, y = race(func() error { return a.DispatchTaskOperation(ctx, op) },
				func() error { return b.DispatchTaskOperation(ctx, next) })
			oneWins("Dispatch of two owners", x, y)
			must(t, a.FinishTaskOperation(ctx, op))
			must(t, a.FinishTaskOperation(ctx, next))

			r := reservation()
			r.TaskName = name
			x, y = race(func() error { return a.BeginTaskOperation(ctx, op) },
				func() error { return b.ReserveSnapshot(ctx, r) })
			oneWins("Begin and ReserveSnapshot", x, y)
		}
	})
}
