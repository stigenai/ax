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

package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/storetest"
	"google.golang.org/protobuf/proto"
)

func TestTaskOperations(t *testing.T) {
	storetest.TaskOperations(t, func(t *testing.T) (storetest.Backend, storetest.Backend) {
		return snapshotStores(t)
	})
}

func taskOperation(token string) store.TaskOperation {
	return store.TaskOperation{Atespace: "default", TaskName: "task", TaskUID: "uid-1", Token: token}
}

// operationRows returns "token/phase/current" of each row of the task "task".
func operationRows(t *testing.T, s *Store) string {
	t.Helper()
	var rows string
	if err := s.pool.QueryRow(context.Background(), `
		SELECT coalesce(string_agg(token || '/' || phase || '/' || current, ' ' ORDER BY token), '')
		FROM task_operations WHERE atespace = 'default' AND name = 'task'`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestTaskOperationRestart(t *testing.T) {
	ctx := t.Context()
	s := openTest(t, Options{LockTTL: 50 * time.Millisecond})
	saveTasks(t, s, snapshotTask("default", "task", "uid-1"))
	old := taskOperation("old")
	if err := errors.Join(s.BeginTaskOperation(ctx, old), s.DispatchTaskOperation(ctx, old)); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	time.Sleep(200 * time.Millisecond)

	s = reopen(t)
	if got := operationRows(t, s); got != "old/dispatched/true" {
		t.Fatalf("rows after restart = %q", got)
	}
	if err := s.BeginTaskOperation(ctx, taskOperation("new")); err != nil {
		t.Fatal(err)
	}
	for name, err := range map[string]error{
		"dispatch": s.DispatchTaskOperation(ctx, old),
		"write":    s.DeleteTask(store.WithTaskOperation(ctx, old), "", "task"),
		"reserve":  s.ReserveSnapshot(ctx, claim("default", "task", "uid-1", "op")),
	} {
		if !errors.Is(err, store.ErrTaskConflict) {
			t.Errorf("%s = %v; want ErrTaskConflict", name, err)
		}
	}
	if got := operationRows(t, s); got != "new/admitted/true old/dispatched/false" {
		t.Errorf("rows = %q", got)
	}
}

// The raw replacement is the only way to reach the stored-task check while a
// token is current.
func TestTaskOperationReplacedTask(t *testing.T) {
	ctx := t.Context()
	s := openTest(t, Options{})
	saveTasks(t, s, snapshotTask("default", "task", "uid-1"))
	op := taskOperation("op")
	if err := s.BeginTaskOperation(ctx, op); err != nil {
		t.Fatal(err)
	}
	changed, absent := op, op
	changed.TaskUID = "uid-2"
	absent.Absent, absent.TaskUID = true, ""
	for _, tc := range []struct {
		data, want string
		op         store.TaskOperation
	}{
		{`jsonb_set(data, '{metadata,uid}', '"uid-2"')`, store.ErrTaskConflict.Error(), op},
		// The operation agrees with the new task, but not with the row of its token.
		{`data`, store.ErrTaskConflict.Error(), changed},
		{`'{"metadata": 1}'`, "unmarshaling task", op},
	} {
		if _, err := s.pool.Exec(ctx, `UPDATE tasks SET data = `+tc.data); err != nil {
			t.Fatal(err)
		}
		for name, err := range map[string]error{
			"dispatch": s.DispatchTaskOperation(ctx, tc.op),
			"write":    s.DeleteTask(store.WithTaskOperation(ctx, tc.op), "", "task"),
		} {
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%s = %v; want %q", name, err, tc.want)
			}
		}
	}
	if got := operationRows(t, s); got != "op/admitted/true" {
		t.Errorf("rows = %q", got)
	}
	// A bare write does not read the stored data, so it can repair a bad row.
	if err := s.FinishTaskOperation(ctx, op); err != nil {
		t.Error(err)
	}
	if err := s.DeleteTask(ctx, "", "task"); err != nil {
		t.Error(err)
	}

	noUID := op
	noUID.TaskUID = ""
	saveTasks(t, s, snapshotTask("default", "task", ""))
	if err := s.BeginTaskOperation(ctx, noUID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, `DELETE FROM tasks`); err != nil {
		t.Fatal(err)
	}
	if err := s.DispatchTaskOperation(ctx, absent); !errors.Is(err, store.ErrTaskConflict) {
		t.Errorf("absent dispatch = %v; want ErrTaskConflict", err)
	}
}

func TestTaskOperationKeyLock(t *testing.T) {
	ctx := t.Context()
	s := openTest(t, Options{})
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, _, err := lockTask(ctx, tx, "default", "task"); err == nil {
		t.Fatal("the task exists")
	}
	op := store.TaskOperation{Atespace: "default", TaskName: "task", Absent: true, Token: "op"}
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	if err := s.BeginTaskOperation(short, op); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Begin with a held key = %v; want context.DeadlineExceeded", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.BeginTaskOperation(ctx, op); err != nil {
		t.Error(err)
	}
}

func TestTaskOperationFailure(t *testing.T) {
	ctx := t.Context()
	s := openTest(t, Options{})
	saveTasks(t, s, snapshotTask("default", "task", "uid-1"))
	op := taskOperation("op")
	if err := s.BeginTaskOperation(ctx, op); err != nil {
		t.Fatal(err)
	}
	calls := func() map[string]error {
		held := store.WithTaskOperation(ctx, op)
		return map[string]error{
			"begin":     s.BeginTaskOperation(ctx, taskOperation("next")),
			"dispatch":  s.DispatchTaskOperation(ctx, op),
			"finish":    s.FinishTaskOperation(ctx, op),
			"write":     s.DeleteTask(held, "", "task"),
			"bare save": s.SaveTask(ctx, snapshotTask("default", "task", "uid-1")),
			"reserve":   s.ReserveSnapshot(ctx, claim("default", "task", "uid-1", "op")),
		}
	}
	fail := func(t *testing.T, statement, undo, want string) {
		inject(t, s, statement, undo)
		for name, err := range calls() {
			expected := want
			if name == "finish" && want == "getting task operations:" {
				expected = "finishing task operation:"
			}
			if err == nil || !strings.Contains(err.Error(), expected) {
				t.Errorf("%s = %v; want %q", name, err, expected)
			}
		}
	}
	t.Run("tasks", func(t *testing.T) {
		fail(t, `ALTER TABLE tasks RENAME snapshot_reservation TO gone`, `ALTER TABLE tasks RENAME gone TO snapshot_reservation`, "getting task:")
	})
	t.Run("operations", func(t *testing.T) {
		fail(t, `ALTER TABLE task_operations RENAME name TO gone`, `ALTER TABLE task_operations RENAME gone TO name`, "getting task operations:")
	})
	for _, tc := range []struct {
		name, ddl, undo, want string
		call                  func() error
	}{
		{"insert", `ALTER TABLE task_operations ADD CONSTRAINT reject_insert CHECK (token <> 'next')`,
			`ALTER TABLE task_operations DROP CONSTRAINT reject_insert`, "saving task operation:",
			func() error { return s.BeginTaskOperation(ctx, taskOperation("next")) }},
		{"dispatch", `ALTER TABLE task_operations ADD CONSTRAINT reject_dispatch CHECK (phase <> 'dispatched')`,
			`ALTER TABLE task_operations DROP CONSTRAINT reject_dispatch`, "dispatching task operation:",
			func() error { return s.DispatchTaskOperation(ctx, op) }},
		{"save", `ALTER TABLE tasks ADD CONSTRAINT reject_save CHECK (name <> 'task') NOT VALID`,
			`ALTER TABLE tasks DROP CONSTRAINT reject_save`, "saving task:",
			func() error {
				return s.SaveTask(store.WithTaskOperation(ctx, op), snapshotTask("default", "task", "uid-1"))
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inject(t, s, tc.ddl, tc.undo)
			if err := tc.call(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v; want %q", err, tc.want)
			}
		})
	}
	t.Run("delete", func(t *testing.T) {
		inject(t, s, `CREATE FUNCTION reject_delete() RETURNS trigger LANGUAGE plpgsql
			AS $$ BEGIN RAISE EXCEPTION 'delete rejected'; END; $$`,
			`DROP FUNCTION reject_delete()`)
		inject(t, s, `CREATE TRIGGER reject_delete BEFORE DELETE ON task_operations
			FOR EACH ROW EXECUTE FUNCTION reject_delete()`,
			`DROP TRIGGER reject_delete ON task_operations`)
		if err := s.BeginTaskOperation(ctx, taskOperation("next")); err == nil || !strings.Contains(err.Error(), "removing admitted task operations:") {
			t.Errorf("Begin = %v; want removal error", err)
		}
		if err := s.FinishTaskOperation(ctx, op); err == nil || !strings.Contains(err.Error(), "finishing task operation:") {
			t.Errorf("Finish = %v; want finish error", err)
		}
	})
	if got := operationRows(t, s); got != "op/admitted/true" {
		t.Errorf("rows = %q; want no change", got)
	}
	if len(listed(t, s)) != 1 {
		t.Error("the task is gone")
	}
	if err := s.DispatchTaskOperation(ctx, op); err != nil {
		t.Fatal(err)
	}
	t.Run("supersede", func(t *testing.T) {
		inject(t, s, `ALTER TABLE task_operations ADD CONSTRAINT reject_supersede CHECK (current)`,
			`ALTER TABLE task_operations DROP CONSTRAINT reject_supersede`)
		if err := s.BeginTaskOperation(ctx, taskOperation("next")); err == nil || !strings.Contains(err.Error(), "superseding task operation:") {
			t.Errorf("Begin = %v; want supersede error", err)
		}
	})
	if got := operationRows(t, s); got != "op/dispatched/true" {
		t.Errorf("rows = %q; want no change after dispatch", got)
	}
}

func TestTaskOperationSaveMarshalFailure(t *testing.T) {
	ctx := t.Context()
	s := openTest(t, Options{})
	original := snapshotTask("default", "task", "uid-1")
	saveTasks(t, s, original)
	op := taskOperation("op")
	if err := s.BeginTaskOperation(ctx, op); err != nil {
		t.Fatal(err)
	}
	invalid := snapshotTask("default", "task", "uid-1")
	invalid.Kind = "\xff"
	if err := s.SaveTask(store.WithTaskOperation(ctx, op), invalid); err == nil || !strings.Contains(err.Error(), "marshaling task:") {
		t.Errorf("SaveTask = %v; want a marshal error", err)
	}
	got, err := s.GetTask(ctx, "", "task")
	if err != nil || !proto.Equal(got, original) {
		t.Errorf("GetTask = %v, %v; want %v", got, err, original)
	}
}
