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
	"github.com/jackc/pgx/v5/pgconn"
)

func dispatchStores(t *testing.T) (*Store, *Store, storetest.SnapshotHarness) {
	t.Helper()
	a, b := snapshotStores(t)
	backend := func(s *Store) storetest.SnapshotBackend {
		d, ok := any(s).(storetest.SnapshotBackend)
		if !ok {
			t.Fatal("Store does not implement the snapshot dispatcher")
		}
		return d
	}
	first, second := backend(a), backend(b)
	h := storetest.SnapshotHarness{
		Rounds: 50,
		New: func(t *testing.T) (storetest.SnapshotBackend, storetest.SnapshotBackend) {
			execDispatch(t, a, "TRUNCATE tasks,task_operations,snapshot_operations")
			return first, second
		},
		SetPhase: func(t *testing.T, s storetest.SnapshotBackend, atespace, name, phase string) {
			_, err := any(s).(*Store).pool.Exec(t.Context(), `UPDATE tasks SET snapshot_reservation =
                jsonb_set(snapshot_reservation,'{Phase}',to_jsonb($3::text))
                WHERE atespace=$1 AND name=$2`, atespace, name, phase)
			if err != nil {
				t.Fatal(err)
			}
		},
	}
	return a, b, h
}

func execDispatch(t *testing.T, s *Store, query string) {
	t.Helper()
	if _, err := s.pool.Exec(t.Context(), query); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotDispatchCAS(t *testing.T) {
	_, _, h := dispatchStores(t)
	storetest.SnapshotDispatchCAS(t, h)
}

func TestSnapshotTagClaim(t *testing.T) {
	_, _, h := dispatchStores(t)
	storetest.SnapshotTagClaim(t, h)
}

func TestSnapshotProvenance(t *testing.T) {
	_, _, h := dispatchStores(t)
	storetest.SnapshotProvenance(t, h)
}

func dispatchRows(t *testing.T, s *Store) string {
	t.Helper()
	var rows string
	err := s.pool.QueryRow(t.Context(), `SELECT jsonb_build_array(
        (SELECT jsonb_agg(to_jsonb(x) ORDER BY atespace,name) FROM tasks x),
        (SELECT jsonb_agg(to_jsonb(x) ORDER BY atespace,tag_name) FROM snapshot_operations x)
    )::text`).Scan(&rows)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestSnapshotDispatchCorrupt(t *testing.T) {
	a, b, h := dispatchStores(t)
	execDispatch(t, a, "DROP TABLE snapshot_operations")
	if err := createSchema(t.Context(), a.pool); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql, message string
		want         error
	}{
		{`UPDATE tasks SET snapshot_reservation='null'`, "corrupt snapshot reservation", nil},
		{`UPDATE tasks SET snapshot_reservation=snapshot_reservation || '{"extra":""}'`, "corrupt snapshot reservation", nil},
		{`UPDATE tasks SET snapshot_reservation=snapshot_reservation || '{"phase":"suspend_intent"}'`, "corrupt snapshot reservation", nil},
		{`UPDATE tasks SET snapshot_reservation=snapshot_reservation - 'Phase'`, "corrupt snapshot reservation", nil},
		{`UPDATE tasks SET snapshot_reservation=snapshot_reservation || '{"TaskName":"other"}'`, "corrupt snapshot reservation", nil},
		{`UPDATE tasks SET snapshot_reservation=snapshot_reservation || '{"TaskUID":"other"}'`, "corrupt snapshot reservation", nil},
		{`UPDATE tasks SET snapshot_reservation=snapshot_reservation || '{"TaskUID":1}'`, "decoding snapshot reservation", nil},
		{`UPDATE tasks SET data=jsonb_set(data,'{metadata,uid}','"other"')`, "corrupt snapshot reservation", nil},
		{`UPDATE tasks SET data='"invalid"'`, "unmarshaling task", nil},
		{`UPDATE tasks SET data=jsonb_set(data,'{metadata,deleteTime}','"2026-12-31T00:00:00Z"')`, "", store.ErrTaskConflict},
		{`DELETE FROM tasks`, "", store.ErrNotFound},
		{`UPDATE snapshot_operations SET phase='suspended'`, "", store.ErrTaskConflict},
	} {
		t.Run(c.sql, func(t *testing.T) {
			f := h.InPhase(t, store.SnapshotPhaseSuspendIntent)
			tr := f.Transition(t, 1)
			execDispatch(t, a, c.sql)
			before := dispatchRows(t, b)
			got, err := f.A.TransitionSnapshot(t.Context(), tr)
			if got != (store.SnapshotRecord{}) || err == nil || (c.want != nil && !errors.Is(err, c.want)) ||
				(c.want == nil && (!strings.Contains(err.Error(), c.message) || errors.Is(err, store.ErrTaskConflict) || errors.Is(err, store.ErrNotFound))) {
				t.Fatalf("transition: %+v, %v; want %s %v", got, err, c.message, c.want)
			}
			if dispatchRows(t, b) != before {
				t.Fatal("corrupt state changed")
			}
		})
	}
	for _, col := range []string{"atespace", "tag_name", "task_name", "task_uid", "operation_id", "actor_uid", "template_atespace", "template_name", "template_uid", "actor_name"} {
		t.Run(col, func(t *testing.T) {
			f := h.InPhase(t, store.SnapshotPhaseSuspendIntent)
			tr := f.Transition(t, 1)
			_, err := a.pool.Exec(t.Context(), "UPDATE snapshot_operations SET "+col+"=''")
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "23514" {
				t.Fatalf("empty value: %v", err)
			}
			if col == "actor_name" {
				return
			}
			execDispatch(t, a, "UPDATE snapshot_operations SET "+col+"='other'")
			before := dispatchRows(t, b)
			got, err := f.A.TransitionSnapshot(t.Context(), tr)
			if got != (store.SnapshotRecord{}) || !errors.Is(err, store.ErrTaskConflict) || dispatchRows(t, b) != before {
				t.Fatalf("corrupt identity transition: %+v, %v", got, err)
			}
		})
	}
	h.InPhase(t, store.SnapshotPhaseSuspendIntent)
	for _, clause := range []string{"phase=''", "phase='reserved'", "phase='unknown'", "tag_uid='other'", "phase='succeeded', create_attempt_id='attempt'", "suspend_attempt_id='attempt'", "create_attempt_id='attempt'", "phase='suspend_dispatched'", "phase='suspended', create_attempt_id='attempt'", "phase='create_dispatched'", "phase='succeeded', tag_uid='tag-uid'"} {
		_, err := a.pool.Exec(t.Context(), "UPDATE snapshot_operations SET "+clause)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23514" {
			t.Errorf("%s: %v; want SQLSTATE 23514", clause, err)
		}
	}
}

func TestSnapshotDispatchFailure(t *testing.T) {
	a, b, h := dispatchStores(t)
	inject(t, a, `CREATE OR REPLACE FUNCTION fail_snapshot_dispatch() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'snapshot dispatch fault' USING ERRCODE = 'AX001'; END; $$`,
		"DROP FUNCTION fail_snapshot_dispatch()")
	for _, i := range []int{0, 1, 5} {
		edge := storetest.SnapshotEdges[i]
		t.Run(edge.To, func(t *testing.T) {
			for _, fault := range []struct{ name, sql, undo, message string }{
				{"task write", "CREATE TRIGGER snapshot_fault BEFORE UPDATE ON tasks FOR EACH ROW EXECUTE FUNCTION fail_snapshot_dispatch()",
					"DROP TRIGGER snapshot_fault ON tasks", "saving snapshot reservation:"},
				{"record write", "CREATE TRIGGER snapshot_fault BEFORE INSERT OR UPDATE ON snapshot_operations FOR EACH ROW EXECUTE FUNCTION fail_snapshot_dispatch()",
					"DROP TRIGGER snapshot_fault ON snapshot_operations", "saving snapshot record:"},
				{"commit", "CREATE CONSTRAINT TRIGGER snapshot_fault AFTER INSERT OR UPDATE ON snapshot_operations DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_snapshot_dispatch()",
					"DROP TRIGGER snapshot_fault ON snapshot_operations", "SQLSTATE AX001"},
				{"task read", "ALTER TABLE tasks RENAME COLUMN snapshot_reservation TO hidden_reservation",
					"ALTER TABLE tasks RENAME COLUMN hidden_reservation TO snapshot_reservation", "getting task:"},
				{"record read", "ALTER TABLE snapshot_operations RENAME COLUMN tag_uid TO hidden_tag_uid",
					"ALTER TABLE snapshot_operations RENAME COLUMN hidden_tag_uid TO tag_uid", "getting snapshot record:"},
			} {
				t.Run(fault.name, func(t *testing.T) {
					f := h.InPhase(t, edge.From)
					tr := f.Transition(t, i)
					before := dispatchRows(t, b)
					t.Run("fault", func(t *testing.T) {
						inject(t, a, fault.sql, fault.undo)
						got, err := f.A.TransitionSnapshot(t.Context(), tr)
						if got != (store.SnapshotRecord{}) || err == nil || !strings.Contains(err.Error(), fault.message) {
							t.Fatalf("transition: %+v, %v; want %s", got, err, fault.message)
						}
						if fault.name == "record read" {
							got, err = f.B.GetSnapshotRecord(t.Context(), "default", "tag")
							if got != (store.SnapshotRecord{}) || err == nil || !strings.Contains(err.Error(), fault.message) {
								t.Fatalf("get record: %+v, %v", got, err)
							}
						}
						if !strings.HasSuffix(fault.name, " read") && dispatchRows(t, b) != before {
							t.Fatal("fault changed the rows")
						}
					})
					if dispatchRows(t, b) != before {
						t.Fatal("fault changed the rows")
					}
					if _, err := f.A.TransitionSnapshot(t.Context(), tr); err != nil {
						t.Fatalf("retry: %v", err)
					}
				})
			}
		})
	}
}

func TestSnapshotDispatchLock(t *testing.T) {
	a, b, h := dispatchStores(t)
	for _, mode := range []string{"task", "record", "insert", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			phase, edge := store.SnapshotPhaseSuspendIntent, 1
			if mode == "insert" {
				phase, edge = store.SnapshotPhaseReserved, 0
			}
			f := h.InPhase(t, phase)
			tr := f.Transition(t, edge)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			tx, err := a.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(context.Background()) }()
			var pid int
			if err := tx.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "task", "deadline":
				_, _, err = lockTask(ctx, tx, "default", "task")
			case "record":
				_, err = tx.Exec(ctx, "UPDATE snapshot_operations SET operation_id='other'")
			case "insert":
				_, err = tx.Exec(ctx, `INSERT INTO snapshot_operations VALUES
                   ('default','tag','other','other','other','actor','default','template','template','suspend_intent','other','','','')`)
			}
			if err != nil {
				t.Fatal(err)
			}
			before := dispatchRows(t, b)
			callCtx := ctx
			if mode == "deadline" {
				var stop context.CancelFunc
				callCtx, stop = context.WithTimeout(ctx, 2*time.Second)
				defer stop()
			}
			result := make(chan error, 1)
			go func() {
				got, err := f.B.TransitionSnapshot(callCtx, tr)
				if err != nil && got != (store.SnapshotRecord{}) {
					t.Error("blocked transition returned a record")
				}
				result <- err
			}()
			for {
				var waiting bool
				err := a.pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))`, pid).Scan(&waiting)
				if err != nil {
					t.Fatal(err)
				}
				if waiting {
					break
				}
				select {
				case err := <-result:
					t.Fatalf("transition returned before it waited: %v", err)
				case <-time.After(10 * time.Millisecond):
				}
			}
			if mode == "deadline" {
				if err := <-result; !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("wait: %v", err)
				}
				if dispatchRows(t, b) != before {
					t.Fatal("deadline changed the rows")
				}
				return
			}
			if mode == "task" {
				if _, err := a.pool.Exec(ctx, "SELECT FROM snapshot_operations FOR UPDATE NOWAIT"); err != nil {
					t.Fatal(err)
				}
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			err = <-result
			if mode == "task" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if !errors.Is(err, store.ErrTaskConflict) {
				t.Fatalf("transition after competing commit: %v", err)
			}
			held, err := f.B.GetSnapshotReservation(ctx, "default", "task")
			if err != nil || held != tr.From {
				t.Fatalf("reservation after conflict: %+v, %v", held, err)
			}
			got, err := f.B.GetSnapshotRecord(ctx, "default", "tag")
			if err != nil || got.OperationID != "other" || got.Phase != store.SnapshotPhaseSuspendIntent {
				t.Fatalf("record after conflict: %+v, %v", got, err)
			}
		})
	}
}

func TestSnapshotDispatchMigration(t *testing.T) {
	a, b, h := dispatchStores(t)
	f := h.InPhase(t, store.SnapshotPhaseReserved)
	saveTasks(t, a, snapshotTask("default", "other", "uid-2"))
	if err := a.BeginTaskOperation(t.Context(), store.TaskOperation{Atespace: "default", TaskName: "other", TaskUID: "uid-2", Token: "token"}); err != nil {
		t.Fatal(err)
	}
	read := func() string {
		t.Helper()
		var rows string
		err := b.pool.QueryRow(t.Context(), `SELECT jsonb_build_array(
          (SELECT jsonb_agg(to_jsonb(x) ORDER BY atespace,name) FROM tasks x),
          (SELECT jsonb_agg(to_jsonb(x) ORDER BY atespace,name,token) FROM task_operations x))::text`).Scan(&rows)
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}
	before := read()
	execDispatch(t, a, "DROP TABLE snapshot_operations")
	for range 2 {
		if err := createSchema(t.Context(), a.pool); err != nil {
			t.Fatal(err)
		}
		if read() != before {
			t.Fatal("migration changed the existing rows")
		}
	}
	for _, i := range []int{0, 1, 3, 4, 5} {
		if _, err := f.A.TransitionSnapshot(t.Context(), f.Transition(t, i)); err != nil {
			t.Fatal(err)
		}
	}
	before = dispatchRows(t, b)
	if err := createSchema(t.Context(), a.pool); err != nil {
		t.Fatal(err)
	}
	if dispatchRows(t, b) != before {
		t.Fatal("schema start changed the snapshot record")
	}
}

func TestSnapshotDispatchRestart(t *testing.T) {
	for _, phase := range []struct {
		name string
		path []int
		next int
	}{
		{store.SnapshotPhaseReserved, nil, 0},
		{store.SnapshotPhaseSuspendIntent, []int{0}, 1},
		{store.SnapshotPhaseSuspendDispatched, []int{0, 1}, 3},
		{store.SnapshotPhaseSuspended, []int{0, 1, 3}, 4},
		{store.SnapshotPhaseCreateDispatched, []int{0, 1, 3, 4}, 5},
		{store.SnapshotPhaseSucceeded, []int{0, 1, 3, 4, 5}, -1},
		{store.SnapshotPhaseFailed, []int{0, 1, 3, 4, 7}, -1},
	} {
		t.Run(phase.name, func(t *testing.T) {
			a, b, h := dispatchStores(t)
			f := h.InPhase(t, store.SnapshotPhaseReserved)
			reserved, err := f.A.GetSnapshotReservation(t.Context(), "default", "task")
			if err != nil {
				t.Fatal(err)
			}
			var last store.SnapshotTransition
			var record store.SnapshotRecord
			for _, i := range phase.path {
				last = f.Transition(t, i)
				record, err = f.A.TransitionSnapshot(t.Context(), last)
				if err != nil {
					t.Fatal(err)
				}
			}
			before := dispatchRows(t, b)
			_ = a.Close()
			_ = b.Close()
			handles := []*Store{reopen(t), reopen(t)}
			for _, s := range handles {
				d := any(s).(storetest.SnapshotBackend)
				r, readErr := d.GetSnapshotRecord(t.Context(), "default", "tag")
				held, heldErr := d.GetSnapshotReservation(t.Context(), "default", "task")
				wantHeld, wantRecord := error(nil), error(nil)
				expected := record.SnapshotReservation
				if len(phase.path) == 0 {
					expected, wantRecord = reserved, store.ErrNotFound
				}
				if phase.next < 0 {
					expected, wantHeld = store.SnapshotReservation{}, store.ErrNotFound
				}
				if r != record || !errors.Is(readErr, wantRecord) || held != expected || !errors.Is(heldErr, wantHeld) {
					t.Fatalf("restart state: record %+v (%v), reservation %+v (%v)", r, readErr, held, heldErr)
				}
				if len(phase.path) == 0 {
					err = d.ReserveSnapshot(t.Context(), reserved)
					if !errors.Is(err, store.ErrTaskConflict) {
						t.Fatalf("reserve replay: %v", err)
					}
				} else {
					got, err := d.TransitionSnapshot(t.Context(), last)
					want := store.ErrTaskConflict
					if phase.next < 0 {
						want = store.ErrNotFound
					}
					if got != (store.SnapshotRecord{}) || !errors.Is(err, want) {
						t.Fatalf("replay: %+v, %v", got, err)
					}
				}
				if dispatchRows(t, s) != before {
					t.Fatal("restart or replay changed the rows")
				}
			}
			if phase.next >= 0 {
				f = storetest.SnapshotFixture{A: any(handles[0]).(storetest.SnapshotBackend), B: any(handles[1]).(storetest.SnapshotBackend)}
				tr := f.Transition(t, phase.next)
				result := make(chan error, 2)
				for _, d := range []storetest.SnapshotBackend{f.A, f.B} {
					go func() { _, err := d.TransitionSnapshot(t.Context(), tr); result <- err }()
				}
				x, y := <-result, <-result
				if x != nil {
					x, y = y, x
				}
				if x != nil || !(errors.Is(y, store.ErrTaskConflict) || errors.Is(y, store.ErrNotFound)) {
					t.Fatalf("next edge: %v, %v; want one winner", x, y)
				}
				return
			}
			if err := handles[0].DeleteTask(t.Context(), "default", "task"); err != nil {
				t.Fatal(err)
			}
			saveTasks(t, handles[0], snapshotTask("default", "task", "uid-new"))
			for _, s := range handles {
				_ = s.Close()
			}
			got, err := any(reopen(t)).(storetest.SnapshotBackend).GetSnapshotRecord(t.Context(), "default", "tag")
			if got != record || err != nil {
				t.Fatalf("provenance after restart: %+v, %v", got, err)
			}
		})
	}
}
