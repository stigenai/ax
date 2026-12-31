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
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// snapshotStores returns two stores with separate pools on one empty database.
func snapshotStores(t *testing.T) (*Store, *Store) {
	t.Helper()
	a := openTest(t, Options{})
	return a, reopen(t)
}

// reopen opens another pool and keeps the data.
func reopen(t *testing.T) *Store {
	t.Helper()
	s, err := Open(t.Context(), testURL(t), Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func reserver(t *testing.T, s *Store) store.SnapshotReserver {
	t.Helper()
	r, ok := any(s).(store.SnapshotReserver)
	if !ok {
		t.Fatal("Store does not implement store.SnapshotReserver")
	}
	return r
}

func snapshotTask(atespace, name, uid string) *v1alpha1.Task {
	return &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: atespace, Name: name, Uid: uid},
		Spec:     &v1alpha1.TaskSpec{Workspace: &v1alpha1.WorkspaceRef{Name: "ws"}},
		Status:   &v1alpha1.TaskStatus{Actor: "actor-1"},
	}
}

func claim(atespace, name, uid, op string) store.SnapshotReservation {
	return store.SnapshotReservation{
		Atespace: atespace, TaskName: name, TaskUID: uid, OperationID: op,
		TagName: "tag", ActorUID: "actor-uid",
		TemplateAtespace: "templates", TemplateName: "template", TemplateUID: "template-uid",
	}
}

func saveTasks(t *testing.T, s *Store, tasks ...*v1alpha1.Task) {
	t.Helper()
	for _, task := range tasks {
		if err := s.SaveTask(t.Context(), task); err != nil {
			t.Fatalf("SaveTask: %v", err)
		}
	}
}

func assertNoClaim(t *testing.T, s *Store, atespace, name string) {
	t.Helper()
	if got, err := reserver(t, s).GetSnapshotReservation(t.Context(), atespace, name); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetSnapshotReservation(%q, %q) = %+v, %v; want ErrNotFound", atespace, name, got, err)
	}
}

func assertClaim(t *testing.T, s *Store, want store.SnapshotReservation) {
	t.Helper()
	want.Phase = store.SnapshotPhaseReserved
	got, err := reserver(t, s).GetSnapshotReservation(t.Context(), want.Atespace, want.TaskName)
	if err != nil || got != want {
		t.Fatalf("GetSnapshotReservation = %+v, %v; want %+v", got, err, want)
	}
}

func isValidationError(err error) bool {
	if err == nil {
		return false
	}
	for _, prefix := range []string{"snapshot reservation: ", "snapshot abort: ", "corrupt snapshot reservation", "decoding snapshot reservation: "} {
		if strings.HasPrefix(err.Error(), prefix) {
			return true
		}
	}
	return false
}

// listed returns all that a task write can change, in list order.
func listed(t *testing.T, s *Store) []*v1alpha1.Task {
	t.Helper()
	tasks, err := s.ListTasks(t.Context(), "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return tasks
}

func assertListed(t *testing.T, s *Store, want []*v1alpha1.Task) {
	t.Helper()
	got := listed(t, s)
	if len(got) != len(want) {
		t.Fatalf("tasks = %v; want %v", got, want)
	}
	for i := range got {
		if !proto.Equal(got[i], want[i]) {
			t.Errorf("task %d = %v; want %v", i, got[i], want[i])
		}
	}
}

// taskWrites are all the writes of the task "task" with UID "uid-1".
func taskWrites(s *Store, atespace string) map[string]func(context.Context) error {
	save := func(change func(*v1alpha1.Task)) func(context.Context) error {
		return func(ctx context.Context) error {
			task := snapshotTask(atespace, "task", "uid-1")
			change(task)
			return s.SaveTask(ctx, task)
		}
	}
	status := func(st *v1alpha1.TaskStatus) func(context.Context) error {
		return func(ctx context.Context) error { return s.UpdateTaskStatus(ctx, atespace, "task", st) }
	}
	return map[string]func(context.Context) error{
		"identical save": save(func(*v1alpha1.Task) {}),
		"new UID":        save(func(task *v1alpha1.Task) { task.Metadata.Uid = "uid-2" }),
		"delete mark":    save(func(task *v1alpha1.Task) { task.Metadata.DeleteTime = timestamppb.Now() }),
		"changed status": status(&v1alpha1.TaskStatus{Actor: "actor-2"}),
		"empty status":   status(&v1alpha1.TaskStatus{}),
		"removal":        func(ctx context.Context) error { return s.DeleteTask(ctx, atespace, "task") },
	}
}

func TestSnapshotReservation(t *testing.T) {
	ctx := t.Context()
	s, other := snapshotStores(t)
	r := reserver(t, s)
	deleting := snapshotTask("default", "deleting", "uid-d")
	deleting.Metadata.DeleteTime = timestamppb.Now()
	saveTasks(t, s,
		snapshotTask("default", "task", "uid-1"),
		snapshotTask("default", "no-uid", ""),
		deleting,
	)

	omit := map[string]func(*store.SnapshotReservation){
		"atespace":          func(c *store.SnapshotReservation) { c.Atespace = "" },
		"task name":         func(c *store.SnapshotReservation) { c.TaskName = "" },
		"task UID":          func(c *store.SnapshotReservation) { c.TaskUID = "" },
		"operation ID":      func(c *store.SnapshotReservation) { c.OperationID = "" },
		"tag name":          func(c *store.SnapshotReservation) { c.TagName = "" },
		"actor UID":         func(c *store.SnapshotReservation) { c.ActorUID = "" },
		"template atespace": func(c *store.SnapshotReservation) { c.TemplateAtespace = "" },
		"template name":     func(c *store.SnapshotReservation) { c.TemplateName = "" },
		"template UID":      func(c *store.SnapshotReservation) { c.TemplateUID = "" },
		// JSON changes invalid UTF-8, and jsonb cannot hold a NUL.
		"valid UTF-8": func(c *store.SnapshotReservation) { c.TagName = "tag\xff" },
		"NUL":         func(c *store.SnapshotReservation) { c.OperationID = "op\x00id" },
	}
	for field, clear := range omit {
		c := claim("default", "task", "uid-1", "op")
		clear(&c)
		if err := r.ReserveSnapshot(ctx, c); !isValidationError(err) {
			t.Errorf("ReserveSnapshot without %s = %v; want a validation error", field, err)
		}
		assertNoClaim(t, other, "default", "task")
	}

	for name, tc := range map[string]struct {
		claim store.SnapshotReservation
		want  error
	}{
		"absent task":      {claim("default", "absent", "uid-1", "op"), store.ErrNotFound},
		"other atespace":   {claim("other", "task", "uid-1", "op"), store.ErrNotFound},
		"UID mismatch":     {claim("default", "task", "uid-2", "op"), store.ErrTaskConflict},
		"empty stored UID": {claim("default", "no-uid", "uid-1", "op"), store.ErrTaskConflict},
		"delete time":      {claim("default", "deleting", "uid-d", "op"), store.ErrTaskConflict},
	} {
		if err := r.ReserveSnapshot(ctx, tc.claim); !errors.Is(err, tc.want) {
			t.Errorf("%s: ReserveSnapshot = %v; want %v", name, err, tc.want)
		}
		assertNoClaim(t, other, tc.claim.Atespace, tc.claim.TaskName)
	}

	first := claim("default", "task", "uid-1", "op-1")
	first.Phase = "caller value"
	// Each permitted identity returns with the same bytes.
	first.OperationID, first.TagName = "op <&>\"\\\u2028\x01", "tag é 😀 \ufffd"
	if err := r.ReserveSnapshot(ctx, first); err != nil {
		t.Fatal(err)
	}
	assertNoClaim(t, other, "default\x00", "task")
	assertNoClaim(t, other, "default", "task\xff")
	got, err := r.GetSnapshotReservation(ctx, "", "task")
	if err != nil {
		t.Fatal(err)
	}
	got.TagName = "changed copy"
	for _, second := range []store.SnapshotReservation{first, claim("default", "task", "uid-1", "op-2")} {
		if err := reserver(t, other).ReserveSnapshot(ctx, second); !errors.Is(err, store.ErrTaskConflict) {
			t.Errorf("second ReserveSnapshot(%s) = %v; want ErrTaskConflict", second.OperationID, err)
		}
	}
	assertClaim(t, s, first)
	assertClaim(t, other, first)
}

func TestSnapshotWriteConflict(t *testing.T) {
	ctx := t.Context()
	s, other := snapshotStores(t)
	saveTasks(t, s,
		snapshotTask("default", "task", "uid-1"),
		snapshotTask("default", "free", "uid-f"),
		snapshotTask("other", "task", "uid-o"),
	)
	held := claim("default", "task", "uid-1", "op-1")
	if err := reserver(t, s).ReserveSnapshot(ctx, held); err != nil {
		t.Fatal(err)
	}
	before := listed(t, s)

	for _, atespace := range []string{"", "default"} {
		for name, write := range taskWrites(other, atespace) {
			t.Run(name+" in atespace "+atespace, func(t *testing.T) {
				if err := write(t.Context()); !errors.Is(err, store.ErrTaskConflict) {
					t.Errorf("write = %v; want ErrTaskConflict", err)
				}
				assertListed(t, s, before)
				assertClaim(t, s, held)
				if _, err := s.GetTask(t.Context(), atespace, "task"); err != nil {
					t.Errorf("GetTask = %v", err)
				}
			})
		}
	}

	// Other keys stay free: another name, and the same name in another atespace.
	for _, free := range []store.SnapshotReservation{
		claim("default", "free", "uid-f", "op-f"),
		claim("other", "task", "uid-o", "op-o"),
	} {
		saveTasks(t, s, snapshotTask(free.Atespace, free.TaskName, free.TaskUID))
		if err := s.UpdateTaskStatus(ctx, free.Atespace, free.TaskName, &v1alpha1.TaskStatus{}); err != nil {
			t.Error(err)
		}
		if err := s.DeleteTask(ctx, free.Atespace, free.TaskName); err != nil {
			t.Error(err)
		}
		assertNoClaim(t, s, free.Atespace, free.TaskName)
	}
	assertClaim(t, s, held)

	if err := s.DeleteTask(ctx, "default", "absent"); err != nil {
		t.Errorf("DeleteTask(absent) = %v; want nil", err)
	}
	if err := s.UpdateTaskStatus(ctx, "default", "absent", &v1alpha1.TaskStatus{}); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("UpdateTaskStatus(absent) = %v; want ErrNotFound", err)
	}
}

func TestSnapshotReservationRelease(t *testing.T) {
	ctx := t.Context()
	s, other := snapshotStores(t)
	r := reserver(t, s)
	saveTasks(t, s, snapshotTask("default", "task", "uid-1"))
	first := claim("default", "task", "uid-1", "op-1")
	if err := r.ReserveSnapshot(ctx, first); err != nil {
		t.Fatal(err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := r.AbortSnapshotReservation(canceled, "default", "task", "uid-1", "op-1"); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled abort = %v; want context.Canceled", err)
	}
	for name, tc := range map[string]struct {
		atespace, task, uid, op string
		want                    error
	}{
		"no atespace":     {"", "task", "uid-1", "op-1", nil},
		"no name":         {"default", "", "uid-1", "op-1", nil},
		"no UID":          {"default", "task", "", "op-1", nil},
		"no operation ID": {"default", "task", "uid-1", "", nil},
		"NUL atespace":    {"default\x00", "task", "uid-1", "op-1", nil},
		"NUL name":        {"default", "task\x00", "uid-1", "op-1", nil},
		"NUL UID":         {"default", "task", "uid\x00", "op-1", nil},
		"bad operation":   {"default", "task", "uid-1", "op\xff", nil},
		"other atespace":  {"other", "task", "uid-1", "op-1", store.ErrNotFound},
		"other name":      {"default", "absent", "uid-1", "op-1", store.ErrNotFound},
		"wrong UID":       {"default", "task", "uid-2", "op-1", store.ErrTaskConflict},
		"wrong operation": {"default", "task", "uid-1", "op-2", store.ErrTaskConflict},
	} {
		err := r.AbortSnapshotReservation(ctx, tc.atespace, tc.task, tc.uid, tc.op)
		if tc.want == nil {
			if !isValidationError(err) {
				t.Errorf("%s: abort = %v; want a validation error", name, err)
			}
		} else if !errors.Is(err, tc.want) {
			t.Errorf("%s: abort = %v; want %v", name, err, tc.want)
		}
		assertClaim(t, s, first)
	}

	setClaim(t, s, `jsonb_set(snapshot_reservation, '{Phase}', '"later phase"')`)
	if err := r.AbortSnapshotReservation(ctx, "default", "task", "uid-1", "op-1"); !errors.Is(err, store.ErrTaskConflict) {
		t.Errorf("abort in another phase = %v; want ErrTaskConflict", err)
	}
	setClaim(t, s, `jsonb_set(snapshot_reservation, '{Phase}', '"reserved"')`)

	if err := reserver(t, other).AbortSnapshotReservation(ctx, "default", "task", "uid-1", "op-1"); err != nil {
		t.Fatal(err)
	}
	assertNoClaim(t, s, "default", "task")
	if err := r.AbortSnapshotReservation(ctx, "default", "task", "uid-1", "op-1"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("repeated abort = %v; want ErrNotFound", err)
	}
	if err := r.ReserveSnapshot(canceled, first); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled reserve = %v; want context.Canceled", err)
	}
	assertNoClaim(t, s, "default", "task")

	// A stale abort cannot clear a new claim, or a claim on a new task.
	for _, next := range []store.SnapshotReservation{
		claim("default", "task", "uid-1", "op-2"),
		claim("default", "task", "uid-3", "op-3"),
	} {
		if next.TaskUID != "uid-1" {
			if err := r.AbortSnapshotReservation(ctx, "default", "task", "uid-1", "op-2"); err != nil {
				t.Fatal(err)
			}
			if err := s.DeleteTask(ctx, "default", "task"); err != nil {
				t.Fatal(err)
			}
			saveTasks(t, s, snapshotTask("default", "task", next.TaskUID))
		}
		if err := r.ReserveSnapshot(ctx, next); err != nil {
			t.Fatal(err)
		}
		if err := r.AbortSnapshotReservation(ctx, "default", "task", "uid-1", "op-1"); !errors.Is(err, store.ErrTaskConflict) {
			t.Errorf("stale abort against %s = %v; want ErrTaskConflict", next.OperationID, err)
		}
		assertClaim(t, s, next)
	}
}

// TestSchemaStartWithTaskWrite starts a replica while another one holds a task
// row. Neither side can get a deadlock error.
func TestSchemaStartWithTaskWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	s := openTest(t, Options{})
	saveTasks(t, s, snapshotTask("default", "task", "uid-1"))
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, _, err := lockTask(ctx, tx, "default", "task"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `LOCK TABLE snapshot_operations IN ROW EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}

	started := make(chan error, 1)
	go func() { started <- createSchema(ctx, s.pool) }()
	for waiting := false; !waiting; time.Sleep(10 * time.Millisecond) {
		if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_locks
			WHERE relation = 'tasks'::regclass AND NOT granted)`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE tasks SET data = data`); err != nil {
		t.Fatalf("task write during schema start: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-started; err != nil {
		t.Fatalf("createSchema: %v", err)
	}
}

// setClaim writes an SQL expression to the claim of default/task.
func setClaim(t *testing.T, s *Store, expr string) {
	t.Helper()
	if _, err := s.pool.Exec(t.Context(),
		`UPDATE tasks SET snapshot_reservation = `+expr+` WHERE atespace = 'default' AND name = 'task'`); err != nil {
		t.Fatal(err)
	}
}

func rawClaim(t *testing.T, s *Store) string {
	t.Helper()
	var claim string
	if err := s.pool.QueryRow(t.Context(),
		`SELECT coalesce(snapshot_reservation::text, '') FROM tasks WHERE atespace = 'default' AND name = 'task'`).Scan(&claim); err != nil {
		t.Fatal(err)
	}
	return claim
}

// together runs both functions from one start signal and returns their errors.
func together(a, b func() error) (error, error) {
	start := make(chan struct{})
	errA, errB := make(chan error, 1), make(chan error, 1)
	go func() { <-start; errA <- a() }()
	go func() { <-start; errB <- b() }()
	close(start)
	return <-errA, <-errB
}

func TestSnapshotReservationRace(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	s, other := snapshotStores(t)
	r, otherR := reserver(t, s), reserver(t, other)
	const rounds = 50

	// reset gives each round a free task.
	reset := func() {
		if _, err := s.pool.Exec(ctx, `TRUNCATE tasks`); err != nil {
			t.Fatal(err)
		}
		saveTasks(t, s, snapshotTask("default", "task", "uid-1"))
	}

	for range rounds {
		reset()
		a, b := claim("default", "task", "uid-1", "op-a"), claim("default", "task", "uid-1", "op-b")
		errA, errB := together(
			func() error { return r.ReserveSnapshot(ctx, a) },
			func() error { return otherR.ReserveSnapshot(ctx, b) },
		)
		winner, loser := a, errB
		if errA != nil {
			winner, loser = b, errA
		}
		if (errA == nil) == (errB == nil) || !errors.Is(loser, store.ErrTaskConflict) {
			t.Fatalf("two claims = %v, %v; want one success and one ErrTaskConflict", errA, errB)
		}
		assertClaim(t, s, winner)
	}

	for _, name := range []string{"delete mark", "removal", "new UID"} {
		t.Run(name, func(t *testing.T) {
			for range rounds {
				reset()
				before := listed(t, s)
				c := claim("default", "task", "uid-1", "op")
				write := taskWrites(other, "default")[name]
				claimErr, writeErr := together(
					func() error { return r.ReserveSnapshot(ctx, c) },
					func() error { return write(ctx) },
				)
				if claimErr == nil {
					// The claim was first, so the write must lose.
					if !errors.Is(writeErr, store.ErrTaskConflict) {
						t.Fatalf("write after a claim = %v; want ErrTaskConflict", writeErr)
					}
					assertListed(t, s, before)
					assertClaim(t, s, c)
					continue
				}
				// The write was first, so the claim of the old task must lose.
				want := store.ErrTaskConflict
				if name == "removal" {
					want = store.ErrNotFound
				}
				if writeErr != nil || !errors.Is(claimErr, want) {
					t.Fatalf("claim, write = %v, %v; want %v, nil", claimErr, writeErr, want)
				}
				assertNoClaim(t, s, "default", "task")
				got, err := s.GetTask(ctx, "default", "task")
				switch name {
				case "removal":
					if !errors.Is(err, store.ErrNotFound) {
						t.Fatalf("GetTask after removal = %v, %v", got, err)
					}
				case "delete mark":
					if got.GetMetadata().GetDeleteTime() == nil {
						t.Fatalf("GetTask after delete mark = %v, %v; want a delete time", got, err)
					}
				case "new UID":
					if got.GetMetadata().GetUid() != "uid-2" {
						t.Fatalf("GetTask after replacement = %v, %v; want uid-2", got, err)
					}
				}
			}
		})
	}
}

// TestSnapshotReservationRestart checks that the claim is durable, that the
// schema change keeps old rows and that bad claim data blocks all writes.
func TestSnapshotReservationRestart(t *testing.T) {
	ctx := t.Context()
	s := openTest(t, Options{LockTTL: time.Second})
	saveTasks(t, s, snapshotTask("default", "task", "uid-1"))

	// A database from before this change has no column. Both starts must add
	// it without a backfill.
	if _, err := s.pool.Exec(ctx, `ALTER TABLE tasks DROP COLUMN snapshot_reservation`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := createSchema(ctx, s.pool); err != nil {
			t.Fatalf("createSchema: %v", err)
		}
	}
	assertNoClaim(t, s, "default", "task")

	held := claim("default", "task", "uid-1", "op-1")
	if err := reserver(t, s).ReserveSnapshot(ctx, held); err != nil {
		t.Fatal(err)
	}
	_, _, err := s.Lock(ctx, "task", "default", "task")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = reopen(t)
	// The lease of the closed store runs out. The claim does not.
	lockCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, unlock, err := s.Lock(lockCtx, "task", "default", "task")
	if err != nil {
		t.Fatalf("Lock after restart: %v", err)
	}
	defer unlock()
	assertClaim(t, s, held)
	before := listed(t, s)
	assertBlocked := func(t *testing.T) {
		t.Helper()
		for name, write := range taskWrites(s, "default") {
			if err := write(ctx); !errors.Is(err, store.ErrTaskConflict) {
				t.Errorf("%s = %v; want ErrTaskConflict", name, err)
			}
		}
		assertListed(t, s, before)
	}
	assertBlocked(t)

	for name, expr := range map[string]string{
		"JSON null":      `'null'`,
		"not a claim":    `'"junk"'`,
		"empty object":   `'{}'`,
		"other task":     `jsonb_set(snapshot_reservation, '{TaskName}', '"other"')`,
		"no phase":       `snapshot_reservation - 'Phase'`,
		"no tag name":    `snapshot_reservation - 'TagName'`,
		"wrong atespace": `jsonb_set(snapshot_reservation, '{Atespace}', '"other"')`,
		// JSON keys match without case, so all fields stay set.
		"wrong type":     `jsonb_set(snapshot_reservation, '{tagname}', '5')`,
		"other task UID": `jsonb_set(snapshot_reservation, '{TaskUID}', '"uid-old"')`,
		// The last of two keys that differ in case wins a decode into a struct.
		"second phase":    `snapshot_reservation || '{"phase": "released"}'`,
		"second task UID": `snapshot_reservation || '{"taskuid": "uid-old"}'`,
		"lower case only": `snapshot_reservation - 'OperationID' || '{"operationid": "op-1"}'`,
		"unknown key":     `snapshot_reservation || '{"Extra": "x"}'`,
		"empty phase":     `jsonb_set(snapshot_reservation, '{Phase}', '""')`,
		"empty tag name":  `jsonb_set(snapshot_reservation, '{TagName}', '""')`,
	} {
		t.Run(name, func(t *testing.T) {
			setClaim(t, s, expr)
			defer func() {
				setClaim(t, s, `NULL`)
				if err := reserver(t, s).ReserveSnapshot(ctx, held); err != nil {
					t.Fatal(err)
				}
			}()
			if got, err := reserver(t, s).GetSnapshotReservation(ctx, "default", "task"); !isValidationError(err) {
				t.Errorf("Get = %+v, %v; want a corrupt claim error", got, err)
			}
			if err := reserver(t, s).ReserveSnapshot(ctx, held); !errors.Is(err, store.ErrTaskConflict) {
				t.Errorf("Reserve = %v; want ErrTaskConflict", err)
			}
			if name == "wrong type" {
				if _, err := reserver(t, s).GetSnapshotReservation(ctx, "default", "task"); err == nil || !strings.HasPrefix(err.Error(), "decoding ") {
					t.Errorf("Get = %v; want a decode error", err)
				}
			}
			raw := rawClaim(t, s)
			// uid-old is the UID that some of these claims name.
			for _, uid := range []string{"uid-1", "uid-old"} {
				if err := reserver(t, s).AbortSnapshotReservation(ctx, "default", "task", uid, "op-1"); !isValidationError(err) {
					t.Errorf("Abort with %s = %v; want a corrupt claim error", uid, err)
				}
			}
			if got := rawClaim(t, s); got != raw {
				t.Errorf("claim = %s; want %s", got, raw)
			}
			assertBlocked(t)
		})
	}
}

// inject runs a statement that breaks the database, and undo at test end.
func inject(t *testing.T, s *Store, statement, undo string) {
	t.Helper()
	if _, err := s.pool.Exec(t.Context(), statement); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := s.pool.Exec(context.Background(), undo); err != nil {
			t.Error(err)
		}
	})
}

// reservationCalls are all the calls that read a reservation from a task row.
func reservationCalls(t *testing.T, s *Store) map[string]func(context.Context) error {
	r := reserver(t, s)
	return map[string]func(context.Context) error{
		"reserve": func(ctx context.Context) error {
			return r.ReserveSnapshot(ctx, claim("default", "task", "uid-1", "op-2"))
		},
		"get": func(ctx context.Context) error {
			_, err := r.GetSnapshotReservation(ctx, "default", "task")
			return err
		},
		"abort": func(ctx context.Context) error {
			return r.AbortSnapshotReservation(ctx, "default", "task", "uid-1", "op-1")
		},
		"status": func(ctx context.Context) error {
			return s.UpdateTaskStatus(ctx, "default", "task", &v1alpha1.TaskStatus{})
		},
		"removal": func(ctx context.Context) error { return s.DeleteTask(ctx, "default", "task") },
	}
}

// assertCode checks that the caller gets the first database error.
func assertCode(t *testing.T, call string, err error, code string) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != code {
		t.Errorf("%s = %v; want SQLSTATE %s", call, err, code)
	}
}

func TestSnapshotReadFailure(t *testing.T) {
	s := openTest(t, Options{})
	saveTasks(t, s, snapshotTask("default", "task", "uid-1"))
	inject(t, s, `ALTER TABLE tasks RENAME COLUMN snapshot_reservation TO hidden`,
		`ALTER TABLE tasks RENAME COLUMN hidden TO snapshot_reservation`)
	before := listed(t, s)

	for name, call := range reservationCalls(t, s) {
		assertCode(t, name, call(t.Context()), "42703") // undefined_column
		assertListed(t, s, before)
	}
}

func TestSnapshotWriteFailure(t *testing.T) {
	ctx := t.Context()
	s := openTest(t, Options{})
	saveTasks(t, s, snapshotTask("default", "task", "uid-1"))
	before := listed(t, s)
	if _, err := s.pool.Exec(ctx, `CREATE OR REPLACE FUNCTION snapshot_test_fail() RETURNS trigger
		LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected' USING ERRCODE = 'AX001'; END $$`); err != nil {
		t.Fatal(err)
	}
	breakWrites := func(t *testing.T) {
		inject(t, s, `CREATE TRIGGER snapshot_test_fail BEFORE UPDATE OR DELETE ON tasks
			FOR EACH ROW EXECUTE FUNCTION snapshot_test_fail()`, `DROP TRIGGER snapshot_test_fail ON tasks`)
	}

	t.Run("free task", func(t *testing.T) {
		breakWrites(t)
		calls := reservationCalls(t, s)
		for _, name := range []string{"reserve", "status", "removal"} {
			assertCode(t, name, calls[name](t.Context()), "AX001")
			assertListed(t, s, before)
			assertNoClaim(t, s, "default", "task")
		}
	})

	held := claim("default", "task", "uid-1", "op-1")
	if err := reserver(t, s).ReserveSnapshot(ctx, held); err != nil {
		t.Fatal(err)
	}
	t.Run("reserved task", func(t *testing.T) {
		breakWrites(t)
		assertCode(t, "abort", reservationCalls(t, s)["abort"](t.Context()), "AX001")
		assertClaim(t, s, held)
	})
}

// TestSnapshotBadTaskData checks that a task that does not parse gets no claim
// and no new data, and keeps a claim that it has.
func TestSnapshotBadTaskData(t *testing.T) {
	ctx := t.Context()
	s := openTest(t, Options{})
	saveTasks(t, s, snapshotTask("default", "task", "uid-1"))

	// protojson cannot encode invalid UTF-8.
	before := listed(t, s)
	err := s.UpdateTaskStatus(ctx, "default", "task", &v1alpha1.TaskStatus{Actor: "\xff"})
	if err == nil || !strings.Contains(err.Error(), "marshaling task status") {
		t.Errorf("UpdateTaskStatus = %v; want a marshal error", err)
	}
	assertListed(t, s, before)

	const bad = `{"metadata": 5}`
	if _, err := s.pool.Exec(ctx, `UPDATE tasks SET data = $1`, bad); err != nil {
		t.Fatal(err)
	}
	calls := reservationCalls(t, s)
	for _, name := range []string{"reserve", "status"} {
		if err := calls[name](ctx); err == nil || !strings.Contains(err.Error(), "unmarshaling task") {
			t.Errorf("%s = %v; want an unmarshal error", name, err)
		}
		assertNoClaim(t, s, "default", "task")
		var data string
		if err := s.pool.QueryRow(ctx, `SELECT data::text FROM tasks`).Scan(&data); err != nil || data != bad {
			t.Fatalf("data = %s, %v; want %s", data, err, bad)
		}
	}

	// The store cannot check the task UID of the claim, so the claim stays.
	const held = `{"Atespace": "default", "TaskName": "task", "TaskUID": "uid-1", "OperationID": "op-1", "TagName": "tag", "ActorUID": "actor-1", "TemplateAtespace": "default", "TemplateName": "template", "TemplateUID": "template-1", "Phase": "reserved"}`
	setClaim(t, s, "'"+held+"'")
	raw := rawClaim(t, s)
	for _, name := range []string{"get", "abort"} {
		if err := calls[name](ctx); err == nil || !strings.Contains(err.Error(), "unmarshaling task") {
			t.Errorf("%s = %v; want an unmarshal error", name, err)
		}
		if got := rawClaim(t, s); got != raw {
			t.Errorf("claim = %s; want %s", got, raw)
		}
	}
}
