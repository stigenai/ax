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
	"slices"
	"strings"
	"testing"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type dispatcher interface {
	TransitionSnapshot(context.Context, store.SnapshotTransition) (store.SnapshotRecord, error)
	GetSnapshotRecord(context.Context, string, string) (store.SnapshotRecord, error)
}

type snapshotFixture struct {
	s *memory.MemoryStore
	r store.SnapshotReserver
	d dispatcher
}

func newSnapshotFixture(t *testing.T) snapshotFixture {
	t.Helper()
	s, r := snapshotStore(t)
	d, ok := any(s).(dispatcher)
	if !ok {
		t.Fatal("MemoryStore does not implement the snapshot dispatcher")
	}
	return snapshotFixture{s, r, d}
}

const (
	evNone = iota
	evDurable
	evCopied
	evFailed
)

type snapshotEdge struct {
	from, to string
	evidence int
}

// snapshotEdges are the only permitted phase changes. Index 0 is edge 1.
var snapshotEdges = []snapshotEdge{
	{store.SnapshotPhaseReserved, store.SnapshotPhaseSuspendIntent, evNone},
	{store.SnapshotPhaseSuspendIntent, store.SnapshotPhaseSuspendDispatched, evNone},
	{store.SnapshotPhaseSuspendIntent, store.SnapshotPhaseSuspended, evDurable},
	{store.SnapshotPhaseSuspendDispatched, store.SnapshotPhaseSuspended, evDurable},
	{store.SnapshotPhaseSuspended, store.SnapshotPhaseCreateDispatched, evNone},
	{store.SnapshotPhaseCreateDispatched, store.SnapshotPhaseSucceeded, evCopied},
	{store.SnapshotPhaseSuspended, store.SnapshotPhaseFailed, evFailed},
	{store.SnapshotPhaseCreateDispatched, store.SnapshotPhaseFailed, evFailed},
}

var activePhases = []string{
	store.SnapshotPhaseReserved, store.SnapshotPhaseSuspendIntent, store.SnapshotPhaseSuspendDispatched,
	store.SnapshotPhaseSuspended, store.SnapshotPhaseCreateDispatched,
}

// phasePath is the edges that lead from reserved to each active phase.
var phasePath = map[string][]int{
	store.SnapshotPhaseSuspendIntent:     {0},
	store.SnapshotPhaseSuspendDispatched: {0, 1},
	store.SnapshotPhaseSuspended:         {0, 1, 3},
	store.SnapshotPhaseCreateDispatched:  {0, 1, 3, 4},
}

func snapshotEvidence(kind int, from store.SnapshotReservation) store.SnapshotEvidence {
	switch kind {
	case evDurable:
		return store.SnapshotEvidence{DurableSnapshot: true}
	case evCopied:
		return store.SnapshotEvidence{CopyComplete: true, Tag: store.SnapshotTag{
			Atespace: from.Atespace, Name: from.TagName, UID: "tag-uid",
			SourceActor: from.TaskName, TemplateUID: from.TemplateUID,
		}}
	case evFailed:
		return store.SnapshotEvidence{DefinitiveFailure: true, Drained: true}
	}
	return store.SnapshotEvidence{}
}

func transition(e snapshotEdge, from store.SnapshotReservation) store.SnapshotTransition {
	return store.SnapshotTransition{From: from, To: e.to, Evidence: snapshotEvidence(e.evidence, from)}
}

func (f snapshotFixture) held(t *testing.T, atespace, task string) store.SnapshotReservation {
	t.Helper()
	got, err := f.r.GetSnapshotReservation(t.Context(), atespace, task)
	if err != nil {
		t.Fatalf("GetSnapshotReservation(%q, %q): %v", atespace, task, err)
	}
	return got
}

// apply makes one permitted change to the reservation of a task.
func (f snapshotFixture) apply(t *testing.T, edge int, atespace, task string) store.SnapshotRecord {
	t.Helper()
	got, err := f.d.TransitionSnapshot(t.Context(), transition(snapshotEdges[edge], f.held(t, atespace, task)))
	if err != nil {
		t.Fatalf("edge %d: %v", edge+1, err)
	}
	return got
}

// start saves a task and reserves it.
func (f snapshotFixture) start(t *testing.T, c store.SnapshotReservation) {
	t.Helper()
	saveTasks(t, f.s, snapshotTask(c.Atespace, c.TaskName, c.TaskUID, "a"))
	if err := f.r.ReserveSnapshot(t.Context(), c); err != nil {
		t.Fatal(err)
	}
}

// inPhase returns a store with the task "task" in an active phase. Another phase
// value goes on the reservation directly.
func inPhase(t *testing.T, phase string) snapshotFixture {
	t.Helper()
	f := newSnapshotFixture(t)
	f.start(t, claim("default", "task", "uid-1", "op"))
	path, real := phasePath[phase]
	for _, edge := range path {
		f.apply(t, edge, "default", "task")
	}
	if !real && phase != store.SnapshotPhaseReserved {
		f.s.SetSnapshotPhase("default", "task", phase)
	}
	return f
}

// snapshotState is all that a transition can change.
type snapshotState struct {
	held      store.SnapshotReservation
	heldErr   error
	record    store.SnapshotRecord
	recordErr error
}

func (f snapshotFixture) state(t *testing.T) snapshotState {
	t.Helper()
	var st snapshotState
	st.held, st.heldErr = f.r.GetSnapshotReservation(t.Context(), "default", "task")
	st.record, st.recordErr = f.d.GetSnapshotRecord(t.Context(), "default", "tag")
	return st
}

func isSnapshotValidation(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "snapshot transition: ") &&
		!errors.Is(err, store.ErrNotFound) && !errors.Is(err, store.ErrTaskConflict)
}

// denied checks that a call fails with want and changes nothing. A nil want
// means a validation error.
func (f snapshotFixture) denied(t *testing.T, ctx context.Context, name string, tr store.SnapshotTransition, want error) {
	t.Helper()
	before := f.state(t)
	got, err := f.d.TransitionSnapshot(ctx, tr)
	if want == nil && !isSnapshotValidation(err) {
		t.Errorf("%s: transition = %v; want a validation error", name, err)
	}
	if want != nil && !errors.Is(err, want) {
		t.Errorf("%s: transition = %v; want %v", name, err, want)
	}
	if got != (store.SnapshotRecord{}) {
		t.Errorf("%s: record = %+v; want zero", name, got)
	}
	if after := f.state(t); after != before {
		t.Errorf("%s: state = %+v; want %+v", name, after, before)
	}
}

// snapshotFields gives access to the nine identity fields.
var snapshotFields = map[string]func(*store.SnapshotReservation) *string{
	"atespace":          func(c *store.SnapshotReservation) *string { return &c.Atespace },
	"task name":         func(c *store.SnapshotReservation) *string { return &c.TaskName },
	"task UID":          func(c *store.SnapshotReservation) *string { return &c.TaskUID },
	"operation ID":      func(c *store.SnapshotReservation) *string { return &c.OperationID },
	"tag name":          func(c *store.SnapshotReservation) *string { return &c.TagName },
	"actor UID":         func(c *store.SnapshotReservation) *string { return &c.ActorUID },
	"template atespace": func(c *store.SnapshotReservation) *string { return &c.TemplateAtespace },
	"template name":     func(c *store.SnapshotReservation) *string { return &c.TemplateName },
	"template UID":      func(c *store.SnapshotReservation) *string { return &c.TemplateUID },
}

func TestSnapshotDispatchCAS(t *testing.T) {
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()

	t.Run("edge product", func(t *testing.T) {
		phases := append(slices.Clone(activePhases),
			store.SnapshotPhaseSucceeded, store.SnapshotPhaseFailed, "", "unknown", "terminal")
		passed := 0
		for _, from := range phases {
			for _, to := range phases {
				for kind := evNone; kind <= evFailed; kind++ {
					f := inPhase(t, from)
					tr := transition(snapshotEdge{from, to, kind}, f.held(t, "default", "task"))
					name := from + " -> " + to + " evidence " + string(rune('0'+kind))
					if !slices.Contains(snapshotEdges, snapshotEdge{from, to, kind}) {
						f.denied(t, ctx, name, tr, nil)
						continue
					}
					got, err := f.d.TransitionSnapshot(ctx, tr)
					if err != nil || got.Phase != to {
						t.Errorf("%s: transition = %+v, %v", name, got, err)
					}
					passed++
				}
			}
		}
		if passed != len(snapshotEdges) {
			t.Errorf("%d changes passed; want %d", passed, len(snapshotEdges))
		}
	})

	for i, e := range snapshotEdges {
		t.Run(e.from+" to "+e.to, func(t *testing.T) {
			f := inPhase(t, e.from)
			held := f.held(t, "default", "task")
			good := transition(e, held)

			for name, field := range snapshotFields {
				from := held
				*field(&from) = "wrong-value"
				want := store.ErrTaskConflict
				if name == "atespace" || name == "task name" {
					want = store.ErrNotFound
				}
				f.denied(t, ctx, "wrong "+name, transition(e, from), want)
				for _, bad := range []string{"", "x\x00", "x\xff"} {
					from := held
					*field(&from) = bad
					f.denied(t, ctx, "bad "+name, transition(e, from), nil)
				}
			}

			// Each single change of one evidence field is absent or extra evidence.
			for name, change := range map[string]func(*store.SnapshotEvidence){
				"durable":      func(v *store.SnapshotEvidence) { v.DurableSnapshot = !v.DurableSnapshot },
				"copy":         func(v *store.SnapshotEvidence) { v.CopyComplete = !v.CopyComplete },
				"tag atespace": func(v *store.SnapshotEvidence) { v.Tag.Atespace = flip(v.Tag.Atespace) },
				"tag name":     func(v *store.SnapshotEvidence) { v.Tag.Name = flip(v.Tag.Name) },
				"tag UID":      func(v *store.SnapshotEvidence) { v.Tag.UID = flip(v.Tag.UID) },
				"tag source":   func(v *store.SnapshotEvidence) { v.Tag.SourceActor = flip(v.Tag.SourceActor) },
				"tag template": func(v *store.SnapshotEvidence) { v.Tag.TemplateUID = flip(v.Tag.TemplateUID) },
				"failure":      func(v *store.SnapshotEvidence) { v.DefinitiveFailure = !v.DefinitiveFailure },
				"drained":      func(v *store.SnapshotEvidence) { v.Drained = !v.Drained },
			} {
				bad := good
				change(&bad.Evidence)
				f.denied(t, ctx, "evidence "+name, bad, nil)
			}

			f.denied(t, canceled, "canceled", good, context.Canceled)

			for _, phase := range activePhases {
				if phase == e.from {
					continue
				}
				f.s.SetSnapshotPhase("default", "task", phase)
				f.denied(t, ctx, "stale phase, stored "+phase, good, store.ErrTaskConflict)
				f.s.SetSnapshotPhase("default", "task", e.from)
			}

			deleting := snapshotTask("default", "task", "uid-1", "a")
			deleting.Metadata.DeleteTime = timestamppb.Now()
			for name, task := range map[string]*v1alpha1.Task{
				"no task":     nil,
				"another UID": snapshotTask("default", "task", "uid-2", "a"),
				"delete time": deleting,
			} {
				f.s.ReplaceTaskForTest("default", "task", task)
				f.denied(t, ctx, name, good, store.ErrTaskConflict)
			}
			f.s.ReplaceTaskForTest("default", "task", snapshotTask("default", "task", "uid-1", "a"))

			// The record is in another phase than the reservation.
			other := store.SnapshotPhaseSuspendIntent
			if e.from == other {
				other = store.SnapshotPhaseSuspendDispatched
			}
			two := inPhase(t, other)
			two.s.SetSnapshotPhase("default", "task", e.from)
			two.denied(t, ctx, "two phases", transition(e, two.held(t, "default", "task")), store.ErrTaskConflict)

			if e.from != store.SnapshotPhaseReserved {
				none := inPhase(t, store.SnapshotPhaseReserved)
				none.s.SetSnapshotPhase("default", "task", e.from)
				none.denied(t, ctx, "no record", transition(e, none.held(t, "default", "task")), store.ErrTaskConflict)
			}

			// The setup still permits the edge. A replay grants nothing.
			got, err := f.d.TransitionSnapshot(ctx, good)
			if err != nil {
				t.Fatalf("transition = %v", err)
			}
			replay := store.ErrTaskConflict
			if e.to == store.SnapshotPhaseSucceeded || e.to == store.SnapshotPhaseFailed {
				replay = store.ErrNotFound
			}
			f.denied(t, ctx, "replay", good, replay)
			if read, err := f.d.GetSnapshotRecord(ctx, "default", "tag"); err != nil || read != got {
				t.Errorf("GetSnapshotRecord = %+v, %v; want %+v", read, err, got)
			}
			f.denied(t, ctx, "replay after a read", good, replay)

			for range 200 {
				f := inPhase(t, e.from)
				tr := transition(e, f.held(t, "default", "task"))
				send := func() error { _, err := f.d.TransitionSnapshot(ctx, tr); return err }
				errA, errB := together(send, send)
				loser := errA
				if errA == nil {
					loser = errB
				}
				if (errA == nil) == (errB == nil) || !errors.Is(loser, replay) {
					t.Fatalf("edge %d twice = %v, %v; want one success and one %v", i+1, errA, errB, replay)
				}
			}
		})
	}

	t.Run("attempt IDs", func(t *testing.T) {
		seen := map[string]bool{}
		for range 2 {
			f := inPhase(t, store.SnapshotPhaseSuspendIntent)
			suspend := f.apply(t, 1, "default", "task").SuspendAttemptID
			f.apply(t, 3, "default", "task")
			got := f.apply(t, 4, "default", "task")
			for _, id := range []string{suspend, got.CreateAttemptID} {
				if id == "" || seen[id] {
					t.Errorf("attempt ID %q is empty or repeated", id)
				}
				seen[id] = true
			}
			if got.SuspendAttemptID != suspend {
				t.Errorf("SuspendAttemptID = %q; want %q", got.SuspendAttemptID, suspend)
			}
		}
		f := inPhase(t, store.SnapshotPhaseSuspendIntent)
		if got := f.apply(t, 2, "default", "task"); got.SuspendAttemptID != "" || got.CreateAttemptID != "" {
			t.Errorf("record without a dispatch = %+v; want no attempt ID", got)
		}
	})

	t.Run("competing edges", func(t *testing.T) {
		for _, pair := range [][2]int{{1, 2}, {4, 6}, {5, 7}} {
			for range 200 {
				from := snapshotEdges[pair[0]].from
				f := inPhase(t, from)
				held := f.held(t, "default", "task")
				var got [2]store.SnapshotRecord
				send := func(i int) func() error {
					return func() (err error) {
						got[i], err = f.d.TransitionSnapshot(ctx, transition(snapshotEdges[pair[i]], held))
						return err
					}
				}
				errA, errB := together(send(0), send(1))
				winner, loser := got[0], errB
				if errA != nil {
					winner, loser = got[1], errA
				}
				if (errA == nil) == (errB == nil) ||
					!errors.Is(loser, store.ErrTaskConflict) && !errors.Is(loser, store.ErrNotFound) {
					t.Fatalf("edges %v = %v, %v; want one winner", pair, errA, errB)
				}
				if read, err := f.d.GetSnapshotRecord(ctx, "default", "tag"); err != nil || read != winner {
					t.Fatalf("record = %+v, %v; want the winner %+v", read, err, winner)
				}
			}
		}
		for range 200 {
			f := inPhase(t, store.SnapshotPhaseReserved)
			tr := transition(snapshotEdges[0], f.held(t, "default", "task"))
			errA, errB := together(
				func() error { _, err := f.d.TransitionSnapshot(ctx, tr); return err },
				func() error { return f.r.AbortSnapshotReservation(ctx, "default", "task", "uid-1", "op") },
			)
			st := f.state(t)
			switch {
			case errA == nil && errors.Is(errB, store.ErrTaskConflict):
				if st.heldErr != nil || st.recordErr != nil || st.held.Phase != store.SnapshotPhaseSuspendIntent {
					t.Fatalf("claim won: state = %+v", st)
				}
			case errB == nil && errors.Is(errA, store.ErrNotFound):
				if !errors.Is(st.heldErr, store.ErrNotFound) || !errors.Is(st.recordErr, store.ErrNotFound) {
					t.Fatalf("abort won: state = %+v", st)
				}
			default:
				t.Fatalf("claim and abort = %v, %v; want one winner", errA, errB)
			}
		}
	})

	t.Run("barrier", func(t *testing.T) {
		for _, phase := range activePhases {
			f := inPhase(t, phase)
			before, tasks := f.state(t), readTaskState(t, f.s)
			writes := taskWrites(f.s, "default")
			writes["operation"] = func(ctx context.Context) error {
				return f.s.BeginTaskOperation(ctx, store.TaskOperation{
					Atespace: "default", TaskName: "task", TaskUID: "uid-1", Token: "token",
				})
			}
			writes["second reservation"] = func(ctx context.Context) error {
				return f.r.ReserveSnapshot(ctx, claim("default", "task", "uid-1", "op-2"))
			}
			if phase != store.SnapshotPhaseReserved {
				writes["abort"] = func(ctx context.Context) error {
					return f.r.AbortSnapshotReservation(ctx, "default", "task", "uid-1", "op")
				}
			}
			for name, write := range writes {
				if err := write(ctx); !errors.Is(err, store.ErrTaskConflict) {
					t.Errorf("%s in %s = %v; want ErrTaskConflict", name, phase, err)
				}
				assertTaskState(t, f.s, tasks)
				if after := f.state(t); after != before {
					t.Errorf("%s in %s: state = %+v; want %+v", name, phase, after, before)
				}
			}
		}
		f := inPhase(t, store.SnapshotPhaseReserved)
		if err := f.r.AbortSnapshotReservation(ctx, "default", "task", "uid-1", "op"); err != nil {
			t.Errorf("abort in reserved = %v", err)
		}
	})
}

// flip returns a wrong value for a set field and a value for an empty field.
func flip(v string) string {
	if v == "" {
		return "extra"
	}
	return ""
}

func TestSnapshotTagClaim(t *testing.T) {
	ctx := t.Context()
	taskClaim := func(atespace, task, uid, tag string) store.SnapshotReservation {
		c := claim(atespace, task, uid, "op-"+uid)
		c.TagName = tag
		return c
	}
	claimTag := func(f snapshotFixture, c store.SnapshotReservation) func() error {
		return func() error {
			from := c
			from.Phase = store.SnapshotPhaseReserved
			_, err := f.d.TransitionSnapshot(ctx, transition(snapshotEdges[0], from))
			return err
		}
	}
	noRecord := func(t *testing.T, f snapshotFixture, atespace, tag string) {
		t.Helper()
		if got, err := f.d.GetSnapshotRecord(ctx, atespace, tag); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("GetSnapshotRecord(%q, %q) = %+v, %v; want ErrNotFound", atespace, tag, got, err)
		}
	}
	record := func(t *testing.T, f snapshotFixture, c store.SnapshotReservation) {
		t.Helper()
		got, err := f.d.GetSnapshotRecord(ctx, c.Atespace, c.TagName)
		if err != nil || got.Atespace != c.Atespace || got.TagName != c.TagName || got.TaskName != c.TaskName {
			t.Errorf("GetSnapshotRecord(%q, %q) = %+v, %v; want task %q", c.Atespace, c.TagName, got, err, c.TaskName)
		}
	}
	loses := func(t *testing.T, f snapshotFixture, c store.SnapshotReservation) {
		t.Helper()
		if err := claimTag(f, c)(); !errors.Is(err, store.ErrTaskConflict) {
			t.Errorf("second claim = %v; want ErrTaskConflict", err)
		}
		assertClaim(t, f.r, c)
		if err := f.r.AbortSnapshotReservation(ctx, c.Atespace, c.TaskName, c.TaskUID, c.OperationID); err != nil {
			t.Errorf("abort of the loser = %v", err)
		}
	}
	first, second := taskClaim("default", "task", "uid-1", "tag"), taskClaim("default", "other", "uid-2", "tag")

	f := newSnapshotFixture(t)
	f.start(t, first)
	f.start(t, second)
	noRecord(t, f, "default", "tag") // A reservation alone claims nothing.
	if err := claimTag(f, first)(); err != nil {
		t.Fatal(err)
	}
	record(t, f, first)
	if got, err := f.d.GetSnapshotRecord(ctx, "", "tag"); err != nil || got.TaskName != "task" {
		t.Errorf("GetSnapshotRecord with no atespace = %+v, %v", got, err)
	}
	noRecord(t, f, "other", "tag")
	loses(t, f, second)
	record(t, f, first)

	for range 200 {
		f := newSnapshotFixture(t)
		f.start(t, first)
		f.start(t, second)
		errA, errB := together(claimTag(f, first), claimTag(f, second))
		winner, loser, lost := first, second, errB
		if errA != nil {
			winner, loser, lost = second, first, errA
		}
		if (errA == nil) == (errB == nil) || !errors.Is(lost, store.ErrTaskConflict) {
			t.Fatalf("two claims = %v, %v; want one success and one ErrTaskConflict", errA, errB)
		}
		record(t, f, winner)
		assertClaim(t, f.r, loser)
	}

	// Another scope is free. The separator in a value does not join two scopes.
	f = newSnapshotFixture(t)
	for _, c := range []store.SnapshotReservation{
		first,
		taskClaim("other", "task", "uid-3", "tag"),
		taskClaim("default", "third", "uid-4", "tag-2"),
		taskClaim("a:b", "task", "uid-5", "c"),
		taskClaim("a", "task", "uid-6", "b:c"),
	} {
		f.start(t, c)
		if err := claimTag(f, c)(); err != nil {
			t.Fatalf("claim of (%q, %q) = %v", c.Atespace, c.TagName, err)
		}
		record(t, f, c)
	}
	record(t, f, taskClaim("a:b", "task", "uid-5", "c"))

	for _, end := range []int{5, 7} {
		f := inPhase(t, store.SnapshotPhaseCreateDispatched)
		done := f.apply(t, end, "default", "task")
		late := taskClaim("default", "other", "uid-2", "tag")
		f.start(t, late)
		loses(t, f, late)

		if err := f.s.DeleteTask(ctx, "default", "task"); err != nil {
			t.Fatal(err)
		}
		again := taskClaim("default", "task", "uid-7", "tag")
		f.start(t, again)
		loses(t, f, again)
		if got, err := f.d.GetSnapshotRecord(ctx, "default", "tag"); err != nil || got != done {
			t.Errorf("record = %+v, %v; want %+v", got, err, done)
		}
	}
}

func TestSnapshotProvenance(t *testing.T) {
	ctx := t.Context()
	for _, edge := range []int{5, 6, 7} {
		e := snapshotEdges[edge]
		f := inPhase(t, store.SnapshotPhaseSuspendIntent)
		want := store.SnapshotRecord{SnapshotReservation: claim("default", "task", "uid-1", "op"), ActorName: "task"}
		want.Phase = e.to
		want.SuspendAttemptID = f.apply(t, 1, "default", "task").SuspendAttemptID
		f.apply(t, 3, "default", "task")
		if e.from == store.SnapshotPhaseCreateDispatched {
			want.CreateAttemptID = f.apply(t, 4, "default", "task").CreateAttemptID
		}
		if e.to == store.SnapshotPhaseSucceeded {
			want.TagUID = "tag-uid"
		}
		last := transition(e, f.held(t, "default", "task"))

		if e.to == store.SnapshotPhaseSucceeded {
			for _, bad := range []string{"", "wrong", "x\x00", "x\xff"} {
				for name, field := range map[string]func(*store.SnapshotTag) *string{
					"atespace": func(v *store.SnapshotTag) *string { return &v.Atespace },
					"name":     func(v *store.SnapshotTag) *string { return &v.Name },
					"UID":      func(v *store.SnapshotTag) *string { return &v.UID },
					"source":   func(v *store.SnapshotTag) *string { return &v.SourceActor },
					"template": func(v *store.SnapshotTag) *string { return &v.TemplateUID },
				} {
					if name == "UID" && bad == "wrong" {
						continue // Any valid UID is permitted.
					}
					tr := last
					*field(&tr.Evidence.Tag) = bad
					f.denied(t, ctx, "tag "+name, tr, nil)
				}
			}
			incomplete := last
			incomplete.Evidence.CopyComplete = false
			f.denied(t, ctx, "copy not complete", incomplete, nil)
		}

		got, err := f.d.TransitionSnapshot(ctx, last)
		if err != nil || got != want {
			t.Fatalf("edge %d = %+v, %v; want %+v", edge+1, got, err, want)
		}
		assertNoClaim(t, f.r, "default", "task")
		got.TagUID, got.OperationID = "changed", "changed"
		read := func() {
			t.Helper()
			if stored, err := f.d.GetSnapshotRecord(ctx, "default", "tag"); err != nil || stored != want {
				t.Errorf("record after edge %d = %+v, %v; want %+v", edge+1, stored, err, want)
			}
		}
		read()

		// No later call can overwrite the record.
		f.denied(t, ctx, "replay", last, store.ErrNotFound)
		success := transition(snapshotEdges[5], last.From)
		success.From.Phase, success.Evidence.Tag.UID = store.SnapshotPhaseCreateDispatched, "tag-uid-2"
		f.denied(t, ctx, "second completion", success, store.ErrNotFound)
		terminal := success
		terminal.From = want.SnapshotReservation
		f.denied(t, ctx, "from a terminal phase", terminal, nil)
		read()

		// The barrier is open: an ordinary write and a new reservation pass.
		if err := f.s.UpdateTaskStatus(ctx, "default", "task", &v1alpha1.TaskStatus{}); err != nil {
			t.Fatal(err)
		}
		if err := f.s.DeleteTask(ctx, "default", "task"); err != nil {
			t.Fatal(err)
		}
		f.denied(t, ctx, "late completion without a task", success, store.ErrNotFound)
		f.start(t, claim("default", "task", "uid-2", "op-2"))
		read()
		f.denied(t, ctx, "late completion after recreation", success, store.ErrTaskConflict)
		next := f.held(t, "default", "task")
		f.denied(t, ctx, "new claim of a used tag", transition(snapshotEdges[0], next), store.ErrTaskConflict)
		assertClaim(t, f.r, claim("default", "task", "uid-2", "op-2"))
		read()
	}
}
