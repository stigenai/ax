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
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestListPagination(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()
	for _, name := range []string{"c", "a", "b"} {
		if err := s.SaveWorkspace(ctx, &v1alpha1.Workspace{
			Metadata: &v1alpha1.ObjectMeta{Name: "ws-" + name, Atespace: "default"},
		}); err != nil {
			t.Fatal(err)
		}
		if err := s.SaveTask(ctx, &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: "task-" + name, Atespace: "default"},
		}); err != nil {
			t.Fatal(err)
		}
	}

	wsNames := func(items []*v1alpha1.Workspace) []string {
		var out []string
		for _, ws := range items {
			out = append(out, ws.GetMetadata().GetName())
		}
		return out
	}
	taskNames := func(items []*v1alpha1.Task) []string {
		var out []string
		for _, task := range items {
			out = append(out, task.GetMetadata().GetName())
		}
		return out
	}

	page, err := s.ListWorkspaces(ctx, "default", 1, 1)
	if err != nil || !slices.Equal(wsNames(page), []string{"ws-b"}) {
		t.Fatalf("ListWorkspaces(limit=1, offset=1) = %v, %v; want [ws-b]", wsNames(page), err)
	}

	// Negative offset clamps to 0 and limit <= 0 applies default page limit.
	allWS, err := s.ListWorkspaces(ctx, "default", 0, -5)
	if err != nil || !slices.Equal(wsNames(allWS), []string{"ws-a", "ws-b", "ws-c"}) {
		t.Fatalf("ListWorkspaces(limit=0, offset=-5) = %v, %v; want [ws-a ws-b ws-c]", wsNames(allWS), err)
	}
	allTasks, err := s.ListTasks(ctx, "default", 0, -1)
	if err != nil || !slices.Equal(taskNames(allTasks), []string{"task-a", "task-b", "task-c"}) {
		t.Fatalf("ListTasks(limit=0, offset=-1) = %v, %v; want [task-a task-b task-c]", taskNames(allTasks), err)
	}

	empty, err := s.ListWorkspaces(ctx, "default", 10, 99)
	if err != nil || len(empty) != 0 {
		t.Fatalf("ListWorkspaces(offset=99) = %v, %v; want empty", wsNames(empty), err)
	}

	// Large limit + positive offset must not overflow int64 and panic.
	maxWS, err := s.ListWorkspaces(ctx, "default", math.MaxInt64, 1)
	if err != nil || !slices.Equal(wsNames(maxWS), []string{"ws-b", "ws-c"}) {
		t.Fatalf("ListWorkspaces(limit=MaxInt64, offset=1) = %v, %v; want [ws-b ws-c]", wsNames(maxWS), err)
	}
	maxTasks, err := s.ListTasks(ctx, "default", math.MaxInt64, 1)
	if err != nil || !slices.Equal(taskNames(maxTasks), []string{"task-b", "task-c"}) {
		t.Fatalf("ListTasks(limit=MaxInt64, offset=1) = %v, %v; want [task-b task-c]", taskNames(maxTasks), err)
	}
}

func TestUpdateWorkspaceStatus(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()

	if err := s.UpdateWorkspaceStatus(ctx, "default", "missing", &v1alpha1.WorkspaceStatus{Phase: v1alpha1.WorkspacePhaseReady}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("UpdateWorkspaceStatus(missing) = %v, want ErrNotFound", err)
	}

	if err := s.SaveWorkspace(ctx, &v1alpha1.Workspace{
		Metadata: &v1alpha1.ObjectMeta{Name: "ws-1", Atespace: "default"},
	}); err != nil {
		t.Fatal(err)
	}

	st := &v1alpha1.WorkspaceStatus{
		Phase:          v1alpha1.WorkspacePhaseFailed,
		LastSetupError: "clone failed",
	}
	if err := s.UpdateWorkspaceStatus(ctx, "default", "ws-1", st); err != nil {
		t.Fatalf("UpdateWorkspaceStatus: %v", err)
	}
	// Mutating caller's status after update must not mutate stored workspace.
	st.Phase = v1alpha1.WorkspacePhaseReady

	got, err := s.GetWorkspace(ctx, "default", "ws-1")
	if err != nil {
		t.Fatalf("GetWorkspace: %v", err)
	}
	if got.GetStatus().GetPhase() != v1alpha1.WorkspacePhaseFailed || got.GetStatus().GetLastSetupError() != "clone failed" {
		t.Fatalf("stored workspace status = %+v, want Failed / clone failed", got.GetStatus())
	}
}

func TestDeleteModel(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()

	if err := s.SaveModel(ctx, &v1alpha1.Model{Metadata: &v1alpha1.ObjectMeta{Name: "m", Atespace: "default"}}); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteModel(ctx, "default", "m"); err != nil {
		t.Fatalf("DeleteModel: %v", err)
	}
	if err := s.DeleteModel(ctx, "default", "m"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("DeleteModel(missing) = %v, want ErrNotFound", err)
	}
}

func TestSaveAndUpdateTask(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()

	if err := s.UpdateTaskStatus(ctx, "default", "missing", &v1alpha1.TaskStatus{}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("UpdateTaskStatus(missing) = %v, want ErrNotFound", err)
	}

	// SaveTask preserves TASK_STATE_UNSPECIFIED.
	if err := s.SaveTask(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t1", Atespace: "default"},
	}); err != nil {
		t.Fatalf("SaveTask: %v", err)
	}
	got, err := s.GetTask(ctx, "default", "t1")
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if got.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_UNSPECIFIED {
		t.Fatalf("stored state = %v, want UNSPECIFIED", got.GetStatus().GetState())
	}

	st := &v1alpha1.TaskStatus{State: v1alpha1.TaskState_TASK_STATE_SUSPENDED}
	if err := s.UpdateTaskStatus(ctx, "default", "t1", st); err != nil {
		t.Fatalf("UpdateTaskStatus: %v", err)
	}
	// Mutating caller's status after update must not mutate stored task.
	st.State = v1alpha1.TaskState_TASK_STATE_RUNNING

	got, err = s.GetTask(ctx, "default", "t1")
	if err != nil {
		t.Fatalf("GetTask after update: %v", err)
	}
	if got.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_SUSPENDED {
		t.Fatalf("stored state after update = %v, want SUSPENDED", got.GetStatus().GetState())
	}
}

func TestListWorkspaceNamesBySetupGateway(t *testing.T) {
	s := memory.NewStore()
	ctx := t.Context()
	for i := range 53 {
		atespace, gateway := "ns1", "gw"
		if i == 51 {
			atespace = "ns2"
		}
		if i == 52 {
			gateway = "other"
		}
		if err := s.SaveWorkspace(ctx, &v1alpha1.Workspace{
			Metadata: &v1alpha1.ObjectMeta{Atespace: atespace, Name: fmt.Sprintf("ws-%d", i)},
			Spec:     &v1alpha1.WorkspaceSpec{Setup: &v1alpha1.WorkspaceSetup{Gateway: &v1alpha1.GatewayRef{Name: gateway}}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SaveWorkspace(ctx, &v1alpha1.Workspace{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "ns1", Name: "ws-no-gateway"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveWorkspace(ctx, &v1alpha1.Workspace{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "ws-default"},
		Spec:     &v1alpha1.WorkspaceSpec{Setup: &v1alpha1.WorkspaceSetup{Gateway: &v1alpha1.GatewayRef{Name: "gw"}}},
	}); err != nil {
		t.Fatal(err)
	}
	names, err := s.ListWorkspaceNamesBySetupGateway(ctx, "", "gw", 0)
	if err != nil || !slices.Equal(names, []string{"ws-default"}) {
		t.Fatalf("query with empty atespace = %v, %v; want [ws-default]", names, err)
	}
	check := func(gateway string, limit int64, count int) []string {
		t.Helper()
		names, err := s.ListWorkspaceNamesBySetupGateway(ctx, "ns1", gateway, limit)
		if err != nil || len(names) != count {
			t.Fatalf("query %q, limit %d = %v, %v; want %d names", gateway, limit, names, err, count)
		}
		return names
	}
	check("gw", 0, 51)
	check("gw", 1, 1)
	check("", 0, 0)
	check("absent", 0, 0)
	if err := s.UpdateWorkspaceStatus(ctx, "ns1", "ws-0", &v1alpha1.WorkspaceStatus{Phase: v1alpha1.WorkspacePhaseFailed}); err != nil {
		t.Fatal(err)
	}
	check("gw", 0, 51)
	if err := s.DeleteWorkspace(ctx, "ns1", "ws-0"); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(check("gw", 0, 50), "ws-0") {
		t.Fatal("query returned deleted workspace")
	}
}

func TestListTaskNamesByWorkspaceAndGateway(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()

	tasks := []*v1alpha1.Task{
		{
			Metadata: &v1alpha1.ObjectMeta{Atespace: "ns1", Name: "t-b"},
			Spec: &v1alpha1.TaskSpec{
				Workspace: &v1alpha1.WorkspaceRef{Name: "ws-1"},
				Gateway:   &v1alpha1.GatewayRef{Name: "gw-1"},
			},
		},
		{
			Metadata: &v1alpha1.ObjectMeta{Atespace: "ns1", Name: "t-a"},
			Spec: &v1alpha1.TaskSpec{
				Workspace: &v1alpha1.WorkspaceRef{Name: "ws-1"},
			},
		},
		{
			Metadata: &v1alpha1.ObjectMeta{Atespace: "ns2", Name: "t-other"},
			Spec: &v1alpha1.TaskSpec{
				Workspace: &v1alpha1.WorkspaceRef{Name: "ws-1"},
				Gateway:   &v1alpha1.GatewayRef{Name: "gw-1"},
			},
		},
		{
			Metadata: &v1alpha1.ObjectMeta{Atespace: "ns1", Name: "t-unbound"},
			Spec:     &v1alpha1.TaskSpec{},
		},
	}
	for _, task := range tasks {
		if err := s.SaveTask(ctx, task); err != nil {
			t.Fatalf("SaveTask(%s): %v", task.Metadata.Name, err)
		}
	}

	// All matching tasks in ns1, no limit.
	got, err := s.ListTaskNamesByWorkspace(ctx, "ns1", "ws-1", 0)
	if err != nil || !slices.Equal(got, []string{"t-a", "t-b"}) {
		t.Fatalf("ListTaskNamesByWorkspace(ns1, ws-1, 0) = %v, %v; want [t-a t-b]", got, err)
	}

	// limit=1 caps results.
	got, err = s.ListTaskNamesByWorkspace(ctx, "ns1", "ws-1", 1)
	if err != nil || !slices.Equal(got, []string{"t-a"}) {
		t.Fatalf("ListTaskNamesByWorkspace(ns1, ws-1, 1) = %v, %v; want [t-a]", got, err)
	}

	// Gateway index isolates by atespace.
	got, err = s.ListTaskNamesByGateway(ctx, "ns1", "gw-1", 0)
	if err != nil || !slices.Equal(got, []string{"t-b"}) {
		t.Fatalf("ListTaskNamesByGateway(ns1, gw-1, 0) = %v, %v; want [t-b]", got, err)
	}

	// Empty target returns no results.
	got, err = s.ListTaskNamesByWorkspace(ctx, "ns1", "", 0)
	if err != nil || len(got) != 0 {
		t.Fatalf("ListTaskNamesByWorkspace(empty) = %v, %v; want empty", got, err)
	}

	// Re-saving a task updates the index.
	if err := s.SaveTask(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "ns1", Name: "t-a"},
		Spec:     &v1alpha1.TaskSpec{Workspace: &v1alpha1.WorkspaceRef{Name: "ws-2"}},
	}); err != nil {
		t.Fatalf("SaveTask(rebind): %v", err)
	}
	got, err = s.ListTaskNamesByWorkspace(ctx, "ns1", "ws-1", 0)
	if err != nil || !slices.Equal(got, []string{"t-b"}) {
		t.Fatalf("after rebind, ws-1 = %v, %v; want [t-b]", got, err)
	}
	got, err = s.ListTaskNamesByWorkspace(ctx, "ns1", "ws-2", 0)
	if err != nil || !slices.Equal(got, []string{"t-a"}) {
		t.Fatalf("after rebind, ws-2 = %v, %v; want [t-a]", got, err)
	}

	// Deleting a task removes it from both indexes.
	if err := s.DeleteTask(ctx, "ns1", "t-b"); err != nil {
		t.Fatalf("DeleteTask: %v", err)
	}
	got, err = s.ListTaskNamesByWorkspace(ctx, "ns1", "ws-1", 0)
	if err != nil || len(got) != 0 {
		t.Fatalf("after delete, ws-1 = %v, %v; want empty", got, err)
	}
	got, err = s.ListTaskNamesByGateway(ctx, "ns1", "gw-1", 0)
	if err != nil || len(got) != 0 {
		t.Fatalf("after delete, gw-1 = %v, %v; want empty", got, err)
	}
}

func snapshotStore(t *testing.T) (*memory.MemoryStore, store.SnapshotReserver) {
	t.Helper()
	s := memory.NewStore()
	r, ok := any(s).(store.SnapshotReserver)
	if !ok {
		t.Fatal("MemoryStore does not implement store.SnapshotReserver")
	}
	return s, r
}

func snapshotTask(atespace, name, uid, binding string) *v1alpha1.Task {
	return &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: atespace, Name: name, Uid: uid},
		Spec: &v1alpha1.TaskSpec{
			Workspace: &v1alpha1.WorkspaceRef{Name: "ws-" + binding},
			Gateway:   &v1alpha1.GatewayRef{Name: "gw-" + binding},
		},
		Status: &v1alpha1.TaskStatus{Actor: "actor-1"},
	}
}

// withDefaults returns task as SaveTask stores it.
func withDefaults(task *v1alpha1.Task) *v1alpha1.Task {
	task.ApiVersion, task.Kind = v1alpha1.APIVersion, v1alpha1.KindTask
	return task
}

func claim(atespace, name, uid, op string) store.SnapshotReservation {
	return store.SnapshotReservation{
		Atespace: atespace, TaskName: name, TaskUID: uid, OperationID: op,
		TagName: "tag", ActorUID: "actor-uid",
		TemplateAtespace: "templates", TemplateName: "template", TemplateUID: "template-uid",
	}
}

func saveTasks(t *testing.T, s *memory.MemoryStore, tasks ...*v1alpha1.Task) {
	t.Helper()
	for _, task := range tasks {
		if err := s.SaveTask(t.Context(), task); err != nil {
			t.Fatal(err)
		}
	}
}

func assertNoClaim(t *testing.T, r store.SnapshotReserver, atespace, name string) {
	t.Helper()
	if got, err := r.GetSnapshotReservation(t.Context(), atespace, name); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetSnapshotReservation(%q, %q) = %+v, %v; want ErrNotFound", atespace, name, got, err)
	}
}

func assertClaim(t *testing.T, r store.SnapshotReserver, want store.SnapshotReservation) {
	t.Helper()
	want.Phase = store.SnapshotPhaseReserved
	got, err := r.GetSnapshotReservation(t.Context(), want.Atespace, want.TaskName)
	if err != nil || got != want {
		t.Fatalf("GetSnapshotReservation = %+v, %v; want %+v", got, err, want)
	}
}

func TestSnapshotReservation(t *testing.T) {
	ctx := t.Context()
	s, r := snapshotStore(t)
	deleting := snapshotTask("default", "deleting", "uid-d", "a")
	deleting.Metadata.DeleteTime = timestamppb.Now()
	saveTasks(t, s,
		snapshotTask("default", "task", "uid-1", "a"),
		snapshotTask("default", "no-uid", "", "a"),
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
		// Both stores permit the same identities.
		"valid UTF-8": func(c *store.SnapshotReservation) { c.TagName = "tag\xff" },
		"NUL":         func(c *store.SnapshotReservation) { c.OperationID = "op\x00id" },
	}
	for field, clear := range omit {
		c := claim("default", "task", "uid-1", "op")
		clear(&c)
		err := r.ReserveSnapshot(ctx, c)
		if err == nil || errors.Is(err, store.ErrNotFound) || errors.Is(err, store.ErrTaskConflict) {
			t.Errorf("ReserveSnapshot without %s = %v; want a validation error", field, err)
		}
		assertNoClaim(t, r, "default", "task")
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
		assertNoClaim(t, r, tc.claim.Atespace, tc.claim.TaskName)
	}

	first := claim("default", "task", "uid-1", "op-1")
	first.Phase = "caller value"
	// Each permitted identity returns with the same bytes.
	first.OperationID, first.TagName = "op <&>\"\\\u2028\x01", "tag é 😀 \ufffd"
	input := first
	if err := r.ReserveSnapshot(ctx, input); err != nil {
		t.Fatal(err)
	}
	input.TagName = "changed input"
	assertNoClaim(t, r, "default\x00", "task")
	assertNoClaim(t, r, "default", "task\xff")
	got, err := r.GetSnapshotReservation(ctx, "", "task")
	if err != nil {
		t.Fatal(err)
	}
	got.TagName = "changed copy"
	for _, second := range []store.SnapshotReservation{first, claim("default", "task", "uid-1", "op-2")} {
		if err := r.ReserveSnapshot(ctx, second); !errors.Is(err, store.ErrTaskConflict) {
			t.Errorf("second ReserveSnapshot(%s) = %v; want ErrTaskConflict", second.OperationID, err)
		}
	}
	assertClaim(t, r, first)
}

// taskState is all that a task write can change.
type taskState struct {
	tasks    []*v1alpha1.Task
	bindings [][]string
}

func readTaskState(t *testing.T, s *memory.MemoryStore) taskState {
	t.Helper()
	ctx := t.Context()
	tasks, err := s.ListTasks(ctx, "", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	st := taskState{tasks: tasks}
	for _, atespace := range []string{"default", "other"} {
		for _, binding := range []string{"a", "b"} {
			ws, err := s.ListTaskNamesByWorkspace(ctx, atespace, "ws-"+binding, 0)
			if err != nil {
				t.Fatal(err)
			}
			gw, err := s.ListTaskNamesByGateway(ctx, atespace, "gw-"+binding, 0)
			if err != nil {
				t.Fatal(err)
			}
			st.bindings = append(st.bindings, ws, gw)
		}
	}
	return st
}

func assertTaskState(t *testing.T, s *memory.MemoryStore, want taskState) {
	t.Helper()
	got := readTaskState(t, s)
	if !slices.EqualFunc(got.tasks, want.tasks, func(a, b *v1alpha1.Task) bool { return proto.Equal(a, b) }) {
		t.Errorf("tasks = %v; want %v", got.tasks, want.tasks)
	}
	if !slices.EqualFunc(got.bindings, want.bindings, slices.Equal[[]string]) {
		t.Errorf("bindings = %v; want %v", got.bindings, want.bindings)
	}
}

// taskWrites are all the writes of the task "task" with UID "uid-1".
func taskWrites(s *memory.MemoryStore, atespace string) map[string]func(context.Context) error {
	save := func(change func(*v1alpha1.Task)) func(context.Context) error {
		return func(ctx context.Context) error {
			task := snapshotTask(atespace, "task", "uid-1", "a")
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
		"new bindings":   save(func(task *v1alpha1.Task) { task.Spec = snapshotTask("", "", "", "b").Spec }),
		"changed status": status(&v1alpha1.TaskStatus{Actor: "actor-2"}),
		"empty status":   status(&v1alpha1.TaskStatus{}),
		"removal":        func(ctx context.Context) error { return s.DeleteTask(ctx, atespace, "task") },
	}
}

func TestSnapshotWriteConflict(t *testing.T) {
	ctx := t.Context()
	s, r := snapshotStore(t)
	saveTasks(t, s,
		snapshotTask("default", "task", "uid-1", "a"),
		snapshotTask("default", "free", "uid-f", "a"),
		snapshotTask("other", "task", "uid-o", "a"),
	)
	held := claim("default", "task", "uid-1", "op-1")
	if err := r.ReserveSnapshot(ctx, held); err != nil {
		t.Fatal(err)
	}
	before := readTaskState(t, s)

	for _, atespace := range []string{"", "default"} {
		for name, write := range taskWrites(s, atespace) {
			t.Run(name+" in atespace "+atespace, func(t *testing.T) {
				if err := write(t.Context()); !errors.Is(err, store.ErrTaskConflict) {
					t.Errorf("write = %v; want ErrTaskConflict", err)
				}
				assertTaskState(t, s, before)
				assertClaim(t, r, held)
				got, err := s.GetTask(t.Context(), atespace, "task")
				if err != nil || !proto.Equal(got, withDefaults(snapshotTask("default", "task", "uid-1", "a"))) {
					t.Errorf("GetTask = %v, %v; want the saved task only", got, err)
				}
			})
		}
	}

	// Other keys stay free: another name, and the same name in another atespace.
	for _, free := range []store.SnapshotReservation{
		claim("default", "free", "uid-f", "op-f"),
		claim("other", "task", "uid-o", "op-o"),
	} {
		saveTasks(t, s, snapshotTask(free.Atespace, free.TaskName, free.TaskUID, "b"))
		if err := s.UpdateTaskStatus(ctx, free.Atespace, free.TaskName, &v1alpha1.TaskStatus{}); err != nil {
			t.Error(err)
		}
		if err := r.ReserveSnapshot(ctx, free); err != nil {
			t.Error(err)
		}
		assertClaim(t, r, free)
	}
	assertClaim(t, r, held)

	if err := s.DeleteTask(ctx, "default", "absent"); err != nil {
		t.Errorf("DeleteTask(absent) = %v; want nil", err)
	}
	if err := s.UpdateTaskStatus(ctx, "default", "absent", &v1alpha1.TaskStatus{}); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("UpdateTaskStatus(absent) = %v; want ErrNotFound", err)
	}
}

func TestSnapshotReservationRelease(t *testing.T) {
	ctx := t.Context()
	s, r := snapshotStore(t)
	saveTasks(t, s, snapshotTask("default", "task", "uid-1", "a"))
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
			if err == nil || errors.Is(err, store.ErrNotFound) || errors.Is(err, store.ErrTaskConflict) {
				t.Errorf("%s: abort = %v; want a validation error", name, err)
			}
		} else if !errors.Is(err, tc.want) {
			t.Errorf("%s: abort = %v; want %v", name, err, tc.want)
		}
		assertClaim(t, r, first)
	}

	s.SetSnapshotPhase("default", "task", "later phase")
	if err := r.AbortSnapshotReservation(ctx, "default", "task", "uid-1", "op-1"); !errors.Is(err, store.ErrTaskConflict) {
		t.Errorf("abort in another phase = %v; want ErrTaskConflict", err)
	}
	s.SetSnapshotPhase("default", "task", store.SnapshotPhaseReserved)
	assertClaim(t, r, first)

	if err := r.AbortSnapshotReservation(ctx, "default", "task", "uid-1", "op-1"); err != nil {
		t.Fatal(err)
	}
	assertNoClaim(t, r, "default", "task")
	if err := r.AbortSnapshotReservation(ctx, "default", "task", "uid-1", "op-1"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("repeated abort = %v; want ErrNotFound", err)
	}
	if err := r.ReserveSnapshot(canceled, first); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled reserve = %v; want context.Canceled", err)
	}
	assertNoClaim(t, r, "default", "task")

	// All three writes work again. Then the name gets a new task.
	saveTasks(t, s, snapshotTask("default", "task", "uid-1", "b"))
	if err := s.UpdateTaskStatus(ctx, "default", "task", &v1alpha1.TaskStatus{}); err != nil {
		t.Fatal(err)
	}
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
			saveTasks(t, s, snapshotTask("default", "task", next.TaskUID, "a"))
		}
		if err := r.ReserveSnapshot(ctx, next); err != nil {
			t.Fatal(err)
		}
		if err := r.AbortSnapshotReservation(ctx, "default", "task", "uid-1", "op-1"); !errors.Is(err, store.ErrTaskConflict) {
			t.Errorf("stale abort against %s = %v; want ErrTaskConflict", next.OperationID, err)
		}
		assertClaim(t, r, next)
		if err := s.DeleteTask(ctx, "default", "task"); !errors.Is(err, store.ErrTaskConflict) {
			t.Errorf("DeleteTask after stale abort = %v; want ErrTaskConflict", err)
		}
	}
}

// TestOpaqueKeys uses two pairs that are equal as atespace:name strings.
func TestOpaqueKeys(t *testing.T) {
	ctx := t.Context()
	s, r := snapshotStore(t)
	left := snapshotTask("a:b", "c", "uid-l", "a")
	right := snapshotTask("a", "b:c", "uid-r", "a")
	saveTasks(t, s, left, right)
	held := claim("a:b", "c", "uid-l", "op-l")
	if err := r.ReserveSnapshot(ctx, held); err != nil {
		t.Fatal(err)
	}

	got, err := s.GetTask(ctx, "a:b", "c")
	if err != nil || got.GetMetadata().GetUid() != "uid-l" {
		t.Errorf("GetTask(a:b, c) = %v, %v; want uid-l", got, err)
	}
	assertNoClaim(t, r, "a", "b:c")
	if err := r.AbortSnapshotReservation(ctx, "a", "b:c", "uid-l", "op-l"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("abort through the other pair = %v; want ErrNotFound", err)
	}
	assertClaim(t, r, held)

	if err := s.SaveTask(ctx, snapshotTask("a", "b:c", "uid-r", "b")); err != nil {
		t.Errorf("SaveTask(a, b:c) = %v", err)
	}
	if err := s.UpdateTaskStatus(ctx, "a", "b:c", &v1alpha1.TaskStatus{}); err != nil {
		t.Errorf("UpdateTaskStatus(a, b:c) = %v", err)
	}
	other := claim("a", "b:c", "uid-r", "op-r")
	if err := r.ReserveSnapshot(ctx, other); err != nil {
		t.Errorf("ReserveSnapshot(a, b:c) = %v", err)
	}
	assertClaim(t, r, other)
	assertClaim(t, r, held)
	if err := r.AbortSnapshotReservation(ctx, "a", "b:c", "uid-r", "op-r"); err != nil {
		t.Errorf("abort(a, b:c) = %v", err)
	}
	if err := s.DeleteTask(ctx, "a", "b:c"); err != nil {
		t.Errorf("DeleteTask(a, b:c) = %v", err)
	}
	if _, err := s.GetTask(ctx, "a:b", "c"); err != nil {
		t.Errorf("GetTask(a:b, c) after the other delete = %v", err)
	}
	assertClaim(t, r, held)
}

// TestListOrderByKey holds the list order: atespace:name, then atespace.
func TestListOrderByKey(t *testing.T) {
	s, _ := snapshotStore(t)
	saveTasks(t, s,
		snapshotTask("a:b", "c", "4", "a"),
		snapshotTask("a", "b:c", "3", "a"),
		snapshotTask("a", "a", "2", "a"),
		snapshotTask("a-b", "z", "1", "a"),
	)
	// Map order is random, so one read cannot prove a stable tie.
	for range 50 {
		tasks, err := s.ListTasks(t.Context(), "", 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, task := range tasks {
			got = append(got, task.GetMetadata().GetUid())
		}
		if want := []string{"1", "2", "3", "4"}; !slices.Equal(got, want) {
			t.Fatalf("list order = %v; want %v", got, want)
		}
	}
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
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	const rounds = 200

	for range rounds {
		s, r := snapshotStore(t)
		saveTasks(t, s, snapshotTask("default", "task", "uid-1", "a"))
		a, b := claim("default", "task", "uid-1", "op-a"), claim("default", "task", "uid-1", "op-b")
		errA, errB := together(
			func() error { return r.ReserveSnapshot(ctx, a) },
			func() error { return r.ReserveSnapshot(ctx, b) },
		)
		winner, loser := a, errB
		if errA != nil {
			winner, loser = b, errA
		}
		if (errA == nil) == (errB == nil) || !errors.Is(loser, store.ErrTaskConflict) {
			t.Fatalf("two claims = %v, %v; want one success and one ErrTaskConflict", errA, errB)
		}
		assertClaim(t, r, winner)
	}

	for _, name := range []string{"delete mark", "removal", "new UID"} {
		t.Run(name, func(t *testing.T) {
			for range rounds {
				s, r := snapshotStore(t)
				saveTasks(t, s, snapshotTask("default", "task", "uid-1", "a"))
				before := readTaskState(t, s)
				c := claim("default", "task", "uid-1", "op")
				write := taskWrites(s, "default")[name]
				claimErr, writeErr := together(
					func() error { return r.ReserveSnapshot(ctx, c) },
					func() error { return write(ctx) },
				)
				if claimErr == nil {
					if !errors.Is(writeErr, store.ErrTaskConflict) {
						t.Fatalf("claim first: write = %v; want ErrTaskConflict", writeErr)
					}
					assertTaskState(t, s, before)
					assertClaim(t, r, c)
					continue
				}
				if writeErr != nil {
					t.Fatalf("write first: claim = %v, write = %v", claimErr, writeErr)
				}
				assertNoClaim(t, r, "default", "task")
				got, err := s.GetTask(ctx, "default", "task")
				want := store.ErrTaskConflict
				switch name {
				case "removal":
					want = store.ErrNotFound
					if !errors.Is(err, store.ErrNotFound) {
						t.Fatalf("GetTask after removal = %v, %v", got, err)
					}
				case "delete mark":
					if got.GetMetadata().GetDeleteTime() == nil {
						t.Fatalf("GetTask = %v, %v; want the delete mark", got, err)
					}
				case "new UID":
					if got.GetMetadata().GetUid() != "uid-2" {
						t.Fatalf("GetTask = %v, %v; want uid-2", got, err)
					}
				}
				if !errors.Is(claimErr, want) {
					t.Fatalf("write first: claim = %v; want %v", claimErr, want)
				}
			}
		})
	}
}
