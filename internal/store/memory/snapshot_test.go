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
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/store/storetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/timestamppb"
	"testing"
)

func snapshotHarness() storetest.SnapshotHarness {
	return storetest.SnapshotHarness{
		Rounds: 200,
		New: func(t *testing.T) (storetest.SnapshotBackend, storetest.SnapshotBackend) {
			s, _ := snapshotStore(t)
			return s, s
		},
		SetPhase: func(t *testing.T, s storetest.SnapshotBackend, atespace, name, phase string) {
			s.(*memory.MemoryStore).SetSnapshotPhase(atespace, name, phase)
		},
	}
}

func TestSnapshotDispatchCAS(t *testing.T) { storetest.SnapshotDispatchCAS(t, snapshotHarness()) }
func TestSnapshotTagClaim(t *testing.T)    { storetest.SnapshotTagClaim(t, snapshotHarness()) }
func TestSnapshotProvenance(t *testing.T)  { storetest.SnapshotProvenance(t, snapshotHarness()) }

func TestSnapshotDispatchBadTask(t *testing.T) {
	for i, edge := range storetest.SnapshotEdges {
		f := snapshotHarness().InPhase(t, edge.From)
		good := f.Transition(t, i)
		deleting := snapshotTask("default", "task", "uid-1", "a")
		deleting.Metadata.DeleteTime = timestamppb.Now()
		for name, task := range map[string]*v1alpha1.Task{
			"no task":     nil,
			"another UID": snapshotTask("default", "task", "uid-2", "a"),
			"delete time": deleting,
		} {
			f.A.(*memory.MemoryStore).ReplaceTaskForTest("default", "task", task)
			f.Denied(t, t.Context(), name, good, store.ErrTaskConflict)
		}
	}
}
