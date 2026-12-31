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

package memory

import (
	"context"
	"errors"

	"github.com/google/ax/internal/store"
)

var (
	_ store.SnapshotReserver   = (*MemoryStore)(nil)
	_ store.SnapshotDispatcher = (*MemoryStore)(nil)
)

// ReserveSnapshot implements store.SnapshotReserver.
func (s *MemoryStore) ReserveSnapshot(ctx context.Context, r store.SnapshotReservation) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !r.Complete() {
		return errors.New("snapshot reservation: all identity fields are required, in UTF-8 without NUL")
	}
	key := taskKey(r.Atespace, r.TaskName)

	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[key]
	if !ok {
		return store.ErrNotFound
	}
	if _, held := s.snapshots[key]; held || len(s.operations[key]) != 0 || t.GetMetadata().GetUid() != r.TaskUID || t.GetMetadata().GetDeleteTime() != nil {
		return store.ErrTaskConflict
	}
	r.Phase = store.SnapshotPhaseReserved
	s.snapshots[key] = r
	return nil
}

// GetSnapshotReservation implements store.SnapshotReserver.
func (s *MemoryStore) GetSnapshotReservation(_ context.Context, atespace, name string) (store.SnapshotReservation, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	r, ok := s.snapshots[taskKey(atespace, name)]
	if !ok {
		return store.SnapshotReservation{}, store.ErrNotFound
	}
	return r, nil
}

// AbortSnapshotReservation implements store.SnapshotReserver.
func (s *MemoryStore) AbortSnapshotReservation(ctx context.Context, atespace, name, taskUID, operationID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !store.ValidIdentity(atespace, name, taskUID, operationID) {
		return errors.New("snapshot abort: atespace, task name, task UID and operation ID are required, in UTF-8 without NUL")
	}
	key := taskKey(atespace, name)

	s.mu.Lock()
	defer s.mu.Unlock()

	r, ok := s.snapshots[key]
	if !ok {
		return store.ErrNotFound
	}
	// Task writes fail while a claim exists, so r.TaskUID is the current UID.
	if r.TaskUID != taskUID || r.OperationID != operationID || r.Phase != store.SnapshotPhaseReserved {
		return store.ErrTaskConflict
	}
	delete(s.snapshots, key)
	return nil
}

// TransitionSnapshot implements store.SnapshotDispatcher.
func (s *MemoryStore) TransitionSnapshot(ctx context.Context, t store.SnapshotTransition) (store.SnapshotRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return store.SnapshotRecord{}, err
	}

	key, tagKey := taskKey(t.From.Atespace, t.From.TaskName), taskKey(t.From.Atespace, t.From.TagName)
	var held *store.SnapshotReservation
	if r, ok := s.snapshots[key]; ok {
		held = &r
	}
	var claim *store.SnapshotRecord
	if r, ok := s.snapshotRecords[tagKey]; ok {
		claim = &r
	}
	next, err := t.Apply(s.tasks[key], held, claim)
	if err != nil {
		return store.SnapshotRecord{}, err
	}
	s.snapshotRecords[tagKey] = next
	if next.Terminal() {
		delete(s.snapshots, key)
	} else {
		s.snapshots[key] = next.SnapshotReservation
	}
	return next, nil
}

// GetSnapshotRecord implements store.SnapshotDispatcher.
func (s *MemoryStore) GetSnapshotRecord(_ context.Context, atespace, tagName string) (store.SnapshotRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	r, ok := s.snapshotRecords[taskKey(atespace, tagName)]
	if !ok {
		return store.SnapshotRecord{}, store.ErrNotFound
	}
	return r, nil
}
