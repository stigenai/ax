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

var _ store.SnapshotReserver = (*MemoryStore)(nil)

// ReserveSnapshot implements store.SnapshotReserver.
func (s *MemoryStore) ReserveSnapshot(ctx context.Context, r store.SnapshotReservation) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, v := range []string{
		r.Atespace, r.TaskName, r.TaskUID, r.OperationID, r.TagName,
		r.ActorUID, r.TemplateAtespace, r.TemplateName, r.TemplateUID,
	} {
		if v == "" {
			return errors.New("snapshot reservation: all identity fields are required")
		}
	}
	key := taskKey(r.Atespace, r.TaskName)

	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[key]
	if !ok {
		return store.ErrNotFound
	}
	if _, held := s.snapshots[key]; held || t.GetMetadata().GetUid() != r.TaskUID || t.GetMetadata().GetDeleteTime() != nil {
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
	if atespace == "" || name == "" || taskUID == "" || operationID == "" {
		return errors.New("snapshot abort: atespace, task name, task UID and operation ID are required")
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
