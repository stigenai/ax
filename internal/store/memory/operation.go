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

	"github.com/google/ax/internal/store"
)

type operation struct {
	spec    store.TaskOperation
	phase   string
	current bool
}

var _ store.TaskOperator = (*MemoryStore)(nil)

func (s *MemoryStore) BeginTaskOperation(ctx context.Context, op store.TaskOperation) error {
	if err := op.Validate(); err != nil {
		return err
	}
	key := taskKey(op.Atespace, op.TaskName)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	rows := s.operations[key]
	if _, held := s.snapshots[key]; held || rows[op.Token] != nil || !s.matchesTask(key, op) {
		return store.ErrTaskConflict
	}
	if rows == nil {
		rows = make(map[string]*operation)
		s.operations[key] = rows
	}
	for token, row := range rows {
		if row.phase == store.TaskOperationPhaseAdmitted {
			delete(rows, token)
		} else {
			row.current = false
		}
	}
	rows[op.Token] = &operation{spec: op, phase: store.TaskOperationPhaseAdmitted, current: true}
	return nil
}

func (s *MemoryStore) DispatchTaskOperation(ctx context.Context, op store.TaskOperation) error {
	if err := op.Validate(); err != nil {
		return err
	}
	key := taskKey(op.Atespace, op.TaskName)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	row := s.operations[key][op.Token]
	if row == nil || !row.current || row.spec != op || !s.matchesTask(key, op) {
		return store.ErrTaskConflict
	}
	row.phase = store.TaskOperationPhaseDispatched
	return nil
}

func (s *MemoryStore) FinishTaskOperation(ctx context.Context, op store.TaskOperation) error {
	if err := op.Validate(); err != nil {
		return err
	}
	key := taskKey(op.Atespace, op.TaskName)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	rows := s.operations[key]
	delete(rows, op.Token)
	if len(rows) == 0 {
		delete(s.operations, key)
	}
	return nil
}

func (s *MemoryStore) matchesTask(key bindingKey, op store.TaskOperation) bool {
	task, exists := s.tasks[key]
	return op.Absent != exists && (!exists || task.GetMetadata().GetUid() == op.TaskUID)
}

func (s *MemoryStore) checkTaskWrite(key bindingKey, op store.TaskOperation, hasOperation bool) error {
	if _, held := s.snapshots[key]; held {
		return store.ErrTaskConflict
	}
	rows := s.operations[key]
	if hasOperation {
		row := rows[op.Token]
		if row == nil || !row.current || row.spec != op || !s.matchesTask(key, op) {
			return store.ErrTaskConflict
		}
		return nil
	}
	for _, row := range rows {
		if row.current {
			return store.ErrTaskConflict
		}
	}
	return nil
}
