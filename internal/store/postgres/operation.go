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
	"fmt"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/jackc/pgx/v5"
)

// Each operation token has its own row in task_operations. Each transaction
// takes the key lock, then reads tasks, then task_operations. A schema start
// takes the tables in the same order, so the two cannot deadlock.

var _ store.TaskOperator = (*Store)(nil)

// lockOperation locks the key of op and returns the task data. exists is false
// if the name has no task.
func lockOperation(ctx context.Context, tx pgx.Tx, atespace, name string) (data, claim []byte, exists bool, err error) {
	data, claim, err = lockTask(ctx, tx, atespace, name)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, false, nil
	}
	if err != nil {
		return nil, nil, false, fmt.Errorf("getting task: %w", err)
	}
	return data, claim, true, nil
}

// matchTask checks that the stored task is the task that op names.
func matchTask(op store.TaskOperation, data []byte, exists bool) error {
	if op.Absent == exists {
		return store.ErrTaskConflict
	}
	if !exists {
		return nil
	}
	var task v1alpha1.Task
	if err := unmarshalOpts.Unmarshal(data, &task); err != nil {
		return fmt.Errorf("unmarshaling task: %w", err)
	}
	if task.GetMetadata().GetUid() != op.TaskUID {
		return store.ErrTaskConflict
	}
	return nil
}

// hasOperation reports if the key has an operation row that agrees with where.
// where is a constant, never user input.
func hasOperation(ctx context.Context, tx pgx.Tx, atespace, name, where string, args ...any) (bool, error) {
	var found bool
	err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT FROM task_operations WHERE atespace = $1 AND name = $2 AND `+where+`)`,
		append([]any{atespace, name}, args...)...).Scan(&found)
	if err != nil {
		return false, fmt.Errorf("getting task operations: %w", err)
	}
	return found, nil
}

// checkOwner checks that op is the current operation of its key.
func checkOwner(ctx context.Context, tx pgx.Tx, op store.TaskOperation, data []byte, exists bool) error {
	owner, err := hasOperation(ctx, tx, op.Atespace, op.TaskName,
		`current AND token = $3 AND absent = $4 AND task_uid = $5`, op.Token, op.Absent, op.TaskUID)
	if err != nil {
		return err
	}
	if !owner {
		return store.ErrTaskConflict
	}
	return matchTask(op, data, exists)
}

// writeTask runs write in a transaction that holds the key lock, after it
// checks that the caller can write the task.
func (s *Store) writeTask(ctx context.Context, atespace, name string, write func(tx pgx.Tx, data []byte, exists bool) error) error {
	op, ok := store.TaskOperationFrom(ctx)
	if ok {
		if err := op.Validate(); err != nil {
			return err
		}
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		data, claim, exists, err := lockOperation(ctx, tx, atespace, name)
		if err != nil {
			return err
		}
		if claim != nil {
			return store.ErrTaskConflict
		}
		if ok {
			if op.Atespace != atespace || op.TaskName != name {
				return store.ErrTaskConflict
			}
			err = checkOwner(ctx, tx, op, data, exists)
		} else {
			var owned bool
			owned, err = hasOperation(ctx, tx, atespace, name, `current`)
			if owned {
				err = store.ErrTaskConflict
			}
		}
		if err != nil {
			return err
		}
		return write(tx, data, exists)
	})
}

// BeginTaskOperation implements store.TaskOperator.
func (s *Store) BeginTaskOperation(ctx context.Context, op store.TaskOperation) error {
	if err := op.Validate(); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		data, claim, exists, err := lockOperation(ctx, tx, op.Atespace, op.TaskName)
		if err != nil {
			return err
		}
		if claim != nil {
			return store.ErrTaskConflict
		}
		if err := matchTask(op, data, exists); err != nil {
			return err
		}
		used, err := hasOperation(ctx, tx, op.Atespace, op.TaskName, `token = $3`, op.Token)
		if err != nil {
			return err
		}
		if used {
			return store.ErrTaskConflict
		}
		// An admitted operation sent nothing. A dispatched one can still take effect.
		if _, err := tx.Exec(ctx, `DELETE FROM task_operations WHERE atespace = $1 AND name = $2 AND phase = $3`,
			op.Atespace, op.TaskName, store.TaskOperationPhaseAdmitted); err != nil {
			return fmt.Errorf("removing admitted task operations: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE task_operations SET current = false WHERE atespace = $1 AND name = $2 AND current`,
			op.Atespace, op.TaskName); err != nil {
			return fmt.Errorf("superseding task operation: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO task_operations (atespace, name, token, absent, task_uid, phase, current)
			VALUES ($1, $2, $3, $4, $5, $6, true)`,
			op.Atespace, op.TaskName, op.Token, op.Absent, op.TaskUID, store.TaskOperationPhaseAdmitted); err != nil {
			return fmt.Errorf("saving task operation: %w", err)
		}
		return nil
	})
}

// DispatchTaskOperation implements store.TaskOperator.
func (s *Store) DispatchTaskOperation(ctx context.Context, op store.TaskOperation) error {
	if err := op.Validate(); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		data, _, exists, err := lockOperation(ctx, tx, op.Atespace, op.TaskName)
		if err != nil {
			return err
		}
		if err := checkOwner(ctx, tx, op, data, exists); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE task_operations SET phase = $4 WHERE atespace = $1 AND name = $2 AND token = $3`,
			op.Atespace, op.TaskName, op.Token, store.TaskOperationPhaseDispatched); err != nil {
			return fmt.Errorf("dispatching task operation: %w", err)
		}
		return nil
	})
}

// FinishTaskOperation implements store.TaskOperator.
func (s *Store) FinishTaskOperation(ctx context.Context, op store.TaskOperation) error {
	if err := op.Validate(); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, _, _, err := lockOperation(ctx, tx, op.Atespace, op.TaskName); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM task_operations WHERE atespace = $1 AND name = $2 AND token = $3`,
			op.Atespace, op.TaskName, op.Token); err != nil {
			return fmt.Errorf("finishing task operation: %w", err)
		}
		return nil
	})
}
