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
	"encoding/json"
	"errors"
	"fmt"
	"maps"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/jackc/pgx/v5"
)

// The claim is in tasks.snapshot_reservation, outside the task data. SQL NULL
// alone means free. Each other value blocks task writes, also a corrupt one.
// The key lock of lockTask puts claims, task operations and task writes in one
// order.

var (
	_ store.SnapshotReserver   = (*Store)(nil)
	_ store.SnapshotDispatcher = (*Store)(nil)
)

// lockTask locks the key of a task, also if the task does not exist, and then
// its row until tx ends. claim is nil if the task has
// no claim. It returns pgx.ErrNoRows if the task does not exist.
func lockTask(ctx context.Context, tx pgx.Tx, atespace, name string) (data, claim []byte, err error) {
	// This is its own statement, so the read below sees each earlier commit. A
	// hash collision only makes two keys wait for each other.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('ax:task-operation'), hashtext($1))`,
		atespace+"/"+name); err != nil {
		return nil, nil, err
	}
	err = tx.QueryRow(ctx,
		`SELECT data, snapshot_reservation FROM tasks WHERE atespace = $1 AND name = $2 FOR UPDATE`,
		atespace, name).Scan(&data, &claim)
	return data, claim, err
}

// decodeClaim rejects a claim that is not complete or that does not name the
// task of data. It also rejects a claim with a key that is not a field name.
func decodeClaim(data, claim []byte, atespace, name string) (store.SnapshotReservation, error) {
	var r store.SnapshotReservation
	var stored, exact map[string]string
	if err := errors.Join(json.Unmarshal(claim, &r), json.Unmarshal(claim, &stored)); err != nil {
		return store.SnapshotReservation{}, fmt.Errorf("decoding snapshot reservation: %w", err)
	}
	// A decode into r ignores the case of keys, so one key can replace another.
	again, _ := json.Marshal(r)       // A struct of strings always marshals,
	_ = json.Unmarshal(again, &exact) // and decodes into a map.
	if !maps.Equal(stored, exact) || r.Atespace != atespace || r.TaskName != name || r.Phase == "" || !r.Complete() {
		return store.SnapshotReservation{}, errors.New("corrupt snapshot reservation")
	}
	var task v1alpha1.Task
	if err := unmarshalOpts.Unmarshal(data, &task); err != nil {
		return store.SnapshotReservation{}, fmt.Errorf("unmarshaling task: %w", err)
	}
	if task.GetMetadata().GetUid() != r.TaskUID {
		return store.SnapshotReservation{}, errors.New("corrupt snapshot reservation: the task has a different UID")
	}
	return r, nil
}

// ReserveSnapshot implements store.SnapshotReserver.
func (s *Store) ReserveSnapshot(ctx context.Context, r store.SnapshotReservation) error {
	if !r.Complete() {
		return errors.New("snapshot reservation: all identity fields are required, in UTF-8 without NUL")
	}
	r.Phase = store.SnapshotPhaseReserved
	claim, _ := json.Marshal(r) // A struct of strings always marshals.
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		data, held, err := lockTask(ctx, tx, r.Atespace, r.TaskName)
		if errors.Is(err, pgx.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("getting task: %w", err)
		}
		if held != nil {
			return store.ErrTaskConflict
		}
		busy, err := hasOperation(ctx, tx, r.Atespace, r.TaskName, `true`)
		if err != nil {
			return err
		}
		if busy {
			return store.ErrTaskConflict
		}
		var task v1alpha1.Task
		if err := unmarshalOpts.Unmarshal(data, &task); err != nil {
			return fmt.Errorf("unmarshaling task: %w", err)
		}
		if task.GetMetadata().GetUid() != r.TaskUID || task.GetMetadata().GetDeleteTime() != nil {
			return store.ErrTaskConflict
		}
		if _, err := tx.Exec(ctx, `UPDATE tasks SET snapshot_reservation = $3 WHERE atespace = $1 AND name = $2`,
			r.Atespace, r.TaskName, string(claim)); err != nil {
			return fmt.Errorf("saving snapshot reservation: %w", err)
		}
		return nil
	})
}

// GetSnapshotReservation implements store.SnapshotReserver.
func (s *Store) GetSnapshotReservation(ctx context.Context, atespace, name string) (store.SnapshotReservation, error) {
	atespace = defaultAtespace(atespace)
	// No claim has such a key, and PostgreSQL rejects it in a query.
	if !store.ValidIdentity(atespace, name) {
		return store.SnapshotReservation{}, store.ErrNotFound
	}
	var data, claim []byte
	err := s.pool.QueryRow(ctx, `SELECT data, snapshot_reservation FROM tasks WHERE atespace = $1 AND name = $2`,
		atespace, name).Scan(&data, &claim)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && claim == nil) {
		return store.SnapshotReservation{}, store.ErrNotFound
	}
	if err != nil {
		return store.SnapshotReservation{}, fmt.Errorf("getting snapshot reservation: %w", err)
	}
	return decodeClaim(data, claim, atespace, name)
}

// AbortSnapshotReservation implements store.SnapshotReserver.
func (s *Store) AbortSnapshotReservation(ctx context.Context, atespace, name, taskUID, operationID string) error {
	if !store.ValidIdentity(atespace, name, taskUID, operationID) {
		return errors.New("snapshot abort: atespace, task name, task UID and operation ID are required, in UTF-8 without NUL")
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		data, claim, err := lockTask(ctx, tx, atespace, name)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && claim == nil) {
			return store.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("getting task: %w", err)
		}
		r, err := decodeClaim(data, claim, atespace, name)
		if err != nil {
			return err
		}
		if r.TaskUID != taskUID || r.OperationID != operationID || r.Phase != store.SnapshotPhaseReserved {
			return store.ErrTaskConflict
		}
		if _, err := tx.Exec(ctx, `UPDATE tasks SET snapshot_reservation = NULL WHERE atespace = $1 AND name = $2`,
			atespace, name); err != nil {
			return fmt.Errorf("removing snapshot reservation: %w", err)
		}
		return nil
	})
}

const selectRecord = `SELECT atespace, tag_name, task_name, task_uid, operation_id, actor_uid,
	template_atespace, template_name, template_uid, phase, actor_name, suspend_attempt_id, create_attempt_id, tag_uid
	FROM snapshot_operations WHERE atespace = $1 AND tag_name = $2`

// scanRecord returns nil if there is no row.
func scanRecord(row pgx.Row) (*store.SnapshotRecord, error) {
	var r store.SnapshotRecord
	err := row.Scan(&r.Atespace, &r.TagName, &r.TaskName, &r.TaskUID, &r.OperationID, &r.ActorUID,
		&r.TemplateAtespace, &r.TemplateName, &r.TemplateUID, &r.Phase, &r.ActorName,
		&r.SuspendAttemptID, &r.CreateAttemptID, &r.TagUID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("getting snapshot record: %w", err)
	}
	return &r, nil
}

// TransitionSnapshot implements store.SnapshotDispatcher. It locks the task
// before the tag.
func (s *Store) TransitionSnapshot(ctx context.Context, t store.SnapshotTransition) (store.SnapshotRecord, error) {
	if err := t.Validate(); err != nil {
		return store.SnapshotRecord{}, err
	}
	var next store.SnapshotRecord
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		from := t.From
		data, raw, err := lockTask(ctx, tx, from.Atespace, from.TaskName)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && raw == nil) {
			return store.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("getting task: %w", err)
		}
		held, err := decodeClaim(data, raw, from.Atespace, from.TaskName)
		if err != nil {
			return err
		}
		var task v1alpha1.Task
		_ = unmarshalOpts.Unmarshal(data, &task) // decodeClaim proved that data parses.
		claim, err := scanRecord(tx.QueryRow(ctx, selectRecord+` FOR UPDATE`, from.Atespace, from.TagName))
		if err != nil {
			return err
		}
		if next, err = t.Apply(&task, &held, claim); err != nil {
			return err
		}
		if claim == nil {
			// Another task can claim the same tag after the read above.
			tag, err := tx.Exec(ctx, `
				INSERT INTO snapshot_operations (atespace, tag_name, task_name, task_uid, operation_id, actor_uid,
					template_atespace, template_name, template_uid, phase, actor_name,
					suspend_attempt_id, create_attempt_id, tag_uid)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
				ON CONFLICT DO NOTHING`,
				next.Atespace, next.TagName, next.TaskName, next.TaskUID, next.OperationID, next.ActorUID,
				next.TemplateAtespace, next.TemplateName, next.TemplateUID, next.Phase, next.ActorName,
				next.SuspendAttemptID, next.CreateAttemptID, next.TagUID)
			if err != nil {
				return fmt.Errorf("saving snapshot record: %w", err)
			}
			if tag.RowsAffected() == 0 {
				return store.ErrTaskConflict
			}
		} else if _, err := tx.Exec(ctx, `
			UPDATE snapshot_operations SET phase = $3, suspend_attempt_id = $4, create_attempt_id = $5, tag_uid = $6
			WHERE atespace = $1 AND tag_name = $2`,
			next.Atespace, next.TagName, next.Phase, next.SuspendAttemptID, next.CreateAttemptID, next.TagUID); err != nil {
			return fmt.Errorf("saving snapshot record: %w", err)
		}
		var reservation any // SQL NULL releases the task.
		if !next.Terminal() {
			b, _ := json.Marshal(next.SnapshotReservation) // A struct of strings always marshals.
			reservation = string(b)
		}
		if _, err := tx.Exec(ctx, `UPDATE tasks SET snapshot_reservation = $3 WHERE atespace = $1 AND name = $2`,
			next.Atespace, next.TaskName, reservation); err != nil {
			return fmt.Errorf("saving snapshot reservation: %w", err)
		}
		return nil
	})
	if err != nil {
		return store.SnapshotRecord{}, err
	}
	return next, nil
}

// GetSnapshotRecord implements store.SnapshotDispatcher.
func (s *Store) GetSnapshotRecord(ctx context.Context, atespace, tagName string) (store.SnapshotRecord, error) {
	atespace = defaultAtespace(atespace)
	if !store.ValidIdentity(atespace, tagName) {
		return store.SnapshotRecord{}, store.ErrNotFound
	}
	r, err := scanRecord(s.pool.QueryRow(ctx, selectRecord, atespace, tagName))
	if err != nil {
		return store.SnapshotRecord{}, err
	}
	if r == nil {
		return store.SnapshotRecord{}, store.ErrNotFound
	}
	return *r, nil
}
