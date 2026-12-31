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

var _ store.SnapshotReserver = (*Store)(nil)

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
