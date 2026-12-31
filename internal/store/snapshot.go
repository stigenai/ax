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

package store

import (
	"context"
	"crypto/rand"
	"errors"

	"github.com/google/ax/pkg/apis/v1alpha1"
)

// Snapshot phases that follow SnapshotPhaseReserved.
const (
	SnapshotPhaseSuspendIntent     = "suspend_intent"
	SnapshotPhaseSuspendDispatched = "suspend_dispatched"
	SnapshotPhaseSuspended         = "suspended"
	SnapshotPhaseCreateDispatched  = "create_dispatched"
	SnapshotPhaseSucceeded         = "succeeded"
	SnapshotPhaseFailed            = "failed"
)

// SnapshotTag identifies a completed tag copy.
type SnapshotTag struct {
	Atespace, Name, UID, SourceActor, TemplateUID string
}

// SnapshotEvidence is what the caller proved before a transition. The store
// cannot test the truth of it. Set each field only from proof: an unknown
// outcome is not DefinitiveFailure, and a timeout is not Drained.
type SnapshotEvidence struct {
	DurableSnapshot   bool
	CopyComplete      bool
	Tag               SnapshotTag
	DefinitiveFailure bool
	Drained           bool
}

// SnapshotTransition asks for one phase change.
type SnapshotTransition struct {
	// From is the exact stored reservation. From.Phase is the expected phase.
	From     SnapshotReservation
	To       string
	Evidence SnapshotEvidence
}

// SnapshotRecord is the claim of one (atespace, tag name) and the provenance of
// the operation that holds it.
type SnapshotRecord struct {
	SnapshotReservation
	// ActorName is apart from TaskName, so that a later name rule cannot change
	// old provenance.
	ActorName        string
	SuspendAttemptID string
	CreateAttemptID  string
	TagUID           string
}

// Validate checks the request alone, without the stored state.
func (t SnapshotTransition) Validate() error {
	r := t.From
	if !r.Complete() {
		return errors.New("snapshot transition: all identity fields are required, in UTF-8 without NUL")
	}
	var want SnapshotEvidence
	switch [2]string{r.Phase, t.To} {
	case [2]string{SnapshotPhaseReserved, SnapshotPhaseSuspendIntent},
		[2]string{SnapshotPhaseSuspendIntent, SnapshotPhaseSuspendDispatched},
		[2]string{SnapshotPhaseSuspended, SnapshotPhaseCreateDispatched}:
	case [2]string{SnapshotPhaseSuspendIntent, SnapshotPhaseSuspended},
		[2]string{SnapshotPhaseSuspendDispatched, SnapshotPhaseSuspended}:
		want.DurableSnapshot = true
	case [2]string{SnapshotPhaseCreateDispatched, SnapshotPhaseSucceeded}:
		uid := t.Evidence.Tag.UID
		if !ValidIdentity(uid) {
			return errors.New("snapshot transition: the tag UID is required, in UTF-8 without NUL")
		}
		want.CopyComplete = true
		want.Tag = SnapshotTag{Atespace: r.Atespace, Name: r.TagName, UID: uid, SourceActor: r.TaskName, TemplateUID: r.TemplateUID}
	case [2]string{SnapshotPhaseSuspended, SnapshotPhaseFailed},
		[2]string{SnapshotPhaseCreateDispatched, SnapshotPhaseFailed}:
		want.DefinitiveFailure, want.Drained = true, true
	default:
		return errors.New("snapshot transition: the phase change is not permitted")
	}
	if t.Evidence != want {
		return errors.New("snapshot transition: the evidence does not agree with the phase change")
	}
	return nil
}

// Apply holds all transition rules, so that each store uses the same ones. It
// returns the record after the change. The store must call it under the lock
// that protects the task, the reservation and the record. held or claim is nil
// if none is stored. The errors are those of
// SnapshotDispatcher.TransitionSnapshot.
func (t SnapshotTransition) Apply(task *v1alpha1.Task, held *SnapshotReservation, claim *SnapshotRecord) (SnapshotRecord, error) {
	if err := t.Validate(); err != nil {
		return SnapshotRecord{}, err
	}
	if held == nil {
		return SnapshotRecord{}, ErrNotFound
	}
	if *held != t.From || task.GetMetadata().GetUid() != held.TaskUID || task.GetMetadata().GetDeleteTime() != nil {
		return SnapshotRecord{}, ErrTaskConflict
	}
	next := SnapshotRecord{SnapshotReservation: *held, ActorName: held.TaskName}
	if held.Phase == SnapshotPhaseReserved {
		if claim != nil {
			return SnapshotRecord{}, ErrTaskConflict
		}
	} else {
		if claim == nil || claim.SnapshotReservation != *held {
			return SnapshotRecord{}, ErrTaskConflict
		}
		next = *claim
	}
	next.Phase = t.To
	switch t.To {
	case SnapshotPhaseSuspendDispatched:
		// The store makes each attempt ID, so a caller cannot use an old one.
		next.SuspendAttemptID = rand.Text()
	case SnapshotPhaseCreateDispatched:
		next.CreateAttemptID = rand.Text()
	case SnapshotPhaseSucceeded:
		next.TagUID = t.Evidence.Tag.UID
	}
	return next, nil
}

// Terminal reports whether the operation is complete.
func (r SnapshotRecord) Terminal() bool {
	return r.Phase == SnapshotPhaseSucceeded || r.Phase == SnapshotPhaseFailed
}

// SnapshotDispatcher moves a reserved snapshot to its terminal record.
type SnapshotDispatcher interface {
	// TransitionSnapshot applies SnapshotTransition.Apply to the stored state.
	// It returns a validation error for a bad request, ErrNotFound if the task
	// has no reservation and ErrTaskConflict if the state does not agree.
	// An error returns a zero record. A lost commit reply can hide a change.
	//
	// Only a nil error from a transition to suspend_dispatched or
	// create_dispatched lets the caller send one request. A read or an error
	// never does. If the result is lost, the caller must not send.
	TransitionSnapshot(ctx context.Context, t SnapshotTransition) (SnapshotRecord, error)
	// GetSnapshotRecord returns an active or terminal record. It returns
	// ErrNotFound if no operation claimed the tag. An empty atespace means
	// default.
	GetSnapshotRecord(ctx context.Context, atespace, tagName string) (SnapshotRecord, error)
}
