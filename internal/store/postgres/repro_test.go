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
	"reflect"
	"testing"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
)

// Repro of ax-xyxh0f. It calls Lock by reflection, so it compiles before and
// after Lock returns a held context.
func TestReproHolderWritesAfterLeaseExpiry(t *testing.T) {
	const ttl = time.Second
	s := openTest(t, Options{LockTTL: ttl})
	ctx := t.Context()
	out := reflect.ValueOf(s.Lock).Call([]reflect.Value{
		reflect.ValueOf(ctx), reflect.ValueOf("task"), reflect.ValueOf("default"), reflect.ValueOf("repro"),
	})
	if err, _ := out[len(out)-1].Interface().(error); err != nil {
		t.Fatalf("Lock: %v", err)
	}
	defer out[len(out)-2].Interface().(func())()
	held := ctx // A Lock with no held context leaves the holder with its own.
	if len(out) == 3 {
		held = out[0].Interface().(context.Context)
	}

	// Stall every renewal past the TTL.
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `SELECT 1 FROM locks FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * ttl)

	task := &v1alpha1.Task{Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "repro"}}
	if err := s.SaveTask(held, task); err == nil {
		t.Fatal("the holder wrote a task after its lease expired")
	}
}
