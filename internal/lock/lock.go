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

package lock

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// TODO(jbd): Move Locker interface and implementations
// to storage.

var (
	ErrLockFailed = errors.New("failed to acquire lock")
	// ErrLockLost is the cause of a held context that ends because its holder
	// can no longer be sure that it owns the lock.
	ErrLockLost = errors.New("lock lease lost")
)

// Locker provides shared and exclusive locking per resource kind, atespace, and
// name.
//
// When ax-server runs with more than one replica, every replica must use a
// Locker backed by the same shared system. Distributed implementations are
// provided by storage packages (for example postgres.Store) so that locks live
// next to the data they protect.
//
// Semantics across implementations:
//   - Non-reentrant: neither Lock nor RLock is re-entrant, and a held RLock
//     cannot be upgraded to Lock on the same key (doing so may deadlock).
//   - Fairness is implementation-defined: MemoryLocker (sync.RWMutex) favors
//     waiting writers, whereas postgres.Store favors readers because waiting
//     exclusive callers poll without reserving a row (so an exclusive operation
//     such as DeleteWorkspace may wait behind overlapping cold-miss builds).
type Locker interface {
	// Lock acquires an exclusive lock for the specified resource.
	// It blocks until no other shared or exclusive locks are held on the
	// resource, or ctx is cancelled. The returned function releases the lock.
	//
	// The caller must do all work under the lock with the returned context. It
	// ends when ctx ends. A Locker that can lose a lock also ends it, with
	// cause ErrLockLost, when the lock is lost. Do not use it after unlock.
	Lock(ctx context.Context, kind, atespace, name string) (held context.Context, unlock func(), err error)

	// RLock acquires a shared read lock for the specified resource.
	// Multiple callers may hold RLock concurrently on the same resource, while
	// any exclusive Lock call waits until all RLock holders release (and vice
	// versa). The returned function releases the shared lock. The returned
	// context is as for Lock.
	RLock(ctx context.Context, kind, atespace, name string) (held context.Context, unlock func(), err error)
}

type leaseKey struct{}

// WithLease returns the context for the work that a lock protects, and a
// function that ends the lease. The context ends when ctx ends or when the
// lease ends. A Locker that can lose a lock ends the lease with ErrLockLost.
func WithLease(ctx context.Context) (context.Context, context.CancelCauseFunc) {
	lease, end := context.WithCancelCause(Detach(ctx))
	op, cancel := context.WithCancelCause(ctx)
	context.AfterFunc(lease, func() { cancel(context.Cause(lease)) })
	return context.WithValue(op, leaseKey{}, lease), end
}

// Detach returns a context that ignores the cancellation of ctx but ends when
// a lease that ctx holds ends. Use it for cleanup that must outlive a request
// and must not run after its lock is lost.
func Detach(ctx context.Context) context.Context {
	if lease, ok := ctx.Value(leaseKey{}).(context.Context); ok {
		return lease
	}
	return context.WithoutCancel(ctx)
}

// Key formats the standard lock key.
func Key(kind, atespace, name string) string {
	if atespace == "" {
		atespace = "default"
	}
	return fmt.Sprintf("lock:%s:%s:%s", kind, atespace, name)
}

// MemoryLocker is an in-memory keyed read/write mutex implementation suitable
// for tests and single-process local mode.
type MemoryLocker struct {
	mu    sync.Mutex
	locks map[string]*entry
}

type entry struct {
	mu  sync.RWMutex
	ref int
}

// NewMemoryLocker creates an in-memory Locker.
func NewMemoryLocker() *MemoryLocker {
	return &MemoryLocker{
		locks: make(map[string]*entry),
	}
}

// Lock acquires an exclusive lock on (kind, atespace, name).
// A MemoryLocker cannot lose a lock, so the held context is ctx.
func (m *MemoryLocker) Lock(ctx context.Context, kind, atespace, name string) (context.Context, func(), error) {
	return m.acquire(ctx, kind, atespace, name, false)
}

// RLock acquires a shared lock on (kind, atespace, name).
func (m *MemoryLocker) RLock(ctx context.Context, kind, atespace, name string) (context.Context, func(), error) {
	return m.acquire(ctx, kind, atespace, name, true)
}

func (m *MemoryLocker) acquire(ctx context.Context, kind, atespace, name string, shared bool) (context.Context, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	key := Key(kind, atespace, name)

	m.mu.Lock()
	e, ok := m.locks[key]
	if !ok {
		e = &entry{}
		m.locks[key] = e
	}
	e.ref++
	m.mu.Unlock()

	lockFn := e.mu.Lock
	unlockFn := e.mu.Unlock
	if shared {
		lockFn = e.mu.RLock
		unlockFn = e.mu.RUnlock
	}

	locked := make(chan struct{})
	go func() {
		lockFn()
		close(locked)
	}()

	releaseRef := func() {
		unlockFn()
		m.mu.Lock()
		e.ref--
		if e.ref == 0 {
			delete(m.locks, key)
		}
		m.mu.Unlock()
	}

	select {
	case <-ctx.Done():
		go func() {
			<-locked
			releaseRef()
		}()
		return nil, nil, ctx.Err()
	case <-locked:
	}

	var once sync.Once
	return ctx, func() {
		once.Do(releaseRef)
	}, nil
}
