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

package substrate

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrDispatchRefused reports that a request was not sent, because the
// Dispatcher of its context refused the attempt.
var ErrDispatchRefused = errors.New("dispatch refused")

// Dispatcher asks for permission before each attempt that can change something,
// and records if the result of an attempt stays unknown. A context carries it.
// The methods of a nil Dispatcher permit all attempts and record nothing.
type Dispatcher struct {
	admit func(context.Context) error

	mu        sync.Mutex
	uncertain string // a call whose result is unknown, or ""
}

// NewDispatcher returns a Dispatcher that sends an attempt only if admit
// returns nil.
func NewDispatcher(admit func(context.Context) error) *Dispatcher {
	return &Dispatcher{admit: admit}
}

type dispatcherKey struct{}

// WithDispatcher returns a context whose requests d checks.
func WithDispatcher(ctx context.Context, d *Dispatcher) context.Context {
	return context.WithValue(ctx, dispatcherKey{}, d)
}

// WithoutDispatcher returns a context for requests that no operation tracks.
func WithoutDispatcher(ctx context.Context) context.Context {
	return WithDispatcher(ctx, nil)
}

// DispatcherFrom returns the Dispatcher of ctx, or nil.
func DispatcherFrom(ctx context.Context) *Dispatcher {
	d, _ := ctx.Value(dispatcherKey{}).(*Dispatcher)
	return d
}

// Dispatch permits one attempt. Its error wraps ErrDispatchRefused.
func (d *Dispatcher) Dispatch(ctx context.Context) error {
	if d == nil {
		return nil
	}
	if err := d.admit(ctx); err != nil {
		return fmt.Errorf("%w: %w", ErrDispatchRefused, err)
	}
	return nil
}

// Uncertain records that a sent attempt of call can still take effect. No later
// result removes this.
func (d *Dispatcher) Uncertain(call string) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.uncertain = call
}

// UncertainCall returns the last call that Uncertain recorded, or "".
func (d *Dispatcher) UncertainCall() string {
	if d == nil {
		return ""
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.uncertain
}

// resendCheck checks the resends of one call. grpc-go sends a refused stream
// again without a new pass through the interceptors, but it asks the
// credentials of the call for each stream.
type resendCheck struct {
	d       *Dispatcher
	streams int
	refused error
}

func (r *resendCheck) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	// The interceptor already checked the first stream.
	if r.streams++; r.streams == 1 {
		return nil, nil
	}
	r.refused = r.d.Dispatch(ctx)
	return nil, r.refused
}

func (r *resendCheck) RequireTransportSecurity() bool { return false }

// dispatchInterceptor checks each unary attempt, except reads, with the
// Dispatcher of its context.
func dispatchInterceptor(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	d := DispatcherFrom(ctx)
	name := method[strings.LastIndex(method, "/")+1:]
	if strings.HasPrefix(name, "Get") || strings.HasPrefix(name, "List") {
		return invoker(ctx, method, req, reply, cc, opts...)
	}
	if err := d.Dispatch(ctx); err != nil {
		return err
	}
	var resend *resendCheck
	if d != nil {
		resend = &resendCheck{d: d}
		opts = append(opts, grpc.PerRPCCredentials(resend))
	}
	err := invoker(ctx, method, req, reply, cc, opts...)
	if resend != nil && resend.refused != nil {
		// grpc-go resends only a stream that the server did not process.
		return resend.refused
	}
	// These codes say that the server is done with the request. After each
	// other code the request can still take effect.
	switch status.Code(err) {
	case codes.OK, codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.FailedPrecondition,
		codes.PermissionDenied, codes.Unauthenticated, codes.Unimplemented, codes.ResourceExhausted:
	default:
		d.Uncertain(name)
	}
	return err
}
