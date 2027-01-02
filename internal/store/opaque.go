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
	"errors"
	"log/slog"
)

type opaqueError struct{ cause error }

func (e opaqueError) Error() string { return "store error" }

func (e opaqueError) Is(target error) bool { return errors.Is(e.cause, target) }

// Opaque hides store and lock fault text and lets errors.Is match the cause.
func Opaque(err error, op string) error {
	switch err {
	case nil, ErrNotFound, ErrTaskConflict, context.Canceled, context.DeadlineExceeded:
		return err
	}
	slog.Warn("store call failed", "op", op, "error", err)
	for _, sentinel := range []error{ErrNotFound, ErrTaskConflict} {
		if errors.Is(err, sentinel) {
			return sentinel
		}
	}
	return opaqueError{cause: err}
}
