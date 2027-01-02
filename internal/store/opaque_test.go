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
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestOpaque(t *testing.T) {
	rpcErr := status.Error(codes.Unavailable, "zqsentinel")
	for _, tc := range []struct {
		name  string
		input error
		want  string
		same  bool
	}{
		{"nil", nil, "", true},
		{"not found", ErrNotFound, "", true},
		{"conflict", ErrTaskConflict, "", true},
		{"cancel", context.Canceled, "", true},
		{"deadline", context.DeadlineExceeded, "", true},
		{"wrapped not found", fmt.Errorf("zqsentinel: %w", ErrNotFound), ErrNotFound.Error(), false},
		{"wrapped conflict", fmt.Errorf("zqsentinel: %w", ErrTaskConflict), ErrTaskConflict.Error(), false},
		{"wrapped deadline", fmt.Errorf("zqsentinel: %w", context.DeadlineExceeded), "store error", false},
		{"plain", errors.New("zqsentinel"), "store error", false},
		{"grpc status", rpcErr, "store error", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			old := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			t.Cleanup(func() { slog.SetDefault(old) })
			got := Opaque(tc.input, "test")
			if tc.same {
				if got != tc.input || logs.Len() != 0 {
					t.Fatalf("got %v and log %q", got, logs.String())
				}
				return
			}
			if got == nil || got.Error() != tc.want {
				t.Fatalf("error = %v, want %q", got, tc.want)
			}
			if strings.Count(logs.String(), "zqsentinel") != 1 || !strings.Contains(logs.String(), "level=WARN") {
				t.Errorf("want one warning with the cause, got %q", logs.String())
			}
			if tc.want == "store error" && !errors.Is(got, tc.input) {
				t.Error("errors.Is cannot match the cause")
			}
			if tc.name == "wrapped deadline" && !errors.Is(got, context.DeadlineExceeded) {
				t.Error("errors.Is cannot match the deadline")
			}
			var grpcErr interface{ GRPCStatus() *status.Status }
			if errors.Unwrap(got) != nil || errors.As(got, &grpcErr) || status.Code(got) != codes.Unknown {
				t.Errorf("masked error exposes its cause: %v", got)
			}
		})
	}
}
