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

package server

import (
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSubstrateError_ResourceExhausted(t *testing.T) {
	full := fmt.Errorf("resuming actor: %w", status.Error(codes.ResourceExhausted, "no free worker"))
	if got := status.Code(substrateError(full, "resume")); got != codes.ResourceExhausted {
		t.Errorf("code = %v, want ResourceExhausted", got)
	}
	if got := status.Code(substrateError(fmt.Errorf("boom"), "resume")); got != codes.Internal {
		t.Errorf("code = %v, want Internal", got)
	}
}
