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
	"testing"

	"google.golang.org/grpc"
)

// Only the exact prefixes Get and List mark a read. Each other name needs a
// dispatch.
func TestDispatchInterceptorReadPrefixes(t *testing.T) {
	for name, read := range map[string]bool{
		"GetX": true, "ListX": true,
		"GenerateThing": false, "LisX": false, "LockActor": false, "getActor": false, "listActors": false,
		"BatchGetThing": false, "ForgetList": false,
	} {
		refused := errors.New("refused")
		d := NewDispatcher(func(context.Context) error { return refused })
		sent := false
		invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			sent = true
			return nil
		}
		err := dispatchInterceptor(nil)(WithDispatcher(context.Background(), d), "/ateapi.Control/"+name, nil, nil, nil, invoker)
		if sent != read || errors.Is(err, refused) == read {
			t.Errorf("%s: sent = %v, err = %v, want read = %v", name, sent, err, read)
		}
	}
}
