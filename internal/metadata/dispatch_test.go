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

package metadata

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/ax/pkg/apis/v1alpha1"
)

// The caller of a runner settles a reply, such as a 503 during startup, only
// when the reply carries the runner's header.
func TestRunnerResponseHeader(t *testing.T) {
	srv := NewServer(0, nil, nil, ServerOptions{AcceptPushes: true, LogDir: t.TempDir()})
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{http.MethodGet, "/healthz", "", http.StatusOK},
		{http.MethodGet, "/readyz?check=workspace", "", http.StatusServiceUnavailable},
		{http.MethodPost, v1alpha1.RunnerTaskPath, "", http.StatusBadRequest},
		{http.MethodPost, v1alpha1.RunnerTaskPath, "metadata: {name: task}", http.StatusAccepted},
		{http.MethodGet, "/absent", "", http.StatusNotFound},
	} {
		rec := httptest.NewRecorder()
		srv.server.Handler.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		if rec.Code != tc.status || rec.Header().Get("X-AX-Runner") != "1" {
			t.Errorf("%s %s = %d with header %q, want %d with \"1\"", tc.method, tc.path, rec.Code, rec.Header().Get("X-AX-Runner"), tc.status)
		}
	}
}
