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

package main

import (
	"context"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/ax/internal/guest"
)

// An https ATENET_ROUTER_ADDR gets real TLS, the actor header and
// ATENET_ROUTER_AUTH. The header never goes out over plaintext.
func TestDialGuestRouterAddr(t *testing.T) {
	var got http.Header
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		w.WriteHeader(http.StatusForbidden)
	})
	ts := httptest.NewUnstartedServer(h)
	ts.EnableHTTP2 = true
	ts.StartTLS()
	defer ts.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ts.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ATENET_ROUTER_AUTH", "Basic placeholder")

	call := func() error {
		c, _, err := dialGuest("factory/w1", "", "")
		if err != nil {
			return err
		}
		defer c.Close()
		_, err = c.Exec(context.Background(), guest.ExecOptions{Command: []string{"true"}})
		return err
	}

	t.Setenv("ATENET_ROUTER_ADDR", ts.URL)
	if err := call(); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("untrusted CA: want a certificate error, got %v", err)
	}
	t.Setenv("AX_CA_FILE", ca)
	if err := call(); err == nil || !strings.Contains(err.Error(), "PermissionDenied") {
		t.Fatalf("trusted CA: want PermissionDenied from the server, got %v", err)
	}
	if a, w := got.Get("ate-target-actor"), got.Get("authorization"); a != "factory/w1" || w != "Basic placeholder" {
		t.Fatalf("headers: actor %q, authorization %q", a, w)
	}

	t.Setenv("ATENET_ROUTER_ADDR", "http://"+ts.Listener.Addr().String())
	if err := call(); err == nil || !strings.Contains(err.Error(), "transport level security") {
		t.Fatalf("plaintext with a credential: want a refusal, got %v", err)
	}
}
