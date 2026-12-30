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

package server_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/coreos/go-oidc/v3/oidc/oidctest"
	"github.com/google/ax/internal/oidcauth"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

const testOIDCSubject = "actor/factory/f-manager"

// newOIDC starts a TLS issuer and returns a verifier for it and a function
// that signs a token for a subject with a lifetime.
func newOIDC(t *testing.T) (*oidcauth.Verifier, string, func(sub string, life time.Duration) string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	issuer := &oidctest.Server{PublicKeys: []oidctest.PublicKey{{PublicKey: key.Public(), KeyID: "k", Algorithm: oidc.ES256}}}
	ts := httptest.NewTLSServer(issuer)
	t.Cleanup(ts.Close)
	issuer.SetIssuer(ts.URL)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ts.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	verifier, err := oidcauth.Parse(fmt.Sprintf("- url: %s\n  caFile: %s\n  audience: ax-server\n  subjects: [%s]\n", ts.URL, ca, testOIDCSubject))
	if err != nil {
		t.Fatal(err)
	}
	return verifier, ts.URL, func(sub string, life time.Duration) string {
		claims, err := json.Marshal(map[string]any{"iss": ts.URL, "aud": "ax-server", "sub": sub, "exp": time.Now().Add(life).Unix()})
		if err != nil {
			t.Fatal(err)
		}
		return oidctest.SignIDToken(key, "k", oidc.ES256, string(claims))
	}
}

type oidcCase struct {
	name   string
	header []string
	ok     bool
}

// oidcModes returns, for each auth mode that has an issuer, its server options
// and the calls to try.
func oidcModes(t *testing.T) map[string]struct {
	opts  server.Options
	cases []oidcCase
} {
	verifier, _, sign := newOIDC(t)
	jwt := "Bearer " + sign(testOIDCSubject, time.Minute)
	static := "Bearer " + testAuthToken
	common := []oidcCase{
		{"jwt", []string{jwt}, true},
		{"none", nil, false},
		{"two values", []string{jwt, jwt}, false},
		{"lowercase scheme", []string{"bearer " + strings.TrimPrefix(jwt, "Bearer ")}, false},
		{"empty token", []string{"Bearer "}, false},
		{"no scheme", []string{strings.TrimPrefix(jwt, "Bearer ")}, false},
		{"other subject", []string{"Bearer " + sign("worker-for-"+testOIDCSubject, time.Minute)}, false},
		{"expired", []string{"Bearer " + sign(testOIDCSubject, -time.Minute)}, false},
	}
	return map[string]struct {
		opts  server.Options
		cases []oidcCase
	}{
		"oidc only": {server.Options{OIDC: verifier}, append([]oidcCase{{"old static token", []string{static}, false}}, common...)},
		"both":      {server.Options{OIDC: verifier, AuthToken: testAuthToken}, append([]oidcCase{{"static token", []string{static}, true}}, common...)},
	}
}

func TestOIDCUnary(t *testing.T) {
	for mode, m := range oidcModes(t) {
		client := v1alpha1.NewAXClient(serveAuth(t, m.opts))
		for _, tc := range m.cases {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(withAuth(context.Background(), tc.header...), 5*time.Second)
				defer cancel()
				_, err := client.ListTasks(ctx, &v1alpha1.ListTasksRequest{})
				if tc.ok != (err == nil) || (!tc.ok && status.Code(err) != codes.Unauthenticated) {
					t.Fatalf("ListTasks() error = %v, want success %v, or Unauthenticated", err, tc.ok)
				}
			})
		}
	}
}

func TestOIDCStream(t *testing.T) {
	for mode, m := range oidcModes(t) {
		client := healthpb.NewHealthClient(serveAuth(t, m.opts))
		for _, tc := range m.cases {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(withAuth(context.Background(), tc.header...), 5*time.Second)
				defer cancel()
				stream, err := client.Watch(ctx, &healthpb.HealthCheckRequest{})
				if err != nil {
					t.Fatal(err)
				}
				_, err = stream.Recv()
				if tc.ok != (err == nil) || (!tc.ok && status.Code(err) != codes.Unauthenticated) {
					t.Fatalf("Recv() error = %v, want success %v, or Unauthenticated", err, tc.ok)
				}
			})
		}
	}
}

// A static-only server has no verifier. A JWT must get a refusal from it.
func TestOIDCOffRefusesJWT(t *testing.T) {
	_, _, sign := newOIDC(t)
	client := v1alpha1.NewAXClient(startAuthServer(t, testAuthToken))
	ctx, cancel := context.WithTimeout(withAuth(context.Background(), "Bearer "+sign(testOIDCSubject, time.Minute)), 5*time.Second)
	defer cancel()
	if _, err := client.ListTasks(ctx, &v1alpha1.ListTasksRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("ListTasks() error = %v, want Unauthenticated", err)
	}
}

func TestOIDCHealthzOpen(t *testing.T) {
	for mode, m := range oidcModes(t) {
		srv := server.NewServer(memory.NewStore(), newTestTaskManager(substratetest.NewServer(t)), m.opts)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		if rec.Code != http.StatusOK {
			t.Errorf("%s: /healthz status = %d, want 200", mode, rec.Code)
		}
	}
}

func TestOIDCLog(t *testing.T) {
	verifier, issuerURL, sign := newOIDC(t)
	client := v1alpha1.NewAXClient(serveAuth(t, server.Options{OIDC: verifier}))

	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	call := func(token string) map[string]any {
		t.Helper()
		buf.Reset()
		ctx, cancel := context.WithTimeout(withAuth(context.Background(), "Bearer "+token), 5*time.Second)
		defer cancel()
		_, err := client.ListTasks(ctx, &v1alpha1.ListTasksRequest{})
		if err != nil && status.Convert(err).Message() != "missing or invalid credentials" {
			t.Fatalf("error = %v", err)
		}
		logs := buf.String()
		for _, part := range strings.Split(token, ".") {
			if strings.Contains(logs, part) {
				t.Fatalf("log holds part of the token: %s", logs)
			}
		}
		for _, line := range strings.Split(logs, "\n") {
			var entry map[string]any
			if json.Unmarshal([]byte(line), &entry) == nil && (entry["msg"] == "authenticated call" || entry["msg"] == "rejected unauthenticated call") {
				if entry["method"] != v1alpha1.AX_ListTasks_FullMethodName {
					t.Fatalf("method = %v", entry["method"])
				}
				return entry
			}
		}
		t.Fatalf("no auth log line in %q", logs)
		return nil
	}

	got := call(sign(testOIDCSubject, time.Minute))
	if got["msg"] != "authenticated call" || got["issuer"] != issuerURL || got["subject"] != testOIDCSubject {
		t.Errorf("passed call logged %v", got)
	}
	got = call(sign("actor/factory/other", time.Minute))
	if got["reason"] != "subject" || got["subject"] != "actor/factory/other" || got["peer"] == "" {
		t.Errorf("wrong subject logged %v", got)
	}
	got = call(sign("actor/factory/unverified", -time.Minute))
	if got["reason"] != "expired" || got["subject"] != nil || got["peer"] == nil || strings.Contains(buf.String(), "unverified") {
		t.Errorf("expired token logged %v", got)
	}
}
