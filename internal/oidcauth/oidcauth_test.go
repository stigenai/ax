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

package oidcauth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/coreos/go-oidc/v3/oidc/oidctest"
)

const (
	testSubject  = "actor/factory/f-manager"
	testAudience = "ax-server"
)

// fakeIssuer is a TLS OIDC issuer that counts its requests.
type fakeIssuer struct {
	url, caFile string
	es          *ecdsa.PrivateKey
	rs          *rsa.PrivateKey
	requests    atomic.Int64

	mu       sync.Mutex
	server   *oidctest.Server
	paths    map[string]int
	auth     []string
	override http.HandlerFunc
}

// newFakeIssuer serves an issuer whose url ends in path.
func newFakeIssuer(t *testing.T, path string) *fakeIssuer {
	t.Helper()
	es, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	rs, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeIssuer{es: es, rs: rs, paths: map[string]int{}}
	f.server = &oidctest.Server{PublicKeys: []oidctest.PublicKey{
		{PublicKey: es.Public(), KeyID: "es", Algorithm: oidc.ES256},
		{PublicKey: rs.Public(), KeyID: "rs", Algorithm: oidc.RS256},
	}}
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.requests.Add(1)
		f.mu.Lock()
		defer f.mu.Unlock()
		r.URL.Path = strings.TrimPrefix(r.URL.Path, path)
		f.paths[r.URL.Path]++
		f.auth = append(f.auth, r.Header.Get("Authorization"))
		if f.override != nil {
			f.override(w, r)
			return
		}
		f.server.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	f.url = ts.URL + path
	f.server.SetIssuer(f.url)
	f.caFile = writeFile(t, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ts.Certificate().Raw})))
	return f
}

func (f *fakeIssuer) setOverride(h http.HandlerFunc) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.override = h
}

func (f *fakeIssuer) config(subjects ...string) string {
	if len(subjects) == 0 {
		subjects = []string{testSubject}
	}
	return fmt.Sprintf("- url: %s\n  caFile: %s\n  audience: %s\n  subjects: [%s]\n",
		f.url, f.caFile, testAudience, strings.Join(subjects, ", "))
}

// claims returns a valid claim set; edit changes it. A nil value removes a claim.
func (f *fakeIssuer) claims(edit map[string]any) string {
	c := map[string]any{
		"iss": f.url, "aud": testAudience, "sub": testSubject,
		"exp": time.Now().Add(10 * time.Minute).Unix(),
	}
	for k, v := range edit {
		if v == nil {
			delete(c, k)
			continue
		}
		c[k] = v
	}
	b, err := json.Marshal(c)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func (f *fakeIssuer) token(edit map[string]any) string {
	return oidctest.SignIDToken(f.es, "es", oidc.ES256, f.claims(edit))
}

// otherKeyToken returns a token with a key that the issuer does not publish.
func (f *fakeIssuer) otherKeyToken(t *testing.T, kid string) string {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return oidctest.SignIDToken(k, kid, oidc.ES256, f.claims(nil))
}

func writeFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func otherCA(t *testing.T) string {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "other"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, crypto.PublicKey(k.Public()), k)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func parse(t *testing.T, config string) *Verifier {
	t.Helper()
	v, err := Parse(config)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// clock makes the replay window of v move only when the test advances it.
func clock(v *Verifier) (advance func(time.Duration)) {
	var offset atomic.Int64
	start := time.Now()
	v.now = func() time.Time { return start.Add(time.Duration(offset.Load())) }
	return func(d time.Duration) { offset.Add(int64(d)) }
}

func reason(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Reason
	}
	return ""
}

func TestParse(t *testing.T) {
	f := newFakeIssuer(t, "")
	ca := f.caFile
	tokenFile := writeFile(t, "discovery-token")
	item := func(url, caFile, audience, subjects string) string {
		return fmt.Sprintf("- url: %s\n  caFile: %s\n  audience: %s\n  subjects: %s\n", url, caFile, audience, subjects)
	}
	good := item("https://a.example", ca, "ax-server", "[s]")
	// A relative path to a good file, so only the path rule can refuse it.
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	relativeCA, err := filepath.Rel(wd, ca)
	if err != nil {
		t.Fatal(err)
	}

	if v, err := Parse(""); v != nil || err != nil {
		t.Fatalf("Parse(\"\") = %v, %v, want nil, nil", v, err)
	}
	for name, config := range map[string]string{
		"one issuer":           good,
		"two issuers":          good + item("https://b.example:8443", ca, "ax-server", "[s, t]"),
		"issuer with path":     item("https://a.example/clusters/one", ca, "ax-server", "[s]"),
		"discovery token file": good + "  discoveryTokenFile: " + tokenFile + "\n",
	} {
		if v, err := Parse(config); v == nil || err != nil {
			t.Errorf("%s: Parse() = %v, %v, want a verifier", name, v, err)
		}
	}
	for name, config := range map[string]string{
		"whitespace":              " \n ",
		"not yaml":                "(]",
		"null":                    "null",
		"empty list":              "[]",
		"map":                     "url: https://a.example\n",
		"second document":         good + "---\n" + good,
		"unknown field":           good + "  extra: 1\n",
		"duplicate key":           good + "  audience: other\n",
		"url missing":             item(`""`, ca, "a", "[s]"),
		"url http":                item("http://a.example", ca, "a", "[s]"),
		"url no host":             item("https:///path", ca, "a", "[s]"),
		"url only port":           item("https://:443", ca, "a", "[s]"),
		"url userinfo":            item("https://u@a.example", ca, "a", "[s]"),
		"url query":               item(`"https://a.example?"`, ca, "a", "[s]"),
		"url fragment":            item(`"https://a.example#"`, ca, "a", "[s]"),
		"url bad":                 item(`"https://a b"`, ca, "a", "[s]"),
		"duplicate url":           good + good,
		"caFile missing":          item("https://a.example", `""`, "a", "[s]"),
		"caFile relative":         item("https://a.example", relativeCA, "a", "[s]"),
		"caFile absent":           item("https://a.example", "/nonexistent", "a", "[s]"),
		"caFile not PEM":          item("https://a.example", tokenFile, "a", "[s]"),
		"audience missing":        item("https://a.example", ca, `""`, "[s]"),
		"audience whitespace":     item("https://a.example", ca, `"a b"`, "[s]"),
		"subjects missing":        "- url: https://a.example\n  caFile: " + ca + "\n  audience: a\n",
		"subjects empty":          item("https://a.example", ca, "a", "[]"),
		"subject empty":           item("https://a.example", ca, "a", `[""]`),
		"subject whitespace":      item("https://a.example", ca, "a", `["a b"]`),
		"subject wildcard":        item("https://a.example", ca, "a", `["actor/*"]`),
		"subject duplicate":       item("https://a.example", ca, "a", "[s, s]"),
		"discovery file relative": good + "  discoveryTokenFile: oidcauth.go\n",
		"discovery file absent":   good + "  discoveryTokenFile: /nonexistent\n",
		"discovery file empty":    good + "  discoveryTokenFile: " + writeFile(t, " \n") + "\n",
	} {
		if v, err := Parse(config); v != nil || err == nil {
			t.Errorf("%s: Parse() = %v, %v, want an error", name, v, err)
		}
	}
	if n := f.requests.Load(); n != 0 {
		t.Errorf("Parse made %d requests, want 0", n)
	}
}

func TestVerify(t *testing.T) {
	f := newFakeIssuer(t, "")
	other := newFakeIssuer(t, "/other")
	v := parse(t, f.config()+strings.Replace(other.config("other-subject"), testAudience, "other-audience", 1))

	for name, token := range map[string]string{
		"ES256":            f.token(nil),
		"RS256":            oidctest.SignIDToken(f.rs, "rs", oidc.RS256, f.claims(nil)),
		"audience in list": f.token(map[string]any{"aud": []string{"x", testAudience}}),
		"second issuer":    other.token(map[string]any{"sub": "other-subject", "aud": "other-audience"}),
	} {
		id, err := v.Verify(context.Background(), token)
		if err != nil || id.Subject == "" || id.Issuer == "" {
			t.Errorf("%s: Verify() = %+v, %v, want an identity", name, id, err)
		}
	}

	valid := strings.Split(f.token(nil), ".")
	enc := base64.RawURLEncoding.EncodeToString
	// 10 minutes ahead is past the 5 minutes of clock skew the library permits.
	for name, tc := range map[string]struct{ token, reason string }{
		"expired":               {f.token(map[string]any{"exp": time.Now().Add(-time.Minute).Unix()}), "expired"},
		"no exp":                {f.token(map[string]any{"exp": nil}), "expired"},
		"nbf ahead":             {f.token(map[string]any{"nbf": time.Now().Add(10 * time.Minute).Unix()}), "invalid"},
		"wrong audience":        {f.token(map[string]any{"aud": "x"}), "invalid"},
		"absent audience":       {f.token(map[string]any{"aud": nil}), "invalid"},
		"prefix audience":       {f.token(map[string]any{"aud": "ax"}), "invalid"},
		"worker subject":        {f.token(map[string]any{"sub": "worker-for-" + testSubject}), "subject"},
		"prefix subject":        {f.token(map[string]any{"sub": "actor/factory"}), "subject"},
		"suffix subject":        {f.token(map[string]any{"sub": testSubject + "x"}), "subject"},
		"other case subject":    {f.token(map[string]any{"sub": strings.ToUpper(testSubject)}), "subject"},
		"absent subject":        {f.token(map[string]any{"sub": nil}), "subject"},
		"other issuer subject":  {f.token(map[string]any{"sub": "other-subject"}), "subject"},
		"other issuer audience": {f.token(map[string]any{"aud": "other-audience"}), "invalid"},
		"forged signature":      {f.otherKeyToken(t, "es"), "invalid"},
		"unknown kid":           {f.otherKeyToken(t, "nope"), "invalid"},
		"alg none":              {enc([]byte(`{"alg":"none"}`)) + "." + valid[1] + ".", "invalid"},
		"HS256":                 {enc([]byte(`{"alg":"HS256","kid":"es"}`)) + "." + valid[1] + "." + valid[2], "invalid"},
		"changed payload":       {valid[0] + "." + enc([]byte(f.claims(map[string]any{"extra": 1}))) + "." + valid[2], "invalid"},
		"2 segments":            {valid[0] + "." + valid[1], "malformed"},
		"4 segments":            {strings.Join(valid, ".") + ".x", "malformed"},
		"payload not base64":    {valid[0] + ".!!!." + valid[2], "malformed"},
		"payload not JSON":      {valid[0] + "." + enc([]byte("hello")) + "." + valid[2], "malformed"},
		"empty":                 {"", "malformed"},
	} {
		id, err := v.Verify(context.Background(), tc.token)
		if err == nil || reason(err) != tc.reason {
			t.Errorf("%s: Verify() = %+v, %v (reason %q), want reason %q", name, id, err, reason(err), tc.reason)
		}
		// Only a verified signature makes the subject safe to report.
		var e *Error
		if errors.As(err, &e) && e.Reason != "subject" && e.Subject != "" {
			t.Errorf("%s: error carries subject %q", name, e.Subject)
		}
	}
}

func TestUnknownIssuerNoFetch(t *testing.T) {
	listed := newFakeIssuer(t, "")
	unlisted := newFakeIssuer(t, "")
	v := parse(t, listed.config())
	for name, tc := range map[string]struct{ token, reason string }{
		"unlisted issuer": {unlisted.token(nil), "unknown_issuer"},
		"absent iss":      {listed.token(map[string]any{"iss": nil}), "unknown_issuer"},
		"trailing slash":  {listed.token(map[string]any{"iss": listed.url + "/"}), "unknown_issuer"},
		"malformed":       {"not-a-token", "malformed"},
	} {
		if _, err := v.Verify(context.Background(), tc.token); reason(err) != tc.reason {
			t.Errorf("%s: Verify() error = %v, want reason %q", name, err, tc.reason)
		}
	}
	if a, b := listed.requests.Load(), unlisted.requests.Load(); a != 0 || b != 0 {
		t.Errorf("requests = %d and %d, want 0", a, b)
	}
}

func TestFetchLimit(t *testing.T) {
	t.Run("forged tokens", func(t *testing.T) {
		f := newFakeIssuer(t, "")
		v := parse(t, f.config())
		clock(v)
		if _, err := v.Verify(context.Background(), f.token(nil)); err != nil {
			t.Fatal(err)
		}
		for i := range 20 {
			if _, err := v.Verify(context.Background(), f.otherKeyToken(t, fmt.Sprint("kid-", i))); err == nil {
				t.Fatal("forged token passed")
			}
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(f.paths) != 2 || f.paths["/keys"] != 1 || f.paths["/.well-known/openid-configuration"] != 1 {
			t.Errorf("requests = %v, want 1 for each URL", f.paths)
		}
	})
	t.Run("concurrent first calls", func(t *testing.T) {
		f := newFakeIssuer(t, "")
		v := parse(t, f.config())
		clock(v)
		token := f.token(nil)
		var wg sync.WaitGroup
		for range 50 {
			wg.Go(func() {
				if _, err := v.Verify(context.Background(), token); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if n := f.requests.Load(); n != 2 {
			t.Errorf("requests = %d, want 2", n)
		}
	})
	t.Run("issuer down, then a new key", func(t *testing.T) {
		f := newFakeIssuer(t, "")
		v := parse(t, f.config())
		advance := clock(v)
		if _, err := v.Verify(context.Background(), f.token(nil)); err != nil {
			t.Fatal(err)
		}
		f.setOverride(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "down", http.StatusBadGateway) })
		advance(time.Hour)
		if _, err := v.Verify(context.Background(), f.token(nil)); err != nil {
			t.Errorf("issuer down: %v", err)
		}
		f.setOverride(nil)

		rotated, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		f.mu.Lock()
		f.server.PublicKeys = []oidctest.PublicKey{{PublicKey: rotated.Public(), KeyID: "new", Algorithm: oidc.ES256}}
		f.mu.Unlock()
		advance(time.Hour)
		if _, err := v.Verify(context.Background(), oidctest.SignIDToken(rotated, "new", oidc.ES256, f.claims(nil))); err != nil {
			t.Errorf("new key: %v", err)
		}
	})
	t.Run("failed discovery is tried again", func(t *testing.T) {
		f := newFakeIssuer(t, "")
		v := parse(t, f.config())
		advance := clock(v)
		f.setOverride(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "down", http.StatusBadGateway) })
		if _, err := v.Verify(context.Background(), f.token(nil)); err == nil {
			t.Fatal("passed with the issuer down")
		}
		f.setOverride(nil)
		advance(replayWindow - time.Second)
		if _, err := v.Verify(context.Background(), f.token(nil)); err == nil {
			t.Error("fetched again inside the window")
		}
		advance(time.Second)
		if _, err := v.Verify(context.Background(), f.token(nil)); err != nil {
			t.Errorf("after the window: %v", err)
		}
	})
}

func TestFetchRules(t *testing.T) {
	verify := func(f *fakeIssuer, config string) error {
		v, err := Parse(config)
		if err != nil {
			return fmt.Errorf("parse: %w", err)
		}
		_, err = v.Verify(context.Background(), f.token(nil))
		return err
	}
	discovery := func(issuer, jwks, pad string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{"issuer": issuer, "jwks_uri": jwks, "pad": pad})
		}
	}

	t.Run("control", func(t *testing.T) {
		f := newFakeIssuer(t, "")
		f.setOverride(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/keys" {
				f.server.ServeHTTP(w, r)
				return
			}
			discovery(f.url, f.url+"/keys", strings.Repeat("x", 1000))(w, r)
		})
		if err := verify(f, f.config()); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("certificate of another CA", func(t *testing.T) {
		f := newFakeIssuer(t, "")
		if err := verify(f, strings.Replace(f.config(), f.caFile, writeFile(t, otherCA(t)), 1)); err == nil {
			t.Error("passed")
		}
		if n := f.requests.Load(); n != 0 {
			t.Errorf("requests = %d, want 0", n)
		}
	})
	t.Run("http jwks_uri", func(t *testing.T) {
		f := newFakeIssuer(t, "")
		var plain atomic.Int64
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			plain.Add(1)
			f.server.ServeHTTP(w, r)
		}))
		t.Cleanup(ts.Close)
		f.setOverride(discovery(f.url, ts.URL+"/keys", ""))
		if err := verify(f, f.config()); err == nil {
			t.Error("passed")
		}
		if n := plain.Load(); n != 0 {
			t.Errorf("plaintext requests = %d, want 0", n)
		}
	})
	t.Run("redirect", func(t *testing.T) {
		f := newFakeIssuer(t, "")
		f.setOverride(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/elsewhere" {
				f.server.ServeHTTP(w, &http.Request{Method: http.MethodGet, URL: r.URL.JoinPath("../keys")})
				return
			}
			if r.URL.Path == "/keys" {
				http.Redirect(w, r, f.url+"/elsewhere", http.StatusFound)
				return
			}
			f.server.ServeHTTP(w, r)
		})
		if err := verify(f, f.config()); err == nil {
			t.Error("passed")
		}
		if n := f.requests.Load(); n != 2 {
			t.Errorf("requests = %d, want 2", n)
		}
	})
	t.Run("another issuer in the discovery document", func(t *testing.T) {
		f := newFakeIssuer(t, "")
		f.setOverride(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/keys" {
				f.server.ServeHTTP(w, r)
				return
			}
			discovery("https://other.example", f.url+"/keys", "")(w, r)
		})
		if err := verify(f, f.config()); err == nil {
			t.Error("passed")
		}
	})
	t.Run("body over 1 MiB", func(t *testing.T) {
		f := newFakeIssuer(t, "")
		f.setOverride(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/keys" {
				f.server.ServeHTTP(w, r)
				return
			}
			// The document is complete JSON inside the limit, so only the size
			// rule can refuse it.
			discovery(f.url, f.url+"/keys", "")(w, r)
			_, _ = w.Write([]byte(strings.Repeat(" ", 1<<20)))
		})
		if err := verify(f, f.config()); err == nil {
			t.Error("passed")
		}
	})
	t.Run("status other than 200 with a good document", func(t *testing.T) {
		f := newFakeIssuer(t, "")
		f.setOverride(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/keys" {
				w.WriteHeader(http.StatusForbidden)
			}
			f.server.ServeHTTP(w, r)
		})
		if err := verify(f, f.config()); err == nil {
			t.Error("passed")
		}
	})
	t.Run("caFile is read on each fetch", func(t *testing.T) {
		f := newFakeIssuer(t, "")
		good, err := os.ReadFile(f.caFile)
		if err != nil {
			t.Fatal(err)
		}
		bundle := writeFile(t, otherCA(t))
		if err := os.WriteFile(bundle, good, 0o600); err != nil {
			t.Fatal(err)
		}
		v := parse(t, strings.Replace(f.config(), f.caFile, bundle, 1))
		advance := clock(v)
		if err := os.WriteFile(bundle, []byte(otherCA(t)), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := v.Verify(context.Background(), f.token(nil)); err == nil {
			t.Fatal("passed with the old bundle cached")
		}
		if err := os.WriteFile(bundle, good, 0o600); err != nil {
			t.Fatal(err)
		}
		advance(replayWindow)
		if _, err := v.Verify(context.Background(), f.token(nil)); err != nil {
			t.Errorf("replaced caFile: %v", err)
		}
	})
	t.Run("discovery token", func(t *testing.T) {
		f := newFakeIssuer(t, "")
		tokenFile := writeFile(t, "first\n")
		v := parse(t, f.config()+"  discoveryTokenFile: "+tokenFile+"\n")
		advance := clock(v)
		if _, err := v.Verify(context.Background(), f.token(nil)); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(tokenFile, []byte("second"), 0o600); err != nil {
			t.Fatal(err)
		}
		advance(replayWindow)
		_, _ = v.Verify(context.Background(), f.otherKeyToken(t, "new"))
		f.mu.Lock()
		defer f.mu.Unlock()
		if want := []string{"Bearer first", "Bearer first", "Bearer second"}; strings.Join(f.auth, ",") != strings.Join(want, ",") {
			t.Errorf("Authorization = %q, want %q", f.auth, want)
		}
	})
	t.Run("no discovery token", func(t *testing.T) {
		f := newFakeIssuer(t, "")
		if err := verify(f, f.config()); err != nil {
			t.Fatal(err)
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if strings.Join(f.auth, "") != "" {
			t.Errorf("Authorization = %q, want none", f.auth)
		}
	})
}

func TestWarm(t *testing.T) {
	down := newFakeIssuer(t, "")
	down.setOverride(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "down", http.StatusBadGateway) })
	up := newFakeIssuer(t, "")
	v := parse(t, down.config()+up.config())
	v.Warm()
	if got, want := v.Issuers(), []string{down.url, up.url}; strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("Issuers() = %v, want %v", got, want)
	}
	if a, b := down.requests.Load(), up.requests.Load(); a != 1 || b != 1 {
		t.Errorf("requests = %d and %d, want 1 discovery each", a, b)
	}
}
