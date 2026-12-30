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

// Package oidcauth verifies JWTs from a closed list of OIDC issuers.
package oidcauth

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/coreos/go-oidc/v3/oidc"
	"gopkg.in/yaml.v3"
)

const (
	// replayWindow is the shortest time between two fetches of one URL. A
	// caller with no valid token can thus not make AX fetch more often.
	replayWindow = 10 * time.Second
	fetchTimeout = 10 * time.Second
	maxBodyBytes = 1 << 20
)

// Verifier verifies tokens against the configured issuers.
type Verifier struct {
	urls    []string
	issuers map[string]*issuer
	now     func() time.Time
}

// Identity is the caller that a verified token names.
type Identity struct{ Issuer, Subject string }

// Error tells why Verify refused a token. Reason is one of "malformed",
// "unknown_issuer", "expired", "invalid" and "subject". Subject is set only for
// "subject", because only then is the signature verified.
type Error struct{ Reason, Subject string }

func (e *Error) Error() string { return "token refused: " + e.Reason }

type issuerConfig struct {
	URL                string   `yaml:"url"`
	CAFile             string   `yaml:"caFile"`
	Audience           string   `yaml:"audience"`
	Subjects           []string `yaml:"subjects"`
	DiscoveryTokenFile string   `yaml:"discoveryTokenFile"`
}

type issuer struct {
	issuerConfig
	client *http.Client

	mu       sync.Mutex
	verifier *oidc.IDTokenVerifier
}

// Parse reads a YAML list of issuers. An empty string gives a nil Verifier.
// Parse makes no network calls.
func Parse(config string) (*Verifier, error) {
	if config == "" {
		return nil, nil
	}
	dec := yaml.NewDecoder(strings.NewReader(config))
	dec.KnownFields(true)
	var items []issuerConfig
	if err := dec.Decode(&items); err != nil {
		return nil, fmt.Errorf("decoding the issuer list: %w", err)
	}
	if err := dec.Decode(new(yaml.Node)); !errors.Is(err, io.EOF) {
		return nil, errors.New("the issuer list must be one YAML document")
	}
	if len(items) == 0 {
		return nil, errors.New("the issuer list is empty")
	}
	v := &Verifier{issuers: map[string]*issuer{}, now: time.Now}
	for i, c := range items {
		if err := c.validate(); err != nil {
			return nil, fmt.Errorf("issuer %d: %w", i, err)
		}
		if v.issuers[c.URL] != nil {
			return nil, fmt.Errorf("issuer %d: duplicate url %q", i, c.URL)
		}
		t := &transport{config: c, now: func() time.Time { return v.now() }, cache: map[string]response{}}
		v.issuers[c.URL] = &issuer{issuerConfig: c, client: &http.Client{Transport: t, Timeout: fetchTimeout}}
		v.urls = append(v.urls, c.URL)
	}
	return v, nil
}

func (c issuerConfig) validate() error {
	u, err := url.Parse(c.URL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || strings.ContainsAny(c.URL, "?#") {
		return fmt.Errorf("url %q must be an https URL with a host and no user, query or fragment", c.URL)
	}
	if _, err := rootCAs(c.CAFile); err != nil {
		return fmt.Errorf("caFile: %w", err)
	}
	if c.Audience == "" || strings.ContainsFunc(c.Audience, unicode.IsSpace) {
		return errors.New("audience must be set and hold no whitespace")
	}
	if len(c.Subjects) == 0 {
		return errors.New("subjects must list at least one subject")
	}
	for i, s := range c.Subjects {
		if s == "" || strings.ContainsFunc(s, unicode.IsSpace) || strings.Contains(s, "*") {
			return fmt.Errorf("subject %q must be a full subject with no whitespace and no '*'", s)
		}
		if slices.Contains(c.Subjects[:i], s) {
			return fmt.Errorf("duplicate subject %q", s)
		}
	}
	if c.DiscoveryTokenFile != "" {
		if _, err := discoveryToken(c.DiscoveryTokenFile); err != nil {
			return fmt.Errorf("discoveryTokenFile: %w", err)
		}
	}
	return nil
}

func readAbsFile(path string) ([]byte, error) {
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("%q must be an absolute path", path)
	}
	return os.ReadFile(path)
}

func rootCAs(path string) (*x509.CertPool, error) {
	pem, err := readAbsFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s holds no PEM certificate", path)
	}
	return pool, nil
}

func discoveryToken(path string) (string, error) {
	b, err := readAbsFile(path)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(b))
	if token == "" {
		return "", fmt.Errorf("%s is empty", path)
	}
	return token, nil
}

// Issuers returns the configured issuer URLs in config order.
func (v *Verifier) Issuers() []string { return v.urls }

// Warm runs discovery for each issuer, so a wrong CA or address shows in the
// log before the first call. A failure is not final: Verify tries again.
func (v *Verifier) Warm() {
	for _, u := range v.urls {
		if _, err := v.issuers[u].discover(); err != nil {
			slog.Warn("OIDC discovery failed", "issuer", u, "error", err)
			continue
		}
		slog.Info("OIDC issuer ready", "issuer", u)
	}
}

// discover returns the verifier of the issuer. It runs discovery until one
// attempt succeeds. The transport limits how often an attempt reaches the
// network.
func (i *issuer) discover() (*oidc.IDTokenVerifier, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.verifier != nil {
		return i.verifier, nil
	}
	// The context must outlive the call: the key set keeps it.
	p, err := oidc.NewProvider(oidc.ClientContext(context.Background(), i.client), i.URL)
	if err != nil {
		return nil, err
	}
	// ax-server reads the keys of an issuer again only when no cached key
	// verifies a token signature. A signature that a cached key verifies
	// causes no key read. There is no periodic refresh. A failed read keeps
	// the old keys. A response that ax-server replays within 10 seconds can
	// return the old key set. So a removed key can stay trusted with no time
	// limit. The trust ends only when a later read succeeds with a key set
	// without that key, or when ax-server restarts. To revoke a key now,
	// remove it at the issuer, then restart ax-server.
	// ponytail: add a periodic refresh if revocation must be faster.
	i.verifier = p.Verifier(&oidc.Config{
		ClientID:             i.Audience,
		SupportedSigningAlgs: []string{oidc.RS256, oidc.ES256},
	})
	return i.verifier, nil
}

// Verify returns the identity of token if a listed issuer signed it for that
// issuer's audience and a listed subject, and it is not expired. Every error is
// an *Error.
func (v *Verifier) Verify(ctx context.Context, token string) (Identity, error) {
	// The issuer comes from the unverified payload and only selects the
	// configuration. An unlisted issuer causes no fetch.
	iss, ok := unverifiedIssuer(token)
	if !ok {
		return Identity{}, &Error{Reason: "malformed"}
	}
	i := v.issuers[iss]
	if i == nil {
		return Identity{}, &Error{Reason: "unknown_issuer"}
	}
	verifier, err := i.discover()
	if err != nil {
		return Identity{}, &Error{Reason: "invalid"}
	}
	id, err := verifier.Verify(ctx, token)
	var expired *oidc.TokenExpiredError
	switch {
	case errors.As(err, &expired):
		return Identity{}, &Error{Reason: "expired"}
	case err != nil:
		return Identity{}, &Error{Reason: "invalid"}
	case !slices.Contains(i.Subjects, id.Subject):
		return Identity{}, &Error{Reason: "subject", Subject: id.Subject}
	}
	return Identity{Issuer: iss, Subject: id.Subject}, nil
}

func unverifiedIssuer(token string) (string, bool) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return "", false
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", false
	}
	var claims struct {
		Issuer string `json:"iss"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return "", false
	}
	return claims.Issuer, true
}

// transport fetches the documents of one issuer. It returns only 200 responses,
// so no redirect is followed and no error body reaches an error message.
type transport struct {
	config issuerConfig
	now    func() time.Time

	mu    sync.Mutex
	cache map[string]response
}

type response struct {
	at   time.Time
	body []byte
	typ  string
	err  error
}

// RoundTrip replays the last result of a URL for replayWindow.
func (t *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" {
		return nil, fmt.Errorf("refusing to fetch %q: only https is permitted", req.URL.Redacted())
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	key := req.URL.String()
	r, ok := t.cache[key]
	if !ok || t.now().Sub(r.at) >= replayWindow {
		r = t.fetch(req)
		r.at = t.now()
		t.cache[key] = r
		if r.err != nil {
			slog.Warn("OIDC fetch failed", "issuer", t.config.URL, "url", req.URL.Redacted(), "error", r.err)
		}
	}
	if r.err != nil {
		return nil, r.err
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Header:     http.Header{"Content-Type": {r.typ}},
		Body:       io.NopCloser(bytes.NewReader(r.body)),
		Request:    req,
	}, nil
}

func (t *transport) fetch(req *http.Request) response {
	// The CA file and the token file rotate, so read both on each fetch.
	roots, err := rootCAs(t.config.CAFile)
	if err != nil {
		return response{err: err}
	}
	req = req.Clone(req.Context())
	if t.config.DiscoveryTokenFile != "" {
		token, err := discoveryToken(t.config.DiscoveryTokenFile)
		if err != nil {
			return response{err: err}
		}
		req.Header.Set("Authorization", "Bearer "+token)
	}
	base := http.DefaultTransport.(*http.Transport).Clone()
	base.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	base.DisableKeepAlives = true
	res, err := base.RoundTrip(req)
	if err != nil {
		return response{err: err}
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return response{err: fmt.Errorf("status %d", res.StatusCode)}
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, maxBodyBytes+1))
	if err != nil {
		return response{err: err}
	}
	if len(body) > maxBodyBytes {
		return response{err: fmt.Errorf("body is larger than %d bytes", maxBodyBytes)}
	}
	return response{body: body, typ: res.Header.Get("Content-Type")}
}
