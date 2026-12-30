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
	"context"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const testAuthToken = "test-auth-token-for-unit-tests-only"

// startAuthServer serves the AX API, plus the gRPC health service for its
// streaming Watch RPC, which the AX API does not have.
func startAuthServer(t *testing.T, token string) *grpc.ClientConn {
	t.Helper()
	return serveAuth(t, server.Options{AuthToken: token})
}

func serveAuth(t *testing.T, opts server.Options) *grpc.ClientConn {
	t.Helper()
	srv := server.NewServer(memory.NewStore(), newTestTaskManager(substratetest.NewServer(t)), opts)
	healthpb.RegisterHealthServer(srv.GRPCServer(), health.NewServer())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hs := &http.Server{Handler: srv.Handler()}
	hs.Protocols = new(http.Protocols)
	hs.Protocols.SetHTTP1(true)
	hs.Protocols.SetUnencryptedHTTP2(true)
	go func() { _ = hs.Serve(ln) }()
	t.Cleanup(func() { _ = hs.Close() })
	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// withAuth adds one authorization metadata value for each argument.
func withAuth(ctx context.Context, values ...string) context.Context {
	for _, v := range values {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", v)
	}
	return ctx
}

var authCases = []struct {
	name   string
	header []string
	ok     bool
}{
	{"valid", []string{"Bearer " + testAuthToken}, true},
	{"none", nil, false},
	{"wrong", []string{"Bearer wrong"}, false},
	{"suffix", []string{"Bearer " + testAuthToken + "x"}, false},
	{"no scheme", []string{testAuthToken}, false},
	{"lowercase scheme", []string{"bearer " + testAuthToken}, false},
	{"two spaces", []string{"Bearer  " + testAuthToken}, false},
	{"two values", []string{"Bearer " + testAuthToken, "Bearer wrong"}, false},
}

func TestAuthUnary(t *testing.T) {
	client := v1alpha1.NewAXClient(startAuthServer(t, testAuthToken))
	for _, tc := range authCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(withAuth(context.Background(), tc.header...), 5*time.Second)
			defer cancel()
			_, err := client.ListTasks(ctx, &v1alpha1.ListTasksRequest{})
			if tc.ok != (err == nil) || (!tc.ok && status.Code(err) != codes.Unauthenticated) {
				t.Fatalf("ListTasks() error = %v, want success %v, or Unauthenticated", err, tc.ok)
			}
		})
	}
}

func TestAuthStream(t *testing.T) {
	client := healthpb.NewHealthClient(startAuthServer(t, testAuthToken))
	for _, tc := range authCases {
		t.Run(tc.name, func(t *testing.T) {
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

func TestAuthHealthzOpen(t *testing.T) {
	srv := server.NewServer(memory.NewStore(), newTestTaskManager(substratetest.NewServer(t)), server.Options{AuthToken: testAuthToken})
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", rec.Code)
	}
}

// serveTransport serves the AX API over h2c or over TLS. A non-empty remote
// replaces the peer address that the server sees. It returns a gRPC connection,
// and an HTTP client and base URL for the same listener.
func serveTransport(t *testing.T, opts server.Options, useTLS bool, remote string) (*grpc.ClientConn, *http.Client, string) {
	t.Helper()
	srv := server.NewServer(memory.NewStore(), newTestTaskManager(substratetest.NewServer(t)), opts)
	healthpb.RegisterHealthServer(srv.GRPCServer(), health.NewServer())
	handler := srv.Handler()
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if remote != "" {
			r.RemoteAddr = remote
		}
		handler.ServeHTTP(w, r)
	}))
	creds := insecure.NewCredentials()
	if useTLS {
		ts.EnableHTTP2 = true
		ts.StartTLS()
		pool := x509.NewCertPool()
		pool.AddCert(ts.Certificate())
		creds = credentials.NewClientTLSFromCert(pool, "")
	} else {
		ts.Config.Protocols = new(http.Protocols)
		ts.Config.Protocols.SetHTTP1(true)
		ts.Config.Protocols.SetUnencryptedHTTP2(true)
		ts.Start()
	}
	t.Cleanup(ts.Close)
	conn, err := grpc.NewClient(ts.Listener.Addr().String(), grpc.WithTransportCredentials(creds))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, ts.Client(), ts.URL
}

// callBoth returns the errors of one unary call and of the first Recv of one
// stream.
func callBoth(t *testing.T, conn *grpc.ClientConn, header []string) (unary, stream error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(withAuth(context.Background(), header...), 5*time.Second)
	defer cancel()
	// A proxy header must not change what the server decides.
	ctx = metadata.AppendToOutgoingContext(ctx, "x-forwarded-for", "127.0.0.1", "x-forwarded-proto", "https")
	_, unary = v1alpha1.NewAXClient(conn).ListTasks(ctx, &v1alpha1.ListTasksRequest{})
	watch, err := healthpb.NewHealthClient(conn).Watch(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	_, stream = watch.Recv()
	return unary, stream
}

func TestAuthTransport(t *testing.T) {
	modes := oidcModes(t)
	var cases []oidcCase
	for _, tc := range authCases {
		cases = append(cases, oidcCase(tc))
	}
	modes["static only"] = struct {
		opts  server.Options
		cases []oidcCase
	}{server.Options{AuthToken: testAuthToken}, cases}

	transports := []struct {
		name   string
		tls    bool
		remote string
		ok     bool
	}{
		{"h2c remote IPv4", false, "203.0.113.7:4000", false},
		{"h2c remote IPv6", false, "[2001:db8::7]:4000", false},
		{"h2c remote mapped IPv4", false, "[::ffff:203.0.113.7]:4000", false},
		{"h2c loopback", false, "127.0.0.1:4000", true},
		{"h2c other 127/8", false, "127.9.9.9:4000", true},
		{"h2c loopback IPv6", false, "[::1]:4000", true},
		{"h2c mapped loopback", false, "[::ffff:127.0.0.1]:4000", true},
		{"TLS remote", true, "203.0.113.7:4000", true},
	}
	for mode, m := range modes {
		for _, tr := range transports {
			t.Run(mode+"/"+tr.name, func(t *testing.T) {
				conn, client, url := serveTransport(t, m.opts, tr.tls, tr.remote)
				for _, tc := range m.cases {
					unary, stream := callBoth(t, conn, tc.header)
					for _, err := range []error{unary, stream} {
						if tr.ok && tc.ok {
							if err != nil {
								t.Errorf("%s: error = %v, want success", tc.name, err)
							}
						} else if s := status.Convert(err); s.Code() != codes.Unauthenticated || s.Message() != "missing or invalid credentials" {
							t.Errorf("%s: error = %v, want Unauthenticated", tc.name, err)
						}
					}
				}
				res, err := client.Get(url + "/healthz")
				if err != nil {
					t.Fatal(err)
				}
				_ = res.Body.Close()
				if res.StatusCode != http.StatusOK {
					t.Errorf("/healthz status = %d, want 200", res.StatusCode)
				}
			})
		}
	}

	t.Run("auth off/h2c remote", func(t *testing.T) {
		conn, _, _ := serveTransport(t, server.Options{}, false, "203.0.113.7:4000")
		for _, header := range [][]string{nil, {"Bearer anything"}} {
			if unary, stream := callBoth(t, conn, header); unary != nil || stream != nil {
				t.Errorf("header %v: errors = %v, %v", header, unary, stream)
			}
		}
	})
}

func TestAuthOff(t *testing.T) {
	client := v1alpha1.NewAXClient(startAuthServer(t, ""))
	for _, header := range [][]string{nil, {"Bearer anything"}} {
		ctx, cancel := context.WithTimeout(withAuth(context.Background(), header...), 5*time.Second)
		_, err := client.ListTasks(ctx, &v1alpha1.ListTasksRequest{})
		cancel()
		if err != nil {
			t.Fatalf("auth off, header %v: %v", header, err)
		}
	}
}
