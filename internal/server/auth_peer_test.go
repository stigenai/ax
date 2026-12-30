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
	"bytes"
	"context"
	"log/slog"
	"net"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type testAddr struct{ network, address string }

func (a testAddr) Network() string { return a.network }
func (a testAddr) String() string  { return a.address }

type otherAuthInfo struct{}

func (otherAuthInfo) AuthType() string { return "tls" }

// The test listeners cannot produce most of these peers.
func TestAuthorizeTransport(t *testing.T) {
	var buf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	const token = "zqsecret"
	srv := &Server{authToken: token}
	loopback := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 4000}
	for _, tc := range []struct {
		name string
		peer *peer.Peer
		ok   bool
	}{
		{"no peer", nil, false},
		{"nil address", &peer.Peer{}, false},
		{"empty address", &peer.Peer{Addr: testAddr{"tcp", ""}}, false},
		{"malformed address", &peer.Peer{Addr: testAddr{"tcp", "127.0.0.1"}}, false},
		{"hostname", &peer.Peer{Addr: testAddr{"tcp", "localhost:4000"}}, false},
		{"unix socket", &peer.Peer{Addr: testAddr{"unix", "127.0.0.1:4000"}}, false},
		{"unknown auth info", &peer.Peer{Addr: testAddr{"tcp", "203.0.113.7:4000"}, AuthInfo: otherAuthInfo{}}, false},
		{"loopback", &peer.Peer{Addr: loopback}, true},
		{"TLS without address", &peer.Peer{AuthInfo: credentials.TLSInfo{}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf.Reset()
			ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+token))
			if tc.peer != nil {
				ctx = peer.NewContext(ctx, tc.peer)
			}
			err := srv.authorize(ctx, "/test")
			if tc.ok {
				if err != nil {
					t.Fatalf("authorize() = %v, want nil", err)
				}
				return
			}
			if s := status.Convert(err); s.Code() != codes.Unauthenticated || s.Message() != "missing or invalid credentials" {
				t.Fatalf("authorize() = %v, want Unauthenticated", err)
			}
			if logs := buf.String(); !strings.Contains(logs, "reason=transport") || strings.Contains(logs, token) || strings.Contains(logs, "subject=") {
				t.Fatalf("log = %q, want reason=transport and no token or subject", logs)
			}
		})
	}
}
