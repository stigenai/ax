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

package tunnel

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// TransportCredentials turns an AX_SERVER address into a gRPC target and the
// credentials to dial it. TLSConfig gives the rules.
func TransportCredentials(addr string) (string, credentials.TransportCredentials, error) {
	target, cfg, err := TLSConfig(addr)
	if err != nil {
		return "", nil, err
	}
	if cfg == nil {
		return target, insecure.NewCredentials(), nil
	}
	return target, credentials.NewTLS(cfg), nil
}

// TLSConfig turns an AX_SERVER or ATENET_ROUTER_ADDR address into a gRPC
// target and the TLS config to dial it. The config is nil for a plaintext
// address.
//
// An https:// address uses TLS and port 443 if it names no port. An http://
// address and a bare host:port stay plaintext, the upstream default. TLS trusts the system roots plus every
// certificate in the PEM file named by AX_CA_FILE. A bad AX_CA_FILE is an
// error. TLS never skips certificate verification.
func TLSConfig(addr string) (string, *tls.Config, error) {
	var host, port string
	switch {
	case strings.HasPrefix(addr, "https://"):
		u, err := url.Parse(addr)
		if err != nil || u.Hostname() == "" {
			return "", nil, fmt.Errorf("invalid address %q", addr)
		}
		host, port = u.Hostname(), u.Port()
		if port == "" {
			port = "443"
		}
	case strings.HasPrefix(addr, "http://"):
		return strings.TrimPrefix(addr, "http://"), nil, nil
	default:
		return addr, nil, nil
	}

	roots, err := x509.SystemCertPool()
	if err != nil {
		roots = x509.NewCertPool()
	}
	if f := os.Getenv("AX_CA_FILE"); f != "" {
		pem, err := os.ReadFile(f)
		if err != nil {
			return "", nil, fmt.Errorf("reading AX_CA_FILE %s: %w", f, err)
		}
		if !roots.AppendCertsFromPEM(pem) {
			return "", nil, fmt.Errorf("AX_CA_FILE %s holds no PEM certificate", f)
		}
	}
	return net.JoinHostPort(host, port), &tls.Config{RootCAs: roots, ServerName: host, MinVersion: tls.VersionTLS12}, nil
}
