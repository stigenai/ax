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
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/oidcauth"
	"github.com/google/ax/internal/resources"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store/postgres"
	"github.com/google/ax/internal/substrate"
	"github.com/google/ax/internal/telemetry"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc"
)

func main() {
	var (
		listenAddr           string
		metricsAddr          string
		storeURL             string
		substrateEndpoint    string
		substrateAuthority   string
		substrateTokenFile   string
		substrateCAFile      string
		substrateInsecureTLS bool
		substratePlaintext   bool
		routerURL            string
		runnerVolumeImage    string
		maxTaskCPU           string
		maxTaskMemory        string
		defaultWorkerLabels  string
		tlsCertFile          string
		tlsKeyFile           string
		plainAddr            string
		requireAuth          bool
	)

	flag.StringVar(&listenAddr, "addr", ":8080", "HTTP listen address")
	flag.StringVar(&metricsAddr, "metrics-addr", ":9090", "Listen address for Prometheus /metrics; empty disables it")
	flag.StringVar(&storeURL, "store", "postgres://ax@localhost:5432/ax?sslmode=disable", "PostgreSQL connection URL (env: AX_STORE). libpq variables such as PGPASSWORD fill in what it leaves out")
	flag.StringVar(&substrateEndpoint, "substrate-endpoint", "api.ate-system.svc.cluster.local:443", "Agent Substrate Control API endpoint")
	flag.StringVar(&substrateAuthority, "substrate-authority", "api.ate-system.svc", "Authority / TLS ServerName for Substrate endpoint")
	flag.StringVar(&substrateTokenFile, "substrate-token-file", "", "Path to bearer token file for Substrate auth")
	flag.StringVar(&substrateCAFile, "substrate-ca-file", "", "Path to CA PEM file for Substrate TLS")
	flag.BoolVar(&substrateInsecureTLS, "substrate-insecure-tls", false, "Skip Substrate TLS verification")
	flag.BoolVar(&substratePlaintext, "substrate-plaintext", false, "Use insecure plaintext gRPC connection to Substrate")
	flag.StringVar(&routerURL, "router-url", "https://atenet-router.ate-system.svc.cluster.local:443", "Agent Substrate router (atenet-router) base URL, no trailing slash")
	flag.StringVar(&runnerVolumeImage, "runner-volume-image", "", "Digest-pinned runner volume image (Dockerfile.runner-volume) to mount read-only into task containers and run the runner from (env: AX_RUNNER_VOLUME_IMAGE)")
	flag.StringVar(&maxTaskCPU, "max-task-cpu", "", "Largest cpu limit a task may ask for, a Kubernetes quantity such as 6; CreateTask rejects a task above it. Empty disables the check (env: AX_MAX_TASK_CPU)")
	flag.StringVar(&maxTaskMemory, "max-task-memory", "", "Largest memory limit a task may ask for, a Kubernetes quantity such as 16Gi; CreateTask rejects a task above it. Empty disables the check (env: AX_MAX_TASK_MEMORY)")
	flag.StringVar(&defaultWorkerLabels, "default-worker-labels", "", "Comma-separated key=value worker labels, such as workload=ax, set as the worker selector of templates built from a profile that sets no workerLabels. Empty sets none (env: AX_DEFAULT_WORKER_LABELS)")
	flag.StringVar(&tlsCertFile, "tls-cert-file", "", "PEM certificate file; with --tls-key-file serves --addr over TLS. Both files reload on change. Plaintext when unset")
	flag.StringVar(&tlsKeyFile, "tls-key-file", "", "PEM private key file for --tls-cert-file")
	flag.StringVar(&plainAddr, "plain-addr", "", "Extra plaintext listen address, for probes and the ax tunnel; only with TLS on. Off when unset")
	flag.BoolVar(&requireAuth, "require-auth", false, "Stop at startup if AX_AUTH_TOKEN and AX_OIDC_ISSUERS are both unset or empty, so caller authentication cannot be off")
	flag.Parse()

	if envAddr := os.Getenv("ADDR"); envAddr != "" {
		listenAddr = envAddr
	}
	// TODO: Reject or warn on passwords embedded in the store URL. They end up
	// in process args and pod specs; credentials should come from PGPASSWORD,
	// a password file, or a Secret instead.
	if envStore := os.Getenv("AX_STORE"); envStore != "" {
		storeURL = envStore
	}
	if envImage := os.Getenv("AX_RUNNER_VOLUME_IMAGE"); envImage != "" {
		runnerVolumeImage = envImage
	}

	if env := os.Getenv("AX_MAX_TASK_CPU"); env != "" {
		maxTaskCPU = env
	}
	if env := os.Getenv("AX_MAX_TASK_MEMORY"); env != "" {
		maxTaskMemory = env
	}

	if env := os.Getenv("AX_DEFAULT_WORKER_LABELS"); env != "" {
		defaultWorkerLabels = env
	}

	logger := slog.New(telemetry.NewLogHandler(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})))
	slog.SetDefault(logger)

	if err := validateRunnerVolumeImage(runnerVolumeImage); err != nil {
		slog.Error("invalid runner volume image", "error", err)
		os.Exit(1)
	}
	if err := validateRouterURL(routerURL); err != nil {
		slog.Error("invalid router URL", "error", err)
		os.Exit(1)
	}
	workerLabels, err := apivalidation.ParseWorkerLabels(defaultWorkerLabels)
	if err != nil {
		slog.Error("invalid --default-worker-labels / AX_DEFAULT_WORKER_LABELS", "error", err)
		os.Exit(1)
	}
	maxCPUMillicores, maxMemoryBytes, err := parseTaskCaps(maxTaskCPU, maxTaskMemory)
	if err != nil {
		slog.Error("invalid task resource cap", "error", err)
		os.Exit(1)
	}

	authToken, err := resolveAuthToken(os.Getenv("AX_AUTH_TOKEN"))
	if err != nil {
		slog.Error("invalid AX_AUTH_TOKEN", "error", err)
		os.Exit(1)
	}

	verifier, err := oidcauth.Parse(os.Getenv("AX_OIDC_ISSUERS"))
	if err != nil {
		slog.Error("invalid AX_OIDC_ISSUERS", "error", err)
		os.Exit(1)
	}
	if requireAuth && authToken == "" && verifier == nil {
		slog.Error("--require-auth needs AX_AUTH_TOKEN or AX_OIDC_ISSUERS: both are unset or empty")
		os.Exit(1)
	}
	var issuers []string
	if verifier != nil {
		issuers = verifier.Issuers()
		go verifier.Warm()
	}
	slog.Info("caller auth", "static", authToken != "", "issuers", issuers)

	tlsConfig, err := newTLSConfig(tlsCertFile, tlsKeyFile)
	if err != nil {
		slog.Error("invalid TLS flags", "error", err)
		os.Exit(1)
	}
	if plainAddr != "" && tlsConfig == nil {
		slog.Error("--plain-addr needs TLS: set --tls-cert-file and --tls-key-file, or use --addr")
		os.Exit(1)
	}

	tel, err := telemetry.Init(context.Background(), "ax-server")
	if err != nil {
		slog.Error("initializing telemetry", "error", err)
		os.Exit(1)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tel.Shutdown(ctx); err != nil {
			slog.Warn("flushing telemetry", "error", err)
		}
	}()

	slog.Info("starting ax-server",
		"listenAddr", listenAddr,
		"metricsAddr", metricsAddr,
		"store", describeStore(storeURL),
		"substrateEndpoint", substrateEndpoint,
		"runnerVolumeImage", runnerVolumeImage,
	)

	openCtx, openCancel := context.WithTimeout(context.Background(), time.Minute)
	backend, err := postgres.Open(openCtx, storeURL, postgres.Options{})
	openCancel()
	if err != nil {
		slog.Error("opening store", "store", describeStore(storeURL), "error", err)
		os.Exit(1)
	}
	defer backend.Close()

	subClient, err := substrate.NewClientWithOptions(substrate.ClientOptions{
		Target:      substrateEndpoint,
		Authority:   substrateAuthority,
		TokenFile:   substrateTokenFile,
		CAFile:      substrateCAFile,
		InsecureTLS: substrateInsecureTLS,
		Plaintext:   substratePlaintext,
	}, grpc.WithStatsHandler(telemetry.ClientStatsHandler()))
	if err != nil {
		slog.Error("initializing substrate client", "error", err)
		os.Exit(1)
	}
	defer subClient.Close()

	manager := controller.NewTaskManager(subClient)
	manager.RunnerVolumeImage = runnerVolumeImage
	manager.DefaultWorkerLabels = workerLabels
	manager.RouterURL = routerURL
	manager.GatewayStore = backend
	workspaces := controller.NewWorkspaceManager(subClient, controller.WorkspaceManagerOptions{
		Locker:      backend,
		Store:       backend,
		SetupRunner: controller.NewHTTPSetupRunner(routerURL),
		RunnerImage: runnerVolumeImage,

		DefaultWorkerLabels: workerLabels,
	})
	manager.WorkspaceManager = workspaces
	srv := server.NewServer(backend, manager, server.Options{
		Locker:               backend,
		WorkspaceManager:     workspaces,
		MaxTaskCPUMillicores: maxCPUMillicores,
		MaxTaskMemoryBytes:   maxMemoryBytes,
		AuthToken:            authToken,
		OIDC:                 verifier,
	})

	httpServer := &http.Server{
		Addr:    listenAddr,
		Handler: srv.Handler(),
	}
	httpServer.Protocols = new(http.Protocols)
	httpServer.Protocols.SetHTTP1(true)
	if tlsConfig != nil {
		httpServer.TLSConfig = tlsConfig
		httpServer.Protocols.SetHTTP2(true)
	} else {
		httpServer.Protocols.SetUnencryptedHTTP2(true)
	}

	var plainServer *http.Server
	if plainAddr != "" {
		plainServer = newPlainServer(plainAddr, srv.Handler())
		go func() {
			if err := plainServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				slog.Error("plaintext server failed", "error", err)
				os.Exit(1)
			}
		}()
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	go srv.WatchOrphanActors(ctx, 5*time.Minute)
	defer cancel()

	go func() {
		serve := httpServer.ListenAndServe
		if tlsConfig != nil {
			serve = func() error { return httpServer.ListenAndServeTLS("", "") }
		}
		if err := serve(); err != nil && err != http.ErrServerClosed {
			slog.Error("HTTP server failed", "error", err)
			os.Exit(1)
		}
	}()

	// Metrics get their own listener so the probe and API port stays as it is.
	var metricsServer *http.Server
	if metricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", tel.MetricsHandler())
		metricsServer = &http.Server{Addr: metricsAddr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
		go func() {
			if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				slog.Error("metrics server failed", "error", err)
				os.Exit(1)
			}
		}()
	}

	<-ctx.Done()
	slog.Info("shutting down ax-server")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	_ = httpServer.Shutdown(shutdownCtx)
	if plainServer != nil {
		_ = plainServer.Shutdown(shutdownCtx)
	}
	if metricsServer != nil {
		_ = metricsServer.Shutdown(shutdownCtx)
	}
}

// validateRunnerVolumeImage checks that the runner volume image is pinned by
// digest, which Substrate requires of image volumes, so it cannot be empty.
// Failing at startup beats failing every task's template creation later.
func validateRunnerVolumeImage(image string) error {
	if _, err := name.NewDigest(image); err != nil {
		return fmt.Errorf("%q must be pinned by digest (name@sha256:...): %w", image, err)
	}
	return nil
}

// parseTaskCaps parses the --max-task-cpu and --max-task-memory values into
// millicores and bytes. An empty value is zero, which disables its cap.
func parseTaskCaps(cpu, memory string) (cpuMillicores, memoryBytes int64, err error) {
	if cpu != "" {
		if cpuMillicores, err = resources.ParseCPUMillicores(cpu); err != nil {
			return 0, 0, fmt.Errorf("max task cpu: %w", err)
		}
	}
	if memory != "" {
		if memoryBytes, err = resources.ParseMemoryBytes(memory); err != nil {
			return 0, 0, fmt.Errorf("max task memory: %w", err)
		}
	}
	return cpuMillicores, memoryBytes, nil
}

// minAuthTokenLen is the shortest AX_AUTH_TOKEN the server accepts.
const minAuthTokenLen = 32

// resolveAuthToken reads the AX_AUTH_TOKEN value. An empty value turns the
// static token off, and with no AX_OIDC_ISSUERS also caller authentication,
// which --require-auth refuses. Any other value is trimmed and must then hold at
// least minAuthTokenLen bytes. If it does not, the server must not start.
func resolveAuthToken(value string) (string, error) {
	if value == "" {
		return "", nil
	}
	token := strings.TrimSpace(value)
	if len(token) < minAuthTokenLen {
		return "", fmt.Errorf("must hold at least %d bytes after trimming whitespace", minAuthTokenLen)
	}
	return token, nil
}

// validateRouterURL checks that the router URL is an http:// or https:// URL,
// so it cannot be empty. ax-server reaches every actor through the router, so
// a URL that cannot work is rejected at startup.
func validateRouterURL(routerURL string) error {
	if !strings.HasPrefix(routerURL, "http://") && !strings.HasPrefix(routerURL, "https://") {
		return fmt.Errorf("%q must be an http:// or https:// URL", routerURL)
	}
	return nil
}

// describeStore summarizes a store connection string for logs. It parses the
// string the way the store does, so URLs, query parameters and keyword/value
// DSNs are all handled, and reports only the user, host, port and database.
// Passwords and other connection parameters are never included.
func describeStore(connString string) string {
	cfg, err := pgconn.ParseConfig(connString)
	if err != nil {
		return "<unparseable>"
	}
	return fmt.Sprintf("%s@%s/%s", cfg.User, net.JoinHostPort(cfg.Host, strconv.Itoa(int(cfg.Port))), cfg.Database)
}
