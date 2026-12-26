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
	"context"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/store"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	orphanMinAge       = 15 * time.Minute
	orphanCheckTimeout = time.Minute
)

// profileTemplateName matches the names that controller.ResolveProfileTemplate makes.
var profileTemplateName = regexp.MustCompile("^ax-[0-9a-f]{16}$")

// WatchOrphanActors counts actors without stored tasks at once and at each interval.
// It returns when ctx ends. Call it one time per meter provider.
func (s *Server) WatchOrphanActors(ctx context.Context, interval time.Duration) {
	var value atomic.Int64
	value.Store(-1)
	_, err := otel.Meter("github.com/google/ax/internal/server").Int64ObservableGauge(
		"ax.actors.without_task",
		metric.WithUnit("{actor}"),
		metric.WithDescription("Actors that AX created and that have no stored task. Absent when the last check failed."),
		metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
			if count := value.Load(); count >= 0 {
				observer.Observe(count)
			}
			return nil
		}),
	)
	if err != nil {
		slog.Warn("orphan actor gauge registration failed", "error", err)
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		checkCtx, cancel := context.WithTimeout(ctx, orphanCheckTimeout)
		actors, orphans, err := s.countOrphanActors(checkCtx)
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			slog.Warn("orphan actor check failed", "error", err)
			value.Store(-1)
		} else {
			slog.Info("orphan actor check finished", "actors", actors, "orphans", orphans)
			value.Store(orphans)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// countOrphanActors checks actors across all atespaces.
func (s *Server) countOrphanActors(ctx context.Context) (int, int64, error) {
	actors, err := s.substrate.ListActors(ctx, "")
	if err != nil {
		return 0, 0, err
	}
	cutoff := time.Now().Add(-orphanMinAge)
	var orphans []*ateapipb.Actor
	for _, actor := range actors {
		meta, template := actor.GetMetadata(), actor.GetActorTemplate()
		space, name := meta.GetAtespace(), meta.GetName()
		if strings.HasPrefix(name, controller.SetupActorPrefix) ||
			!profileTemplateName.MatchString(template.GetName()) ||
			template.GetAtespace() != space ||
			meta.GetCreateTime().AsTime().After(cutoff) {
			continue
		}
		// ponytail: One GetTask per candidate works for hundreds of actors.
		// For thousands of actors, page through ListTasks.
		_, err := s.getStoredTask(ctx, space, name)
		if err == nil {
			continue
		}
		if !errors.Is(err, store.ErrNotFound) {
			return 0, 0, err
		}
		current, err := s.substrate.GetActor(ctx, space, name)
		if status.Code(err) == codes.NotFound {
			continue
		}
		if err != nil {
			return 0, 0, err
		}
		if current.GetMetadata().GetUid() == meta.GetUid() {
			orphans = append(orphans, current)
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	for _, actor := range orphans {
		meta := actor.GetMetadata()
		slog.Warn("actor has no stored task", "atespace", meta.GetAtespace(), "actor", meta.GetName(),
			"uid", meta.GetUid(), "state", actor.GetStatus().GetState().String(), "createTime", meta.GetCreateTime().AsTime())
	}
	return len(actors), int64(len(orphans)), nil
}
