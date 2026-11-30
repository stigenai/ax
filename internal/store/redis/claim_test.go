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

package redis

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	redisclient "github.com/redis/go-redis/v9"
)

// newClaimTestStore returns a Store on a fresh stream, so tests do not
// collide. It skips the test when no disposable Redis is configured, the
// same convention requeue_test.go and delete_test.go use.
func newClaimTestStore(t *testing.T, name string, opts Options) (*Store, *redisclient.Client) {
	t.Helper()
	address := os.Getenv("AX_DELETE_TEST_REDIS_ADDRESS")
	if address == "" {
		t.Skip("requires explicit disposable AX_DELETE_TEST_REDIS_ADDRESS")
	}
	client := redisclient.NewClient(&redisclient.Options{Addr: address})
	t.Cleanup(func() { client.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}

	prefix := fmt.Sprintf("ax-claim-test-%s-%d", name, time.Now().UnixNano())
	opts.KeyPrefix = prefix
	opts.StreamName = prefix + ":events"
	return NewStore(client, opts), client
}

func addTestEvent(t *testing.T, ctx context.Context, client *redisclient.Client, stream, name string) string {
	t.Helper()
	id, err := client.XAdd(ctx, &redisclient.XAddArgs{
		Stream: stream,
		Values: map[string]interface{}{
			"action":   "reconcile",
			"atespace": "private",
			"name":     name,
		},
	}).Result()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

type recoveryCommandHook struct {
	command string
	noGroup bool
}

func (h *recoveryCommandHook) DialHook(next redisclient.DialHook) redisclient.DialHook {
	return next
}

func (h *recoveryCommandHook) ProcessPipelineHook(next redisclient.ProcessPipelineHook) redisclient.ProcessPipelineHook {
	return next
}

func (h *recoveryCommandHook) ProcessHook(next redisclient.ProcessHook) redisclient.ProcessHook {
	return func(ctx context.Context, cmd redisclient.Cmder) error {
		err := next(ctx, cmd)
		if cmd.Name() == h.command && redisclient.HasErrorPrefix(err, "NOGROUP") {
			h.noGroup = true
		}
		return err
	}
}

func TestGroupRecoveryOrder(t *testing.T) {
	t.Run("first_setup", func(t *testing.T) {
		s, client := newClaimTestStore(t, "first-setup", Options{ReadBlock: 20 * time.Millisecond})
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		addTestEvent(t, ctx, client, s.opts.StreamName, "before-setup")
		sub, err := s.Subscribe(ctx, "group", "first")
		if err != nil {
			t.Fatal(err)
		}
		want := addTestEvent(t, ctx, client, s.opts.StreamName, "after-setup")
		if ev, err := sub.Next(ctx); err != nil || ev.ID != want {
			t.Fatalf("Next = %q, %v; want %q", ev.ID, err, want)
		}
	})

	for _, loss := range []string{"full_loss", "saved_checkpoint", "missing_checkpoint"} {
		for _, winner := range []string{"fresh_first", "active_first"} {
			for _, command := range []string{"xreadgroup", "xautoclaim"} {
				t.Run(loss+"/"+winner+"/"+command, func(t *testing.T) {
					testGroupRecoveryOrder(t, loss, winner, command)
				})
			}
		}
	}
}

func testGroupRecoveryOrder(t *testing.T, loss, winner, command string) {
	t.Helper()
	const group = "group"
	opts := Options{ReadBatchSize: 1, ReadBlock: 20 * time.Millisecond, ClaimMinIdle: 10 * time.Millisecond, ClaimInterval: time.Millisecond}
	fresh, freshClient := newClaimTestStore(t, "recovery-order", opts)
	stream := fresh.opts.StreamName
	checkpoint := fresh.checkpointKey(group)
	client := redisclient.NewClient(&redisclient.Options{Addr: freshClient.Options().Addr})
	t.Cleanup(func() { client.Close() })
	activeClient := redisclient.NewClient(&redisclient.Options{Addr: freshClient.Options().Addr})
	t.Cleanup(func() { activeClient.Close() })
	hook := &recoveryCommandHook{command: command}
	activeClient.AddHook(hook)
	activeOpts := fresh.opts
	if command == "xreadgroup" {
		activeOpts.ClaimMinIdle = -1
	}
	active := NewStore(activeClient, activeOpts)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	joined, err := active.Subscribe(ctx, group, t.Name()+"/active")
	if err != nil {
		t.Fatal(err)
	}
	activeSub := joined.(*subscription)
	deletedID, err := client.XAdd(ctx, &redisclient.XAddArgs{
		Stream: stream,
		ID:     "1-0",
		Values: map[string]interface{}{"action": "delete", "namespace": "private", "name": "old-task"},
	}).Result()
	if err != nil {
		t.Fatal(err)
	}
	ev, err := activeSub.Next(ctx)
	if err != nil || ev.ID != deletedID {
		t.Fatalf("legacy delete = %q, %v; want %q", ev.ID, err, deletedID)
	}
	if err := activeSub.Ack(ctx, ev); err != nil {
		t.Fatal(err)
	}
	want := make(map[string]bool)
	if loss == "saved_checkpoint" {
		id := addTestEvent(t, ctx, client, stream, "pending")
		if ev, err := activeSub.Next(ctx); err != nil || ev.ID != id {
			t.Fatalf("pending event = %q, %v; want %q", ev.ID, err, id)
		}
		want[id] = true
	}

	// Neither client starts another operation until XADD returns the marker ID.
	if n, err := client.XGroupDestroy(ctx, stream, group).Result(); err != nil || n != 1 {
		t.Fatalf("XGROUP DESTROY = %d, %v; want 1", n, err)
	}
	if loss != "saved_checkpoint" {
		if err := client.Del(ctx, checkpoint).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if loss == "full_loss" {
		if err := client.Del(ctx, stream).Err(); err != nil {
			t.Fatal(err)
		}
	}
	marker := addTestEvent(t, ctx, client, stream, "outage")
	want[marker] = true

	var freshSub *subscription
	resumeFresh := func() error {
		sub, err := fresh.Subscribe(ctx, group, t.Name()+"/fresh")
		if err == nil {
			freshSub = sub.(*subscription)
		}
		return err
	}
	resumeActive := func() (err error) {
		if command == "xautoclaim" {
			activeSub.lastClaim = time.Time{}
			activeSub.pending, err = activeSub.claim(ctx)
		} else {
			activeSub.pending, err = activeSub.read(ctx)
		}
		return err
	}
	// Each call returns before the next client can attempt recovery.
	var freshErr, activeErr error
	if winner == "fresh_first" {
		freshErr = resumeFresh()
		activeErr = resumeActive()
	} else {
		activeErr = resumeActive()
		freshErr = resumeFresh()
	}
	if loss == "missing_checkpoint" {
		if freshErr == nil || activeErr == nil {
			t.Errorf("ambiguous state must produce two errors; Subscribe = %v, %s = %v", freshErr, command, activeErr)
		}
		groups, err := client.XInfoGroups(ctx, stream).Result()
		if err != nil || len(groups) != 0 {
			t.Errorf("XINFO GROUPS = %v, %v; want no groups", groups, err)
		}
		msgs, err := client.XRange(ctx, stream, "-", "+").Result()
		if err != nil || len(msgs) != 2 || msgs[0].ID != deletedID || msgs[1].ID != marker {
			t.Errorf("stream must retain legacy delete %q and marker %q; got %v, %v", deletedID, marker, msgs, err)
		}
		if !hook.noGroup {
			t.Errorf("%s did not encounter NOGROUP", command)
		}
		return
	}
	if freshErr != nil || activeErr != nil {
		t.Fatalf("Subscribe = %v, %s = %v", freshErr, command, activeErr)
	}
	if hook.noGroup != (winner == "active_first") {
		t.Fatalf("%s NOGROUP = %t in %s", command, hook.noGroup, winner)
	}
	for len(want) > 0 {
		sub := freshSub
		if len(activeSub.pending) > 0 {
			sub = activeSub
		}
		readCtx, stop := context.WithTimeout(ctx, time.Second)
		ev, err := sub.Next(readCtx)
		stop()
		if err != nil || !want[ev.ID] {
			t.Fatalf("Next = %q, %v; want remaining IDs %v; acknowledged delete = %q", ev.ID, err, want, deletedID)
		}
		delete(want, ev.ID)
		if err := sub.Ack(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	readCtx, stop := context.WithTimeout(ctx, 150*time.Millisecond)
	defer stop()
	if ev, err := freshSub.Next(readCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("extra delivery = %q, %v; want deadline", ev.ID, err)
	}
	pending, err := client.XPending(ctx, stream, group).Result()
	if err != nil || pending.Count != 0 {
		t.Errorf("XPENDING = %v, %v; want no pending entries", pending, err)
	}
}

func TestSubscriptionRestoresConsumerGroup(t *testing.T) {
	for _, tc := range []struct {
		name    string
		minIdle time.Duration
	}{
		{name: "read", minIdle: -1},
		{name: "claim", minIdle: time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, client := newClaimTestStore(t, tc.name, Options{
				ReadBlock:    50 * time.Millisecond,
				ClaimMinIdle: tc.minIdle,
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			addTestEvent(t, ctx, client, s.opts.StreamName, "history")
			sub, err := s.Subscribe(ctx, "group", "consumer")
			if err != nil {
				t.Fatal(err)
			}
			initial := addTestEvent(t, ctx, client, s.opts.StreamName, "initial")
			ev, err := sub.Next(ctx)
			if err != nil || ev.ID != initial {
				t.Fatalf("fresh subscription got %v, %v, want %s", ev, err, initial)
			}
			if err := sub.Ack(ctx, ev); err != nil {
				t.Fatal(err)
			}
			if err := client.Del(ctx, s.opts.StreamName, s.checkpointKey("group")).Err(); err != nil {
				t.Fatal(err)
			}
			id, err := client.XAdd(ctx, &redisclient.XAddArgs{
				Stream: s.opts.StreamName, ID: "1-0", Values: map[string]any{"name": "job"},
			}).Result()
			if err != nil {
				t.Fatal(err)
			}
			sub.(*subscription).lastClaim = time.Time{}
			ev, err = sub.Next(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if ev.ID != id {
				t.Fatalf("got event ID %q, want %q", ev.ID, id)
			}
		})
	}
}

func TestRecoveryPreservesPendingGaps(t *testing.T) {
	s, client := newClaimTestStore(t, "pending-gaps", Options{
		ClaimMinIdle: time.Second, ClaimInterval: time.Millisecond, ReadBlock: time.Millisecond,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream := s.opts.StreamName
	const group = "group"
	if err := client.XGroupCreateMkStream(ctx, stream, group, "$").Err(); err != nil {
		t.Fatal(err)
	}
	low := addTestEvent(t, ctx, client, stream, "low")
	high := addTestEvent(t, ctx, client, stream, "high")
	poison := addTestEvent(t, ctx, client, stream, "legacy poison")
	if _, err := client.XReadGroup(ctx, &redisclient.XReadGroupArgs{
		Group: group, Consumer: "original", Streams: []string{stream, ">"}, Count: 3,
	}).Result(); err != nil {
		t.Fatal(err)
	}
	if err := client.Do(ctx, "XCLAIM", stream, group, "original", 0, poison, "RETRYCOUNT", 100).Err(); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{high, poison} {
		if count, err := client.XAck(ctx, stream, group, id).Result(); err != nil || count != 1 {
			t.Fatalf("legacy XACK %s = %d, %v, want 1", id, count, err)
		}
	}
	if err := client.Do(ctx, "XCLAIM", stream, group, "original", 0, low, "IDLE", 200, "RETRYCOUNT", 2).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Subscribe(ctx, group, "original"); err != nil {
		t.Fatal(err)
	}
	subscriber, err := s.Subscribe(ctx, group, "replacement")
	if err != nil {
		t.Fatal(err)
	}
	sub := subscriber.(*subscription)
	for _, name := range []string{"first", "second"} {
		if err := client.XGroupDestroy(ctx, stream, group).Err(); err != nil {
			t.Fatal(err)
		}
		marker := addTestEvent(t, ctx, client, stream, name)
		ev, err := sub.Next(ctx)
		if err != nil || ev.ID != marker {
			t.Fatalf("after %s recovery got %v, %v, want marker %s", name, ev, err, marker)
		}
		pending, err := client.XPendingExt(ctx, &redisclient.XPendingExtArgs{
			Stream: stream, Group: group, Start: low, End: low, Count: 1,
		}).Result()
		if err != nil || len(pending) != 1 || pending[0].Consumer != "original" || pending[0].RetryCount != 2 || pending[0].Idle < 200*time.Millisecond {
			t.Fatalf("after %s recovery got pending %v, %v", name, pending, err)
		}
		summary, err := client.XPending(ctx, stream, group).Result()
		if err != nil || summary.Count != 2 {
			t.Fatalf("after %s recovery got pending summary %v, %v, want low and marker", name, summary, err)
		}
		if err := sub.Ack(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	ev, err := sub.Next(ctx)
	if err != nil || ev.ID != low {
		t.Fatalf("got reclaimed event %v, %v, want %s", ev, err, low)
	}
	if err := sub.Ack(ctx, ev); err != nil {
		t.Fatal(err)
	}
	if err := client.XGroupDestroy(ctx, stream, group).Err(); err != nil {
		t.Fatal(err)
	}
	marker := addTestEvent(t, ctx, client, stream, "before resubscribe")
	subscriber, err = s.Subscribe(ctx, group, "replacement")
	if err != nil {
		t.Fatal(err)
	}
	if ev, err := subscriber.Next(ctx); err != nil || ev.ID != marker {
		t.Fatalf("resubscribe got %v, %v, want %s", ev, err, marker)
	}
}

func TestAckAfterGroupLossPreservesPendingGap(t *testing.T) {
	s, client := newClaimTestStore(t, "late-ack", Options{ClaimMinIdle: -1})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream := s.opts.StreamName
	const group = "group"
	original, err := s.Subscribe(ctx, group, "original")
	if err != nil {
		t.Fatal(err)
	}
	low := addTestEvent(t, ctx, client, stream, "low")
	high := addTestEvent(t, ctx, client, stream, "high")
	for _, id := range []string{low, high} {
		ev, err := original.Next(ctx)
		if err != nil || ev.ID != id {
			t.Fatalf("initial delivery = %v, %v, want %s", ev, err, id)
		}
		if id == high {
			if err := client.XGroupDestroy(ctx, stream, group).Err(); err != nil {
				t.Fatal(err)
			}
			if err := original.Ack(ctx, ev); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := client.XGroupDestroy(ctx, stream, group).Err(); err != nil {
		t.Fatal(err)
	}
	marker := addTestEvent(t, ctx, client, stream, "marker")
	replacement, err := s.Subscribe(ctx, group, "replacement")
	if err != nil {
		t.Fatal(err)
	}
	if ev, err := replacement.Next(ctx); err != nil || ev.ID != marker {
		t.Fatalf("replacement got %v, %v, want %s", ev, err, marker)
	}
	pending, err := client.XPendingExt(ctx, &redisclient.XPendingExtArgs{
		Stream: stream, Group: group, Start: "-", End: "(" + marker, Count: 2,
	}).Result()
	if err != nil || len(pending) != 1 || pending[0].ID != low || pending[0].Consumer != "original" {
		t.Fatalf("prior pending entries = %v, %v, want %s for original", pending, err, low)
	}
}

func TestNextRestoresOutstandingBufferedEvent(t *testing.T) {
	s, client := newClaimTestStore(t, "buffered-recovery", Options{ClaimMinIdle: -1, ReadBatchSize: 2})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream := s.opts.StreamName
	const group = "group"
	sub, err := s.Subscribe(ctx, group, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	first := addTestEvent(t, ctx, client, stream, "first")
	second := addTestEvent(t, ctx, client, stream, "second")
	ev, err := sub.Next(ctx)
	if err != nil || ev.ID != first {
		t.Fatalf("initial delivery = %v, %v, want %s", ev, err, first)
	}
	if err := sub.Ack(ctx, ev); err != nil {
		t.Fatal(err)
	}
	if err := client.XGroupDestroy(ctx, stream, group).Err(); err != nil {
		t.Fatal(err)
	}
	marker := addTestEvent(t, ctx, client, stream, "marker")
	for _, want := range []string{second, marker} {
		ev, err := sub.Next(ctx)
		if err != nil || ev.ID != want {
			t.Fatalf("next delivery = %v, %v, want %s", ev, err, want)
		}
		if err := sub.Ack(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
	pending, err := client.XPending(ctx, stream, group).Result()
	if err != nil || pending.Count != 0 {
		t.Fatalf("pending after ACKs = %v, %v, want zero", pending, err)
	}
}

func TestNextKeepsBufferedEventAfterRestoreError(t *testing.T) {
	s, client := newClaimTestStore(t, "buffered-restore-error", Options{ClaimMinIdle: -1, ReadBatchSize: 2})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream := s.opts.StreamName
	const group = "group"
	sub, err := s.Subscribe(ctx, group, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	addTestEvent(t, ctx, client, stream, "first")
	second := addTestEvent(t, ctx, client, stream, "second")
	if _, err := sub.Next(ctx); err != nil {
		t.Fatal(err)
	}
	key := s.checkpointKey(group)
	saved, err := client.HGet(ctx, key, "cursor").Result()
	if err != nil {
		t.Fatal(err)
	}
	if err := client.XGroupDestroy(ctx, stream, group).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.HSet(ctx, key, "cursor", "invalid").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := sub.Next(ctx); err == nil || !strings.Contains(err.Error(), "restoring consumer group") {
		t.Fatalf("Next error = %v, want group restore error", err)
	}
	if err := client.HSet(ctx, key, "cursor", saved).Err(); err != nil {
		t.Fatal(err)
	}
	if ev, err := sub.Next(ctx); err != nil || ev.ID != second {
		t.Fatalf("next delivery = %v, %v, want %s", ev, err, second)
	}
}

func TestNextSkipsAcknowledgedBufferedEvent(t *testing.T) {
	t.Run("live group", func(t *testing.T) { testNextSkipsAcknowledgedBufferedEvent(t, false) })
	t.Run("group loss", func(t *testing.T) { testNextSkipsAcknowledgedBufferedEvent(t, true) })
}

func testNextSkipsAcknowledgedBufferedEvent(t *testing.T, destroyGroup bool) {
	t.Helper()
	s, client := newClaimTestStore(t, "buffered-ack", Options{ClaimMinIdle: -1, ReadBatchSize: 2})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream := s.opts.StreamName
	const group = "group"
	original, err := s.Subscribe(ctx, group, "original")
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := s.Subscribe(ctx, group, "replacement")
	if err != nil {
		t.Fatal(err)
	}
	first := addTestEvent(t, ctx, client, stream, "first")
	second := addTestEvent(t, ctx, client, stream, "second")
	if ev, err := original.Next(ctx); err != nil || ev.ID != first {
		t.Fatalf("initial delivery = %v, %v, want %s", ev, err, first)
	}
	claimed, err := client.XClaim(ctx, &redisclient.XClaimArgs{
		Stream: stream, Group: group, Consumer: "replacement", Messages: []string{second},
	}).Result()
	if err != nil || len(claimed) != 1 {
		t.Fatalf("replacement claim = %v, %v", claimed, err)
	}
	if err := replacement.Ack(ctx, eventFromMessage(claimed[0])); err != nil {
		t.Fatal(err)
	}
	if destroyGroup {
		if err := client.XGroupDestroy(ctx, stream, group).Err(); err != nil {
			t.Fatal(err)
		}
	}
	marker := addTestEvent(t, ctx, client, stream, "marker")
	if ev, err := original.Next(ctx); err != nil || ev.ID != marker {
		t.Fatalf("next delivery = %v, %v, want %s", ev, err, marker)
	}
}

func TestCheckpointRestoresPendingPages(t *testing.T) {
	s, client := newClaimTestStore(t, "pages", Options{ClaimMinIdle: -1, ReadBatchSize: 300})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sub, err := s.Subscribe(ctx, "group", "consumer")
	if err != nil {
		t.Fatal(err)
	}
	stream := s.opts.StreamName
	first := addTestEvent(t, ctx, client, stream, "trimmed")
	for range 256 {
		addTestEvent(t, ctx, client, stream, "pending")
	}
	last := addTestEvent(t, ctx, client, stream, "acknowledged")
	for range 258 {
		ev, err := sub.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if ev.ID == last {
			if err := sub.Ack(ctx, ev); err != nil {
				t.Fatal(err)
			}
			if err := sub.Ack(ctx, ev); err != nil {
				t.Fatalf("duplicate ACK: %v", err)
			}
		}
	}
	if err := client.XDel(ctx, stream, first).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.XGroupDestroy(ctx, stream, "group").Err(); err != nil {
		t.Fatal(err)
	}
	if err := sub.(*subscription).restoreConsumerGroup(ctx); err != nil {
		t.Fatal(err)
	}
	pending, err := client.XPending(ctx, stream, "group").Result()
	if err != nil || pending.Count != 256 {
		t.Fatalf("got pending %v, %v, want 256 surviving IDs", pending, err)
	}
}

func TestCheckpointWorkDoesNotGrowWithPendingBacklog(t *testing.T) {
	for _, size := range []int{1, 300} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			s, client := newClaimTestStore(t, "checkpoint-work", Options{ClaimMinIdle: -1})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			stream := s.opts.StreamName
			sub, err := s.Subscribe(ctx, "group", "consumer")
			if err != nil {
				t.Fatal(err)
			}
			for range size {
				addTestEvent(t, ctx, client, stream, "pending")
			}
			for range size {
				if _, err := sub.Next(ctx); err != nil {
					t.Fatal(err)
				}
			}
			marker := addTestEvent(t, ctx, client, stream, "marker")
			var dialer net.Dialer
			conn, err := dialer.DialContext(ctx, "tcp", client.Options().Addr)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			if _, err := fmt.Fprint(conn, "MONITOR\r\n"); err != nil {
				t.Fatal(err)
			}
			lines := bufio.NewScanner(conn)
			if !lines.Scan() || lines.Text() != "+OK" {
				t.Fatalf("MONITOR reply = %q, %v", lines.Text(), lines.Err())
			}
			ev, err := sub.Next(ctx)
			if err != nil || ev.ID != marker {
				t.Fatalf("delivery = %v, %v, want %s", ev, err, marker)
			}
			if err := sub.Ack(ctx, ev); err != nil {
				t.Fatal(err)
			}
			barrier := stream + ":monitor-barrier"
			if err := client.Echo(ctx, barrier).Err(); err != nil {
				t.Fatal(err)
			}
			var pendingCalls int
			for lines.Scan() {
				line := strings.ToLower(lines.Text())
				if strings.Contains(line, fmt.Sprintf(`"echo" "%s"`, barrier)) {
					if pendingCalls > 3 {
						t.Fatalf("delivery and ACK used %d XPENDING calls, want at most 3", pendingCalls)
					}
					return
				}
				if strings.Contains(line, `"xpending" "`+stream+`"`) {
					pendingCalls++
				}
			}
			t.Fatalf("missing MONITOR barrier: %v", lines.Err())
		})
	}
}

func TestClaimRemovesTrimmedCheckpointEntry(t *testing.T) {
	s, client := newClaimTestStore(t, "trimmed-claim", Options{ClaimMinIdle: time.Millisecond})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream := s.opts.StreamName
	sub, err := s.Subscribe(ctx, "group", "consumer")
	if err != nil {
		t.Fatal(err)
	}
	id := addTestEvent(t, ctx, client, stream, "pending")
	if ev, err := sub.Next(ctx); err != nil || ev.ID != id {
		t.Fatalf("delivery = %v, %v, want %s", ev, err, id)
	}
	if err := client.XDel(ctx, stream, id).Err(); err != nil {
		t.Fatal(err)
	}
	active := sub.(*subscription)
	active.lastClaim = time.Time{}
	if _, err := active.claim(ctx); err != nil {
		t.Fatal(err)
	}
	if err := client.HGet(ctx, s.checkpointKey("group"), id).Err(); err != redisclient.Nil {
		t.Fatalf("trimmed checkpoint field error = %v, want redis.Nil", err)
	}
}

func TestCheckpointRejectsDeniedWrites(t *testing.T) {
	s, client := newClaimTestStore(t, "acl", Options{ClaimMinIdle: -1, MaxDeliveries: 1})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	username := s.opts.KeyPrefix
	if err := client.Do(ctx, "ACL", "SETUSER", username, "on", "nopass", "~*", "+@all", "-hset").Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Do(context.Background(), "ACL", "DELUSER", username).Err(); err != nil {
			t.Error(err)
		}
	})
	limitedClient := redisclient.NewClient(&redisclient.Options{
		Addr: client.Options().Addr,
		OnConnect: func(ctx context.Context, conn *redisclient.Conn) error {
			return conn.Do(ctx, "AUTH", username, "").Err()
		},
	})
	t.Cleanup(func() { _ = limitedClient.Close() })
	limited := NewStore(limitedClient, s.opts)
	stream := s.opts.StreamName
	const group = "group"
	if _, err := limited.Subscribe(ctx, group, "limited"); !redisclient.HasErrorPrefix(err, "NOPERM") {
		t.Fatalf("Subscribe with HSET denied: %v", err)
	}
	if err := client.XPending(ctx, stream, group).Err(); !redisclient.HasErrorPrefix(err, "NOGROUP") {
		t.Fatalf("failed Subscribe created the group: %v", err)
	}
	sub, err := s.Subscribe(ctx, group, "allowed")
	if err != nil {
		t.Fatal(err)
	}
	id := addTestEvent(t, ctx, client, stream, "pending")
	ev, err := sub.Next(ctx)
	if err != nil || ev.ID != id {
		t.Fatalf("initial delivery = %v, %v, want %s", ev, err, id)
	}
	replacement := &subscription{store: limited, group: group, consumer: "limited"}
	marker := addTestEvent(t, ctx, client, stream, "marker")
	if _, err := replacement.Next(ctx); err == nil || !strings.Contains(err.Error(), "saving pending task event") {
		t.Fatalf("delivery with HSET denied: %v", err)
	}
	if err := client.Do(ctx, "ACL", "SETUSER", username, "+hset", "-xack", "-xclaim").Err(); err != nil {
		t.Fatal(err)
	}
	if got, err := replacement.Next(ctx); err != nil || got.ID != marker {
		t.Fatalf("retry delivery = %v, %v, want %s", got, err, marker)
	}
	checkpoint := s.checkpointKey(group)
	before, err := client.HGet(ctx, checkpoint, id).Result()
	if err != nil {
		t.Fatal(err)
	}
	if err := replacement.Ack(ctx, ev); !redisclient.HasErrorPrefix(err, "NOPERM") {
		t.Fatalf("ACK with XACK denied: %v", err)
	}
	if after, err := client.HGet(ctx, checkpoint, id).Result(); err != nil || after != before {
		t.Fatalf("failed ACK changed the checkpoint: %v", err)
	}
	if err := client.Do(ctx, "XCLAIM", stream, group, "limited", 0, ev.ID).Err(); err != nil {
		t.Fatal(err)
	}
	replacement.pending = append(replacement.pending, ev)
	if _, err := replacement.Next(ctx); !redisclient.HasErrorPrefix(err, "NOPERM") || !strings.Contains(err.Error(), "acking poison task event") {
		t.Fatalf("poison ACK with XACK denied: %v", err)
	}
	if _, err := s.Subscribe(ctx, group, "allowed"); err != nil {
		t.Fatal(err)
	}
	if err := client.XGroupDestroy(ctx, stream, group).Err(); err != nil {
		t.Fatal(err)
	}
	if err := replacement.restoreConsumerGroup(ctx); !redisclient.HasErrorPrefix(err, "NOPERM") {
		t.Fatalf("recovery with XCLAIM denied: %v", err)
	}
	if err := replacement.Ack(ctx, ev); !redisclient.HasErrorPrefix(err, "NOPERM") {
		t.Fatalf("late ACK with recovery denied: %v", err)
	}
	if err := client.XPending(ctx, stream, group).Err(); !redisclient.HasErrorPrefix(err, "NOGROUP") {
		t.Fatalf("failed recovery created the group: %v", err)
	}
}

func TestRestoreConsumerGroup(t *testing.T) {
	s, client := newClaimTestStore(t, "restore", Options{ClaimMinIdle: -1, ReadBatchSize: 1})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	for _, subscribeFirst := range []bool{true, false} {
		group := fmt.Sprintf("subscribe-first-%t", subscribeFirst)
		active, err := s.Subscribe(ctx, group, "active")
		if err != nil {
			t.Fatal(err)
		}
		if logs.Len() != 0 {
			t.Fatalf("fresh Subscribe logged a warning: %q", logs.String())
		}
		if err := client.XGroupDestroy(ctx, s.opts.StreamName, group).Err(); err != nil {
			t.Fatal(err)
		}
		restore := func() {
			t.Helper()
			if err := active.(*subscription).restoreConsumerGroup(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if !subscribeFirst {
			restore()
		}
		if _, err := s.Subscribe(ctx, group, "replacement"); err != nil {
			t.Fatal(err)
		}
		if subscribeFirst {
			restore()
		}
		if strings.Count(logs.String(), "level=WARN msg=\"restored Redis consumer group\"") != 1 {
			t.Fatalf("Subscribe first = %t: expected one recovery warning, got %q", subscribeFirst, logs.String())
		}
		logs.Reset()
	}

	sub := &subscription{store: s, group: "group", consumer: "first", claimCursor: "42-0"}
	competitor := &subscription{store: s, group: "group", consumer: "second", claimCursor: "42-0"}
	other, err := s.Subscribe(ctx, "other", "first")
	if err != nil {
		t.Fatal(err)
	}
	old := addTestEvent(t, ctx, client, s.opts.StreamName, "other pending")
	ev, err := other.Next(ctx)
	if err != nil || ev.ID != old {
		t.Fatalf("other group got %v, %v, want %s", ev, err, old)
	}
	if err := other.Ack(ctx, ev); err != nil {
		t.Fatal(err)
	}
	otherPending := addTestEvent(t, ctx, client, s.opts.StreamName, "another pending")
	if ev, err := other.Next(ctx); err != nil || ev.ID != otherPending {
		t.Fatalf("other group got %v, %v, want %s", ev, err, otherPending)
	}

	before := time.Now()
	results := make(chan error, 2)
	go func() { results <- sub.restoreConsumerGroup(ctx) }()
	go func() { results <- competitor.restoreConsumerGroup(ctx) }()
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if sub.claimCursor != "0-0" || sub.lastClaim.Before(before) {
		t.Fatalf("recovery left claim cursor %q and last claim %v", sub.claimCursor, sub.lastClaim)
	}
	if strings.Count(logs.String(), "level=WARN msg=\"restored Redis consumer group\"") != 1 {
		t.Fatalf("expected one recovery warning, got %q", logs.String())
	}

	logs.Reset()
	if ev, err := sub.Next(ctx); err != nil || ev.ID != old {
		t.Fatalf("recovered group got %v, %v, want %s", ev, err, old)
	}
	if err := competitor.restoreConsumerGroup(ctx); err != nil {
		t.Fatalf("recovery must accept BUSYGROUP: %v", err)
	}
	if ev, err := competitor.Next(ctx); err != nil || ev.ID != otherPending {
		t.Fatalf("second recovery changed the group cursor: got %v, %v, want %s", ev, err, otherPending)
	}
	if logs.Len() != 0 {
		t.Fatalf("recovery logged an existing group: %q", logs.String())
	}
	pending, err := client.XPendingExt(ctx, &redisclient.XPendingExtArgs{
		Stream: s.opts.StreamName, Group: "other", Start: "-", End: "+", Count: 10,
	}).Result()
	if err != nil || len(pending) != 1 || pending[0].ID != otherPending || pending[0].Consumer != "first" {
		t.Fatalf("recovery changed another group's pending entries: %v, %v", pending, err)
	}
	next := addTestEvent(t, ctx, client, s.opts.StreamName, "other next")
	ev, err = other.Next(ctx)
	if err != nil || ev.ID != next {
		t.Fatalf("recovery changed another group's cursor: got %v, %v, want %s", ev, err, next)
	}

	if err := client.LPush(ctx, s.checkpointKey("broken"), "wrong type").Err(); err != nil {
		t.Fatal(err)
	}
	broken := &subscription{store: s, group: "broken"}
	if err := broken.restoreConsumerGroup(ctx); !redisclient.HasErrorPrefix(err, "WRONGTYPE") {
		t.Fatalf("recovery must reject a checkpoint with the wrong type: %v", err)
	}
	if err := client.XPending(ctx, s.opts.StreamName, "broken").Err(); !redisclient.HasErrorPrefix(err, "NOGROUP") {
		t.Fatalf("recovery created a group with an invalid checkpoint: %v", err)
	}
	if err := client.Del(ctx, s.checkpointKey("other")).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.LPush(ctx, s.checkpointKey("other"), "wrong type").Err(); err != nil {
		t.Fatal(err)
	}
	if err := other.Ack(ctx, ev); !redisclient.HasErrorPrefix(err, "WRONGTYPE") {
		t.Fatalf("ACK must reject a checkpoint with the wrong type: %v", err)
	}
	remaining, err := client.XPending(ctx, s.opts.StreamName, "other").Result()
	if err != nil || remaining.Count != 2 {
		t.Fatalf("failed ACK changed pending entries: %v, %v", remaining, err)
	}

	if err := client.Set(ctx, s.opts.StreamName, "wrong type", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := sub.restoreConsumerGroup(ctx); !redisclient.HasErrorPrefix(err, "WRONGTYPE") {
		t.Fatalf("recovery must return WRONGTYPE: %v", err)
	}
	if logs.Len() != 0 {
		t.Fatalf("recovery logged a failed group creation: %q", logs.String())
	}
}

// AC1: consumer A reads an event and never acks it. Consumer B, in the same
// group, must get the same event id from Next within 2s once it has gone
// idle for ClaimMinIdle. After B acks it, XPENDING must show 0 entries.
// This must fail on pre-fix code, which never claims.
func TestClaimReassignsEventFromDeadConsumerAfterIdleThreshold(t *testing.T) {
	s, client := newClaimTestStore(t, "ac1", Options{
		ReadBatchSize: 10,
		ReadBlock:     50 * time.Millisecond,
		ClaimMinIdle:  200 * time.Millisecond,
		ClaimInterval: 50 * time.Millisecond,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	subA, err := s.Subscribe(ctx, "group", "consumer-a")
	if err != nil {
		t.Fatal(err)
	}
	subB, err := s.Subscribe(ctx, "group", "consumer-b")
	if err != nil {
		t.Fatal(err)
	}

	id := addTestEvent(t, ctx, client, s.opts.StreamName, "job")

	evA, err := subA.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if evA.ID != id {
		t.Fatalf("consumer A got id %q, want %q", evA.ID, id)
	}
	// Consumer A never acks evA here: this stands in for it dying.

	claimCtx, claimCancel := context.WithTimeout(ctx, 2*time.Second)
	defer claimCancel()
	evB, err := subB.Next(claimCtx)
	if err != nil {
		t.Fatalf("consumer B never reclaimed the entry: %v", err)
	}
	if evB.ID != id {
		t.Fatalf("consumer B got id %q, want %q", evB.ID, id)
	}
	if err := subB.Ack(ctx, evB); err != nil {
		t.Fatal(err)
	}

	pending, err := client.XPending(ctx, s.opts.StreamName, "group").Result()
	if err != nil {
		t.Fatal(err)
	}
	if pending.Count != 0 {
		t.Fatalf("XPENDING count = %d, want 0", pending.Count)
	}
	if err := client.XGroupDestroy(ctx, s.opts.StreamName, "group").Err(); err != nil {
		t.Fatal(err)
	}
	marker := addTestEvent(t, ctx, client, s.opts.StreamName, "after normal ack")
	if ev, err := subB.Next(ctx); err != nil || ev.ID != marker {
		t.Fatalf("after recovery got %v, %v, want marker %s", ev, err, marker)
	}
}

// AC2: consumer B must not get the entry before it has been idle for
// ClaimMinIdle. A 100ms ctx is shorter than a 1s ClaimMinIdle, so Next must
// time out with context.DeadlineExceeded, not reclaim early.
func TestClaimDoesNotReclaimBeforeMinIdleElapses(t *testing.T) {
	s, client := newClaimTestStore(t, "ac2", Options{
		ReadBatchSize: 10,
		ReadBlock:     20 * time.Millisecond,
		ClaimMinIdle:  1 * time.Second,
		ClaimInterval: 10 * time.Millisecond,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	subA, err := s.Subscribe(ctx, "group", "consumer-a")
	if err != nil {
		t.Fatal(err)
	}
	subB, err := s.Subscribe(ctx, "group", "consumer-b")
	if err != nil {
		t.Fatal(err)
	}

	addTestEvent(t, ctx, client, s.opts.StreamName, "job")
	if _, err := subA.Next(ctx); err != nil {
		t.Fatal(err)
	}

	shortCtx, shortCancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer shortCancel()
	if _, err := subB.Next(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got err %v, want context.DeadlineExceeded", err)
	}
}

// AC3: consumer A reads a batch of 3 (ReadBatchSize 3) in one XREADGROUP
// call, consumes only 1 of them via Next, and never acks any. Consumer B
// must reclaim all 3, because XREADGROUP already put all 3 in A's pending
// list in Redis, regardless of how many A handed to its own caller.
func TestClaimReassignsWholeBatchFromDeadConsumer(t *testing.T) {
	s, client := newClaimTestStore(t, "ac3", Options{
		ReadBatchSize: 3,
		ReadBlock:     50 * time.Millisecond,
		ClaimMinIdle:  200 * time.Millisecond,
		ClaimInterval: 50 * time.Millisecond,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	subA, err := s.Subscribe(ctx, "group", "consumer-a")
	if err != nil {
		t.Fatal(err)
	}
	subB, err := s.Subscribe(ctx, "group", "consumer-b")
	if err != nil {
		t.Fatal(err)
	}

	ids := make(map[string]bool, 3)
	for i := 0; i < 3; i++ {
		ids[addTestEvent(t, ctx, client, s.opts.StreamName, fmt.Sprintf("job-%d", i))] = true
	}

	first, err := subA.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !ids[first.ID] {
		t.Fatalf("consumer A got unexpected id %q", first.ID)
	}

	got := make(map[string]bool, 3)
	for len(got) < 3 {
		claimCtx, claimCancel := context.WithTimeout(ctx, 2*time.Second)
		ev, err := subB.Next(claimCtx)
		claimCancel()
		if err != nil {
			t.Fatalf("consumer B did not reclaim the whole batch: %v (got %d of 3)", err, len(got))
		}
		if !ids[ev.ID] {
			t.Fatalf("consumer B got unexpected id %q", ev.ID)
		}
		got[ev.ID] = true
		if err := subB.Ack(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}
}

// AC4: a negative ClaimMinIdle turns reclaim off, so consumer B never gets
// the entry consumer A read, no matter how long it waits.
func TestClaimMinIdleNegativeDisablesReclaim(t *testing.T) {
	s, client := newClaimTestStore(t, "ac4", Options{
		ReadBatchSize: 10,
		ReadBlock:     20 * time.Millisecond,
		ClaimMinIdle:  -1,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	subA, err := s.Subscribe(ctx, "group", "consumer-a")
	if err != nil {
		t.Fatal(err)
	}
	subB, err := s.Subscribe(ctx, "group", "consumer-b")
	if err != nil {
		t.Fatal(err)
	}

	addTestEvent(t, ctx, client, s.opts.StreamName, "job")
	if _, err := subA.Next(ctx); err != nil {
		t.Fatal(err)
	}

	shortCtx, shortCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer shortCancel()
	if _, err := subB.Next(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got err %v, want context.DeadlineExceeded (reclaim must stay off)", err)
	}
}

// AC5: a consumer that acks each of 3 events must not see any of them
// delivered a second time after they go idle past ClaimMinIdle.
func TestClaimDoesNotRedeliverAckedEvents(t *testing.T) {
	s, client := newClaimTestStore(t, "ac5", Options{
		ReadBatchSize: 10,
		ReadBlock:     20 * time.Millisecond,
		ClaimMinIdle:  50 * time.Millisecond,
		ClaimInterval: 10 * time.Millisecond,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sub, err := s.Subscribe(ctx, "group", "consumer-a")
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 3; i++ {
		addTestEvent(t, ctx, client, s.opts.StreamName, fmt.Sprintf("job-%d", i))
	}

	for i := 0; i < 3; i++ {
		ev, err := sub.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := sub.Ack(ctx, ev); err != nil {
			t.Fatal(err)
		}
	}

	// Wait past ClaimMinIdle: a duplicate delivery here would prove acked
	// entries are still being reclaimed.
	pollCtx, pollCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer pollCancel()
	if ev, err := sub.Next(pollCtx); err == nil {
		t.Fatalf("got a duplicate delivery of id %q after every event was acked", ev.ID)
	} else if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected error waiting for no duplicate: %v", err)
	}
}

// AC6: a poison event (one that is never acked) must not be delivered more
// than MaxDeliveries times. With MaxDeliveries=2, delivery 1 (the initial
// XREADGROUP) and delivery 2 (the first self-claim once idle) must both
// return the event; delivery 3 (the next self-claim) must instead ack and
// drop it, so it is never returned and XPENDING ends at 0.
func TestClaimDropsPoisonEventAfterMaxDeliveries(t *testing.T) {
	s, client := newClaimTestStore(t, "ac6", Options{
		ReadBatchSize: 10,
		ReadBlock:     20 * time.Millisecond,
		ClaimMinIdle:  50 * time.Millisecond,
		ClaimInterval: 10 * time.Millisecond,
		MaxDeliveries: 2,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sub, err := s.Subscribe(ctx, "group", "consumer-a")
	if err != nil {
		t.Fatal(err)
	}

	id := addTestEvent(t, ctx, client, s.opts.StreamName, "job")

	// Delivery 1: the initial XREADGROUP read. Never ack it, so it goes
	// idle and becomes claimable.
	ev, err := sub.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ev.ID != id {
		t.Fatalf("delivery 1: got id %q, want %q", ev.ID, id)
	}

	// Delivery 2: a self-claim once idle. Still within MaxDeliveries, so it
	// must come back. Never ack it either.
	claim2Ctx, claim2Cancel := context.WithTimeout(ctx, 2*time.Second)
	ev, err = sub.Next(claim2Ctx)
	claim2Cancel()
	if err != nil {
		t.Fatalf("delivery 2: want the event back, got: %v", err)
	}
	if ev.ID != id {
		t.Fatalf("delivery 2: got id %q, want %q", ev.ID, id)
	}

	// Delivery 3 would push the count past MaxDeliveries=2: it must be
	// dropped, not returned.
	claim3Ctx, claim3Cancel := context.WithTimeout(ctx, 2*time.Second)
	_, err = sub.Next(claim3Ctx)
	claim3Cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("delivery 3: want context.DeadlineExceeded (event must be dropped), got: %v", err)
	}

	pending, err := client.XPending(ctx, s.opts.StreamName, "group").Result()
	if err != nil {
		t.Fatal(err)
	}
	if pending.Count != 0 {
		t.Fatalf("XPENDING count = %d, want 0", pending.Count)
	}
	if err := client.XGroupDestroy(ctx, s.opts.StreamName, "group").Err(); err != nil {
		t.Fatal(err)
	}
	marker := addTestEvent(t, ctx, client, s.opts.StreamName, "after poison drop")
	if ev, err := sub.Next(ctx); err != nil || ev.ID != marker {
		t.Fatalf("after recovery got %v, %v, want marker %s", ev, err, marker)
	}
}
