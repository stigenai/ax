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

package substrate

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type taskTagAdapter interface {
	SuspendTaskForTag(ctx context.Context, atespace, actor string) error
	CreateTaskTag(ctx context.Context, atespace, actor, tag string) (*TaskTag, error)
	GetTaskTag(ctx context.Context, atespace, tag string) (*TaskTag, error)
	ListTaskTags(ctx context.Context, atespace string) ([]*TaskTag, error)
}

// tagBackend is a gRPC Control server that records every RPC it receives.
type tagBackend struct {
	mu      sync.Mutex
	methods []string
	reqs    []proto.Message
	respond func(ctx context.Context, req any) (any, error)
}

func (b *tagBackend) calls() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Join(b.methods, ",")
}

func newTagBackend(t *testing.T, respond func(context.Context, any) (any, error)) (*tagBackend, *Client, taskTagAdapter) {
	t.Helper()
	b := &tagBackend{respond: respond}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// The interceptor answers every method, so no RPC goes uncounted.
	srv := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		b.mu.Lock()
		b.methods = append(b.methods, path.Base(info.FullMethod))
		b.reqs = append(b.reqs, req.(proto.Message))
		b.mu.Unlock()
		return b.respond(ctx, req)
	}))
	ateapipb.RegisterControlServer(srv, ateapipb.UnimplementedControlServer{})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	client, err := NewClientWithOptions(ClientOptions{Target: lis.Addr().String(), Plaintext: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	adapter, ok := any(client).(taskTagAdapter)
	if !ok {
		t.Fatal("Client lacks the task tag adapter methods")
	}
	return b, client, adapter
}

func completedTag(atespace, actor, name string) *ateapipb.Tag {
	return &ateapipb.Tag{
		Metadata:    &ateapipb.ResourceMetadata{Atespace: atespace, Name: name, Uid: "tag-uid"},
		Scope:       ateapipb.TagScope_TAG_SCOPE_ATESPACE,
		SourceActor: &ateapipb.ObjectRef{Atespace: atespace, Name: actor},
		Status: &ateapipb.TagStatus{
			ActorTemplateUid: "tpl-uid",
			Snapshot: &ateapipb.Snapshot{
				Uuid:       "tag-uid",
				Generation: 1,
				Owner:      ateapipb.SnapshotOwner_SNAPSHOT_OWNER_TAG,
				DurableSnapshot: &ateapipb.SnapshotStorage{
					State:  ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
					Object: &ateapipb.ObjectSnapshot{SnapshotUri: "gs://bucket/secret-uri-marker"},
				},
			},
		},
	}
}

func actorSnapshot(generation int32, state ateapipb.SnapshotStorageState) *ateapipb.Snapshot {
	return &ateapipb.Snapshot{
		Uuid:             "snap",
		Generation:       generation,
		Owner:            ateapipb.SnapshotOwner_SNAPSHOT_OWNER_ACTOR,
		ActorTemplateUid: "tpl-uid",
		DurableSnapshot: &ateapipb.SnapshotStorage{
			State:  state,
			Object: &ateapipb.ObjectSnapshot{SnapshotUri: "gs://bucket/secret-uri-marker"},
		},
	}
}

const (
	completed = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
	pending   = ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
)

func suspendedActor(atespace, name string) *ateapipb.Actor {
	return &ateapipb.Actor{
		Metadata: &ateapipb.ResourceMetadata{Atespace: atespace, Name: name, Uid: "actor-uid"},
		Status: &ateapipb.ActorStatus{
			State:     ateapipb.ActorState_ACTOR_STATE_SUSPENDED,
			Snapshots: []*ateapipb.Snapshot{actorSnapshot(1, completed)},
		},
	}
}

// healthy answers each task tag RPC the way a healthy backend does.
func healthy(_ context.Context, req any) (any, error) {
	switch r := req.(type) {
	case *ateapipb.SuspendActorRequest:
		return &ateapipb.SuspendActorResponse{Actor: suspendedActor(r.GetActor().GetAtespace(), r.GetActor().GetName())}, nil
	case *ateapipb.CreateTagRequest:
		md := r.GetTag().GetMetadata()
		return completedTag(md.GetAtespace(), r.GetTag().GetSourceActor().GetName(), md.GetName()), nil
	case *ateapipb.GetTagRequest:
		return completedTag(r.GetTag().GetAtespace(), "task", r.GetTag().GetName()), nil
	case *ateapipb.ListTagsRequest:
		return &ateapipb.ListTagsResponse{Tags: []*ateapipb.Tag{completedTag(r.GetAtespace(), "task", "snap")}}, nil
	}
	return nil, status.Error(codes.Unimplemented, "unexpected method")
}

// taskTagOp is one adapter call. Its arguments are atespace, actor and tag.
type taskTagOp struct {
	name   string
	method string
	uses   []int
	call   func(ctx context.Context, a taskTagAdapter, args [3]string) (any, error)
}

var taskTagOps = []taskTagOp{
	{"suspend", "SuspendActor", []int{0, 1}, func(ctx context.Context, a taskTagAdapter, v [3]string) (any, error) {
		return nil, a.SuspendTaskForTag(ctx, v[0], v[1])
	}},
	{"create", "CreateTag", []int{0, 1, 2}, func(ctx context.Context, a taskTagAdapter, v [3]string) (any, error) {
		tag, err := a.CreateTaskTag(ctx, v[0], v[1], v[2])
		if tag == nil {
			return nil, err
		}
		return tag, err
	}},
	{"get", "GetTag", []int{0, 2}, func(ctx context.Context, a taskTagAdapter, v [3]string) (any, error) {
		tag, err := a.GetTaskTag(ctx, v[0], v[2])
		if tag == nil {
			return nil, err
		}
		return tag, err
	}},
	{"list", "ListTags", []int{0}, func(ctx context.Context, a taskTagAdapter, v [3]string) (any, error) {
		tags, err := a.ListTaskTags(ctx, v[0])
		if tags == nil {
			return nil, err
		}
		return tags, err
	}},
}

var goodArgs = [3]string{"team", "task", "snap"}

func TestTaskTagInputBoundary(t *testing.T) {
	backend, _, adapter := newTagBackend(t, healthy)
	invalid := []string{
		"", strings.Repeat("a", 64), "Upper", "caf\u00e9", "a b", "a\n", "a.b", "-a", "a-", "a_b",
		"a/b", "gs://b/o", "*", "a=b", "a:b", "$(x)",
	}
	reserved := [3][]string{
		{"ate-golden"},
		{"ax-ws-setup-", "ax-ws-setup-abc"},
		{"ws-0123456789abcdef-", "ws-0123456789abcdef-x", "ws-0123456789abcdef-0123456789abcdef-r1", "ws-abcdefabcdefabcd-anything"},
	}
	valid := []string{
		"a", strings.Repeat("a", 63), "a-b", "x-ax-ws-setup-y", "ws-demo-tag", "x-ws-0123456789abcdef-y",
		"ws-0123456789abcde-x", "ws-0123456789abcdef0-x", "ws-0123456789abcdeg-x", "ws-01234567-9abcdef-x",
		"abc-0123456789abcdef-x", "ate-golden-x", "ax-ws-setup",
	}
	// A name that one position reserves is valid in the other positions.
	validAt := [3][]string{
		{"ax-ws-setup-x", "ws-0123456789abcdef-x"},
		{"ate-golden", "ws-0123456789abcdef-x"},
		{"ate-golden", "ax-ws-setup-x"},
	}
	for _, op := range taskTagOps {
		for _, position := range op.uses {
			for _, value := range append(append([]string{}, invalid...), reserved[position]...) {
				args := goodArgs
				args[position] = value
				_, err := op.call(context.Background(), adapter, args)
				if status.Code(err) != codes.InvalidArgument {
					t.Errorf("%s arg %d %q: code = %v, want InvalidArgument", op.name, position, value, status.Code(err))
				}
			}
		}
	}
	if got := backend.calls(); got != "" {
		t.Fatalf("rejected input sent RPCs: %s", got)
	}
	// Each valid value reaches the backend unchanged.
	for _, op := range taskTagOps {
		for _, position := range op.uses {
			for _, value := range append(append([]string{}, valid...), validAt[position]...) {
				args := goodArgs
				args[position] = value
				if _, err := op.call(context.Background(), adapter, args); err != nil {
					t.Errorf("%s arg %d %q: %v", op.name, position, value, err)
				}
			}
		}
	}
}

func TestCreateTaskTagScope(t *testing.T) {
	backend, _, adapter := newTagBackend(t, healthy)
	if _, err := adapter.CreateTaskTag(context.Background(), "team", "task", "snap"); err != nil {
		t.Fatal(err)
	}
	if got := backend.calls(); got != "CreateTag" {
		t.Fatalf("calls = %s, want one CreateTag", got)
	}
	want := &ateapipb.CreateTagRequest{Tag: &ateapipb.Tag{
		Metadata:    &ateapipb.ResourceMetadata{Atespace: "team", Name: "snap"},
		Scope:       ateapipb.TagScope_TAG_SCOPE_ATESPACE,
		SourceActor: &ateapipb.ObjectRef{Atespace: "team", Name: "task"},
	}}
	if !proto.Equal(backend.reqs[0], want) {
		t.Fatalf("request = %v, want %v", backend.reqs[0], want)
	}
}

func TestTaskTagDurableSuspend(t *testing.T) {
	type suspendCase struct {
		name string
		edit func(*ateapipb.Actor)
		want codes.Code
	}
	cases := []suspendCase{
		{"durable", func(*ateapipb.Actor) {}, codes.OK},
		{"newest generation completed", func(a *ateapipb.Actor) {
			a.Status.Snapshots = []*ateapipb.Snapshot{actorSnapshot(2, completed), actorSnapshot(1, pending)}
		}, codes.OK},
		{"newest generation pending", func(a *ateapipb.Actor) {
			a.Status.Snapshots = []*ateapipb.Snapshot{actorSnapshot(1, completed), actorSnapshot(2, pending)}
		}, codes.FailedPrecondition},
		{"foreign atespace", func(a *ateapipb.Actor) { a.Metadata.Atespace = "other" }, codes.DataLoss},
		{"other actor", func(a *ateapipb.Actor) { a.Metadata.Name = "other" }, codes.DataLoss},
		{"no actor UID", func(a *ateapipb.Actor) { a.Metadata.Uid = "" }, codes.DataLoss},
		{"unknown state", func(a *ateapipb.Actor) { a.Status.State = 99 }, codes.FailedPrecondition},
		{"unknown copy state", func(a *ateapipb.Actor) { a.Status.Snapshots[0].DurableSnapshot.State = 99 }, codes.FailedPrecondition},
		{"no snapshot", func(a *ateapipb.Actor) { a.Status.Snapshots = nil }, codes.FailedPrecondition},
		{"no template UID", func(a *ateapipb.Actor) { a.Status.Snapshots[0].ActorTemplateUid = "" }, codes.FailedPrecondition},
		{"no URI", func(a *ateapipb.Actor) { a.Status.Snapshots[0].DurableSnapshot.Object = nil }, codes.FailedPrecondition},
		{"no durable copy", func(a *ateapipb.Actor) { a.Status.Snapshots[0].DurableSnapshot = nil }, codes.FailedPrecondition},
	}
	for value := range ateapipb.ActorState_name {
		if state := ateapipb.ActorState(value); state != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
			cases = append(cases, suspendCase{state.String(), func(a *ateapipb.Actor) { a.Status.State = state }, codes.FailedPrecondition})
		}
	}
	for value := range ateapipb.SnapshotStorageState_name {
		if state := ateapipb.SnapshotStorageState(value); state != completed {
			cases = append(cases, suspendCase{state.String(), func(a *ateapipb.Actor) { a.Status.Snapshots[0].DurableSnapshot.State = state }, codes.FailedPrecondition})
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			backend, _, adapter := newTagBackend(t, func(context.Context, any) (any, error) {
				actor := suspendedActor("team", "task")
				tc.edit(actor)
				return &ateapipb.SuspendActorResponse{Actor: actor}, nil
			})
			err := adapter.SuspendTaskForTag(context.Background(), "team", "task")
			if status.Code(err) != tc.want {
				t.Fatalf("code = %v (%v), want %v", status.Code(err), err, tc.want)
			}
			if got := backend.calls(); got != "SuspendActor" {
				t.Fatalf("calls = %s, want one SuspendActor", got)
			}
			want := &ateapipb.SuspendActorRequest{
				Actor:   &ateapipb.ObjectRef{Atespace: "team", Name: "task"},
				Options: &ateapipb.SuspendOptions{Mode: ateapipb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
			}
			if !proto.Equal(backend.reqs[0], want) {
				t.Fatalf("request = %v, want %v", backend.reqs[0], want)
			}
		})
	}
}

// tagRows are backend tags for atespace "team", actor "task", tag "snap",
// with the code that create must return for each.
var tagRows = []struct {
	name string
	edit func(*ateapipb.Tag)
	want codes.Code
}{
	{"completed", func(*ateapipb.Tag) {}, codes.OK},
	{"matching nested template UID", func(t *ateapipb.Tag) { t.Status.Snapshot.ActorTemplateUid = "tpl-uid" }, codes.OK},
	{"no create time", func(t *ateapipb.Tag) { t.Metadata.CreateTime = nil }, codes.OK},
	{"foreign metadata atespace", func(t *ateapipb.Tag) { t.Metadata.Atespace = "other" }, codes.DataLoss},
	{"foreign source atespace", func(t *ateapipb.Tag) { t.SourceActor.Atespace = "other" }, codes.DataLoss},
	{"invalid tag name", func(t *ateapipb.Tag) { t.Metadata.Name = "Bad" }, codes.DataLoss},
	{"invalid source name", func(t *ateapipb.Tag) { t.SourceActor.Name = "Bad" }, codes.DataLoss},
	{"other tag name", func(t *ateapipb.Tag) { t.Metadata.Name = "other" }, codes.DataLoss},
	{"other source actor", func(t *ateapipb.Tag) { t.SourceActor.Name = "other" }, codes.DataLoss},
	{"published", func(t *ateapipb.Tag) { t.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED }, codes.DataLoss},
	{"unspecified scope", func(t *ateapipb.Tag) { t.Scope = ateapipb.TagScope_TAG_SCOPE_UNSPECIFIED }, codes.DataLoss},
	{"unknown scope", func(t *ateapipb.Tag) { t.Scope = 99 }, codes.DataLoss},
	{"no tag UID", func(t *ateapipb.Tag) { t.Metadata.Uid, t.Status.Snapshot.Uuid = "", "" }, codes.DataLoss},
	{"no template UID", func(t *ateapipb.Tag) { t.Status.ActorTemplateUid = "" }, codes.DataLoss},
	{"bad create time", func(t *ateapipb.Tag) { t.Metadata.CreateTime = &timestamppb.Timestamp{Nanos: -1} }, codes.DataLoss},
	{"other nested template UID", func(t *ateapipb.Tag) { t.Status.Snapshot.ActorTemplateUid = "other" }, codes.DataLoss},
	{"actor-owned snapshot", func(t *ateapipb.Tag) { t.Status.Snapshot.Owner = ateapipb.SnapshotOwner_SNAPSHOT_OWNER_ACTOR }, codes.DataLoss},
	{"unspecified snapshot owner", func(t *ateapipb.Tag) { t.Status.Snapshot.Owner = ateapipb.SnapshotOwner_SNAPSHOT_OWNER_UNSPECIFIED }, codes.DataLoss},
	{"unknown snapshot owner", func(t *ateapipb.Tag) { t.Status.Snapshot.Owner = 99 }, codes.DataLoss},
	{"other snapshot uuid", func(t *ateapipb.Tag) { t.Status.Snapshot.Uuid = "other" }, codes.DataLoss},
	{"no snapshot uuid", func(t *ateapipb.Tag) { t.Status.Snapshot.Uuid = "" }, codes.DataLoss},
	{"pending without copy URI", func(t *ateapipb.Tag) {
		t.Status.Snapshot.DurableSnapshot.State, t.Status.Snapshot.DurableSnapshot.Object = pending, nil
	}, codes.DataLoss},
	{"published without tag UID", func(t *ateapipb.Tag) {
		t.Scope, t.Metadata.Uid, t.Status.Snapshot.Uuid = ateapipb.TagScope_TAG_SCOPE_PUBLISHED, "", ""
	}, codes.DataLoss},
	{"published with an actor-owned snapshot", func(t *ateapipb.Tag) {
		t.Scope, t.Status.Snapshot.Owner = ateapipb.TagScope_TAG_SCOPE_PUBLISHED, ateapipb.SnapshotOwner_SNAPSHOT_OWNER_ACTOR
	}, codes.DataLoss},
	{"deleting with an actor-owned snapshot", func(t *ateapipb.Tag) {
		t.Metadata.DeleteTime, t.Status.Snapshot.Owner = timestamppb.Now(), ateapipb.SnapshotOwner_SNAPSHOT_OWNER_ACTOR
	}, codes.DataLoss},
	{"unspecified copy state", func(t *ateapipb.Tag) { t.Status.Snapshot.DurableSnapshot.State = 0 }, codes.DataLoss},
	{"unknown copy state", func(t *ateapipb.Tag) { t.Status.Snapshot.DurableSnapshot.State = 99 }, codes.DataLoss},
	{"no copy URI", func(t *ateapipb.Tag) { t.Status.Snapshot.DurableSnapshot.Object = nil }, codes.DataLoss},
	{"no durable copy", func(t *ateapipb.Tag) { t.Status.Snapshot.DurableSnapshot = nil }, codes.DataLoss},
	{"setup source", func(t *ateapipb.Tag) { t.SourceActor.Name = "ax-ws-setup-x" }, codes.DataLoss},
	{"workspace name", func(t *ateapipb.Tag) { t.Metadata.Name = "ws-0123456789abcdef-x" }, codes.DataLoss},
	{"published pending", func(t *ateapipb.Tag) {
		t.Scope, t.Status.Snapshot.DurableSnapshot.State = ateapipb.TagScope_TAG_SCOPE_PUBLISHED, pending
	}, codes.DataLoss},
	{"reserved only", func(t *ateapipb.Tag) { t.Status.Snapshot = nil }, codes.FailedPrecondition},
	{"pending copy", func(t *ateapipb.Tag) { t.Status.Snapshot.DurableSnapshot.State = pending }, codes.FailedPrecondition},
	{"deleting", func(t *ateapipb.Tag) { t.Metadata.DeleteTime = timestamppb.Now() }, codes.FailedPrecondition},
}

func editedTag(edit func(*ateapipb.Tag)) *ateapipb.Tag {
	tag := completedTag("team", "task", "snap")
	tag.Metadata.CreateTime = timestamppb.New(time.Unix(1700000000, 0))
	edit(tag)
	return tag
}

// backendError carries a marker in its message and in its details.
func backendError(t *testing.T, code codes.Code) error {
	t.Helper()
	st, err := status.New(code, "gs://bucket/secret-uri-marker token=secret-credential-marker").
		WithDetails(&ateapipb.ObjectSnapshot{SnapshotUri: "gs://bucket/secret-uri-marker"})
	if err != nil {
		t.Fatal(err)
	}
	return st.Err()
}

func assertSafeError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Error("err = nil")
		return
	}
	st := status.Convert(err)
	if text := fmt.Sprintf("%v %+v %s", err, err, st.Message()); strings.Contains(text, "secret") || len(st.Details()) != 0 {
		t.Errorf("error leaks backend data: %s, details %v", text, st.Details())
	}
}

func TestTaskTagFailure(t *testing.T) {
	kept := []codes.Code{
		codes.Canceled, codes.DeadlineExceeded, codes.NotFound, codes.AlreadyExists, codes.FailedPrecondition,
		codes.Unauthenticated, codes.PermissionDenied, codes.Unavailable, codes.ResourceExhausted,
	}
	want := map[codes.Code]codes.Code{99: codes.Internal}
	for code := codes.Canceled; code <= codes.Unauthenticated; code++ {
		want[code] = codes.Internal
	}
	for _, code := range kept {
		want[code] = code
	}
	for _, op := range taskTagOps {
		for sent, mapped := range want {
			t.Run(op.name+"/"+sent.String(), func(t *testing.T) {
				backend, _, adapter := newTagBackend(t, func(context.Context, any) (any, error) {
					return nil, backendError(t, sent)
				})
				result, err := op.call(context.Background(), adapter, goodArgs)
				if result != nil || status.Code(err) != mapped {
					t.Errorf("result = %v, code = %v, want %v", result, status.Code(err), mapped)
				}
				assertSafeError(t, err)
				if got := backend.calls(); got != op.method {
					t.Errorf("calls = %s, want one %s", got, op.method)
				}
			})
		}

		t.Run(op.name+"/canceled before the call", func(t *testing.T) {
			backend, client, _ := newTagBackend(t, healthy)
			var dispatched int
			counted, err := NewClientWithOptions(ClientOptions{Target: client.conn.Target(), Plaintext: true},
				grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
					dispatched++
					return invoke(ctx, method, req, reply, cc, opts...)
				}))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = counted.Close() }()
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			result, err := op.call(ctx, any(counted).(taskTagAdapter), goodArgs)
			if result != nil || status.Code(err) != codes.Canceled || dispatched != 0 || backend.calls() != "" {
				t.Errorf("result = %v, code = %v, dispatched = %d, calls = %q", result, status.Code(err), dispatched, backend.calls())
			}
		})

		t.Run(op.name+"/expired before the call", func(t *testing.T) {
			ctx, cancel := context.WithDeadline(context.Background(), time.Unix(0, 0))
			defer cancel()
			backend, _, adapter := newTagBackend(t, healthy)
			result, err := op.call(ctx, adapter, goodArgs)
			if result != nil || status.Code(err) != codes.DeadlineExceeded || backend.calls() != "" {
				t.Errorf("result = %v, code = %v, calls = %q", result, status.Code(err), backend.calls())
			}
		})

		t.Run(op.name+"/canceled during the call", func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			backend, _, adapter := newTagBackend(t, func(rpc context.Context, _ any) (any, error) {
				cancel()
				<-rpc.Done()
				return nil, rpc.Err()
			})
			result, err := op.call(ctx, adapter, goodArgs)
			if result != nil || status.Code(err) != codes.Canceled || backend.calls() != op.method {
				t.Errorf("result = %v, code = %v, calls = %q", result, status.Code(err), backend.calls())
			}
		})

		t.Run(op.name+"/canceled after the response", func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			backend, client, _ := newTagBackend(t, healthy)
			late, err := NewClientWithOptions(ClientOptions{Target: client.conn.Target(), Plaintext: true},
				grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
					err := invoke(ctx, method, req, reply, cc, opts...)
					cancel()
					return err
				}))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = late.Close() }()
			result, err := op.call(ctx, any(late).(taskTagAdapter), goodArgs)
			if result != nil || status.Code(err) != codes.Canceled || backend.calls() != op.method {
				t.Errorf("result = %v, code = %v, calls = %q", result, status.Code(err), backend.calls())
			}
		})

		t.Run(op.name+"/timeout", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			backend, _, adapter := newTagBackend(t, func(rpc context.Context, _ any) (any, error) {
				<-rpc.Done()
				return nil, rpc.Err()
			})
			result, err := op.call(ctx, adapter, goodArgs)
			if result != nil || status.Code(err) != codes.DeadlineExceeded || backend.calls() != op.method {
				t.Errorf("result = %v, code = %v, calls = %q", result, status.Code(err), backend.calls())
			}
		})
	}
}

func TestCreateTaskTagCollision(t *testing.T) {
	for _, tc := range []struct {
		name string
		row  *ateapipb.Tag
		code codes.Code
	}{
		{"copy fails", nil, codes.Internal},
		{"pending collision", namedTag("snap", pending), codes.AlreadyExists},
		{"completed collision", namedTag("snap", completed), codes.AlreadyExists},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const key = "team/snap"
			var mu sync.Mutex
			inventory := make(map[string]*ateapipb.Tag)
			want := namedTag("snap", pending)
			want.SourceActor.Name = "capture"
			if tc.row != nil {
				inventory[key] = tc.row
				want = proto.CloneOf(tc.row)
			}
			backend, _, adapter := newTagBackend(t, func(_ context.Context, req any) (any, error) {
				create, ok := req.(*ateapipb.CreateTagRequest)
				if !ok {
					return nil, status.Error(codes.Unimplemented, "unexpected RPC")
				}
				tag := create.GetTag()
				metadata := tag.GetMetadata()
				name := path.Join(metadata.GetAtespace(), metadata.GetName())
				mu.Lock()
				defer mu.Unlock()
				if inventory[name] != nil {
					return nil, backendError(t, codes.AlreadyExists)
				}
				row := completedTag(metadata.GetAtespace(), tag.GetSourceActor().GetName(), metadata.GetName())
				row.Status.Snapshot.DurableSnapshot.State = pending
				inventory[name] = row
				return nil, backendError(t, codes.Internal)
			})
			tag, err := adapter.CreateTaskTag(context.Background(), "team", "capture", "snap")
			if tag != nil || status.Code(err) != tc.code {
				t.Errorf("tag = %v, code = %v, want %v", tag, status.Code(err), tc.code)
			}
			if got := backend.calls(); got != "CreateTag" {
				t.Errorf("calls = %s, want one CreateTag", got)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(inventory) != 1 || !proto.Equal(inventory[key], want) {
				t.Error("inventory must retain the expected tag")
			}
		})
	}
}

func projectionRow() *ateapipb.Tag {
	tag := editedTag(func(*ateapipb.Tag) {})
	tag.Status.Snapshot.Locality = "secret-credential-marker"
	return tag
}

var projected = TaskTag{
	Atespace: "team", Name: "snap", UID: "tag-uid", SourceActor: "task",
	ActorTemplateUID: "tpl-uid", CreateTime: time.Unix(1700000000, 0).UTC(),
}

func assertProjection(t *testing.T, got *TaskTag) {
	t.Helper()
	if got == nil || *got != projected {
		t.Fatalf("tag = %+v, want %+v", got, projected)
	}
	if text := fmt.Sprintf("%v %+v %#v", got, got, got); strings.Contains(text, "secret") {
		t.Errorf("tag leaks backend data: %s", text)
	}
}

func TestTaskTagProjection(t *testing.T) {
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(old) })

	row := projectionRow()
	_, _, adapter := newTagBackend(t, func(context.Context, any) (any, error) { return row, nil })
	tag, err := adapter.CreateTaskTag(context.Background(), "team", "task", "snap")
	if err != nil {
		t.Fatal(err)
	}
	assertProjection(t, tag)

	reads := projectionRow()
	_, _, reader := newTagBackend(t, func(_ context.Context, req any) (any, error) {
		if _, ok := req.(*ateapipb.ListTagsRequest); ok {
			return &ateapipb.ListTagsResponse{Tags: []*ateapipb.Tag{reads}}, nil
		}
		return reads, nil
	})
	got, err := reader.GetTaskTag(context.Background(), "team", "snap")
	if err != nil {
		t.Fatal(err)
	}
	assertProjection(t, got)
	listed, err := reader.ListTaskTags(context.Background(), "team")
	if err != nil || len(listed) != 1 {
		t.Fatalf("list = %v, err = %v", listed, err)
	}
	assertProjection(t, listed[0])

	row.Metadata.CreateTime = nil
	tag, err = adapter.CreateTaskTag(context.Background(), "team", "task", "snap")
	if err != nil || !tag.CreateTime.IsZero() {
		t.Fatalf("tag = %+v, err = %v, want a zero create time", tag, err)
	}
	row.Metadata.Uid = ""
	_, err = adapter.CreateTaskTag(context.Background(), "team", "task", "snap")
	assertSafeError(t, err)
	if strings.Contains(logs.String(), "secret") {
		t.Errorf("log leaks backend data: %s", logs.String())
	}
}

func TestTaskTagReadiness(t *testing.T) {
	for _, tc := range tagRows {
		t.Run(tc.name, func(t *testing.T) {
			backend, _, adapter := newTagBackend(t, func(context.Context, any) (any, error) {
				return editedTag(tc.edit), nil
			})
			tag, err := adapter.CreateTaskTag(context.Background(), "team", "task", "snap")
			if status.Code(err) != tc.want || (tag != nil) != (tc.want == codes.OK) {
				t.Fatalf("tag = %v, code = %v (%v), want %v", tag, status.Code(err), err, tc.want)
			}
			if got := backend.calls(); got != "CreateTag" {
				t.Fatalf("calls = %s, want one CreateTag", got)
			}
		})
	}
}

// getDiffers and listDiffers hold the rows where a read gives another code than
// create does. NotFound and FailedPrecondition rows leave no list entry.
var (
	getDiffers = map[string]codes.Code{
		"other source actor": codes.OK,
		"published":          codes.NotFound,
		"published pending":  codes.NotFound,
		"setup source":       codes.NotFound,
	}
	listDiffers = map[string]codes.Code{
		"other source actor": codes.OK,
		"other tag name":     codes.OK,
		"published":          codes.NotFound,
		"published pending":  codes.NotFound,
		"setup source":       codes.NotFound,
		"workspace name":     codes.NotFound,
	}
)

func TestTaskTagReadinessReads(t *testing.T) {
	for _, tc := range tagRows {
		want := tc.want
		if code, ok := getDiffers[tc.name]; ok {
			want = code
		}
		t.Run("get/"+tc.name, func(t *testing.T) {
			backend, _, adapter := newTagBackend(t, func(context.Context, any) (any, error) {
				return editedTag(tc.edit), nil
			})
			tag, err := adapter.GetTaskTag(context.Background(), "team", "snap")
			if status.Code(err) != want || (tag != nil) != (want == codes.OK) {
				t.Fatalf("tag = %v, code = %v (%v), want %v", tag, status.Code(err), err, want)
			}
			if got := backend.calls(); got != "GetTag" {
				t.Fatalf("calls = %s, want one GetTag", got)
			}
			ref := &ateapipb.GetTagRequest{Tag: &ateapipb.ObjectRef{Atespace: "team", Name: "snap"}}
			if !proto.Equal(backend.reqs[0], ref) {
				t.Fatalf("request = %v, want %v", backend.reqs[0], ref)
			}
		})

		listed := tc.want
		if code, ok := listDiffers[tc.name]; ok {
			listed = code
		}
		t.Run("list/"+tc.name, func(t *testing.T) {
			backend, _, adapter := newTagBackend(t, func(context.Context, any) (any, error) {
				return &ateapipb.ListTagsResponse{Tags: []*ateapipb.Tag{editedTag(tc.edit)}}, nil
			})
			tags, err := adapter.ListTaskTags(context.Background(), "team")
			wantErr, wantRows := codes.OK, 0
			switch listed {
			case codes.OK:
				wantRows = 1
			case codes.DataLoss:
				wantErr = codes.DataLoss
			}
			if status.Code(err) != wantErr || len(tags) != wantRows {
				t.Fatalf("tags = %v, code = %v (%v), want %d rows and %v", tags, status.Code(err), err, wantRows, wantErr)
			}
			if got := backend.calls(); got != "ListTags" {
				t.Fatalf("calls = %s, want one ListTags", got)
			}
		})
	}
}

func namedTag(name string, state ateapipb.SnapshotStorageState) *ateapipb.Tag {
	tag := completedTag("team", "task", name)
	tag.Status.Snapshot.DurableSnapshot.State = state
	return tag
}

func TestListTaskTagsPages(t *testing.T) {
	published := namedTag("shared", completed)
	published.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED
	page := func(next string, tags ...*ateapipb.Tag) *ateapipb.ListTagsResponse {
		return &ateapipb.ListTagsResponse{Tags: tags, NextPageToken: next}
	}
	good := page("a/b c:d", namedTag("zz", completed))
	cases := []struct {
		name  string
		pages []*ateapipb.ListTagsResponse // A nil page is a backend error.
		want  codes.Code
		rows  string
	}{
		{"mixed pages", []*ateapipb.ListTagsResponse{
			good, page("2"), page("3", namedTag("half", pending), published),
			page("", namedTag("half2", pending), namedTag("bb", completed), namedTag("aa", completed)),
		}, codes.OK, "zz,bb,aa"},
		{"repeated token", []*ateapipb.ListTagsResponse{good, page("a/b c:d")}, codes.DataLoss, ""},
		{"token cycle", []*ateapipb.ListTagsResponse{good, page("x"), page("a/b c:d")}, codes.DataLoss, ""},
		{"malformed row", []*ateapipb.ListTagsResponse{good, page("", &ateapipb.Tag{})}, codes.DataLoss, ""},
		{"page error", []*ateapipb.ListTagsResponse{good, nil}, codes.Unavailable, ""},
		{"canceled", []*ateapipb.ListTagsResponse{good, page("x"), page("")}, codes.Canceled, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var served int
			backend, _, adapter := newTagBackend(t, func(context.Context, any) (any, error) {
				if served >= len(tc.pages) {
					return nil, status.Error(codes.OutOfRange, "no more pages")
				}
				resp := tc.pages[served]
				served++
				if tc.name == "canceled" && served == 2 {
					cancel()
				}
				if resp == nil {
					return nil, status.Error(codes.Unavailable, "down")
				}
				return resp, nil
			})
			tags, err := adapter.ListTaskTags(ctx, "team")
			var names []string
			for _, tag := range tags {
				names = append(names, tag.Name)
			}
			if status.Code(err) != tc.want || strings.Join(names, ",") != tc.rows || (err != nil && tags != nil) {
				t.Fatalf("rows = %v, code = %v (%v), want %q and %v", names, status.Code(err), err, tc.rows, tc.want)
			}
			wantCalls := len(tc.pages)
			if tc.name == "canceled" {
				wantCalls = 2
			}
			token := ""
			backend.mu.Lock()
			defer backend.mu.Unlock()
			if len(backend.reqs) != wantCalls {
				t.Fatalf("calls = %v, want %d ListTags", backend.methods, wantCalls)
			}
			for i, req := range backend.reqs {
				want := &ateapipb.ListTagsRequest{Atespace: "team", Options: &ateapipb.ListOptions{PageSize: 500, PageToken: token}}
				if !proto.Equal(req, want) {
					t.Fatalf("request %d = %v, want %v", i, req, want)
				}
				token = tc.pages[i].GetNextPageToken()
			}
		})
	}
}

// Workspace cleanup reads raw tags of all atespaces. Task tag rules must not
// hide rows from it.
func TestTaskTagCleanupInventory(t *testing.T) {
	published := namedTag("shared", completed)
	published.Scope = ateapipb.TagScope_TAG_SCOPE_PUBLISHED
	rows := []*ateapipb.Tag{
		namedTag("ws-0123456789abcdef-r1", completed),
		namedTag("half", pending),
		published,
	}
	backend, client, _ := newTagBackend(t, func(context.Context, any) (any, error) {
		return &ateapipb.ListTagsResponse{Tags: rows}, nil
	})
	tags, err := client.ListTags(context.Background(), "")
	if err != nil || len(tags) != len(rows) {
		t.Fatalf("tags = %v, err = %v, want %d rows", tags, err, len(rows))
	}
	if req := backend.reqs[0].(*ateapipb.ListTagsRequest); req.GetAtespace() != "" {
		t.Fatalf("atespace = %q, want all", req.GetAtespace())
	}
}
