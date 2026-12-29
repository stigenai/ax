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
	"context"
	"regexp"
	"strings"
	"time"

	"github.com/google/ax/internal/apivalidation"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/validate/content"
)

const taskTagPageSize = 500

// goldenAtespace holds the Substrate golden snapshot tags, not task tags.
const goldenAtespace = "ate-golden"

// workspaceTagName matches the names that workspace cleanup deletes. See
// controller.WorkspaceTagPrefix.
var workspaceTagName = regexp.MustCompile(`^ws-[0-9a-f]{16}-`)

// TaskTag is the part of a Substrate Tag that task callers can see.
type TaskTag struct {
	Atespace         string
	Name             string
	UID              string
	SourceActor      string
	ActorTemplateUID string
	CreateTime       time.Time
}

func isLabel(s string) bool { return len(content.IsDNS1123Label(s)) == 0 }

func isTaskAtespace(s string) bool { return isLabel(s) && s != goldenAtespace }

func isTaskActor(s string) bool {
	return isLabel(s) && !strings.HasPrefix(s, apivalidation.SetupActorPrefix)
}

func isTaskTagName(s string) bool { return isLabel(s) && !workspaceTagName.MatchString(s) }

// taskTagError builds an error with a fixed message, so no backend text, detail
// or cause reaches the caller.
func taskTagError(code codes.Code) error {
	return status.Error(code, "task tag request failed: "+code.String())
}

// callTaskTag sends one task tag RPC. It never retries, and it returns no
// response after ctx ends.
func callTaskTag[T any](ctx context.Context, call func() (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, taskTagError(status.FromContextError(err).Code())
	}
	resp, err := call()
	if ctxErr := ctx.Err(); ctxErr != nil {
		return zero, taskTagError(status.FromContextError(ctxErr).Code())
	}
	if err == nil {
		return resp, nil
	}
	switch code := status.Code(err); code {
	case codes.Canceled, codes.DeadlineExceeded, codes.NotFound, codes.AlreadyExists, codes.FailedPrecondition,
		codes.Unauthenticated, codes.PermissionDenied, codes.Unavailable, codes.ResourceExhausted:
		return zero, taskTagError(code)
	}
	return zero, taskTagError(codes.Internal)
}

// SuspendTaskForTag suspends a task actor once, and succeeds only when its
// newest snapshot has a completed durable copy.
func (c *Client) SuspendTaskForTag(ctx context.Context, atespace, actor string) error {
	if !isTaskAtespace(atespace) || !isTaskActor(actor) {
		return taskTagError(codes.InvalidArgument)
	}
	resp, err := callTaskTag(ctx, func() (*ateapipb.SuspendActorResponse, error) {
		return c.control.SuspendActor(ctx, &ateapipb.SuspendActorRequest{
			Actor:   &ateapipb.ObjectRef{Atespace: atespace, Name: actor},
			Options: &ateapipb.SuspendOptions{Mode: ateapipb.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
		})
	})
	if err != nil {
		return err
	}
	md := resp.GetActor().GetMetadata()
	if md.GetAtespace() != atespace || md.GetName() != actor || md.GetUid() == "" {
		return taskTagError(codes.DataLoss)
	}
	var latest *ateapipb.Snapshot
	for _, snapshot := range resp.GetActor().GetStatus().GetSnapshots() {
		if latest == nil || snapshot.GetGeneration() > latest.GetGeneration() {
			latest = snapshot
		}
	}
	durable := latest.GetDurableSnapshot()
	if resp.GetActor().GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_SUSPENDED ||
		latest.GetActorTemplateUid() == "" ||
		durable.GetState() != ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED ||
		durable.GetObject().GetSnapshotUri() == "" {
		return taskTagError(codes.FailedPrecondition)
	}
	return nil
}

// CreateTaskTag sends one CreateTag for the suspended actor, and returns the tag
// only when its copy is complete. A failed create can leave an incomplete tag.
func (c *Client) CreateTaskTag(ctx context.Context, atespace, actor, tag string) (*TaskTag, error) {
	if !isTaskAtespace(atespace) || !isTaskActor(actor) || !isTaskTagName(tag) {
		return nil, taskTagError(codes.InvalidArgument)
	}
	row, err := callTaskTag(ctx, func() (*ateapipb.Tag, error) {
		return c.control.CreateTag(ctx, &ateapipb.CreateTagRequest{Tag: &ateapipb.Tag{
			Metadata:    &ateapipb.ResourceMetadata{Atespace: atespace, Name: tag},
			Scope:       ateapipb.TagScope_TAG_SCOPE_ATESPACE,
			SourceActor: &ateapipb.ObjectRef{Atespace: atespace, Name: actor},
		}})
	})
	if err != nil {
		return nil, err
	}
	if row.GetMetadata().GetName() != tag || row.GetSourceActor().GetName() != actor ||
		row.GetScope() != ateapipb.TagScope_TAG_SCOPE_ATESPACE {
		return nil, taskTagError(codes.DataLoss)
	}
	return taskTag(atespace, row)
}

// GetTaskTag returns one complete task tag of atespace.
func (c *Client) GetTaskTag(ctx context.Context, atespace, tag string) (*TaskTag, error) {
	if !isTaskAtespace(atespace) || !isTaskTagName(tag) {
		return nil, taskTagError(codes.InvalidArgument)
	}
	row, err := callTaskTag(ctx, func() (*ateapipb.Tag, error) {
		return c.control.GetTag(ctx, &ateapipb.GetTagRequest{Tag: &ateapipb.ObjectRef{Atespace: atespace, Name: tag}})
	})
	if err != nil {
		return nil, err
	}
	if row.GetMetadata().GetName() != tag {
		return nil, taskTagError(codes.DataLoss)
	}
	return taskTag(atespace, row)
}

// ListTaskTags returns the complete task tags of atespace in backend order. It
// returns no tags when a page or a row is bad.
func (c *Client) ListTaskTags(ctx context.Context, atespace string) ([]*TaskTag, error) {
	if !isTaskAtespace(atespace) {
		return nil, taskTagError(codes.InvalidArgument)
	}
	var tags []*TaskTag
	seen := map[string]bool{}
	req := &ateapipb.ListTagsRequest{Atespace: atespace, Options: &ateapipb.ListOptions{PageSize: taskTagPageSize}}
	for {
		resp, err := callTaskTag(ctx, func() (*ateapipb.ListTagsResponse, error) {
			return c.control.ListTags(ctx, req)
		})
		if err != nil {
			return nil, err
		}
		for _, row := range resp.GetTags() {
			tag, err := taskTag(atespace, row)
			switch status.Code(err) {
			case codes.OK:
				tags = append(tags, tag)
			case codes.NotFound, codes.FailedPrecondition:
				// Hidden or incomplete.
			default:
				return nil, err
			}
		}
		next := resp.GetNextPageToken()
		if next == "" {
			return tags, nil
		}
		if seen[next] {
			return nil, taskTagError(codes.DataLoss)
		}
		seen[next] = true
		req.Options.PageToken = next
	}
}

// taskTag checks a backend tag of atespace, then projects it. The code is
// DataLoss for a malformed tag, NotFound for a published or workspace tag, and
// FailedPrecondition for a tag that is incomplete or in deletion.
func taskTag(atespace string, row *ateapipb.Tag) (*TaskTag, error) {
	md, source, scope := row.GetMetadata(), row.GetSourceActor(), row.GetScope()
	templateUID, snapshot := row.GetStatus().GetActorTemplateUid(), row.GetStatus().GetSnapshot()
	if md.GetAtespace() != atespace || source.GetAtespace() != atespace ||
		!isLabel(md.GetName()) || !isLabel(source.GetName()) ||
		md.GetUid() == "" || templateUID == "" ||
		(scope != ateapipb.TagScope_TAG_SCOPE_ATESPACE && scope != ateapipb.TagScope_TAG_SCOPE_PUBLISHED) ||
		(md.GetCreateTime() != nil && md.GetCreateTime().CheckValid() != nil) {
		return nil, taskTagError(codes.DataLoss)
	}
	state := snapshot.GetDurableSnapshot().GetState()
	// Substrate records no template UID on a tag's own snapshot.
	if nested := snapshot.GetActorTemplateUid(); snapshot != nil &&
		(snapshot.GetOwner() != ateapipb.SnapshotOwner_SNAPSHOT_OWNER_TAG ||
			snapshot.GetUuid() != md.GetUid() ||
			(state != ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING &&
				state != ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED) ||
			snapshot.GetDurableSnapshot().GetObject().GetSnapshotUri() == "" ||
			(nested != "" && nested != templateUID)) {
		return nil, taskTagError(codes.DataLoss)
	}
	if scope != ateapipb.TagScope_TAG_SCOPE_ATESPACE || !isTaskActor(source.GetName()) || !isTaskTagName(md.GetName()) {
		return nil, taskTagError(codes.NotFound)
	}
	if md.GetDeleteTime() != nil || state != ateapipb.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED {
		return nil, taskTagError(codes.FailedPrecondition)
	}
	out := &TaskTag{
		Atespace:         atespace,
		Name:             md.GetName(),
		UID:              md.GetUid(),
		SourceActor:      source.GetName(),
		ActorTemplateUID: templateUID,
	}
	if md.GetCreateTime() != nil {
		out.CreateTime = md.GetCreateTime().AsTime()
	}
	return out, nil
}
