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

package runner

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"syscall"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/encoding/protojson"
)

// The launcher contract. The runner hands a task to the program that runs its
// agent as files, never as container environment, so the ActorTemplate holds
// no per-task data. Each *_FILE variable below names one of the files and is
// set in the environment of the task's command; the session ID is short, so
// SessionIDEnv carries it directly. When spec.commands is empty and the task
// has a goal, the runner starts the image's launcher at DefaultLauncherPath to
// consume them.
const (
	// GoalFileEnv names the file holding spec.goal.text.
	GoalFileEnv = "AX_GOAL_FILE"
	// ConfigFileEnv names the file holding spec.config as JSON.
	ConfigFileEnv = "AX_CONFIG_FILE"
	// MCPConfigFileEnv names the file holding the Workspace's MCP servers in
	// the common {"mcpServers": {...}} JSON format.
	MCPConfigFileEnv = "AX_MCP_CONFIG_FILE"
	// SessionIDEnv holds spec.session_id itself, empty when the task has no
	// session.
	SessionIDEnv = "AX_SESSION_ID"
	// OutputFileEnv names the file the launcher writes the agent's answer to.
	// It is on the workspace volume so it survives suspend, and AX reports it
	// as status.outcome.output.
	OutputFileEnv = "AX_OUTPUT_FILE"

	// WorkspaceEnv names the workspace directory: the binding's path, or
	// DefaultWorkspacePath. Workspace setup and ax ssh sessions get it too.
	WorkspaceEnv = "AX_WORKSPACE"

	// DefaultLauncherPath is where the runner looks for the image's launcher
	// when Config.LauncherPath is empty.
	DefaultLauncherPath = "/usr/local/bin/ax-launcher"
	// deprecatedLauncherPath is the former DefaultLauncherPath, which the
	// runner still accepts from images built before the rename.
	deprecatedLauncherPath = "/usr/local/bin/ax-harness"
	// DefaultRunDir is where the goal, config and MCP files are written when Config.RunDir is empty. It is rewritten on every start, so
	// a sandbox restored from a snapshot never sees a stale goal.
	DefaultRunDir = "/run/ax"

	// axDirName is the workspace directory that holds the launcher's output
	// and launcherDoneFile.
	axDirName = ".ax"

	// launcherDoneFile, under the workspace's .ax directory, records that the
	// launcher finished, so a resumed sandbox does not run a one-shot task
	// again.
	launcherDoneFile = "launcher-done"
)

// launcherFiles are the files written for a task and their digest.
type launcherFiles struct {
	// env points the task's command at the files and carries the session ID.
	env []string
	// digest identifies the goal, config, MCP servers and session, so that a
	// finished launcher is not started again for the same input.
	digest string
}

// writeLauncherFiles writes the task's goal, config and the Workspace's MCP
// servers under runDir. It creates the output file's directory under wsPath.
// The returned environment contains the session ID as SessionIDEnv.
// If runDir is empty, it uses DefaultRunDir (/run/ax). If it cannot write
// the files there, it uses a private temporary directory for the command UID.
func writeLauncherFiles(runDir, wsPath string, task *v1alpha1.Task, ws *v1alpha1.Workspace, drop bool) (launcherFiles, error) {
	spec := task.GetSpec()
	config := []byte("{}")
	if c := spec.GetConfig(); c != nil {
		b, err := protojson.Marshal(c)
		if err != nil {
			return launcherFiles{}, fmt.Errorf("encoding spec.config: %w", err)
		}
		config = b
	}
	mcp, err := json.Marshal(map[string]any{"mcpServers": MCPServers(ws.GetSpec().GetMcp())})
	if err != nil {
		return launcherFiles{}, fmt.Errorf("encoding workspace MCP servers: %w", err)
	}
	files := []runFile{
		{GoalFileEnv, "goal.md", []byte(spec.GetGoal().GetText())},
		{ConfigFileEnv, "config.json", config},
		{MCPConfigFileEnv, "mcp.json", mcp},
	}

	resolvedDir, err := writeRunFiles(runDir, DefaultRunDir, files, drop)
	if err != nil {
		return launcherFiles{}, err
	}
	var out launcherFiles
	h := sha256.New()
	for _, f := range files {
		out.env = append(out.env, f.env+"="+filepath.Join(resolvedDir, f.name))
		_, _ = fmt.Fprintf(h, "%s=%d:%s;", f.name, len(f.data), f.data)
	}
	sessionID := spec.GetSessionId()
	out.env = append(out.env, SessionIDEnv+"="+sessionID)
	_, _ = fmt.Fprintf(h, "session-id=%d:%s;", len(sessionID), sessionID)
	output := outputPath(wsPath)
	if err := makeAXDir(wsPath); err != nil {
		return launcherFiles{}, fmt.Errorf("creating %s: %w", filepath.Dir(output), err)
	}
	out.env = append(out.env, OutputFileEnv+"="+output)
	out.digest = hex.EncodeToString(h.Sum(nil))
	return out, nil
}

type runFile struct {
	env, name string
	data      []byte
}

var chownRunDir = os.Chown

func writeRunFiles(runDir, defaultDir string, files []runFile, drop bool) (string, error) {
	if runDir != "" {
		return runDir, writeFilesIn(runDir, files, 0o755)
	}
	err := writeFilesIn(defaultDir, files, 0o755)
	if err == nil {
		return defaultDir, nil
	}
	fallback, tmpErr := os.MkdirTemp("", "ax-run-*")
	if tmpErr != nil {
		return "", fmt.Errorf("creating temp run dir: %w", tmpErr)
	}
	slog.Warn("cannot write the default run directory; using a temporary one", "path", defaultDir, "fallback", fallback, "error", err)
	if err := writeFilesIn(fallback, files, 0o700); err != nil {
		return fallback, err
	}
	if drop {
		if err := chownRunDir(fallback, unprivilegedUID, unprivilegedGID); err != nil {
			return fallback, fmt.Errorf("setting owner of %s: %w", fallback, err)
		}
	}
	return fallback, nil
}

func writeFilesIn(dir string, files []runFile, mode os.FileMode) error {
	if err := os.MkdirAll(dir, mode); err != nil {
		return fmt.Errorf("creating %s: %w", dir, err)
	}
	_ = os.Chmod(dir, mode)
	for _, f := range files {
		p := filepath.Join(dir, f.name)
		if err := os.WriteFile(p, f.data, 0o644); err != nil {
			return fmt.Errorf("writing %s: %w", p, err)
		}
		_ = os.Chmod(p, 0o644)
	}
	return nil
}

// outputPath is where the launcher writes the agent's answer for a workspace.
func outputPath(wsPath string) string {
	return filepath.Join(wsPath, axDirName, "output")
}

// launcherCommand returns the command that consumes a task without
// spec.commands: the launcher, unless the task has no goal (so users can
// attach to the sandbox instead), the image has no launcher, or the launcher
// already finished for the same input before a suspend. It returns nil when
// nothing should run.
func launcherCommand(launcher, wsPath string, task *v1alpha1.Task, files launcherFiles) []string {
	if task.GetSpec().GetGoal().GetText() == "" {
		slog.Info("no task command or goal; serving metadata until stopped")
		return nil
	}
	// TODO: Drop the deprecated path once images ship ax-launcher.
	if _, err := os.Stat(launcher); err != nil && launcher == DefaultLauncherPath {
		if _, err := os.Stat(deprecatedLauncherPath); err == nil {
			slog.Warn("the image's launcher is at a deprecated path; move it", "launcher", deprecatedLauncherPath, "to", launcher)
			launcher = deprecatedLauncherPath
		}
	}
	if _, err := os.Stat(launcher); err != nil {
		slog.Info("no task command and no launcher in the image; serving metadata until stopped", "launcher", launcher)
		return nil
	}
	if done, err := os.ReadFile(doneMarkerPath(wsPath)); err == nil && string(done) == files.digest {
		slog.Info("launcher already finished for this goal; not starting it again", "launcher", launcher)
		return nil
	}
	return []string{launcher}
}

// markLauncherDone records that the launcher finished for files' input.
func markLauncherDone(wsPath string, files launcherFiles) {
	if err := writeDoneMarker(wsPath, files.digest); err != nil {
		slog.Warn("failed to record that the launcher finished", "path", doneMarkerPath(wsPath), "error", err)
	}
}

func doneMarkerPath(wsPath string) string {
	return filepath.Join(wsPath, axDirName, launcherDoneFile)
}

func writeDoneMarker(wsPath, digest string) error {
	ws, err := os.OpenRoot(wsPath)
	if err != nil {
		return err
	}
	defer ws.Close()
	marker := filepath.Join(axDirName, launcherDoneFile)
	return asDirOwner(ws, axDirName, func() error {
		// A marker from an earlier run belongs to the task's user by now.
		_ = ws.Remove(marker)
		return ws.WriteFile(marker, []byte(digest), 0o644)
	})
}

// makeAXDir creates the workspace's .ax directory unless it exists. Workspace
// setup leaves none in a workspace that is a Git repository.
func makeAXDir(wsPath string) error {
	ws, err := os.OpenRoot(wsPath)
	if err != nil {
		return err
	}
	defer ws.Close()
	if info, err := ws.Stat(axDirName); err == nil && info.IsDir() {
		return nil
	}
	return asDirOwner(ws, ".", func() error { return ws.Mkdir(axDirName, 0o755) })
}

// asDirOwner runs fn while the runner owns dir, a directory in the workspace
// ws. Once privileges are dropped the workspace belongs to the task's user,
// and the runner is root without CAP_DAC_OVERRIDE, so it cannot create files
// there. It does have CAP_CHOWN, so it takes dir for as long as fn runs.
func asDirOwner(ws *os.Root, dir string, fn func() error) error {
	info, err := ws.Lstat(dir)
	if err != nil {
		return err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.IsDir() || int(st.Uid) == os.Geteuid() {
		return fn()
	}
	if err := ws.Lchown(dir, os.Geteuid(), int(st.Gid)); err != nil {
		return fn() // Not root: fn works without the change, or says why not.
	}
	defer func() {
		if err := ws.Lchown(dir, int(st.Uid), int(st.Gid)); err != nil {
			slog.Warn("failed to hand a workspace directory back to its owner", "path", filepath.Join(ws.Name(), dir), "error", err)
		}
	}()
	return fn()
}

// MCPServers converts a Workspace's MCP servers, both the static ones and
// those listed under its registries, into the mcpServers object of the common
// MCP config format that Claude Code, Antigravity and other agents read. A
// server with an endpoint is reached over streamable HTTP; one with a command
// is started over stdio. Servers with neither, or with a name already taken,
// are skipped.
func MCPServers(mcp *v1alpha1.MCPConfig) map[string]any {
	all := slices.Clone(mcp.GetServers())
	for _, r := range mcp.GetRegistries() {
		all = append(all, r.GetServers()...)
	}
	servers := map[string]any{}
	for _, srv := range all {
		name := srv.GetName()
		if _, dup := servers[name]; dup || name == "" {
			slog.Warn("skipping MCP server with a missing or duplicate name", "name", name)
			continue
		}
		switch {
		case srv.GetEndpoint() != "":
			servers[name] = map[string]any{"type": "http", "url": srv.GetEndpoint()}
		case srv.GetCommand() != "":
			servers[name] = map[string]any{"type": "stdio", "command": srv.GetCommand(), "args": srv.GetArgs()}
		default:
			slog.Warn("skipping MCP server with neither an endpoint nor a command", "name", name)
		}
	}
	return servers
}
