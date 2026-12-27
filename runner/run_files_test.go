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
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func TestWriteRunFiles(t *testing.T) {
	files := []runFile{
		{GoalFileEnv, "goal.md", []byte("new goal")},
		{ConfigFileEnv, "config.json", []byte("{}")},
		{MCPConfigFileEnv, "mcp.json", []byte("{\"mcpServers\":{}}")},
	}
	for _, tc := range []struct {
		name         string
		explicit     bool
		nonRoot      bool
		setup        func(*testing.T, string)
		wantFallback bool
		wantErr      bool
	}{
		{name: "missing default"},
		{name: "stale default", setup: func(t *testing.T, dir string) {
			for _, file := range files {
				seedRunFile(t, filepath.Join(dir, file.name), 0o600)
			}
			if err := os.Chmod(dir, 0o700); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "default is a file", setup: func(t *testing.T, dir string) {
			seedRunFile(t, dir, 0o644)
		}, wantFallback: true},
		{name: "missing default in a read-only parent", nonRoot: true, setup: func(t *testing.T, dir string) {
			parent := filepath.Dir(dir)
			if err := os.Chmod(parent, 0o555); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.Chmod(parent, 0o700); err != nil {
					t.Error(err)
				}
			})
		}, wantFallback: true},
		{name: "read-only second file", nonRoot: true, setup: func(t *testing.T, dir string) {
			seedRunFile(t, filepath.Join(dir, "config.json"), 0o444)
		}, wantFallback: true},
		{name: "second file is a directory", setup: blockConfigFile, wantFallback: true},
		{name: "explicit dir", explicit: true},
		{name: "explicit dir does not fall back", explicit: true, setup: blockConfigFile, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.nonRoot && os.Geteuid() == 0 {
				t.Skip("root can write despite the file mode")
			}
			tmp := t.TempDir()
			t.Setenv("TMPDIR", tmp)
			dir := filepath.Join(t.TempDir(), "run")
			if tc.setup != nil {
				tc.setup(t, dir)
			}
			runDir, defaultDir := "", dir
			if tc.explicit {
				runDir, defaultDir = dir, filepath.Join(t.TempDir(), "default")
			}
			got, err := writeRunFiles(runDir, defaultDir, files, false)
			if (err != nil) != tc.wantErr {
				t.Fatalf("writeRunFiles error = %v, want error: %v", err, tc.wantErr)
			}
			entries, err := os.ReadDir(tmp)
			if err != nil {
				t.Fatal(err)
			}
			want := dir
			if tc.wantFallback {
				matches, err := filepath.Glob(filepath.Join(tmp, "ax-run-*"))
				if err != nil || len(entries) != 1 || len(matches) != 1 {
					t.Fatalf("expected one ax-run-* directory, got %v (%v)", entries, err)
				}
				want = matches[0]
			} else if len(entries) != 0 {
				t.Fatalf("unexpected temporary files: %v", entries)
			}
			if tc.wantErr {
				return
			}
			if got != want {
				t.Fatalf("dir = %q, want %q", got, want)
			}
			for _, file := range files {
				path := filepath.Join(got, file.name)
				data, err := os.ReadFile(path)
				if err != nil || string(data) != string(file.data) {
					t.Errorf("%s = %q (%v), want %q", file.name, data, err, file.data)
				}
				if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o644 {
					t.Errorf("%s mode = %v (%v), want 0644", file.name, info, err)
				}
			}
			wantMode := os.FileMode(0o755)
			if tc.wantFallback {
				wantMode = 0o700
			}
			if info, err := os.Stat(got); err != nil || info.Mode().Perm() != wantMode {
				t.Errorf("dir mode = %v (%v), want %04o", info, err, wantMode)
			}
		})
	}
}

func TestWriteRunFilesFallbackErrors(t *testing.T) {
	t.Run("cannot create fallback", func(t *testing.T) {
		t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "missing"))
		defaultDir := filepath.Join(t.TempDir(), "run")
		seedRunFile(t, defaultDir, 0o644)

		_, err := writeRunFiles("", defaultDir, nil, false)
		if !errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), "creating temp run dir") {
			t.Fatalf("writeRunFiles error = %v, want missing temp directory error", err)
		}
	})

	t.Run("cannot write fallback file", func(t *testing.T) {
		t.Setenv("TMPDIR", t.TempDir())
		files := []runFile{{name: filepath.Join("missing", "goal.md")}}

		fallback, err := writeRunFiles("", filepath.Join(t.TempDir(), "run"), files, false)
		var pathErr *os.PathError
		if fallback == "" || !errors.Is(err, os.ErrNotExist) ||
			!errors.As(err, &pathErr) || pathErr.Path != filepath.Join(fallback, files[0].name) {
			t.Fatalf("writeRunFiles = (%q, %v), want missing file error in fallback directory", fallback, err)
		}
	})

	t.Run("cannot set fallback owner", func(t *testing.T) {
		t.Setenv("TMPDIR", t.TempDir())
		defaultDir := filepath.Join(t.TempDir(), "run")
		seedRunFile(t, defaultDir, 0o644)

		original := chownRunDir
		t.Cleanup(func() { chownRunDir = original })
		var ownerPath string
		chownRunDir = func(path string, uid, gid int) error {
			ownerPath = path
			if uid != unprivilegedUID || gid != unprivilegedGID {
				t.Errorf("fallback owner = %d:%d, want %d:%d", uid, gid, unprivilegedUID, unprivilegedGID)
			}
			return os.ErrPermission
		}
		fallback, err := writeRunFiles("", defaultDir, nil, true)
		if ownerPath != fallback {
			t.Errorf("owner path = %q, want %q", ownerPath, fallback)
		}
		if fallback == "" || !errors.Is(err, os.ErrPermission) ||
			!strings.Contains(err.Error(), "setting owner of") {
			t.Fatalf("writeRunFiles = (%q, %v), want fallback owner error", fallback, err)
		}
	})
}

func TestWriteRunFilesFallbackAccess(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("root is required to start commands with different UIDs")
	}
	t.Setenv("TMPDIR", "/tmp")
	t.Setenv("LC_ALL", "C")
	defaultDir := filepath.Join(t.TempDir(), "run")
	seedRunFile(t, defaultDir, 0o644)
	files := []runFile{
		{name: "goal.md", data: []byte("goal")},
		{name: "config.json", data: []byte("{}")},
		{name: "mcp.json", data: []byte("{}")},
	}
	dir, err := writeRunFiles("", defaultDir, files, true)
	if dir != "" {
		t.Cleanup(func() {
			if err := os.RemoveAll(dir); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		path := filepath.Join(dir, file.name)
		cmd := exec.Command("cat", path)
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: unprivilegedUID, Gid: unprivilegedGID}}
		if out, err := cmd.Output(); err != nil || string(out) != string(file.data) {
			t.Errorf("launcher read %s = %q (%v)", file.name, out, err)
		}
		cmd = exec.Command("cat", path)
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: unprivilegedUID + 1, Gid: unprivilegedGID}}
		out, err := cmd.CombinedOutput()
		if err == nil || !strings.Contains(string(out), "Permission denied") {
			t.Errorf("unrelated UID read %s = %q (%v), want permission denied", file.name, out, err)
		}
	}
}

func seedRunFile(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("old"), mode); err != nil {
		t.Fatal(err)
	}
}

func blockConfigFile(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, "config.json"), 0o755); err != nil {
		t.Fatal(err)
	}
}
