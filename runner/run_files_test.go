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
	"os"
	"path/filepath"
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
				seedRunFile(t, filepath.Join(dir, file.name), 0o644)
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
			got, err := writeRunFiles(runDir, defaultDir, files)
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
				data, err := os.ReadFile(filepath.Join(got, file.name))
				if err != nil || string(data) != string(file.data) {
					t.Errorf("%s = %q (%v), want %q", file.name, data, err, file.data)
				}
			}
			if info, err := os.Stat(got); err != nil || info.Mode().Perm() != 0o755 {
				t.Errorf("dir mode = %v (%v), want 0755", info, err)
			}
		})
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
