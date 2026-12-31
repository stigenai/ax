#!/usr/bin/env bash

# Copyright 2026 The Agent Substrate Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -o errexit -o nounset -o pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$root/.scratch"
# ponytail: Keep each fixture for inspection. Add cleanup if repeated runs fill the scratch directory.
tmp=$(mktemp -d "$root/.scratch/fork-check.XXXXXXXX")
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
export GIT_AUTHOR_NAME=test GIT_AUTHOR_EMAIL=test@example.com
export GIT_COMMITTER_NAME=test GIT_COMMITTER_EMAIL=test@example.com
cd "$tmp"
git init -q
git commit -q --allow-empty -m Base
base=$(git rev-parse HEAD)
failed=0

expect() {
  local want=$1 name=$2 commit out
  commit=$(printf 'Subject\n\n%b\n' "$3" | git commit-tree 'HEAD^{tree}' -p "$base")
  git update-ref HEAD "$commit"
  if out=$(bash "$root/hack/fork/check.sh" "$base" 2>&1); then
    [[ "$want" == accept ]] && return
  elif [[ "$want" == reject && "$out" == *"$(git rev-parse --short HEAD)"*Subject* ]]; then
    return
  fi
  printf 'FAIL: %s (%s)\n' "$name" "$out"
  failed=1
}

expect accept candidate 'Fork-Topic: ax-cyt\nFork-Upstream: candidate'
expect accept fork-only 'Fork-Topic: ax-gh9.28\nFork-Upstream: fork-only'
expect accept test-only 'Fork-Upstream: test-only\nFork-Topic: ax-cyt'
expect reject missing 'No trailers.'
expect reject 'missing status' 'Fork-Topic: ax-cyt'
expect reject 'missing topic' 'Fork-Upstream: candidate'
expect reject 'split trailers' 'Fork-Topic: ax-cyt\n\nFork-Upstream: candidate'
expect reject 'unknown status' 'Fork-Topic: ax-cyt\nFork-Upstream: later'
expect reject 'extra status text' 'Fork-Topic: ax-cyt\nFork-Upstream: candidate extra'
expect reject 'text after the status' 'Fork-Topic: ax-cyt\nFork-Upstream: candidate\tx'
expect reject 'tab in the topic, no status' 'Fork-Topic: ax\tcandidate'
expect reject 'tab in the topic, bad status' 'Fork-Topic: ax\tcandidate\nFork-Upstream: later'
expect reject 'duplicate status' 'Fork-Topic: ax-cyt\nFork-Upstream: candidate\nFork-Upstream: fork-only'
expect reject 'duplicate topic' 'Fork-Topic: ax-cyt\nFork-Topic: ax-brx\nFork-Upstream: candidate'
expect reject 'invalid topic' 'Fork-Topic: AX-cyt\nFork-Upstream: candidate'
expect reject 'punctuation at start of topic' 'Fork-Topic: -ax\nFork-Upstream: candidate'
expect reject 'embedded topic tab' 'Fork-Topic: ax\tcyt\nFork-Upstream: candidate'
expect reject 'folded topic' 'Fork-Topic: ax-cyt\n continuation\nFork-Upstream: candidate'
bad=$(git rev-parse --short HEAD)
git commit -q --allow-empty -m 'Second invalid commit'
second_bad=$(git rev-parse --short HEAD)
git commit -q --allow-empty -m Subject -m "$(printf 'Fork-Topic: ax-cyt\nFork-Upstream: candidate')"
if out=$(bash "$root/hack/fork/check.sh" "$base" 2>&1) ||
  [[ "$out" != *"$bad Subject"* || "$out" != *"$second_bad Second invalid commit"* ]]; then
  printf 'FAIL: invalid ancestors\n'
  failed=1
fi
if bash "$root/hack/fork/check.sh" refs/heads/unknown-start >/dev/null 2>&1; then
  printf 'FAIL: unknown start reference\n'
  failed=1
fi
expect accept 'merge parent' 'Fork-Topic: ax-cyt\nFork-Upstream: candidate'
if bash "$root/hack/fork/check.sh" >/dev/null 2>&1; then
  printf 'FAIL: missing start reference\n'
  failed=1
fi
merge=$(git commit-tree 'HEAD^{tree}' -p HEAD -p "$base" -m Merge)
git update-ref HEAD "$merge"
if ! bash "$root/hack/fork/check.sh" "$base"; then
  printf 'FAIL: merge without trailers\n'
  failed=1
fi
[[ "$failed" -eq 0 ]] && printf 'PASS\n'
exit "$failed"
