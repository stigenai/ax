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

start=${1:?usage: check.sh START}
export LC_ALL=C

trailer() {
  git log -1 --format="%(trailers:key=$1,valueonly,separator=%x2C)" "$2"
}

bad=''
commits=$(git rev-list --reverse --no-merges "$start..HEAD")
for commit in $commits; do
  topic=$(trailer Fork-Topic "$commit")
  status=$(trailer Fork-Upstream "$commit")
  [[ "$topic" =~ ^[a-z0-9][a-z0-9.-]*$ && "$status" =~ ^(candidate|fork-only|test-only)$ ]] ||
    bad+=$(git log -1 --format='%h %s' "$commit")$'\n'
done
if [[ -n "$bad" ]]; then
  printf 'these commits need Fork-Topic and Fork-Upstream trailers:\n%s\n' "$bad" >&2
  exit 1
fi
