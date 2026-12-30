#!/bin/bash

# Copyright 2026 The gVisor Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# test_logs.sh copies to DIR the logs and outputs, runsc's own logs among them,
# of the tests that failed in the last Bazel run of the tree it is run in, as
# the run's build events name them, and the kernel's log, which alone says that
# a seccomp filter killed a sandbox and for which system call; and prints the
# tests' labels. CI keeps DIR as an artifact.
#
# Usage: tools/fork/test_logs.sh DIR

set -euo pipefail

readonly DIR="${1:?usage: test_logs.sh DIR}"

mkdir -p "${DIR}"
sudo dmesg --time-format=iso >"${DIR}/kernel.log" || true
if [[ ! -f .build_events.json ]]; then
  echo "Bazel ran no test." >&2
  exit 0
fi

jq -r 'select(.testSummary.overallStatus? // "" | test("FAILED|FLAKY|TIMEOUT"))
  | .id.testSummary.label as $label
  | .testSummary.failed[]?.uri
  | "\($label) \(sub("^file://"; ""))"' .build_events.json |
  while read -r label log; do
    dir="${DIR}/$(tr '/:' '__' <<<"${label#//}")"
    # Each shard and run of a target logs apart.
    run="$(basename "$(dirname "${log}")")"
    if [[ "${run}" == shard_* || "${run}" == run_* ]]; then
      dir+="/${run}"
    fi
    mkdir -p "${dir}"
    cp -r --no-preserve=mode "$(dirname "${log}")/." "${dir}/"
    echo "${label}"
  done

# Artifacts refuse file names with characters that some file systems do not
# allow, such as the colons of runsc's logs of subtests.
find "${DIR}" -depth -name '*[":<>|*?]*' -print0 |
  while IFS= read -r -d '' f; do
    mv "${f}" "$(dirname "${f}")/$(basename "${f}" | tr '":<>|*?' '_______')"
  done
