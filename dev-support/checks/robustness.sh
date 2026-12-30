#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$DIR/../.." && pwd)"
cd "$ROOT"
source "$DIR/../find_maven.sh"

REPORT_DIR="${OUTPUT_DIR:-$ROOT/target/robustness}"
mkdir -p "$REPORT_DIR"
REPORT_DIR="$(cd "$REPORT_DIR" && pwd)"
trap 'rc=$?; if [[ $rc -ne 0 ]]; then printf "Robustness checks failed; see output.log, go-output.log and histories.\n" > "$REPORT_DIR/summary.txt"; fi' EXIT
rm -f "$REPORT_DIR/summary.txt"

robustness_seed=${ROBUSTNESS_SEED:-1}
if [[ ! "$robustness_seed" =~ ^-?[0-9]{1,18}$ ]]; then
  echo "ROBUSTNESS_SEED must be an integer with at most 18 digits." >&2
  exit 1
fi

(
  cd "$ROOT/ratis-robustness/src/test/go"
  go version
  go test -race ./...
  go build -trimpath -o "$REPORT_DIR/linearizability-checker" .
  porcupine_dir="$(go list -m -f '{{.Dir}}' github.com/anishathalye/porcupine)"
  porcupine_version="$(go list -m -f '{{.Version}}' github.com/anishathalye/porcupine)"
  cp -f "$porcupine_dir/LICENSE.md" "$REPORT_DIR/PORCUPINE-LICENSE.txt"
  go_root="$(go env GOROOT)"
  go_version="$(go env GOVERSION)"
  cp -f "$go_root/LICENSE" "$REPORT_DIR/GO-LICENSE.txt"
  cp -f "$ROOT/LICENSE" "$ROOT/NOTICE" "$REPORT_DIR/"
  cat >> "$REPORT_DIR/LICENSE" <<EOF

The linearizability-checker binary bundles the following third-party components:

Porcupine $porcupine_version (https://github.com/anishathalye/porcupine)
Licensed under the MIT License. See PORCUPINE-LICENSE.txt for the full license
and copyright notice.

Go runtime and standard library $go_version (https://go.dev/)
Licensed under the BSD 3-Clause License. See GO-LICENSE.txt for the full license
and copyright notice.
EOF
) 2>&1 | tee "$REPORT_DIR/go-output.log"

revision="$(git rev-parse HEAD 2>/dev/null || true)"
dirty=unknown
if [[ -n "$revision" ]]; then
  dirty=false
  if [[ -n "$(git status --porcelain --untracked-files=normal)" ]]; then
    dirty=true
  fi
fi
set +e
"$MVN" -B --fail-at-end -pl ratis-robustness -am -Probustness-tests \
  -Dratis.robustness.checker="$REPORT_DIR/linearizability-checker" \
  -Dratis.robustness.reports="$REPORT_DIR/histories" \
  -Dratis.robustness.revision="${revision:-unknown}" -Dratis.robustness.dirty="$dirty" "-Dratis.robustness.seed=$robustness_seed" "$@" test 2>&1 | tee "$REPORT_DIR/output.log"
rc=${PIPESTATUS[0]}
set -e
mkdir -p "$REPORT_DIR/surefire-reports"
# Copy only reports produced after the Go checks, even when switching between bounded and stress runs.
rm -f "$REPORT_DIR"/surefire-reports/TEST-*.xml "$REPORT_DIR"/surefire-reports/org.apache.ratis.*.txt
for report in "$ROOT"/ratis-robustness/target/surefire-reports/* \
    "$ROOT"/ratis-examples/target/surefire-reports/*; do
  if [[ -f "$report" && "$report" -nt "$REPORT_DIR/go-output.log" ]]; then
    cp "$report" "$REPORT_DIR/surefire-reports/"
  fi
done
if [[ "$rc" != 0 ]]; then
  exit "$rc"
fi
# Even a successful Maven build can skip every workload. Ignore verdicts from earlier runs.
for verdict in "$REPORT_DIR"/histories/*/verdict.txt; do
  if [[ "$verdict" -nt "$REPORT_DIR/go-output.log" ]]; then
    exit 0
  fi
done
echo "No workload produced a fresh checker verdict." >&2
exit 1
