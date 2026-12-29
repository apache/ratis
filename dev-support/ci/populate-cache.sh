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

# Fetches build and runtime dependencies.

set -e -u -o pipefail

DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
cd "$DIR/../.." || exit 1

# fetch plugins, even if not part of normal build
./mvnw --batch-mode --show-version -Dsilent=true dependency:resolve-plugins versions:help "$@"

# partial build
./mvnw --batch-mode --show-version clean verify \
  -Papache-release -Dgpg.skip -Prelease \
  -Dtest=void -Dsurefire.failIfNoSpecifiedTests=false \
  "$@"

# spotbugs (not using findbugs.sh because it downloads tar.gz)
./mvnw --batch-mode --show-version clean verify -pl :ratis \
  spotbugs:check -Dspotbugs.failOnError=false \
  "$@"

# exercise some checks on limited modules to get more dependencies
dev-support/checks/errorprone.sh -pl :ratis-proto "$@" || true
dev-support/checks/repro.sh -pl :ratis "$@" || true
