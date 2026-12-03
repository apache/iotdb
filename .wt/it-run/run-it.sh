#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Run one integration-test profile with tvlist_sort_threshold enabled and archive the reports.
set -u

PROFILE="${1:?usage: run-it.sh <profile> [extra maven args...]}"
shift || true

ROOT="/Users/luoluoyuyu/lyy/data/git/iotdb/.wt/tvlist-it-sweep"
RESULTS="/Users/luoluoyuyu/lyy/data/git/iotdb/.wt/it-run/results"
TOOLS="/Users/luoluoyuyu/lyy/data/git/iotdb/.wt/it-run"
export JAVA_HOME="/Users/luoluoyuyu/lyy/install/forwork/java/jdk-17.0.11.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:/Users/luoluoyuyu/.m2/wrapper/dists/apache-maven-3.9.12-bin/78a7b4ce/apache-maven-3.9.12/bin:$PATH"
export MAVEN_OPTS="-Xmx4g"

cd "$ROOT" || exit 1
mkdir -p "$RESULTS"
LOG="$RESULTS/${PROFILE}.log"
REPORTS="$RESULTS/${PROFILE}-reports"

# Failsafe does not always clear the report directory between runs.
rm -rf integration-test/target/failsafe-reports

echo "=== profile $PROFILE starting $(date '+%F %T') ==="
mvn -B --no-transfer-progress -Ddevelocity.enabled=false \
  verify -DskipUTs -pl integration-test -am \
  -P with-integration-tests -P"$PROFILE" \
  -DintegrationTest.forkCount="${FORKCOUNT:-3}" \
  -DfailIfNoTests=false -Dfailsafe.failIfNoSpecifiedTests=false \
  "$@" >"$LOG" 2>&1
RC=$?
echo "EXIT:$RC" >>"$LOG"

rm -rf "$REPORTS"
cp -a integration-test/target/failsafe-reports "$REPORTS" 2>/dev/null
echo "=== profile $PROFILE finished rc=$RC $(date '+%F %T') ==="
python3 "$TOOLS/summarize-it.py" "$REPORTS" 2>&1 | tee "$RESULTS/${PROFILE}-summary.txt"
