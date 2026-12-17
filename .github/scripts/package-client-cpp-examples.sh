#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with this
# work for additional information regarding copyright ownership.  The ASF
# licenses this file to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance with the
# License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
set -euo pipefail

# Test only files from the release ZIP, outside the source and build trees.
work=$(mktemp -d)
sdk="$work/$(basename "$1" .zip)"
build="$work/build"
args=(-DCMAKE_BUILD_TYPE=Release)
bin="$build"
if [[ "$RUNNER_OS" == Windows ]]; then
  # Git for Windows no longer includes unzip. Use the system copy of bsdtar.
  /c/Windows/System32/tar.exe -xf "$1" -C "$work"
  if [[ -n "${CMAKE_GENERATOR:-}" ]]; then
    args+=(-G "$CMAKE_GENERATOR" -A x64)
  fi
  bin="$build/Release"
else
  unzip -q "$1" -d "$work"
  export LD_LIBRARY_PATH="$sdk/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
fi

cmake -S "$sdk/examples" -B "$build" -DIOTDB_SDK_ROOT="$sdk" "${args[@]}"
cmake --build "$build" --config Release

./mvnw -pl distribution -am -DskipTests -Dspotless.skip=true package
sbin=$(find distribution/target -type d -path "*/apache-iotdb-*-all-bin/sbin" -print -quit)
test -n "$sbin"
standalone() {
  if [[ "$RUNNER_OS" == Windows ]]; then
    # The batch files need Windows TIMEOUT, not the Git Bash utility.
    PATH="/c/Windows/System32:$PATH" cmd.exe //c "$(cygpath -aw "$sbin/$1-standalone.bat")"
  else
    bash "$sbin/$1-standalone.sh"
  fi
}

trap 'standalone stop || true' EXIT
standalone start
for attempt in {1..60}; do
  if (: > /dev/tcp/127.0.0.1/6667) 2>/dev/null; then
    break
  fi
  if [[ "$attempt" == 60 ]]; then
    echo "IoTDB did not listen on port 6667 within 120 seconds" >&2
    exit 1
  fi
  sleep 2
done

# MultiSvrNodeClient requires a cluster. Build it, but run only standalone examples.
for example in SessionExample AlignedTimeseriesSessionExample tree_example; do
  echo "Running $example"
  "$bin/$example"
done
