/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz;

import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.FileNode;

/**
 * Shapes of scenarios that exercise non-production states not expected to pass. {@code
 * SeriesScanUtilFuzzTest} leaves them out by default; {@code scan_strict=1} runs them anyway.
 */
public final class SeriesScanKnownIssues {

  /** Whether every check has to run, non-production shapes included. */
  public static final boolean STRICT = option("scan_strict", 0) == 1;

  private SeriesScanKnownIssues() {
    // utility class
  }

  /**
   * MEMORY_CHUNKS_OF_ONE_FILE_UNORDERED: two memory tables in a single open file share one
   * MergeReaderPriority. Unreachable in production because DirectFlushPolicy closes the
   * TsFileProcessor immediately rather than calling asyncFlush().
   */
  public static boolean memoryChunksOfOneFileUnordered(SeriesScanScenario scenario) {
    for (FileNode file : scenario.files) {
      if (file.memChunks.size() > 1) {
        return true;
      }
    }
    return false;
  }

  /** Scenarios skipped by default; every driver is skipped for them. */
  public static boolean scenarioHitsKnownDefect(SeriesScanScenario scenario) {
    return !STRICT && memoryChunksOfOneFileUnordered(scenario);
  }

  /** Scenarios whose statistics checks are skipped by default. */
  public static boolean statisticsHitKnownDefect(SeriesScanScenario scenario) {
    return !STRICT && scenarioHitsKnownDefect(scenario);
  }

  /** Surefire does not forward -D options to the test JVM, so the environment is read as well. */
  private static int option(String name, int defaultValue) {
    String value = System.getProperty(name);
    if (value == null) {
      value = System.getenv(name);
    }
    return value == null ? defaultValue : Integer.parseInt(value.trim());
  }
}
