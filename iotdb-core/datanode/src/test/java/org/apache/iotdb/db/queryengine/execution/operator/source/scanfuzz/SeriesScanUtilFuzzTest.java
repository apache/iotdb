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

import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.queryengine.execution.operator.source.AlignedSeriesScanUtil;
import org.apache.iotdb.db.queryengine.execution.operator.source.SeriesScanUtil;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.Config;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.Model;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenarioRunner.Problem;
import org.apache.iotdb.db.queryengine.plan.statement.component.Ordering;

import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;

import static org.junit.Assert.fail;

/**
 * Randomized, oracle-checked coverage of {@link SeriesScanUtil} and {@link AlignedSeriesScanUtil}.
 *
 * <p>Every scenario is generated from a seed, materialized into real TsFiles, modification files
 * and memory chunks, and scanned the way the operators scan: like {@code SeriesScanOperator},
 * always; like an explicit file-to-page walk and like {@code SeriesAggregationScanOperator} when
 * the scenario has no limit and offset. The rows and the aggregates must match a brute-force
 * oracle.
 *
 * <p>Scenarios shaped like a known defect are left out, so that a failure here is something new;
 * {@code SeriesScanUtilDefectTest} pins the known defects down. {@code scan_strict=1} runs them all
 * the same.
 *
 * <p>Options, read from the system property or the environment variable of the same name (surefire
 * does not forward {@code -D} to the test JVM): {@code scan_scenarios} sets how many scenarios each
 * parameter runs (default 60); {@code scan_first} moves the start of the default range of seeds;
 * {@code scan_seed} reruns a single scenario, by its index, and reports every problem in full
 * instead of one example per kind; {@code scan_multimem}, {@code scan_flushed} and {@code
 * scan_subset} (each {@code =1}) switch on an open file with two memory tables, an open file with
 * flushed chunks, and scans of a subset of the sensors stored for the device.
 */
@RunWith(Parameterized.class)
public class SeriesScanUtilFuzzTest {

  private static final int SCENARIOS_PER_PARAMETER = option("scan_scenarios", 60);
  private static final int ONLY_SEED = option("scan_seed", -1);
  private static final int FIRST_INDEX = option("scan_first", 1000) - 1000;
  private static final boolean MULTIPLE_MEM_CHUNKS = option("scan_multimem", 0) == 1;
  private static final boolean FLUSHED_CHUNKS = option("scan_flushed", 0) == 1;
  private static final boolean SUBSET_SENSORS = option("scan_subset", 0) == 1;

  private final Model model;
  private final Ordering ordering;

  public SeriesScanUtilFuzzTest(Model model, Ordering ordering) {
    this.model = model;
    this.ordering = ordering;
  }

  @Parameterized.Parameters(name = "model={0} order={1}")
  public static Object[][] parameters() {
    return new Object[][] {
      {Model.NON_ALIGNED, Ordering.ASC},
      {Model.NON_ALIGNED, Ordering.DESC},
      {Model.ALIGNED_TREE, Ordering.ASC},
      {Model.ALIGNED_TREE, Ordering.DESC},
      {Model.ALIGNED_TABLE, Ordering.ASC},
      {Model.ALIGNED_TABLE, Ordering.DESC},
    };
  }

  @After
  public void restoreConfig() {
    IoTDBDescriptor.getInstance().getConfig().setStreamingQueryMemChunk(true);
  }

  @Test
  public void randomScenariosMatchTheOracle() {
    // kind of problem -> one example per scenario that showed it
    Map<String, List<Example>> problems = new LinkedHashMap<>();
    int scenarios = 0;
    int failingScenarios = 0;
    int skipped = 0;
    // A single-seed rerun must reach its seed even when it lies beyond scan_scenarios.
    int firstIndex = ONLY_SEED >= 0 ? ONLY_SEED - 1000 : FIRST_INDEX;
    int lastIndex = ONLY_SEED >= 0 ? ONLY_SEED - 1000 : FIRST_INDEX + SCENARIOS_PER_PARAMETER - 1;
    for (int index = firstIndex; index <= lastIndex; index++) {
      int seed = 1000 + index;
      Config config = new Config();
      // the knobs alternate independently, so every combination is exercised
      config.streaming = index % 2 == 0;
      config.smallPage = (index / 2) % 2 == 0;
      config.multipleMemChunks = MULTIPLE_MEM_CHUNKS;
      config.flushedChunks = FLUSHED_CHUNKS;
      config.subsetSensors = SUBSET_SENSORS;
      long fullSeed =
          seed * 1_000_003L + model.ordinal() * 7919L + (ordering.isAscending() ? 0 : 1);
      SeriesScanScenario scenario =
          SeriesScanScenario.generate(new Random(fullSeed), model, ordering, config);
      scenario.seed = fullSeed;
      if (SeriesScanKnownIssues.scenarioHitsKnownDefect(scenario)) {
        // the rows of this shape are known to come out wrong, see SeriesScanKnownIssues
        skipped++;
        continue;
      }
      scenarios++;
      List<Problem> found =
          SeriesScanScenarioRunner.check(
              scenario, !SeriesScanKnownIssues.statisticsHitKnownDefect(scenario));
      if (!found.isEmpty()) {
        failingScenarios++;
      }
      for (Problem problem : found) {
        problems
            .computeIfAbsent(problem.kind, ignored -> new ArrayList<>())
            .add(new Example(problem.detail, scenario.describe(), fullSeed));
      }
    }
    if (problems.isEmpty()) {
      return;
    }
    int total = problems.values().stream().mapToInt(List::size).sum();
    StringBuilder message =
        new StringBuilder()
            .append(total)
            .append(" problem(s) of ")
            .append(problems.size())
            .append(" kind(s) in ")
            .append(failingScenarios)
            .append(" of ")
            .append(scenarios)
            .append(" scenario(s), ")
            .append(skipped)
            .append(" more skipped as known defects");
    for (Map.Entry<String, List<Example>> entry : problems.entrySet()) {
      List<Example> ofKind = entry.getValue();
      message
          .append("\n\n== ")
          .append(ofKind.size())
          .append(" x [")
          .append(entry.getKey())
          .append("], seeds ")
          .append(
              ofKind.stream()
                  .map(example -> String.valueOf(example.seed))
                  .limit(8)
                  .collect(Collectors.joining(",")));
      // one example per kind is enough to reproduce; a single-seed rerun shows everything
      int shown = ONLY_SEED >= 0 ? ofKind.size() : 1;
      for (Example example : ofKind.subList(0, shown)) {
        message.append("\n").append(example.detail).append('\n').append(example.scenario);
      }
    }
    fail(message.toString());
  }

  /** A problem together with the scenario that showed it. */
  private static final class Example {
    final String detail;
    final String scenario;
    final long seed;

    Example(String detail, String scenario, long seed) {
      this.detail = detail;
      // a single-seed rerun is a debugging session: keep the whole scenario
      this.scenario = ONLY_SEED >= 0 ? scenario : shorten(scenario);
      this.seed = seed;
    }
  }

  private static String shorten(String text) {
    return text.length() <= 2600 ? text : text.substring(0, 2600) + "\n  ...(truncated)";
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
