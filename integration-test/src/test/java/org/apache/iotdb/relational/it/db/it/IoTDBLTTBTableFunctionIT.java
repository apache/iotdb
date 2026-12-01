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

package org.apache.iotdb.relational.it.db.it;

import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;

import org.apache.ratis.thirdparty.com.google.gson.JsonObject;
import org.apache.ratis.thirdparty.com.google.gson.JsonParser;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.StringJoiner;

import static org.apache.iotdb.db.it.utils.TestUtils.tableAssertTestFail;
import static org.apache.iotdb.db.it.utils.TestUtils.tableResultSetEqualTest;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class, TableClusterIT.class})
public class IoTDBLTTBTableFunctionIT {

  private static final String DATABASE_NAME = "lttb";

  @BeforeClass
  public static void setUp() throws Exception {
    // Four data region groups per database, so a partition can be split across regions and a
    // per-fragment LTTB or an unordered merge would produce visibly wrong results.
    //
    // The IT DataNode gives query operators about 16 MB. LTTB reserves its budget twice and the
    // sort above an ORDER BY reserves its own buffer, so the defaults (about 2 MB and 8 MB) make
    // one query take about 12 MB. A finished fragment keeps that reservation for about a second,
    // and the next query is then rejected with error 719. These tables hold a few dozen points.
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setDataRegionGroupExtensionPolicy("CUSTOM")
        .setDefaultDataRegionGroupNumPerDatabase(4)
        .setLttbBufferSize(256 * 1024L)
        .setSortBufferSize(128 * 1024L);
    EnvFactory.getEnv().initClusterEnvironment();
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE " + DATABASE_NAME);
      statement.execute("USE " + DATABASE_NAME);
      statement.execute(
          "CREATE TABLE metrics(device STRING TAG, s1 DOUBLE FIELD, s2 DOUBLE FIELD)");
      statement.execute(
          "INSERT INTO metrics(time, device, s1, s2) VALUES "
              + "(0, 'd1', 0.0, 0.0),"
              + "(1, 'd1', 1.0, 0.0),"
              + "(2, 'd1', 8.0, null),"
              + "(3, 'd1', 2.0, 9.0),"
              + "(4, 'd1', 0.0, 1.0),"
              + "(5, 'd1', 0.0, 0.0),"
              + "(0, 'd2', 0.0, 0.0),"
              + "(1, 'd2', null, null)");
      statement.execute(
          "CREATE TABLE sparse(device STRING TAG, value DOUBLE FIELD, marker INT32 FIELD)");
      statement.execute(
          "INSERT INTO sparse(time, device, value, marker) VALUES "
              + "(0, 'd1', 0.0, 1), (1, 'd1', 1.0, 1), (2, 'd1', 2.0, 1),"
              + "(3, 'd1', null, 1), (4, 'd1', null, 1), (5, 'd1', null, 1),"
              + "(6, 'd1', 0.0, 1), (7, 'd1', 0.0, 1), (8, 'd1', 0.0, 1)");
      statement.execute(
          "CREATE TABLE observations(observed_at TIMESTAMP FIELD, value INT32 FIELD)");
      statement.execute(
          "INSERT INTO observations(time, observed_at, value) VALUES "
              + "(1, 1970-01-01T00:00:00.000+00:00, 10), (2, null, 20)");
      // Two devices share one site tag; both write t = 0 so the partition has a duplicate
      // timestamp.
      statement.execute("CREATE TABLE shared(site STRING TAG, device STRING TAG, s1 DOUBLE FIELD)");
      statement.execute(
          "INSERT INTO shared(time, site, device, s1) VALUES "
              + "(0, 'a', 'x1', 1.0), (1, 'a', 'x1', 2.0), (0, 'a', 'x2', 3.0), (1, 'a', 'x2', 4.0)");
      statement.execute("CREATE TABLE integral_values(device STRING TAG, value INT64 FIELD)");
      long baseline = 1L << 60;
      long[] deltas = {0, 1, 8, 2, 0, 0};
      for (int i = 0; i < deltas.length; i++) {
        statement.execute(
            "INSERT INTO integral_values(time, device, value) VALUES ("
                + i
                + ", 'd1', "
                + (baseline + deltas[i])
                + ")");
      }
      // Two partitions ('p' and 'q'), eight devices each, interleaved timestamps: the devices of
      // one
      // partition carry disjoint time ranges, so the partition is ordered once the rows are merged
      // and a fragment-local sample would return one sample per region.
      statement.execute(
          "CREATE TABLE regions(part STRING TAG, device STRING TAG, s1 DOUBLE FIELD)");
      for (int device = 0; device < 8; device++) {
        for (int row = 0; row < 4; row++) {
          long time = device * 4L + row;
          statement.execute(
              "INSERT INTO regions(time, part, device, s1) VALUES ("
                  + time
                  + ", 'p', 'p"
                  + device
                  + "', "
                  + (time % 7)
                  + ".0)");
          statement.execute(
              "INSERT INTO regions(time, part, device, s1) VALUES ("
                  + time
                  + ", 'q', 'q"
                  + device
                  + "', "
                  + (time % 5)
                  + ".0)");
        }
      }
      statement.execute("FLUSH");
    } catch (Exception e) {
      fail("insertData failed: " + e.getMessage());
    }
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testSinglePointInHighlyOverlappingTimeWindows() {
    tableResultSetEqualTest(
        "SELECT CAST(window_start AS INT64) AS start_ms, CAST(window_end AS INT64) AS end_ms, "
            + "CAST(s1_time AS INT64) AS sample_ms, s1 FROM LTTB("
            + "DATA => (SELECT time, s1 FROM metrics WHERE device = 'd1' AND time = 0) "
            + "ORDER BY time, TIMECOL => 'time', SIZE => 1h, SLIDE => 10ms)",
        new String[] {"start_ms", "end_ms", "sample_ms", "s1"},
        new String[] {"-3599990,10,0,0.0,"},
        DATABASE_NAME);
  }

  @Test
  public void testSparseTailInOverlappingCountWindows() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      statement.execute("CREATE TABLE sparse_tail(a DOUBLE FIELD, b DOUBLE FIELD)");
      StringJoiner values = new StringJoiner(",");
      for (int t = 0; t < 1000; t++) {
        values.add("(" + t + "," + (t < 2 ? Integer.toString(t) : "NULL") + "," + t + ")");
      }
      statement.execute("INSERT INTO sparse_tail(time, a, b) VALUES " + values);
    }
    tableResultSetEqualTest(
        "SELECT count(*) AS rows_sampled, count(a) AS a_points, count(b) AS b_points, "
            + "max(a_time) AS last_a FROM LTTB(DATA => sparse_tail ORDER BY time, "
            + "TIMECOL => 'time', SIZE => 3, SLIDE => 2)",
        new String[] {"rows_sampled", "a_points", "b_points", "last_a"},
        new String[] {"502,2,502,1970-01-01T00:00:00.001Z,"},
        DATABASE_NAME);
  }

  @Test
  public void testPartitionedSamplingAfterHashAggregation() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      statement.execute(
          "CREATE TABLE hash_input(part INT32 FIELD, seq INT32 FIELD, value INT32 FIELD)");
      // One device and time partition. Each group is distinct, and neither FIELD is a scan key.
      // The two 1,000-row blocks from hash aggregation both contain interleaved partition keys.
      StringJoiner values = new StringJoiner(",");
      for (int t = 0; t < 2000; t++) {
        int part = t % 3 == 0 ? 1 : 0;
        int value = 0;
        if (t == 499 || t == 501) {
          value = 9;
        } else if (t == 1499 || t == 1500) {
          value = -9;
        }
        values.add("(" + t + "," + part + "," + t + "," + value + ")");
      }
      statement.execute("INSERT INTO hash_input(time, part, seq, value) VALUES " + values);
    }
    String aggregated =
        "SELECT part, seq, max(time) AS tm, max(value) AS v FROM hash_input "
            + "GROUP BY part, seq";
    // Each window partition contains one row. Adding row_number preserves every (tm, v) point.
    String ranked =
        "SELECT part, tm, v, row_number() OVER (PARTITION BY part, seq, v ORDER BY tm) "
            + "AS rn FROM ("
            + aggregated
            + ")";
    for (String input : new String[] {"SELECT part, tm, v FROM (" + aggregated + ")", ranked}) {
      tableResultSetEqualTest(
          "SELECT part, CAST(v_time AS INT64) AS sample_ms, v FROM LTTB(DATA => ("
              + input
              + ") PARTITION BY part ORDER BY tm, TIMECOL => 'tm', N => 4) ORDER BY part, sample_ms",
          new String[] {"part", "sample_ms", "v"},
          new String[] {
            "0,1,0,", "0,499,9,", "0,1499,-9,", "0,1999,0,",
            "1,0,0,", "1,501,9,", "1,1500,-9,", "1,1998,0,"
          },
          DATABASE_NAME);
    }
    tableResultSetEqualTest(
        "SELECT part, count(*) AS samples FROM SAMPLE(DATA => ("
            + ranked
            + ") PARTITION BY part ORDER BY tm, N => 4) GROUP BY part ORDER BY part",
        new String[] {"part", "samples"},
        new String[] {"0,4,", "1,4,"},
        DATABASE_NAME);
  }

  @Test
  public void testTargetCountPreservesEndpointsAndAlignsColumns() {
    tableResultSetEqualTest(
        "SELECT * FROM LTTB(DATA => metrics PARTITION BY metrics.device ORDER BY metrics.time, "
            + "TIMECOL => 'time', N => 3) ORDER BY device, s1_time",
        new String[] {"window_index", "device", "s1_time", "s1", "s2_time", "s2"},
        new String[] {
          "0,d1,1970-01-01T00:00:00.000Z,0.0,1970-01-01T00:00:00.000Z,0.0,",
          "0,d1,1970-01-01T00:00:00.002Z,8.0,1970-01-01T00:00:00.003Z,9.0,",
          "0,d1,1970-01-01T00:00:00.005Z,0.0,1970-01-01T00:00:00.005Z,0.0,",
          "0,d2,1970-01-01T00:00:00.000Z,0.0,1970-01-01T00:00:00.000Z,0.0,"
        },
        DATABASE_NAME);
  }

  @Test
  public void testTargetCountPadsShorterParticipantColumns() {
    tableResultSetEqualTest(
        "SELECT * FROM LTTB(DATA => (SELECT time, s1, "
            + "CASE WHEN time = 3 THEN s2 END AS sparse_value, CAST(NULL AS DOUBLE) AS empty_value "
            + "FROM metrics WHERE device = 'd1' AND time <= 3) ORDER BY time, "
            + "TIMECOL => 'time', N => 3) ORDER BY s1_time",
        new String[] {
          "window_index",
          "s1_time",
          "s1",
          "sparse_value_time",
          "sparse_value",
          "empty_value_time",
          "empty_value"
        },
        new String[] {
          "0,1970-01-01T00:00:00.000Z,0.0,1970-01-01T00:00:00.003Z,9.0,null,null,",
          "0,1970-01-01T00:00:00.002Z,8.0,null,null,null,null,",
          "0,1970-01-01T00:00:00.003Z,2.0,null,null,null,null,"
        },
        DATABASE_NAME);
  }

  @Test
  public void testCountWindowAndTimeWindowOutput() {
    tableResultSetEqualTest(
        "SELECT * FROM LTTB(DATA => (SELECT time, device, s1 FROM metrics WHERE device = 'd1') "
            + "PARTITION BY device ORDER BY time, TIMECOL => 'time', SIZE => 2) "
            + "ORDER BY window_index",
        new String[] {"window_index", "device", "s1_time", "s1"},
        new String[] {
          "0,d1,1970-01-01T00:00:00.000Z,0.0,",
          "0,d1,1970-01-01T00:00:00.001Z,1.0,",
          "1,d1,1970-01-01T00:00:00.002Z,8.0,",
          "2,d1,1970-01-01T00:00:00.004Z,0.0,",
          "2,d1,1970-01-01T00:00:00.005Z,0.0,"
        },
        DATABASE_NAME);

    tableResultSetEqualTest(
        "SELECT * FROM LTTB(DATA => (SELECT time, device, s1 FROM metrics WHERE device = 'd1') "
            + "PARTITION BY device ORDER BY time, TIMECOL => 'time', SIZE => 2ms, "
            + "ORIGIN => 1970-01-01T00:00:00.000+00:00) ORDER BY window_start",
        new String[] {"window_start", "window_end", "device", "s1_time", "s1"},
        new String[] {
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.002Z,d1,1970-01-01T00:00:00.000Z,0.0,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.002Z,d1,1970-01-01T00:00:00.001Z,1.0,",
          "1970-01-01T00:00:00.002Z,1970-01-01T00:00:00.004Z,d1,1970-01-01T00:00:00.002Z,8.0,",
          "1970-01-01T00:00:00.004Z,1970-01-01T00:00:00.006Z,d1,1970-01-01T00:00:00.004Z,0.0,",
          "1970-01-01T00:00:00.004Z,1970-01-01T00:00:00.006Z,d1,1970-01-01T00:00:00.005Z,0.0,"
        },
        DATABASE_NAME);
  }

  @Test
  public void testDuplicateTimestampsAreRejectedWith701() {
    // the same six d1 rows twice: (0, 1, 2, 3, 4, 5) each occurs twice in one partition
    String duplicated =
        "SELECT * FROM LTTB(DATA => (SELECT time, device, s1 FROM metrics WHERE device = 'd1' "
            + "UNION ALL SELECT time, device, s1 FROM metrics WHERE device = 'd1') "
            + "PARTITION BY device ORDER BY time, TIMECOL => 'time', ";
    String expected =
        "701: LTTB does not support duplicate timestamps, but timestamp 0 appears more than once"
            + " in the same partition.";

    tableAssertTestFail(duplicated + "N => 3)", expected, DATABASE_NAME);
    tableAssertTestFail(duplicated + "SIZE => 2)", expected, DATABASE_NAME);
    tableAssertTestFail(
        duplicated + "SIZE => 2ms, ORIGIN => 1970-01-01T00:00:00.000+00:00)",
        expected,
        DATABASE_NAME);
  }

  @Test
  public void testNullableTimeColumn() {
    String query = "SELECT * FROM LTTB(DATA => (SELECT observed_at, value FROM observations";
    String args = ") ORDER BY observed_at, TIMECOL => 'observed_at', ";
    for (String mode : new String[] {"N => 3", "SIZE => 2", "SIZE => 2ms"}) {
      tableAssertTestFail(
          query + args + mode + ")", "701: Time column should never be null", DATABASE_NAME);
    }
    tableResultSetEqualTest(
        query + " WHERE observed_at IS NOT NULL" + args + "N => 3)",
        new String[] {"window_index", "value_time", "value"},
        new String[] {"0,1970-01-01T00:00:00.000Z,10,"},
        DATABASE_NAME);
  }

  @Test
  public void testDuplicateTimestampsInDifferentPartitionsRemainValid() {
    // each partition is unique on its own, so the query must succeed and keep both rows
    tableResultSetEqualTest(
        "SELECT * FROM LTTB(DATA => (SELECT time, device, s1 FROM metrics "
            + "WHERE time = 0 AND (device = 'd1' OR device = 'd2')) "
            + "PARTITION BY device ORDER BY time, TIMECOL => 'time', N => 3) "
            + "ORDER BY device",
        new String[] {"window_index", "device", "s1_time", "s1"},
        new String[] {
          "0,d1,1970-01-01T00:00:00.000Z,0.0,", "0,d2,1970-01-01T00:00:00.000Z,0.0,",
        },
        DATABASE_NAME);
  }

  @Test
  public void testWindowSkipsNullBucketForLookahead() {
    String data =
        "DATA => (SELECT time, device, value FROM sparse) PARTITION BY device ORDER BY time, TIMECOL => 'time', ";
    tableResultSetEqualTest(
        "SELECT * FROM LTTB(" + data + "SIZE => 3) ORDER BY window_index",
        new String[] {"window_index", "device", "value_time", "value"},
        new String[] {
          "0,d1,1970-01-01T00:00:00.000Z,0.0,",
          "0,d1,1970-01-01T00:00:00.002Z,2.0,",
          "2,d1,1970-01-01T00:00:00.006Z,0.0,",
          "2,d1,1970-01-01T00:00:00.008Z,0.0,"
        },
        DATABASE_NAME);
    tableResultSetEqualTest(
        "SELECT * FROM LTTB(" + data + "SIZE => 3ms) ORDER BY window_start",
        new String[] {"window_start", "window_end", "device", "value_time", "value"},
        new String[] {
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.003Z,d1,1970-01-01T00:00:00.000Z,0.0,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.003Z,d1,1970-01-01T00:00:00.002Z,2.0,",
          "1970-01-01T00:00:00.006Z,1970-01-01T00:00:00.009Z,d1,1970-01-01T00:00:00.006Z,0.0,",
          "1970-01-01T00:00:00.006Z,1970-01-01T00:00:00.009Z,d1,1970-01-01T00:00:00.008Z,0.0,"
        },
        DATABASE_NAME);
  }

  @Test
  public void testNonFiniteValuesAreKeptInShortSeries() {
    // three non-NULL input points whose values are NaN/Infinity for N => 3
    String nonFinite =
        "SELECT * FROM LTTB(DATA => (SELECT time, device, s1 / 0.0 AS s1 FROM metrics "
            + "WHERE device = 'd1' AND time <= 2) "
            + "PARTITION BY device ORDER BY time, TIMECOL => 'time', ";

    tableResultSetEqualTest(
        nonFinite + "N => 3) ORDER BY s1_time",
        new String[] {"window_index", "device", "s1_time", "s1"},
        new String[] {
          "0,d1,1970-01-01T00:00:00.000Z,NaN,",
          "0,d1,1970-01-01T00:00:00.001Z,Infinity,",
          "0,d1,1970-01-01T00:00:00.002Z,Infinity,",
        },
        DATABASE_NAME);
  }

  @Test
  public void testInt64SamplingPreservesSmallPeaksAtLargeBaselines() {
    String prefix =
        "SELECT * FROM LTTB(DATA => integral_values PARTITION BY device ORDER BY time, "
            + "TIMECOL => 'time', ";
    tableResultSetEqualTest(
        prefix + "N => 3) ORDER BY value_time",
        new String[] {"window_index", "device", "value_time", "value"},
        new String[] {
          "0,d1,1970-01-01T00:00:00.000Z,1152921504606846976,",
          "0,d1,1970-01-01T00:00:00.002Z,1152921504606846984,",
          "0,d1,1970-01-01T00:00:00.005Z,1152921504606846976,"
        },
        DATABASE_NAME);
    tableResultSetEqualTest(
        prefix + "SIZE => 2) ORDER BY window_index",
        new String[] {"window_index", "device", "value_time", "value"},
        new String[] {
          "0,d1,1970-01-01T00:00:00.000Z,1152921504606846976,",
          "0,d1,1970-01-01T00:00:00.001Z,1152921504606846977,",
          "1,d1,1970-01-01T00:00:00.002Z,1152921504606846984,",
          "2,d1,1970-01-01T00:00:00.004Z,1152921504606846976,",
          "2,d1,1970-01-01T00:00:00.005Z,1152921504606846976,"
        },
        DATABASE_NAME);
  }

  @Test
  public void testSlideSmallerThanSizeKeepsOneAnchorChain() {
    // SIZE => 2, SLIDE => 1: overlapping count windows. F(t0) is reported by the first window and
    // L(t5) by the last one, and the windows in between continue the same anchor chain.
    String data =
        "DATA => (SELECT time, device, s1 FROM metrics WHERE device = 'd1') "
            + "PARTITION BY device ORDER BY time, TIMECOL => 'time', ";
    tableResultSetEqualTest(
        "SELECT * FROM LTTB(" + data + "SIZE => 2, SLIDE => 1) ORDER BY window_index, s1_time",
        new String[] {"window_index", "device", "s1_time", "s1"},
        new String[] {
          "0,d1,1970-01-01T00:00:00.000Z,0.0,",
          "0,d1,1970-01-01T00:00:00.001Z,1.0,",
          "1,d1,1970-01-01T00:00:00.002Z,8.0,",
          "2,d1,1970-01-01T00:00:00.003Z,2.0,",
          "3,d1,1970-01-01T00:00:00.003Z,2.0,",
          "4,d1,1970-01-01T00:00:00.004Z,0.0,",
          "5,d1,1970-01-01T00:00:00.005Z,0.0,"
        },
        DATABASE_NAME);
    // The time-window form with SLIDE < SIZE starts a window one slide before the first point.
    tableResultSetEqualTest(
        "SELECT * FROM LTTB(" + data + "SIZE => 2ms, SLIDE => 1ms) ORDER BY window_start, s1_time",
        new String[] {"window_start", "window_end", "device", "s1_time", "s1"},
        new String[] {
          "1969-12-31T23:59:59.999Z,1970-01-01T00:00:00.001Z,d1,1970-01-01T00:00:00.000Z,0.0,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.002Z,d1,1970-01-01T00:00:00.001Z,1.0,",
          "1970-01-01T00:00:00.001Z,1970-01-01T00:00:00.003Z,d1,1970-01-01T00:00:00.002Z,8.0,",
          "1970-01-01T00:00:00.002Z,1970-01-01T00:00:00.004Z,d1,1970-01-01T00:00:00.003Z,2.0,",
          "1970-01-01T00:00:00.003Z,1970-01-01T00:00:00.005Z,d1,1970-01-01T00:00:00.003Z,2.0,",
          "1970-01-01T00:00:00.004Z,1970-01-01T00:00:00.006Z,d1,1970-01-01T00:00:00.004Z,0.0,",
          "1970-01-01T00:00:00.005Z,1970-01-01T00:00:00.007Z,d1,1970-01-01T00:00:00.005Z,0.0,"
        },
        DATABASE_NAME);
  }

  @Test
  public void testSlideLargerThanSizeSkipsTheGap() {
    // SIZE => 1, SLIDE => 2 keeps only the windows that receive a row: [0,1), [2,3), [4,5).
    String data =
        "DATA => (SELECT time, device, s1 FROM metrics WHERE device = 'd1') "
            + "PARTITION BY device ORDER BY time, TIMECOL => 'time', ";
    tableResultSetEqualTest(
        "SELECT * FROM LTTB(" + data + "SIZE => 1, SLIDE => 2) ORDER BY window_index, s1_time",
        new String[] {"window_index", "device", "s1_time", "s1"},
        new String[] {
          "0,d1,1970-01-01T00:00:00.000Z,0.0,",
          "1,d1,1970-01-01T00:00:00.002Z,8.0,",
          "2,d1,1970-01-01T00:00:00.004Z,0.0,"
        },
        DATABASE_NAME);
  }

  @Test
  public void testTimeWindowWithUnalignedOriginShiftsBoundaries() {
    String data =
        "DATA => (SELECT time, device, s1 FROM metrics WHERE device = 'd1') "
            + "PARTITION BY device ORDER BY time, TIMECOL => 'time', ";
    tableResultSetEqualTest(
        "SELECT * FROM LTTB("
            + data
            + "SIZE => 2ms, ORIGIN => 1970-01-01T00:00:00.001+00:00) "
            + "ORDER BY window_start, s1_time",
        new String[] {"window_start", "window_end", "device", "s1_time", "s1"},
        new String[] {
          "1969-12-31T23:59:59.999Z,1970-01-01T00:00:00.001Z,d1,1970-01-01T00:00:00.000Z,0.0,",
          "1970-01-01T00:00:00.001Z,1970-01-01T00:00:00.003Z,d1,1970-01-01T00:00:00.002Z,8.0,",
          "1970-01-01T00:00:00.003Z,1970-01-01T00:00:00.005Z,d1,1970-01-01T00:00:00.003Z,2.0,",
          "1970-01-01T00:00:00.005Z,1970-01-01T00:00:00.007Z,d1,1970-01-01T00:00:00.005Z,0.0,"
        },
        DATABASE_NAME);
  }

  @Test
  public void testInvalidTimeColumnIsRejected() {
    tableAssertTestFail(
        "SELECT * FROM LTTB(DATA => metrics PARTITION BY device ORDER BY time, "
            + "TIMECOL => 's1', N => 3)",
        "701: The type of the column [s1] is not as expected.",
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM LTTB(DATA => metrics PARTITION BY device ORDER BY time, "
            + "TIMECOL => 'missing', N => 3)",
        "701: Required column [missing] not found in the source table argument.",
        DATABASE_NAME);
  }

  @Test
  public void testDuplicateTimestampsAcrossDevicesInOnePartitionAreRejected() {
    // Both devices are tagged 'shared', so PARTITION BY site puts t = 0 of each device into one
    // partition and the duplicate check has to reject it.
    tableAssertTestFail(
        "SELECT * FROM LTTB(DATA => (SELECT time, site, s1 FROM shared ORDER BY time) "
            + "PARTITION BY site ORDER BY time, TIMECOL => 'time', N => 3)",
        "701: LTTB does not support duplicate timestamps, but timestamp 0 appears more than once"
            + " in the same partition.",
        DATABASE_NAME);
  }

  @Test
  public void testDuplicateTimestampsAcrossDistributedFragmentsAreRejected() throws SQLException {
    try (Connection connection =
            EnvFactory.getEnv()
                .getConnection(
                    EnvFactory.getEnv().getDataNodeWrapper(0),
                    SessionConfig.DEFAULT_USER,
                    SessionConfig.DEFAULT_PASSWORD,
                    BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      statement.execute(
          "CREATE TABLE frag_dup(part STRING TAG, device STRING TAG, s1 DOUBLE FIELD)");
      // The probe rows have unique timestamps in the same time partition as the duplicate pair.
      // EXPLAIN identifies each device's actual DataRegion even when all regions use one node.
      int firstRegion = -1;
      int otherDevice = -1;
      for (int device = 0; device < 32; device++) {
        statement.execute(
            "INSERT INTO frag_dup(time, part, device, s1) VALUES ("
                + (device + 1)
                + ", 'p', 'f"
                + device
                + "', 1.0)");
        int region = fragDupDeviceRegion(statement, device);
        if (device == 0) {
          firstRegion = region;
        } else if (region != firstRegion) {
          otherDevice = device;
          break;
        }
      }
      assertTrue("Expected frag_dup devices in two different DataRegions", otherDevice > 0);
      statement.execute(
          "INSERT INTO frag_dup(time, part, device, s1) VALUES (0, 'p', 'f0', 1.0), (0, 'p', 'f"
              + otherDevice
              + "', 2.0)");
    }
    String expected =
        "701: LTTB does not support duplicate timestamps, but timestamp 0 appears more than once"
            + " in the same partition.";
    String[] inputs = {
      "(SELECT time, part, s1 FROM frag_dup)",
      "(SELECT time, part, s1, "
          + "row_number() OVER (PARTITION BY part, device ORDER BY time) AS rn FROM frag_dup)",
      "(SELECT time, part, s1 FROM SESSION(DATA => frag_dup PARTITION BY (part, device) "
          + "ORDER BY time, TIMECOL => 'time', GAP => 1m))"
    };
    for (String input : inputs) {
      String prefix =
          "SELECT * FROM LTTB(DATA => "
              + input
              + " PARTITION BY part ORDER BY time, TIMECOL => 'time', ";
      tableAssertTestFail(prefix + "N => 3)", expected, DATABASE_NAME);
      tableAssertTestFail(prefix + "SIZE => 3)", expected, DATABASE_NAME);
      tableAssertTestFail(
          prefix + "SIZE => 2ms, ORIGIN => 1970-01-01T00:00:00.000+00:00)",
          expected,
          DATABASE_NAME);
    }
  }

  private static int fragDupDeviceRegion(Statement statement, int device) throws SQLException {
    try (ResultSet rs =
        statement.executeQuery(
            "EXPLAIN (FORMAT JSON) SELECT time, s1 FROM frag_dup WHERE part = 'p' AND device = 'f"
                + device
                + "'")) {
      assertTrue(rs.next());
      JsonObject node = JsonParser.parseString(rs.getString(1)).getAsJsonObject();
      while (node.has("children") && node.getAsJsonArray("children").size() > 0) {
        assertEquals(
            "Expected a single scan for one device", 1, node.getAsJsonArray("children").size());
        node = node.getAsJsonArray("children").get(0).getAsJsonObject();
      }
      return node.getAsJsonObject("properties").get("RegionId").getAsInt();
    }
  }

  /**
   * A partitioned GroupNode does not make a partition complete within one branch, so LTTB has to
   * run once over the partitions merged in order. With four data region groups and a partition
   * whose devices carry disjoint time ranges, all three inputs must agree. {@code N => 1000}
   * returns every point, so it checks that each partition receives exactly its rows; {@code N => 8}
   * samples, so it also catches an LTTB that runs once per region.
   */
  @Test
  public void testNonDirectScanInputsMatchTheDirectScan() throws SQLException {
    for (int n : new int[] {1000, 8}) {
      String rest =
          " PARTITION BY part ORDER BY time, TIMECOL => 'time', N => "
              + n
              + ") ORDER BY part, s1_time";
      String direct =
          "SELECT window_index, part, s1_time, s1 FROM LTTB("
              + "DATA => (SELECT time, part, s1 FROM regions)"
              + rest;
      String windowFunctionInput =
          "SELECT window_index, part, s1_time, s1 FROM LTTB("
              + "DATA => (SELECT time, part, s1, "
              + "row_number() OVER (PARTITION BY part, device ORDER BY time) AS rn FROM regions)"
              + rest;
      String sessionInput =
          "SELECT window_index, part, s1_time, s1 FROM LTTB("
              + "DATA => (SELECT time, part, s1 FROM SESSION("
              + "DATA => regions PARTITION BY (part, device) ORDER BY time, TIMECOL => 'time', "
              + "GAP => 1m))"
              + rest;

      List<String> expected = queryRows(direct);
      // 2 partitions of 32 points each: all of them for N => 1000, 8 each for N => 8.
      assertEquals(n == 1000 ? 64 : 16, expected.size());
      assertEquals(expected, queryRows(windowFunctionInput));
      assertEquals(expected, queryRows(sessionInput));
    }
  }

  private static List<String> queryRows(String sql) throws SQLException {
    List<String> rows = new ArrayList<>();
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      try (ResultSet resultSet = statement.executeQuery(sql)) {
        int columnCount = resultSet.getMetaData().getColumnCount();
        while (resultSet.next()) {
          StringBuilder row = new StringBuilder();
          for (int i = 1; i <= columnCount; i++) {
            row.append(resultSet.getString(i)).append('|');
          }
          rows.add(row.toString());
        }
      }
    }
    return rows;
  }

  @Test
  public void testInvalidParameterCombinations() {
    String prefix =
        "SELECT * FROM LTTB(DATA => metrics PARTITION BY device ORDER BY time, TIMECOL => 'time', ";
    tableAssertTestFail(
        "SELECT * FROM LTTB(DATA => metrics PARTITION BY device ORDER BY time, TIMECOL => 'time')",
        "701: Exactly one of the N and SIZE arguments must be specified for LTTB.",
        DATABASE_NAME);
    tableAssertTestFail(
        prefix + "N => 3, SIZE => 2)",
        "701: Exactly one of the N and SIZE arguments must be specified for LTTB.",
        DATABASE_NAME);
    tableAssertTestFail(
        prefix + "N => 2)", "701: The N argument of LTTB must be at least 3.", DATABASE_NAME);
    tableAssertTestFail(
        prefix + "N => 3, SLIDE => 2)",
        "701: The N argument of LTTB cannot be combined with the SLIDE or ORIGIN arguments.",
        DATABASE_NAME);
    tableAssertTestFail(
        prefix + "SIZE => 2, ORIGIN => 1970-01-01T00:00:00.000+00:00)",
        "701: The ORIGIN argument is only supported in time window mode.",
        DATABASE_NAME);
  }
}
