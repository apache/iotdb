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

package org.apache.iotdb.db.it.query;

import org.apache.iotdb.isession.ISession;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.config.MppCommonConfig;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.jdbc.Config;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.rpc.UrlUtils;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.apache.iotdb.db.it.utils.TestUtils.executeNonQuery;
import static org.apache.iotdb.db.it.utils.TestUtils.prepareData;
import static org.apache.iotdb.db.it.utils.TestUtils.resultSetEqualTest;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * End-to-end regression ITs reproducing the 8 production-reachable scan defects (D1, D3, D4, D5,
 * D7, D9, D10, D11) and altered-column predicate pushdown. Each test asserts the correct SQL
 * result.
 */
@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class, ClusterIT.class})
public class IoTDBSeriesScanDefectIT {

  private static final int BLOCKER_ROW_COUNT = 8_000;
  private static final int BLOCKER_STRING_LENGTH = 256;
  private static final long FLUSH_STATE_POLL_TIMEOUT_MS = 15_000L;
  private static final long FLUSH_STATE_POLL_INTERVAL_MS = 20L;

  @BeforeClass
  public static void setUp() {
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setEnableSeqSpaceCompaction(false)
        .setEnableUnseqSpaceCompaction(false)
        .setEnableCrossSpaceCompaction(false)
        .setMaxNumberOfPointsInPage(3)
        .setMemtableSizeThreshold(64L * 1024 * 1024)
        .setDataRegionGroupExtensionPolicy("CUSTOM")
        .setDefaultDataRegionGroupNumPerDatabase(1);
    if (EnvFactory.getEnv().getConfig().getDataNodeCommonConfig() instanceof MppCommonConfig) {
      Properties properties = new Properties();
      properties.setProperty("flush_thread_count", "1");
      properties.setProperty("enable_timed_flush_seq_memtable", "false");
      properties.setProperty("enable_timed_flush_unseq_memtable", "false");
      // Keep only CORE metrics (including FlushManager queue gauges) so synchronous scrapes never
      // invoke IMPORTANT/NORMAL OS disk/net collectors (PowerShell/netstat on Windows).
      properties.setProperty("dn_metric_level", "CORE");
      // Read live FlushManager queue gauges instead of a cached Prometheus snapshot.
      properties.setProperty("prometheus_reporter_async_update", "false");
      ((MppCommonConfig) EnvFactory.getEnv().getConfig().getDataNodeCommonConfig())
          .updateProperties(properties);
    }
    EnvFactory.getEnv()
        .getConfig()
        .getDataNodeConfig()
        .setMetricReporterType(Collections.singletonList("PROMETHEUS"))
        .setMetricPrometheusReporterAsyncUpdate(false);
    EnvFactory.getEnv().initClusterEnvironment();
  }

  @AfterClass
  public static void tearDown() {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  /**
   * D1a: Value-column deletion applied to a flushing unseq memtable must take effect when that
   * memtable is merged with an overlapping closed seq file via PriorityMergeReader.
   */
  @Test
  public void testD1aValueDeletionOfFlushingMemoryTableIsAppliedWhenMerged() throws Exception {
    prepareData(
        new String[] {
          "CREATE DATABASE root.d1a",
          "CREATE ALIGNED TIMESERIES root.d1a.d1(s0 INT64, s1 INT64)",
          "CREATE TIMESERIES root.d1a.blocker.s0 WITH DATATYPE=TEXT, ENCODING=PLAIN, COMPRESSOR=LZMA2",
          // Closed seq file [2, 3]; s1 keeps the file alive after s0 is deleted on [1, 2]
          "INSERT INTO root.d1a.d1(time, s0, s1) ALIGNED VALUES (2, 200, 99), (3, 300, 300)",
          "FLUSH root.d1a",
          // Unseq memtable [1, 2] overlapping closed seq file at timestamp 2
          "INSERT INTO root.d1a.d1(time, s0, s1) ALIGNED VALUES (1, 10, 1), (2, 20, 2)"
        });
    // Populate seq memtable on blocker so FLUSH root.d1a TRUE occupies the sole flush thread
    insertBlockerData("root.d1a.blocker", 1, BLOCKER_ROW_COUNT);

    runDeleteAndQueryWhileFlushing(
        "root.d1a",
        "FLUSH root.d1a TRUE",
        "FLUSH root.d1a FALSE",
        "DELETE FROM root.d1a.d1.s0 WHERE time >= 1 AND time <= 2",
        "SELECT s0, s1 FROM root.d1a.d1 WHERE time <= 2",
        "Time,root.d1a.d1.s0,root.d1a.d1.s1,",
        new String[] {"1,null,1,", "2,null,2,"});
  }

  /**
   * D1b: Value-column deletion applied to a flushing memtable containing two non-overlapping sorted
   * TVLists (OrderedMultiAlignedTVListIterator) must take effect.
   */
  @Test
  public void testD1bValueDeletionOfMemoryTableIsAppliedWithTwoTVLists() throws Exception {
    prepareData(
        new String[] {
          "CREATE DATABASE root.d1b",
          "CREATE ALIGNED TIMESERIES root.d1b.d1(s0 INT64, s1 INT64)",
          "CREATE TIMESERIES root.d1b.blocker.s0 WITH DATATYPE=TEXT, ENCODING=PLAIN, COMPRESSOR=LZMA2",
          // Seed blocker seq file at high timestamp so the large blocker write lands in UNSEQ
          "INSERT INTO root.d1b.blocker(time, s0) VALUES (1000000, 'seed')",
          "FLUSH root.d1b"
        });
    try {
      executeSql("SET CONFIGURATION \"tvlist_sort_threshold\"=\"1\"");
      // Two separate inserts force two non-overlapping sorted TVLists in d1's seq memtable
      prepareData(
          new String[] {
            "INSERT INTO root.d1b.d1(time, s0, s1) ALIGNED VALUES (1, 10, 1)",
            "INSERT INTO root.d1b.d1(time, s0, s1) ALIGNED VALUES (2, 20, 2)"
          });
      executeSql("SET CONFIGURATION \"tvlist_sort_threshold\"=\"0\"");

      // Populate unseq memtable on blocker right before launching FLUSH root.d1b FALSE
      insertBlockerData("root.d1b.blocker", 1, BLOCKER_ROW_COUNT);

      runDeleteAndQueryWhileFlushing(
          "root.d1b",
          "FLUSH root.d1b FALSE",
          "FLUSH root.d1b TRUE",
          "DELETE FROM root.d1b.d1.s0 WHERE time >= 1 AND time <= 2",
          "SELECT s0, s1 FROM root.d1b.d1 WHERE time <= 2",
          "Time,root.d1b.d1.s0,root.d1b.d1.s1,",
          new String[] {"1,null,1,", "2,null,2,"});
    } finally {
      executeSql("SET CONFIGURATION \"tvlist_sort_threshold\"=\"0\"");
    }
  }

  /**
   * D3: After a leading seq file's series chunk is completely deleted via mods, OFFSET must not
   * skip an overlapping unseq chunk without unpacking the subsequent seq file.
   */
  @Test
  public void testD3OffsetDoesNotSkipAChunkThatOverlapsUnpackedData() {
    prepareOverlappingAfterChunklessFile("root.d3");
    resultSetEqualTest(
        "SELECT s0 FROM root.d3.d1 LIMIT 2 OFFSET 2", "Time,root.d3.d1.s0,", new String[] {"4,4,"});
  }

  /**
   * D4: Tree-model wildcard aligned scan with OFFSET must not count rows whose values were all
   * deleted.
   */
  @Test
  public void testD4OffsetCountsRowsWithoutValues() {
    prepareData(
        new String[] {
          "CREATE DATABASE root.d4",
          "CREATE ALIGNED TIMESERIES root.d4.d1(s0 INT64, s1 INT64)",
          // Page 1: (1, 1, null), (2, null, 2), (3, 3, null); Page 2: (4, 4, null), (5, 5, null)
          "INSERT INTO root.d4.d1(time, s0) ALIGNED VALUES (1, 1), (3, 3), (4, 4), (5, 5)",
          "INSERT INTO root.d4.d1(time, s1) ALIGNED VALUES (2, 2)",
          "FLUSH root.d4",
          "DELETE FROM root.d4.d1.s1 WHERE time >= 1 AND time <= 5"
        });
    resultSetEqualTest(
        "SELECT * FROM root.d4.d1 LIMIT 5 OFFSET 3",
        "Time,root.d4.d1.s0,root.d4.d1.s1,",
        new String[] {"5,5,null,"});
  }

  /**
   * D5: A pushed-down value filter such as {@code s0 != 173} must not match a row whose {@code s0}
   * value was deleted (making it null).
   */
  @Test
  public void testD5PushDownFilterIsAppliedToDeletedValues() {
    prepareData(
        new String[] {
          "CREATE DATABASE root.d5",
          "CREATE ALIGNED TIMESERIES root.d5.d1(s0 INT64, s1 INT64)",
          "INSERT INTO root.d5.d1(time, s0, s1) ALIGNED VALUES (1, 10, 1), (2, 20, 2), (3, 30, 3)",
          "FLUSH root.d5",
          "DELETE FROM root.d5.d1.s0 WHERE time = 2"
        });
    resultSetEqualTest(
        "SELECT s0, s1 FROM root.d5.d1 WHERE s0 != 173",
        "Time,root.d5.d1.s0,root.d5.d1.s1,",
        new String[] {"1,10,1,", "3,30,3,"});
  }

  /**
   * D7: After a leading seq file's series chunk is completely deleted via mods, aggregation must
   * not apply statistics independently to both overlapping chunks (double-counting timestamp 3).
   */
  @Test
  public void testD7StatisticsOfOverlappingChunksAreNotUsedAfterChunklessFile() {
    prepareOverlappingAfterChunklessFile("root.d7");
    resultSetEqualTest(
        "SELECT COUNT(s0), SUM(s0) FROM root.d7.d1",
        "COUNT(root.d7.d1.s0),SUM(root.d7.d1.s0),",
        new String[] {"3,54.0,"});
  }

  /**
   * D9 (2 columns -> drop 1): COUNT_TIME(*) on an aligned tree device must not count timestamps
   * that have no values in any remaining queried column.
   */
  @Test
  public void testD9TimeStatisticsDoNotCountRowsWithoutQueriedValuesTwoColumns() {
    prepareData(
        new String[] {
          "CREATE DATABASE root.d9a",
          "CREATE ALIGNED TIMESERIES root.d9a.d1(s0 INT64, s1 INT64)",
          "INSERT INTO root.d9a.d1(time, s0) ALIGNED VALUES (1, 1), (3, 3)",
          "INSERT INTO root.d9a.d1(time, s1) ALIGNED VALUES (2, 2)",
          "FLUSH root.d9a"
        });
    executeNonQuery("DELETE TIMESERIES root.d9a.d1.s1");
    resultSetEqualTest(
        "SELECT COUNT_TIME(*) FROM root.d9a.d1",
        new String[] {"count_time(*)"},
        new String[] {"2,"});
  }

  /**
   * D9 (3 columns -> drop 1, leaving 2 sparse columns): COUNT_TIME(*) must not count timestamps
   * that only had values in the dropped column.
   */
  @Test
  public void testD9TimeStatisticsDoNotCountRowsWithoutQueriedValuesThreeColumns() {
    prepareData(
        new String[] {
          "CREATE DATABASE root.d9b",
          "CREATE ALIGNED TIMESERIES root.d9b.d2(s0 INT64, s1 INT64, s2 INT64)",
          "INSERT INTO root.d9b.d2(time, s0) ALIGNED VALUES (1, 1)",
          "INSERT INTO root.d9b.d2(time, s1) ALIGNED VALUES (2, 2)",
          "INSERT INTO root.d9b.d2(time, s2) ALIGNED VALUES (3, 3)",
          "FLUSH root.d9b"
        });
    executeNonQuery("DELETE TIMESERIES root.d9b.d2.s2");
    resultSetEqualTest(
        "SELECT COUNT_TIME(*) FROM root.d9b.d2",
        new String[] {"count_time(*)"},
        new String[] {"2,"});
  }

  /**
   * D10 (2 columns): COUNT_TIME(*) must not count timestamps whose values were all deleted via
   * single-column DELETE.
   */
  @Test
  public void testD10TimeStatisticsDoNotCountRowsWhoseValuesWereAllDeletedTwoColumns() {
    prepareData(
        new String[] {
          "CREATE DATABASE root.d10a",
          "CREATE ALIGNED TIMESERIES root.d10a.d1(s0 INT64, s1 INT64)",
          "INSERT INTO root.d10a.d1(time, s0) ALIGNED VALUES (1, 1), (3, 3)",
          "INSERT INTO root.d10a.d1(time, s1) ALIGNED VALUES (2, 2)",
          "FLUSH root.d10a",
          "DELETE FROM root.d10a.d1.s1 WHERE time >= 1 AND time <= 3"
        });
    resultSetEqualTest(
        "SELECT COUNT_TIME(*) FROM root.d10a.d1",
        new String[] {"count_time(*)"},
        new String[] {"2,"});
  }

  /**
   * D10 (3 columns): COUNT_TIME(*) must not count timestamps whose values were all deleted when 2
   * sparse columns remain.
   */
  @Test
  public void testD10TimeStatisticsDoNotCountRowsWhoseValuesWereAllDeletedThreeColumns() {
    prepareData(
        new String[] {
          "CREATE DATABASE root.d10b",
          "CREATE ALIGNED TIMESERIES root.d10b.d2(s0 INT64, s1 INT64, s2 INT64)",
          "INSERT INTO root.d10b.d2(time, s0) ALIGNED VALUES (1, 1)",
          "INSERT INTO root.d10b.d2(time, s1) ALIGNED VALUES (2, 2)",
          "INSERT INTO root.d10b.d2(time, s2) ALIGNED VALUES (3, 3)",
          "FLUSH root.d10b",
          "DELETE FROM root.d10b.d2.s2 WHERE time >= 1 AND time <= 3"
        });
    resultSetEqualTest(
        "SELECT COUNT_TIME(*) FROM root.d10b.d2",
        new String[] {"count_time(*)"},
        new String[] {"2,"});
  }

  /**
   * D11: Deleting timestamp 1 across {@code d1.*} drops {@code s1}'s entire value page (which only
   * contained timestamp 1) without marking page 1 modified; COUNT_TIME(*) must not count row 1.
   */
  @Test
  public void testD11TimeStatisticsDoNotCountADeletedRowOfADroppedValuePage() {
    prepareData(
        new String[] {
          "CREATE DATABASE root.d11",
          "CREATE ALIGNED TIMESERIES root.d11.d1(s0 INT64, s1 INT64)",
          // Page 1: (1, null, 1), (2, 2, null), (3, 3, null); Page 2: (4, 4, null)
          "INSERT INTO root.d11.d1(time, s1) ALIGNED VALUES (1, 1)",
          "INSERT INTO root.d11.d1(time, s0) ALIGNED VALUES (2, 2), (3, 3), (4, 4)",
          "FLUSH root.d11",
          "DELETE FROM root.d11.d1.* WHERE time = 1"
        });
    resultSetEqualTest(
        "SELECT COUNT_TIME(*) FROM root.d11.d1",
        new String[] {"count_time(*)"},
        new String[] {"3,"});
  }

  /**
   * After {@code ALTER TIMESERIES ... SET DATA TYPE STRING} on an aligned column, a pushed-down
   * string predicate must be re-evaluated against converted values rather than accepting the whole
   * page via pre-alteration numeric extrema (e.g. {@code '1'} and {@code '100'} both sort before
   * {@code '2'}).
   */
  @Test
  public void testAlterAlignedDataTypeToStringReevaluatesPushDownPredicate() {
    prepareData(
        new String[] {
          "CREATE DATABASE root.reviewalter",
          "CREATE ALIGNED TIMESERIES root.reviewalter.d(s0 INT32, s1 INT32)",
          "INSERT INTO root.reviewalter.d(time, s0, s1) ALIGNED VALUES (1, 1, 10), (2, 2, 20), (3, 100, 30)",
          "FLUSH root.reviewalter",
          "ALTER TIMESERIES root.reviewalter.d.s0 SET DATA TYPE STRING",
          // Multi-page chunk (max_number_of_points_in_page = 3): page 1 [1, 2, 100], page 2 [2,
          // 200]
          "CREATE ALIGNED TIMESERIES root.reviewalter.d_multi(s0 INT32, s1 INT32)",
          "INSERT INTO root.reviewalter.d_multi(time, s0, s1) ALIGNED VALUES (1, 1, 10), (2, 2, 20), (3, 100, 30), (4, 2, 40), (5, 200, 50)",
          "FLUSH root.reviewalter",
          "ALTER TIMESERIES root.reviewalter.d_multi.s0 SET DATA TYPE STRING"
        });
    resultSetEqualTest(
        "SELECT s0, s1 FROM root.reviewalter.d WHERE s0 != '2'",
        "Time,root.reviewalter.d.s0,root.reviewalter.d.s1,",
        new String[] {"1,1,10,", "3,100,30,"});
    resultSetEqualTest(
        "SELECT s0, s1 FROM root.reviewalter.d WHERE s0 < '2'",
        "Time,root.reviewalter.d.s0,root.reviewalter.d.s1,",
        new String[] {"1,1,10,", "3,100,30,"});
    resultSetEqualTest(
        "SELECT s0, s1 FROM root.reviewalter.d WHERE s1 > 0 LIMIT 1",
        "Time,root.reviewalter.d.s0,root.reviewalter.d.s1,",
        new String[] {"1,1,10,"});
    resultSetEqualTest(
        "SELECT s0, s1 FROM root.reviewalter.d_multi WHERE s0 != '2'",
        "Time,root.reviewalter.d_multi.s0,root.reviewalter.d_multi.s1,",
        new String[] {"1,1,10,", "3,100,30,", "5,200,50,"});
    resultSetEqualTest(
        "SELECT s0, s1 FROM root.reviewalter.d_multi WHERE s0 != '2' ORDER BY time DESC",
        "Time,root.reviewalter.d_multi.s0,root.reviewalter.d_multi.s1,",
        new String[] {"5,200,50,", "3,100,30,", "1,1,10,"});

    // BOOLEAN -> STRING: BooleanStatistics throws on getMinValue(), so type validity must be
    // checked before allSatisfy(pageReader) while unaffected columns keep the LIMIT fast path.
    prepareData(
        new String[] {
          "CREATE DATABASE root.reviewbool",
          "CREATE ALIGNED TIMESERIES root.reviewbool.d(s0 BOOLEAN, s1 INT32)",
          "INSERT INTO root.reviewbool.d(time, s0, s1) ALIGNED VALUES (1, true, 10), (2, false, 20), (3, true, 30)",
          "FLUSH root.reviewbool",
          "ALTER TIMESERIES root.reviewbool.d.s0 SET DATA TYPE STRING",
          // Multi-page BOOLEAN chunk (max_number_of_points_in_page = 3)
          "CREATE ALIGNED TIMESERIES root.reviewbool.d_multi(s0 BOOLEAN, s1 INT32)",
          "INSERT INTO root.reviewbool.d_multi(time, s0, s1) ALIGNED VALUES (1, true, 10), (2, false, 20), (3, true, 30), (4, false, 40), (5, true, 50)",
          "FLUSH root.reviewbool",
          "ALTER TIMESERIES root.reviewbool.d_multi.s0 SET DATA TYPE STRING"
        });
    resultSetEqualTest(
        "SELECT s0, s1 FROM root.reviewbool.d WHERE s0 != 'false'",
        "Time,root.reviewbool.d.s0,root.reviewbool.d.s1,",
        new String[] {"1,true,10,", "3,true,30,"});
    resultSetEqualTest(
        "SELECT s0, s1 FROM root.reviewbool.d WHERE s0 = 'true'",
        "Time,root.reviewbool.d.s0,root.reviewbool.d.s1,",
        new String[] {"1,true,10,", "3,true,30,"});
    resultSetEqualTest(
        "SELECT s0, s1 FROM root.reviewbool.d WHERE s1 > 0 LIMIT 1",
        "Time,root.reviewbool.d.s0,root.reviewbool.d.s1,",
        new String[] {"1,true,10,"});
    resultSetEqualTest(
        "SELECT s0, s1 FROM root.reviewbool.d_multi WHERE s0 != 'false'",
        "Time,root.reviewbool.d_multi.s0,root.reviewbool.d_multi.s1,",
        new String[] {"1,true,10,", "3,true,30,", "5,true,50,"});
    resultSetEqualTest(
        "SELECT s0, s1 FROM root.reviewbool.d_multi WHERE s0 != 'false' ORDER BY time DESC",
        "Time,root.reviewbool.d_multi.s0,root.reviewbool.d_multi.s1,",
        new String[] {"5,true,50,", "3,true,30,", "1,true,10,"});
  }

  private static void prepareOverlappingAfterChunklessFile(String database) {
    prepareData(
        new String[] {
          "CREATE DATABASE " + database,
          "CREATE TIMESERIES " + database + ".d1.s0 WITH DATATYPE=INT64",
          "CREATE TIMESERIES " + database + ".d1.s1 WITH DATATYPE=INT64",
          // File A (seq): s0 and s1 at t=1,2; s1 keeps File A on disk after s0 is deleted
          "INSERT INTO " + database + ".d1(time, s0, s1) VALUES (1, 1, 1), (2, 2, 2)",
          "FLUSH " + database,
          "DELETE FROM " + database + ".d1.s0 WHERE time <= 2",
          // File B (seq): s0 at t=3,4
          "INSERT INTO " + database + ".d1(time, s0) VALUES (3, 3), (4, 4)",
          "FLUSH " + database,
          // File U (unseq): s0 at t=2,3 overlapping File A's end and File B's start
          "INSERT INTO " + database + ".d1(time, s0) VALUES (2, 20), (3, 30)",
          "FLUSH " + database
        });
  }

  private static void insertBlockerData(String device, long startTime, int rowCount)
      throws IoTDBConnectionException, StatementExecutionException {
    List<IMeasurementSchema> schemas =
        Collections.singletonList(new MeasurementSchema("s0", TSDataType.TEXT));
    Random random = new Random(42L);
    char[] chars = new char[BLOCKER_STRING_LENGTH];
    try (ISession session = EnvFactory.getEnv().getSessionConnection()) {
      session.open();
      Tablet tablet = new Tablet(device, schemas);
      for (int i = 0; i < rowCount; i++) {
        int rowIndex = tablet.getRowSize();
        if (rowIndex == tablet.getMaxRowNumber()) {
          session.insertTablet(tablet);
          tablet.reset();
          rowIndex = 0;
        }
        for (int c = 0; c < BLOCKER_STRING_LENGTH; c++) {
          chars[c] = (char) ('!' + random.nextInt(94));
        }
        tablet.addTimestamp(rowIndex, startTime + i);
        tablet.addValue(rowIndex, 0, new String(chars));
      }
      if (tablet.getRowSize() > 0) {
        session.insertTablet(tablet);
      }
    }
  }

  private static void runDeleteAndQueryWhileFlushing(
      String database,
      String blockerFlushSql,
      String targetFlushSql,
      String deleteSql,
      String querySql,
      String expectedHeader,
      String[] expectedRows)
      throws Exception {
    int replicaCount = countDataRegionReplicas(database);
    assertTrue("Expected at least one DataRegion replica for " + database, replicaCount >= 1);

    // Warm up Prometheus HTTP scraping and wait for any prior flush to finish before launching the
    // blocker flush so cold HTTP/reporter initialization cannot hide the blocker's running window.
    awaitCondition(
        "flush queue to become idle before starting blocker flush",
        () -> countNodesWithFlushQueue("running") == 0 && countNodesWithFlushQueue("waiting") == 0,
        () -> false,
        () ->
            "running="
                + countNodesWithFlushQueue("running")
                + ", waiting="
                + countNodesWithFlushQueue("waiting"));

    ExecutorService executor = Executors.newFixedThreadPool(2);
    Future<?> blockerFlushFuture = null;
    Future<?> targetFlushFuture = null;
    try {
      Future<?> submittedBlocker =
          executor.submit(
              () -> {
                executeSqlUnchecked(blockerFlushSql);
                return null;
              });
      blockerFlushFuture = submittedBlocker;
      // Wait until the blocker FLUSH occupies the sole flush thread on every replica DataNode
      awaitCondition(
          "blocker flush to occupy the sole flush thread on all " + replicaCount + " replica(s)",
          () -> countNodesWithFlushQueue("running") >= replicaCount,
          submittedBlocker::isDone,
          () ->
              "blockerDone="
                  + submittedBlocker.isDone()
                  + ", running="
                  + countNodesWithFlushQueue("running")
                  + ", waiting="
                  + countNodesWithFlushQueue("waiting"));
      assertFalse(
          "Blocker flush finished before target flush started", blockerFlushFuture.isDone());

      Future<?> submittedTarget =
          executor.submit(
              () -> {
                executeSqlUnchecked(targetFlushSql);
                return null;
              });
      targetFlushFuture = submittedTarget;
      // Wait until the target FLUSH moves d1's working memtable into flushingMemTables and queues
      // behind the blocker on every replica DataNode
      awaitCondition(
          "target flush to queue behind blocker on all " + replicaCount + " replica(s)",
          () ->
              countNodesWithFlushQueue("running") >= replicaCount
                  && countNodesWithFlushQueue("waiting") >= replicaCount,
          () -> submittedBlocker.isDone() || submittedTarget.isDone(),
          () ->
              "blockerDone="
                  + submittedBlocker.isDone()
                  + ", targetDone="
                  + submittedTarget.isDone()
                  + ", running="
                  + countNodesWithFlushQueue("running")
                  + ", waiting="
                  + countNodesWithFlushQueue("waiting"));
      assertFalse("Blocker flush finished before DELETE", blockerFlushFuture.isDone());
      assertFalse("Target flush finished before DELETE", targetFlushFuture.isDone());

      executeSql(deleteSql);
      resultSetEqualTest(querySql, expectedHeader, expectedRows);

      // Verify d1's memtable stayed queued in flushingMemTables through both DELETE and SELECT so
      // the test cannot silently pass via the closed-file path.
      assertFalse("Blocker flush finished before SELECT completed", blockerFlushFuture.isDone());
      assertFalse("Target flush finished before SELECT completed", targetFlushFuture.isDone());
      assertTrue(
          "Target flush dequeued before SELECT completed on at least one replica",
          countNodesWithFlushQueue("waiting") >= replicaCount);
    } finally {
      try {
        if (blockerFlushFuture != null) {
          blockerFlushFuture.get(60, TimeUnit.SECONDS);
        }
      } finally {
        try {
          if (targetFlushFuture != null) {
            targetFlushFuture.get(60, TimeUnit.SECONDS);
          }
        } finally {
          executor.shutdownNow();
        }
      }
    }
  }

  private static int countDataRegionReplicas(String database) throws SQLException {
    int count = 0;
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery("SHOW REGIONS")) {
      while (resultSet.next()) {
        if ("DataRegion".equals(resultSet.getString("Type"))
            && database.equals(resultSet.getString("Database"))) {
          count++;
        }
      }
    }
    return count;
  }

  private static int countNodesWithFlushQueue(String status) {
    String statusTag = "status=\"" + status + "\"";
    int nodes = 0;
    List<DataNodeWrapper> dataNodes = EnvFactory.getEnv().getDataNodeWrapperList();
    if (dataNodes != null && !dataNodes.isEmpty()) {
      for (DataNodeWrapper dataNode : dataNodes) {
        String content =
            EnvFactory.getEnv()
                .getUrlContent(
                    Config.IOTDB_HTTP_URL_PREFIX
                        + UrlUtils.formatTEndPointIpv4AndIpv6Url(
                            dataNode.getIp(), dataNode.getMetricPort())
                        + "/metrics",
                    null);
        if (hasFlushQueueMetric(content, statusTag)) {
          nodes++;
        }
      }
      return nodes;
    }
    for (String content : EnvFactory.getEnv().getMetricPrometheusReporterContents(null)) {
      if (hasFlushQueueMetric(content, statusTag)) {
        nodes++;
      }
    }
    return nodes;
  }

  private static boolean hasFlushQueueMetric(String content, String statusTag) {
    if (content == null) {
      return false;
    }
    return content
        .lines()
        .filter(
            line ->
                line.startsWith("queue{")
                    && line.contains("name=\"flush\"")
                    && line.contains(statusTag))
        .anyMatch(line -> Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1)) >= 1.0);
  }

  private static void awaitCondition(
      String description,
      BooleanSupplier condition,
      BooleanSupplier abortCondition,
      Supplier<String> diagnostics)
      throws InterruptedException {
    long deadline = System.currentTimeMillis() + FLUSH_STATE_POLL_TIMEOUT_MS;
    while (System.currentTimeMillis() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      if (abortCondition.getAsBoolean()) {
        fail("Aborted waiting for " + description + " (" + diagnostics.get() + ")");
      }
      Thread.sleep(FLUSH_STATE_POLL_INTERVAL_MS);
    }
    assertTrue(
        "Timed out waiting for " + description + " (" + diagnostics.get() + ")",
        condition.getAsBoolean());
  }

  private static void executeSql(String sql) throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  private static void executeSqlUnchecked(String sql) {
    try {
      executeSql(sql);
    } catch (SQLException e) {
      throw new RuntimeException("Failed to execute SQL: " + sql, e);
    }
  }
}
