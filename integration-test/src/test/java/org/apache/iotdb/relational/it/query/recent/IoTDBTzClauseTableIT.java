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

package org.apache.iotdb.relational.it.query.recent;

import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.itbase.runtime.ClusterTestConnection;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.read.common.RowRecord;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.ZoneId;
import java.time.ZonedDateTime;

import static org.apache.iotdb.db.it.utils.TestUtils.prepareTableData;
import static org.apache.iotdb.db.it.utils.TestUtils.tableAssertTestFail;
import static org.apache.iotdb.db.it.utils.TestUtils.tableResultSetEqualTest;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class, TableClusterIT.class})
public class IoTDBTzClauseTableIT {

  private static final String DATABASE_NAME = "tz_db";

  private static final String CHICAGO = "America/Chicago";

  // 2026-12-06T01:29:46.374Z
  private static final long DEC_2026_EPOCH_MS = 1796520586374L;
  // 2024-06-15T12:00:00.000Z
  private static final long JUN_2024_EPOCH_MS = 1718452800000L;
  // 2024-01-15T00:00:00.000Z
  private static final long JAN_2024_EPOCH_MS = 1705276800000L;
  // 2024-03-15T00:00:00.000Z
  private static final long MAR_2024_EPOCH_MS = 1710460800000L;

  // 2024-01-01T00:00:00.000Z, 2024-02-01T00:00:00.000Z and 2024-03-01T00:00:00.000Z
  private static final long JAN_1_UTC_EPOCH_MS = 1704067200000L;
  private static final long FEB_1_UTC_EPOCH_MS = 1706745600000L;
  private static final long MAR_1_UTC_EPOCH_MS = 1709251200000L;

  // 1970-01-01T00:00:00.000 America/Chicago, used to build the local midnight epochs of the test
  // data below.
  private static final ZoneId CHICAGO_ZONE = ZoneId.of(CHICAGO);

  // 2024-11-03T06:10:00Z = 01:10 CDT (first occurrence) and 2024-11-03T07:10:00Z = 01:10 CST
  // (second occurrence): Chicago repeats 01:00-01:59 on that day.
  private static final long NOV_03_2024_FIRST_0110_EPOCH_MS =
      ZonedDateTime.of(2024, 11, 3, 1, 10, 0, 0, CHICAGO_ZONE).toInstant().toEpochMilli();
  private static final long NOV_03_2024_SECOND_0110_EPOCH_MS =
      NOV_03_2024_FIRST_0110_EPOCH_MS + 3_600_000L;

  // 2026-12-05T06:00:00Z = 2026-12-05T00:00:00-06:00, the local day start of DEC_2026_EPOCH_MS
  private static final long DEC_5_CHICAGO_EPOCH_MS =
      ZonedDateTime.of(2026, 12, 5, 0, 0, 0, 0, CHICAGO_ZONE).toInstant().toEpochMilli();

  // 2025-12-10T00:00:00Z, 2025-12-31T16:00:00Z (= 2026-01-01T00:00:00+08:00),
  // 2026-01-01T03:00:00Z (= 2025-12-31T21:00:00-06:00), 2026-01-15T00:00:00Z and
  // 2026-01-25T00:00:00Z
  private static final long DEC_10_2025_EPOCH_MS = 1765324800000L;
  private static final long DEC_31_2025_16_EPOCH_MS = 1767196800000L;
  private static final long JAN_01_2026_03_EPOCH_MS = 1767236400000L;
  private static final long JAN_15_2026_EPOCH_MS = 1768435200000L;
  private static final long JAN_25_2026_EPOCH_MS = 1769299200000L;

  // 2025-12-31T12:00:00Z (= 2025-12-31T20:00+08:00 / 2025-12-31T06:00-06:00),
  // 2025-12-31T16:00:00Z (= 2026-01-01T00:00+08:00 / 2025-12-31T10:00-06:00),
  // 2026-01-01T02:00:00Z (= 2026-01-01T10:00+08:00 / 2025-12-31T20:00-06:00),
  // 2026-01-01T08:00:00Z and 2026-01-01T12:00:00Z
  private static final long DEC_31_2025_12_EPOCH_MS = 1767182400000L;
  private static final long JAN_01_2026_02_EPOCH_MS = 1767232800000L;
  private static final long JAN_01_2026_08_EPOCH_MS = 1767254400000L;
  private static final long JAN_01_2026_12_EPOCH_MS = 1767268800000L;

  // 2025-12-31T04:00:00Z (= 2025-12-31T12:00+08:00) and 2026-01-02T04:00:00Z
  // (= 2026-01-02T12:00+08:00); 2026-01-01 is skipped to let the one-day gap fill create it.
  private static final long DEC_31_2025_04_EPOCH_MS = 1767153600000L;
  private static final long JAN_02_2026_04_EPOCH_MS = 1767326400000L;

  // 2024-03-09T12:00:00Z (= 2024-03-09T06:00-06:00, CST) and 2024-03-11T12:00:00Z
  // (= 2024-03-11T07:00-05:00, CDT); 2024-03-10 is skipped so that the gap fill has to create
  // the 23-hour local day window introduced by the spring-forward DST change.
  private static final long MAR_09_2024_12_EPOCH_MS = 1709985600000L;
  private static final long MAR_11_2024_12_EPOCH_MS = 1710158400000L;

  // 2024-01-01T00:00:00.000-06:00, 2024-02-01T00:00:00.000-06:00 and
  // 2024-03-01T00:00:00.000-06:00
  private static final long JAN_1_CHICAGO_EPOCH_MS =
      ZonedDateTime.of(2024, 1, 1, 0, 0, 0, 0, CHICAGO_ZONE).toInstant().toEpochMilli();
  private static final long FEB_1_CHICAGO_EPOCH_MS =
      ZonedDateTime.of(2024, 2, 1, 0, 0, 0, 0, CHICAGO_ZONE).toInstant().toEpochMilli();
  private static final long MAR_1_CHICAGO_EPOCH_MS =
      ZonedDateTime.of(2024, 3, 1, 0, 0, 0, 0, CHICAGO_ZONE).toInstant().toEpochMilli();

  private static final String[] SQLS =
      new String[] {
        "CREATE DATABASE " + DATABASE_NAME,
        "USE " + DATABASE_NAME,
        "CREATE TABLE extract_table(device_id STRING TAG, s1 INT32 FIELD)",
        "CREATE TABLE bin_table(device_id STRING TAG, s1 INT32 FIELD)",
        "CREATE TABLE gapfill_table(device_id STRING TAG, s1 INT32 FIELD)",
        "CREATE TABLE monthly_table(device_id STRING TAG, s1 INT32 FIELD)",
        "CREATE TABLE daily_table(device_id STRING TAG, s1 INT32 FIELD)",
        "CREATE TABLE daily_gapfill_table(device_id STRING TAG, s1 INT32 FIELD)",
        "CREATE TABLE dst_table(device_id STRING TAG, s1 INT32 FIELD)",
        "CREATE TABLE fallback_table(device_id STRING TAG, s1 INT32 FIELD)",
        "INSERT INTO extract_table(time, device_id, s1) VALUES ("
            + DEC_2026_EPOCH_MS
            + ", 'd1', 1)",
        "INSERT INTO fallback_table(time, device_id, s1) VALUES ("
            + NOV_03_2024_FIRST_0110_EPOCH_MS
            + ", 'd1', 1)",
        "INSERT INTO fallback_table(time, device_id, s1) VALUES ("
            + NOV_03_2024_SECOND_0110_EPOCH_MS
            + ", 'd1', 2)",
        "INSERT INTO bin_table(time, device_id, s1) VALUES (" + JUN_2024_EPOCH_MS + ", 'd1', 2)",
        "INSERT INTO gapfill_table(time, device_id, s1) VALUES ("
            + JAN_2024_EPOCH_MS
            + ", 'd1', 10)",
        "INSERT INTO gapfill_table(time, device_id, s1) VALUES ("
            + MAR_2024_EPOCH_MS
            + ", 'd1', 30)",
        "INSERT INTO monthly_table(time, device_id, s1) VALUES ("
            + DEC_10_2025_EPOCH_MS
            + ", 'd1', 1)",
        "INSERT INTO monthly_table(time, device_id, s1) VALUES ("
            + DEC_31_2025_16_EPOCH_MS
            + ", 'd1', 2)",
        "INSERT INTO monthly_table(time, device_id, s1) VALUES ("
            + JAN_01_2026_03_EPOCH_MS
            + ", 'd1', 3)",
        "INSERT INTO monthly_table(time, device_id, s1) VALUES ("
            + JAN_15_2026_EPOCH_MS
            + ", 'd1', 4)",
        "INSERT INTO monthly_table(time, device_id, s1) VALUES ("
            + JAN_25_2026_EPOCH_MS
            + ", 'd1', 5)",
        "INSERT INTO daily_table(time, device_id, s1) VALUES ("
            + DEC_31_2025_12_EPOCH_MS
            + ", 'd1', 1)",
        "INSERT INTO daily_table(time, device_id, s1) VALUES ("
            + DEC_31_2025_16_EPOCH_MS
            + ", 'd1', 2)",
        "INSERT INTO daily_table(time, device_id, s1) VALUES ("
            + JAN_01_2026_02_EPOCH_MS
            + ", 'd1', 3)",
        "INSERT INTO daily_table(time, device_id, s1) VALUES ("
            + JAN_01_2026_08_EPOCH_MS
            + ", 'd1', 4)",
        "INSERT INTO daily_table(time, device_id, s1) VALUES ("
            + JAN_01_2026_12_EPOCH_MS
            + ", 'd1', 5)",
        "INSERT INTO daily_gapfill_table(time, device_id, s1) VALUES ("
            + DEC_31_2025_04_EPOCH_MS
            + ", 'd1', 1)",
        "INSERT INTO daily_gapfill_table(time, device_id, s1) VALUES ("
            + JAN_02_2026_04_EPOCH_MS
            + ", 'd1', 2)",
        "INSERT INTO dst_table(time, device_id, s1) VALUES ("
            + MAR_09_2024_12_EPOCH_MS
            + ", 'd1', 1)",
        "INSERT INTO dst_table(time, device_id, s1) VALUES ("
            + MAR_11_2024_12_EPOCH_MS
            + ", 'd1', 2)",
      };

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().getConfig().getCommonConfig().setTimestampPrecision("ms");
    EnvFactory.getEnv().initClusterEnvironment();
    prepareTableData(SQLS);
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  /** EXTRACT of an epoch-crossing timestamp must follow the query time zone. */
  @Test
  public void testExtractWithTz() {
    // Chicago: 2026-12-05T19:29:46.374-06:00
    tableResultSetEqualTest(
        "SELECT EXTRACT(HOUR FROM time) AS h, EXTRACT(DAY FROM time) AS d"
            + " FROM extract_table TZ('America/Chicago')",
        new String[] {"h", "d"},
        new String[] {"19,5,"},
        DATABASE_NAME);

    // Shanghai: 2026-12-06T09:29:46.374+08:00
    tableResultSetEqualTest(
        "SELECT EXTRACT(HOUR FROM time) AS h, EXTRACT(DAY FROM time) AS d"
            + " FROM extract_table TZ('Asia/Shanghai')",
        new String[] {"h", "d"},
        new String[] {"9,6,"},
        DATABASE_NAME);

    // UTC: 2026-12-06T01:29:46.374Z
    tableResultSetEqualTest(
        "SELECT EXTRACT(HOUR FROM time) AS h, EXTRACT(DAY FROM time) AS d"
            + " FROM extract_table TZ('UTC')",
        new String[] {"h", "d"},
        new String[] {"1,6,"},
        DATABASE_NAME);
  }

  /** FORMAT must render TIMESTAMP arguments in the query time zone. */
  @Test
  public void testFormatWithTz() {
    tableResultSetEqualTest(
        "SELECT FORMAT('%1$tFT%1$tT%1$tz', time) AS f FROM extract_table TZ('America/Chicago')",
        new String[] {"f"}, new String[] {"2026-12-05T19:29:46-0600,"}, DATABASE_NAME);

    tableResultSetEqualTest(
        "SELECT FORMAT('%1$tZ', time) AS f FROM extract_table TZ('America/Chicago')",
        new String[] {"f"}, new String[] {"CST,"}, DATABASE_NAME);

    tableResultSetEqualTest(
        "SELECT FORMAT('%1$s', time) AS f FROM extract_table TZ('America/Chicago')",
        new String[] {"f"},
        new String[] {"2026-12-05T19:29:46.374-06:00[America/Chicago],"},
        DATABASE_NAME);

    tableResultSetEqualTest(
        "SELECT FORMAT('%1$tFT%1$tT%1$tz', time) AS f FROM extract_table TZ('Asia/Shanghai')",
        new String[] {"f"}, new String[] {"2026-12-06T09:29:46+0800,"}, DATABASE_NAME);

    tableResultSetEqualTest(
        "SELECT FORMAT('%1$tFT%1$tT%1$tz', time) AS f FROM extract_table TZ('UTC')",
        new String[] {"f"}, new String[] {"2026-12-06T01:29:46+0000,"}, DATABASE_NAME);

    tableResultSetEqualTest(
        "SELECT FORMAT('%1$s', time) AS f FROM extract_table TZ('UTC')",
        new String[] {"f"}, new String[] {"2026-12-06T01:29:46.374Z[UTC],"}, DATABASE_NAME);
  }

  /** Bin boundaries follow the local calendar of the query time zone for every interval. */
  @Test
  public void testDateBinWithTz() {
    tableResultSetEqualTest(
        "SELECT date_bin(1mo, time, 0) AS bucket FROM bin_table TZ('UTC')",
        new String[] {"bucket"},
        new String[] {"2024-06-01T00:00:00.000Z,"},
        DATABASE_NAME);

    // The month bins are anchored at the local month start in the query time zone.
    tableResultSetEqualTest(
        "SELECT date_bin(1mo, time, 0) AS bucket FROM bin_table TZ('America/Chicago')",
        new String[] {"bucket"},
        new String[] {"2024-06-01T00:00:00.000-05:00,"},
        DATABASE_NAME);

    // A one-day bin starts at local midnight instead of at the absolute UTC day boundary.
    tableResultSetEqualTest(
        "SELECT date_bin(1d, time, 0) AS bucket FROM bin_table TZ('UTC')",
        new String[] {"bucket"},
        new String[] {"2024-06-15T00:00:00.000Z,"},
        DATABASE_NAME);

    tableResultSetEqualTest(
        "SELECT date_bin(1d, time, 0) AS bucket FROM bin_table TZ('America/Chicago')",
        new String[] {"bucket"},
        new String[] {"2024-06-15T00:00:00.000-05:00,"},
        DATABASE_NAME);

    // An explicit origin stays the boundary the user pinned; TZ() does not shift it. The row is
    // 2024-06-15T07:00-05:00, so a 03:00-anchored day bin starts at 03:00 local time.
    tableResultSetEqualTest(
        "SELECT date_bin(1d, time, 2024-06-15T03:00:00.000-05:00) AS bucket FROM bin_table"
            + " TZ('America/Chicago')",
        new String[] {"bucket"},
        new String[] {"2024-06-15T03:00:00.000-05:00,"},
        DATABASE_NAME);
  }

  /**
   * The 2-argument forms use the default origin; a non-zero datetime origin is a fixed boundary.
   */
  @Test
  public void testDateBinTwoArgAndExplicitOriginWithTz() {
    tableResultSetEqualTest(
        "SELECT date_bin(1d, time) AS bucket FROM bin_table TZ('America/Chicago')",
        new String[] {"bucket"},
        new String[] {"2024-06-15T00:00:00.000-05:00,"},
        DATABASE_NAME);

    tableResultSetEqualTest(
        "SELECT date_bin_gapfill(1d, time) AS bucket, count(s1) AS cnt FROM bin_table"
            + " WHERE time >= 2024-06-15T00:00:00.000-05:00"
            + " AND time < 2024-06-16T00:00:00.000-05:00"
            + " GROUP BY 1 ORDER BY 1 TZ('America/Chicago')",
        new String[] {"bucket", "cnt"},
        new String[] {"2024-06-15T00:00:00.000-05:00,1,"},
        DATABASE_NAME);

    // The origin instant 2024-01-01T08:00+08:00 is 2024-01-01T00:00Z; the day grid steps from
    // there in local time, so the row at 2024-06-15T12:00Z falls in the bin of 2024-06-15T00:00Z.
    tableResultSetEqualTest(
        "SELECT date_bin(1d, time, 2024-01-01T08:00:00.000+08:00) AS bucket FROM bin_table"
            + " TZ('Asia/Shanghai')",
        new String[] {"bucket"},
        new String[] {"2024-06-15T08:00:00.000+08:00,"},
        DATABASE_NAME);
  }

  /**
   * The repeated hour of the DST fall-back is split into two physical bins for sub-day intervals,
   * while a one-day bin stays one local day, which is 25 hours long on 2024-11-03 in Chicago.
   */
  @Test
  public void testDateBinAcrossDstFallBack() {
    tableResultSetEqualTest(
        "SELECT time, date_bin(30m, time, 0) AS b30, date_bin(1h, time, 0) AS b1h"
            + " FROM fallback_table ORDER BY time TZ('America/Chicago')",
        new String[] {"time", "b30", "b1h"},
        new String[] {
          "2024-11-03T01:10:00.000-05:00,2024-11-03T01:00:00.000-05:00,"
              + "2024-11-03T01:00:00.000-05:00,",
          "2024-11-03T01:10:00.000-06:00,2024-11-03T01:00:00.000-06:00,"
              + "2024-11-03T01:00:00.000-06:00,"
        },
        DATABASE_NAME);

    tableResultSetEqualTest(
        "SELECT date_bin(1d, time, 0) AS bucket FROM fallback_table ORDER BY time"
            + " TZ('America/Chicago')",
        new String[] {"bucket"},
        new String[] {"2024-11-03T00:00:00.000-05:00,", "2024-11-03T00:00:00.000-05:00,"},
        DATABASE_NAME);
  }

  /**
   * Mimics the daily count example of the requirement document with month windows: a row just
   * around a month boundary is reassigned to another month bin, so the count of each bin changes
   * with the query time zone.
   */
  @Test
  public void testDateBinMonthCountWithTz() {
    // UTC: 2025-12 -> 2 rows (12-10 and 12-31T16:00Z), 2026-01 -> 3 rows.
    tableResultSetEqualTest(
        "SELECT date_bin(1mo, time, 0) AS bucket, count(s1) AS cnt FROM monthly_table"
            + " WHERE time >= 2025-12-01T00:00:00.000+00:00"
            + " AND time < 2026-02-01T00:00:00.000+00:00"
            + " GROUP BY 1 ORDER BY 1 TZ('UTC')",
        new String[] {"bucket", "cnt"},
        new String[] {"2025-12-01T00:00:00.000Z,2,", "2026-01-01T00:00:00.000Z,3,"},
        DATABASE_NAME);

    // Asia/Shanghai: 2025-12-31T16:00Z is local 2026-01-01T00:00 and moves into the January
    // window, so 2025-12 -> 1 row and 2026-01 -> 4 rows.
    tableResultSetEqualTest(
        "SELECT date_bin(1mo, time, 0) AS bucket, count(s1) AS cnt FROM monthly_table"
            + " WHERE time >= 2025-12-01T00:00:00.000+00:00"
            + " AND time < 2026-02-01T00:00:00.000+00:00"
            + " GROUP BY 1 ORDER BY 1 TZ('Asia/Shanghai')",
        new String[] {"bucket", "cnt"},
        new String[] {"2025-12-01T00:00:00.000+08:00,1,", "2026-01-01T00:00:00.000+08:00,4,"},
        DATABASE_NAME);

    // America/Chicago: 2026-01-01T03:00Z is local 2025-12-31T21:00 and stays in the December
    // window, so 2025-12 -> 3 rows and 2026-01 -> 2 rows.
    tableResultSetEqualTest(
        "SELECT date_bin(1mo, time, 0) AS bucket, count(s1) AS cnt FROM monthly_table"
            + " WHERE time >= 2025-12-01T00:00:00.000+00:00"
            + " AND time < 2026-02-01T00:00:00.000+00:00"
            + " GROUP BY 1 ORDER BY 1 TZ('America/Chicago')",
        new String[] {"bucket", "cnt"},
        new String[] {"2025-12-01T00:00:00.000-06:00,3,", "2026-01-01T00:00:00.000-06:00,2,"},
        DATABASE_NAME);
  }

  /**
   * Mirrors the daily count example of the requirement document: the same rows fall into different
   * day windows because one-day bins start at local midnight of the query time zone.
   */
  @Test
  public void testDateBinDayCountWithTz() {
    // UTC: 2025-12-31 -> 2 rows, 2026-01-01 -> 3 rows.
    tableResultSetEqualTest(
        "SELECT date_bin(1d, time, 0) AS bucket, count(s1) AS cnt FROM daily_table"
            + " WHERE time >= 2025-12-31T00:00:00.000+00:00"
            + " AND time < 2026-01-02T00:00:00.000+00:00"
            + " GROUP BY 1 ORDER BY 1 TZ('UTC')",
        new String[] {"bucket", "cnt"},
        new String[] {"2025-12-31T00:00:00.000Z,2,", "2026-01-01T00:00:00.000Z,3,"},
        DATABASE_NAME);

    // Asia/Shanghai: 2025-12-31T16:00Z is local 2026-01-01T00:00, so it moves into the January
    // window: 2025-12-31 -> 1 row, 2026-01-01 -> 4 rows.
    tableResultSetEqualTest(
        "SELECT date_bin(1d, time, 0) AS bucket, count(s1) AS cnt FROM daily_table"
            + " WHERE time >= 2025-12-31T00:00:00.000+00:00"
            + " AND time < 2026-01-02T00:00:00.000+00:00"
            + " GROUP BY 1 ORDER BY 1 TZ('Asia/Shanghai')",
        new String[] {"bucket", "cnt"},
        new String[] {"2025-12-31T00:00:00.000+08:00,1,", "2026-01-01T00:00:00.000+08:00,4,"},
        DATABASE_NAME);

    // America/Chicago: 2026-01-01T02:00Z is local 2025-12-31T20:00 and stays in the December
    // window: 2025-12-31 -> 3 rows, 2026-01-01 -> 2 rows.
    tableResultSetEqualTest(
        "SELECT date_bin(1d, time, 0) AS bucket, count(s1) AS cnt FROM daily_table"
            + " WHERE time >= 2025-12-31T00:00:00.000+00:00"
            + " AND time < 2026-01-02T00:00:00.000+00:00"
            + " GROUP BY 1 ORDER BY 1 TZ('America/Chicago')",
        new String[] {"bucket", "cnt"},
        new String[] {"2025-12-31T00:00:00.000-06:00,3,", "2026-01-01T00:00:00.000-06:00,2,"},
        DATABASE_NAME);
  }

  /** Month gap fill must produce the missing bucket at the wall clock of the query time zone. */
  @Test
  public void testDateBinGapFillWithTz() throws SQLException {
    assertGapFillBuckets(
        "SELECT date_bin_gapfill(1mo, time, 0) AS bucket, max(s1) AS v FROM gapfill_table"
            + " WHERE time >= 2024-01-01T00:00:00.000+00:00"
            + " AND time < 2024-04-01T00:00:00.000+00:00 GROUP BY 1 ORDER BY 1 TZ('UTC')",
        new long[] {JAN_1_UTC_EPOCH_MS, FEB_1_UTC_EPOCH_MS, MAR_1_UTC_EPOCH_MS},
        new String[] {
          "2024-01-01T00:00:00.000Z", "2024-02-01T00:00:00.000Z", "2024-03-01T00:00:00.000Z"
        },
        new Integer[] {10, null, 30});

    // The month bins are anchored at the local month start in the query time zone.
    assertGapFillBuckets(
        "SELECT date_bin_gapfill(1mo, time, 0) AS bucket, max(s1) AS v FROM gapfill_table"
            + " WHERE time >= 2024-01-01T00:00:00.000-06:00"
            + " AND time < 2024-04-01T00:00:00.000-05:00"
            + " GROUP BY 1 ORDER BY 1 TZ('America/Chicago')",
        new long[] {JAN_1_CHICAGO_EPOCH_MS, FEB_1_CHICAGO_EPOCH_MS, MAR_1_CHICAGO_EPOCH_MS},
        new String[] {
          "2024-01-01T00:00:00.000-06:00",
          "2024-02-01T00:00:00.000-06:00",
          "2024-03-01T00:00:00.000-06:00"
        },
        new Integer[] {10, null, 30});
  }

  /** One-day gap fill follows the local calendar: the missing day appears with a null count. */
  @Test
  public void testDateBinGapFillDayCountWithTz() {
    tableResultSetEqualTest(
        "SELECT date_bin_gapfill(1d, time, 0) AS bucket, count(s1) AS cnt"
            + " FROM daily_gapfill_table"
            + " WHERE time >= 2025-12-31T00:00:00.000+00:00"
            + " AND time < 2026-01-03T00:00:00.000+00:00"
            + " GROUP BY 1 ORDER BY 1 TZ('UTC')",
        new String[] {"bucket", "cnt"},
        new String[] {
          "2025-12-31T00:00:00.000Z,1,",
          "2026-01-01T00:00:00.000Z,null,",
          "2026-01-02T00:00:00.000Z,1,"
        },
        DATABASE_NAME);

    // The windows are local days, so the range is expressed on the local calendar as well.
    tableResultSetEqualTest(
        "SELECT date_bin_gapfill(1d, time, 0) AS bucket, count(s1) AS cnt"
            + " FROM daily_gapfill_table"
            + " WHERE time >= 2025-12-31T00:00:00.000+08:00"
            + " AND time < 2026-01-03T00:00:00.000+08:00"
            + " GROUP BY 1 ORDER BY 1 TZ('Asia/Shanghai')",
        new String[] {"bucket", "cnt"},
        new String[] {
          "2025-12-31T00:00:00.000+08:00,1,",
          "2026-01-01T00:00:00.000+08:00,null,",
          "2026-01-02T00:00:00.000+08:00,1,"
        },
        DATABASE_NAME);
  }

  /** Hourly bins follow the local clock: a +05:30 zone shifts the hour boundaries by 30 minutes. */
  @Test
  public void testDateBinHourWithTz() {
    tableResultSetEqualTest(
        "SELECT date_bin(1h, time, 0) AS bucket FROM extract_table TZ('UTC')",
        new String[] {"bucket"},
        new String[] {"2026-12-06T01:00:00.000Z,"},
        DATABASE_NAME);

    tableResultSetEqualTest(
        "SELECT date_bin(1h, time, 0) AS bucket FROM extract_table TZ('Asia/Kolkata')",
        new String[] {"bucket"},
        new String[] {"2026-12-06T06:00:00.000+05:30,"},
        DATABASE_NAME);
  }

  /**
   * A one-day bin is one local day, not 24 hours: across the spring-forward DST change the missing
   * day window is 23 hours long and still starts at local midnight.
   */
  @Test
  public void testDateBinGapFillDayAcrossDst() {
    tableResultSetEqualTest(
        "SELECT date_bin_gapfill(1d, time, 0) AS bucket, count(s1) AS cnt FROM dst_table"
            + " WHERE time >= 2024-03-09T00:00:00.000-06:00"
            + " AND time < 2024-03-12T00:00:00.000-05:00"
            + " GROUP BY 1 ORDER BY 1 TZ('America/Chicago')",
        new String[] {"bucket", "cnt"},
        new String[] {
          "2024-03-09T00:00:00.000-06:00,1,",
          "2024-03-10T00:00:00.000-06:00,null,",
          "2024-03-11T00:00:00.000-05:00,1,"
        },
        DATABASE_NAME);
  }

  /** The outer query inherits the time zone of its subqueries unless it declares its own. */
  @Test
  public void testTzInheritanceAndOverride() {
    // The outer query has no TZ(), so it inherits America/Chicago from the subquery.
    tableResultSetEqualTest(
        "SELECT EXTRACT(HOUR FROM time) AS h"
            + " FROM (SELECT time FROM extract_table TZ('America/Chicago'))",
        new String[] {"h"},
        new String[] {"19,"},
        DATABASE_NAME);

    // The outer TZ() overrides the UTC declared by the subquery.
    tableResultSetEqualTest(
        "SELECT EXTRACT(HOUR FROM time) AS h"
            + " FROM (SELECT time FROM extract_table TZ('UTC')) TZ('Asia/Shanghai')",
        new String[] {"h"},
        new String[] {"9,"},
        DATABASE_NAME);

    // A TZ() inside a CTE is not passed to the outer query, so the session zone (+00:00) applies.
    tableResultSetEqualTest(
        "WITH cte AS (SELECT time FROM extract_table TZ('America/Chicago'))"
            + " SELECT EXTRACT(HOUR FROM time) AS h FROM cte",
        new String[] {"h"},
        new String[] {"1,"},
        DATABASE_NAME);
  }

  /** The TZ() of a MATCH_RECOGNIZE input is inherited, because its rows come from the input. */
  @Test
  public void testTzInheritanceFromMatchRecognizeInput() {
    // 2026-12-05T19:29:46.374-06:00 is hour 19; the session zone (+00:00) would give 1.
    tableResultSetEqualTest(
        "SELECT EXTRACT(HOUR FROM m.t) AS h"
            + " FROM (SELECT time, s1 FROM extract_table TZ('America/Chicago'))"
            + " MATCH_RECOGNIZE (ORDER BY time"
            + " MEASURES RPR_FIRST(time) AS t"
            + " ONE ROW PER MATCH"
            + " PATTERN (A+)"
            + " DEFINE A AS true) AS m",
        new String[] {"h"},
        new String[] {"19,"},
        DATABASE_NAME);
  }

  /** Named window definitions belong to this layer, so EXTRACT inside them honors TZ(). */
  @Test
  public void testTzInNamedWindow() {
    // In Chicago the first three rows are all on the local day 2025-12-31 while the last two are
    // on 2026-01-01; under the session zone (+00:00) the split would be after the second row.
    tableResultSetEqualTest(
        "SELECT time, count(s1) OVER w AS cnt FROM daily_table"
            + " WINDOW w AS (PARTITION BY EXTRACT(DAY FROM time))"
            + " ORDER BY time TZ('America/Chicago')",
        new String[] {"time", "cnt"},
        new String[] {
          "2025-12-31T06:00:00.000-06:00,3,",
          "2025-12-31T10:00:00.000-06:00,3,",
          "2025-12-31T20:00:00.000-06:00,3,",
          "2026-01-01T02:00:00.000-06:00,2,",
          "2026-01-01T06:00:00.000-06:00,2,"
        },
        DATABASE_NAME);
  }

  /** Expressions nested in non-Expression AST nodes (window specs, CASE WHEN) honor TZ(). */
  @Test
  public void testTzInNestedExpressions() {
    // the inline OVER (...) specification is a WindowSpecification child of the window function
    tableResultSetEqualTest(
        "SELECT time, count(s1) OVER (PARTITION BY EXTRACT(DAY FROM time)) AS cnt"
            + " FROM daily_table ORDER BY time TZ('America/Chicago')",
        new String[] {"time", "cnt"},
        new String[] {
          "2025-12-31T06:00:00.000-06:00,3,",
          "2025-12-31T10:00:00.000-06:00,3,",
          "2025-12-31T20:00:00.000-06:00,3,",
          "2026-01-01T02:00:00.000-06:00,2,",
          "2026-01-01T06:00:00.000-06:00,2,"
        },
        DATABASE_NAME);

    // the condition of CASE WHEN is stored in a WhenClause node
    tableResultSetEqualTest(
        "SELECT time, CASE WHEN EXTRACT(DAY FROM time) = 1 THEN 'jan' ELSE 'dec' END AS tag"
            + " FROM daily_table ORDER BY time TZ('America/Chicago')",
        new String[] {"time", "tag"},
        new String[] {
          "2025-12-31T06:00:00.000-06:00,dec,",
          "2025-12-31T10:00:00.000-06:00,dec,",
          "2025-12-31T20:00:00.000-06:00,dec,",
          "2026-01-01T02:00:00.000-06:00,jan,",
          "2026-01-01T06:00:00.000-06:00,jan,"
        },
        DATABASE_NAME);
  }

  /** An invalid zone is rejected while building the syntax tree. */
  @Test
  public void testInvalidTz() {
    tableAssertTestFail(
        "SELECT time FROM extract_table TZ('Invalid/Zone')",
        "Invalid time zone: Invalid/Zone",
        DATABASE_NAME);
  }

  /** TZ() must be the last clause of a query, after ORDER BY / LIMIT / OFFSET. */
  @Test
  public void testMisplacedTz() {
    tableAssertTestFail(
        "SELECT time FROM extract_table TZ('UTC') LIMIT 1",
        TSStatusCode.SQL_PARSE_ERROR.getStatusCode() + ":",
        DATABASE_NAME);
  }

  /** Subqueries with different time zones need a TZ() on the outer query. */
  @Test
  public void testInconsistentSubqueryTz() {
    tableAssertTestFail(
        "(SELECT time FROM extract_table TZ('UTC'))"
            + " UNION ALL (SELECT time FROM extract_table TZ('Asia/Shanghai'))",
        "TZ() clauses of subqueries are inconsistent: UTC, Asia/Shanghai",
        DATABASE_NAME);

    // An outer TZ() resolves the inconsistency; each branch still uses its own time zone.
    tableResultSetEqualTest(
        "SELECT EXTRACT(HOUR FROM time) AS h FROM"
            + " (SELECT time FROM extract_table TZ('UTC'))"
            + " UNION ALL SELECT EXTRACT(HOUR FROM time) AS h FROM"
            + " (SELECT time FROM extract_table TZ('Asia/Shanghai'))"
            + " ORDER BY h TZ('America/Chicago')",
        new String[] {"h"},
        new String[] {"1,", "9,"},
        DATABASE_NAME);
  }

  /** The JDBC client renders timestamp columns with the time zone returned by the server. */
  @Test
  public void testJdbcRenderingWithTz() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT)) {
      connection.setClientInfo("time_zone", "+00:00");
      try (Statement statement = connection.createStatement()) {
        statement.execute("USE " + DATABASE_NAME);
        try (ResultSet resultSet =
            statement.executeQuery("SELECT time, s1 FROM extract_table TZ('America/Chicago')")) {
          assertTrue(resultSet.next());
          String time = resultSet.getString(1);
          assertEquals("2026-12-05T19:29:46.374-06:00", time);
          assertTrue(time.endsWith("-06:00"));
          assertEquals("2026-12-05T19:29:46.374", time.substring(0, time.length() - 6));
          assertEquals(1, resultSet.getInt(2));
          assertFalse(resultSet.next());
        }

        try (ResultSet resultSet =
            statement.executeQuery("SELECT time, s1 FROM extract_table TZ('UTC')")) {
          assertTrue(resultSet.next());
          String time = resultSet.getString(1);
          assertEquals("2026-12-06T01:29:46.374Z", time);
          assertTrue(time.endsWith("Z"));
          assertEquals(1, resultSet.getInt(2));
          assertFalse(resultSet.next());
        }
      }
    }
  }

  /**
   * TZ is a non-reserved keyword: it stays valid as an unquoted database, table, column and alias
   * name, and the TZ() clause accepts the same string literals as the other string clauses.
   */
  @Test
  public void testTzAsIdentifier() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE tz");
      try {
        statement.execute("USE tz");
        statement.execute("CREATE TABLE tz (device_id STRING TAG, tz INT32 FIELD)");
        statement.execute(
            "INSERT INTO tz(time, device_id, tz)"
                + " VALUES (2024-06-15T12:00:00.000+00:00, 'd1', 7)");

        // database, table and column are all named tz
        try (ResultSet resultSet = statement.executeQuery("SELECT tz FROM tz")) {
          assertTrue(resultSet.next());
          assertEquals(7, resultSet.getInt("tz"));
          assertFalse(resultSet.next());
        }

        // tz as the select alias
        try (ResultSet resultSet = statement.executeQuery("SELECT tz AS tz FROM tz")) {
          assertTrue(resultSet.next());
          assertEquals(7, resultSet.getInt("tz"));
          assertFalse(resultSet.next());
        }

        // tz as the table alias, with its column alias list right after it; the list covers all
        // three visible columns (time, device_id, tz)
        try (ResultSet resultSet = statement.executeQuery("SELECT tz.c FROM tz tz(a, b, c)")) {
          assertTrue(resultSet.next());
          assertEquals(7, resultSet.getInt(1));
          assertFalse(resultSet.next());
        }

        // the alias and its column list sit right before the closing parenthesis
        try (ResultSet resultSet =
            statement.executeQuery("SELECT x.c FROM (SELECT tz.c FROM tz tz(a, b, c)) x")) {
          assertTrue(resultSet.next());
          assertEquals(7, resultSet.getInt(1));
          assertFalse(resultSet.next());
        }

        // the TZ clause accepts plain and Unicode string literals; 12:00Z is 07:00 in Chicago
        for (String literal :
            new String[] {
              "'America/Chicago'", "U&'America/Chicago'", "U&'America!002FChicago' UESCAPE '!'"
            }) {
          try (ResultSet resultSet =
              statement.executeQuery(
                  "SELECT EXTRACT(HOUR FROM time) AS h FROM tz TZ(" + literal + ")")) {
            assertTrue(resultSet.next());
            assertEquals(7, resultSet.getInt("h"));
            assertFalse(resultSet.next());
          }
        }
      } finally {
        statement.execute("USE " + DATABASE_NAME);
        statement.execute("DROP DATABASE tz");
      }
    }
  }

  /**
   * Queries carrying TZ() behave the same through ITableSession and JDBC PreparedStatement: the
   * session returns raw epoch values computed with the query zone, and the prepared statement
   * renders timestamps with it.
   */
  @Test
  public void testTzThroughSessionAndPreparedStatement() throws Exception {
    try (ITableSession session =
            EnvFactory.getEnv().getTableSessionConnectionWithDB(DATABASE_NAME);
        SessionDataSet dataSet =
            session.executeQueryStatement(
                "SELECT time, s1, date_bin(1d, time, 0) AS bucket"
                    + " FROM extract_table TZ('America/Chicago')")) {
      RowRecord record = dataSet.next();
      assertEquals(DEC_2026_EPOCH_MS, record.getFields().get(0).getLongV());
      assertEquals(1, record.getFields().get(1).getIntV());
      assertEquals(DEC_5_CHICAGO_EPOCH_MS, record.getFields().get(2).getLongV());
      assertFalse(dataSet.hasNext());
    }

    try (Connection connection = getRawConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      try (PreparedStatement preparedStatement =
              connection.prepareStatement(
                  "SELECT time, date_bin(1d, time, 0) AS bucket"
                      + " FROM extract_table TZ('America/Chicago')");
          ResultSet resultSet = preparedStatement.executeQuery()) {
        assertTrue(resultSet.next());
        assertEquals("2026-12-05T19:29:46.374-06:00", resultSet.getString(1));
        assertEquals("2026-12-05T00:00:00.000-06:00", resultSet.getString(2));
        assertFalse(resultSet.next());
      }
    }
  }

  /** Cluster envs wrap the JDBC connection; prepareStatement needs the underlying one. */
  private static Connection getRawConnection() throws SQLException {
    Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
    if (connection instanceof ClusterTestConnection) {
      return ((ClusterTestConnection) connection).writeConnection.getUnderlyingConnection();
    }
    return connection;
  }

  private static void assertGapFillBuckets(
      String sql, long[] expectedEpochs, String[] expectedTimes, Integer[] expectedValues)
      throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT)) {
      connection.setClientInfo("time_zone", "+00:00");
      try (Statement statement = connection.createStatement()) {
        statement.execute("USE " + DATABASE_NAME);
        try (ResultSet resultSet = statement.executeQuery(sql)) {
          for (int i = 0; i < expectedEpochs.length; i++) {
            assertTrue(resultSet.next());
            assertEquals(expectedTimes[i], resultSet.getString("bucket"));
            assertEquals(expectedEpochs[i], resultSet.getTimestamp("bucket").getTime());
            if (expectedValues[i] == null) {
              resultSet.getInt("v");
              assertNull(resultSet.getObject("v"));
            } else {
              assertEquals(expectedValues[i].longValue(), resultSet.getLong("v"));
            }
          }
          assertFalse(resultSet.next());
        }
      }
    }
  }
}
