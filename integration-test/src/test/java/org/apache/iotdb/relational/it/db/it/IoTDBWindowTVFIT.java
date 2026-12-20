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

import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.itbase.runtime.ClusterTestResultSet;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.apache.iotdb.db.it.utils.TestUtils.*;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class, TableClusterIT.class})
public class IoTDBWindowTVFIT {
  private static final String DATABASE_NAME = "test";
  private static final double DELTA = 1e-9;
  private static final String[] sqls =
      new String[] {
        "CREATE DATABASE " + DATABASE_NAME,
        "USE " + DATABASE_NAME,
        "create table bid (stock_id string tag, price double field, s1 double field)",
        "insert into bid values (2021-01-01T09:05:00, 'AAPL', 100.0, 101)",
        "insert into bid values (2021-01-01T09:07:00, 'AAPL', 103.0, 101)",
        "insert into bid values (2021-01-01T09:09:00, 'AAPL', 102.0, 101)",
        "insert into bid values (2021-01-01T09:06:00, 'TESL', 200.0, 102)",
        "insert into bid values (2021-01-01T09:07:00, 'TESL', 202.0, 202)",
        "insert into bid values (2021-01-01T09:15:00, 'TESL', 195.0, 332)",
        "create table multi_type (device_id string tag, int_val int32 field, long_val int64 field, float_val float field, double_val double field, bool_val boolean field, str_val string field, blob_val blob field, ts_val timestamp field, date_val date field)",
        "insert into multi_type values (2021-01-01T09:00:00, 'device1', 1, null, 1.0, null, null, '1', null, 2021-01-01T09:00:00, null)",
        "insert into multi_type values (2021-01-01T09:01:00, 'device1', 2, 2, 2.0, 2.0, true, '1', X'01', 2021-01-01T09:00:00, '2021-01-01')",
        "insert into multi_type values (2021-01-01T09:02:00, 'device1', 3, 3, 3.0, 3.0, null, '2', X'02', 2021-01-01T10:00:00, '2021-01-02')",
        "insert into multi_type values (2021-01-01T09:03:00, 'device1', null, null, null, null, false, null, null, null, null)",
        "insert into multi_type values (2021-01-01T09:04:00, 'device1', null, null, null, null, null, null, null, null, null)",
        "insert into multi_type values (2021-01-01T09:05:00, 'device1', 3, 3, 3.0, 3.0, false, '2', X'02', 2021-01-01T10:00:00, '2021-01-02')",
        "create table t1 (value double field, value1 int32 field)",
        "insert into t1 values (1, 1, 0),(2, 2, 0),(3, 1, 0),(4, 1, 0),(5, 1, 0),(6, 1.2, 0),(7, 1, 0),(8, 1, 0),(9, 2, 0),(10, 3, 0),(11, 4, 0),(12, 3, 0),(13, 2, 0),(14, 3, 0),(15, 4, 0),(16, 2, 0),(17, 1, 0),(18, 1, 0),(19, 1, 0),(20, 1, 0),(21, 1, 0),(41, 1, 0),(42, 2, 0),(43, 3, 0),(44, 4, 0),(45, 3, 0),(46, 2, 0),(47, 2, 0),(48, 2, 0),(49, 2, 0),(50, 2, 0),(51, 2, 0),(52, 2, 0)",
        "CREATE TABLE pattern_partitions(device_id STRING TAG, value DOUBLE FIELD)",
        "INSERT INTO pattern_partitions(time, device_id, value) VALUES "
            + "(1, 'd0', 1), "
            + "(1, 'd1', 1), (2, 'd1', 2), (3, 'd1', 3), (4, 'd1', 2), (5, 'd1', 1), "
            + "(1, 'd1_singleton', 10), "
            + "(1, 'd2', 10), (2, 'd2', 20), (3, 'd2', 30), (4, 'd2', 20), (5, 'd2', 10), "
            + "(1, 'd3', 1)",
        "CREATE TABLE pattern_regression(device_id STRING TAG, value DOUBLE FIELD, tag_no INT32 FIELD)",
        "INSERT INTO pattern_regression(time, device_id, value, tag_no) VALUES "
            + "(1, 'overlap', 1, 10), (2, 'overlap', 3, 20), (3, 'overlap', 1, 30), "
            + "(4, 'overlap', 3, 40), (5, 'overlap', 1, 50), (6, 'overlap', 3, 60), "
            + "(7, 'overlap', 1, 70), (8, 'overlap', 3, 80), (9, 'overlap', 1, 90), "
            + "(1, 'with_null', null, 1), (2, 'with_null', 1, 2), (3, 'with_null', 2, 3), "
            + "(4, 'with_null', 3, 4), (5, 'with_null', 2, 5), (6, 'with_null', 1, 6), "
            + "(7, 'with_null', null, 7), "
            + "(1, 'nested', 1, 1), (2, 'nested', 2, 2), (3, 'nested', 3, 3), "
            + "(4, 'nested', 2, 4), (5, 'nested', 1, 5), (6, 'nested', 2, 6), "
            + "(7, 'nested', 3, 7), (8, 'nested', 2, 8), (9, 'nested', 1, 9), "
            + "(1, 'same_sign_nested', 3, 1), (2, 'same_sign_nested', 1, 2), "
            + "(3, 'same_sign_nested', 2, 3), (4, 'same_sign_nested', 1, 4), "
            + "(5, 'same_sign_nested', 2, 5), (6, 'same_sign_nested', 1, 6), "
            + "(7, 'same_sign_nested', 2, 7), "
            + "(1, 'se_cache_smooth', 0, 1), (2, 'se_cache_smooth', 16, 2), "
            + "(3, 'se_cache_smooth', 80, 3), (4, 'se_cache_smooth', 0, 4), "
            + "(5, 'se_cache_smooth', 1, 5), (6, 'se_cache_smooth', 2, 6), "
            + "(7, 'se_cache_smooth', 0, 7), (8, 'se_cache_smooth', 2, 8), "
            + "(9, 'se_cache_smooth', 0, 9), "
            + "(4, 'se_cache_suffix', 0, 4), (5, 'se_cache_suffix', 1, 5), "
            + "(6, 'se_cache_suffix', 2, 6), (7, 'se_cache_suffix', 0, 7), "
            + "(8, 'se_cache_suffix', 2, 8), (9, 'se_cache_suffix', 0, 9)",
        // M4 table function test data
        "CREATE TABLE table1(device_id STRING TAG, s1 DOUBLE FIELD, s2 DOUBLE FIELD, s3 STRING FIELD)",
        "INSERT INTO table1(time, device_id, s1, s2, s3) VALUES (1970-01-01T08:00:00.001+08:00, 'device_1', 15.0, 12.0, 'OK')",
        "INSERT INTO table1(time, device_id, s1, s2, s3) VALUES (1970-01-01T08:00:00.003+08:00, 'device_1', 5.0, null, 'OK')",
        "INSERT INTO table1(time, device_id, s1, s2, s3) VALUES (1970-01-01T08:00:00.006+08:00, 'device_1', 30.0, null, 'WARN')",
        "INSERT INTO table1(time, device_id, s1, s2, s3) VALUES (1970-01-01T08:00:00.009+08:00, 'device_1', 10.0, null, 'OK')",
        "INSERT INTO table1(time, device_id, s1, s2, s3) VALUES (1970-01-01T08:00:00.020+08:00, 'device_1', 40.0, 35.0, 'CRIT')",
        "INSERT INTO table1(time, device_id, s1, s2, s3) VALUES (1970-01-01T08:00:00.002+08:00, 'device_2', 8.0, 8.0, 'OK')",
        "INSERT INTO table1(time, device_id, s1, s2, s3) VALUES (1970-01-01T08:00:00.005+08:00, 'device_2', 25.0, 24.0, 'WARN')",
        "INSERT INTO table1(time, device_id, s1, s2, s3) VALUES (1970-01-01T08:00:00.008+08:00, 'device_2', 12.0, 13.0, 'OK')",
        "INSERT INTO table1(time, device_id, s1, s2, s3) VALUES (1970-01-01T08:00:00.011+08:00, 'device_2', 18.0, 19.0, 'OK')",
        "INSERT INTO table1(time, device_id, s1, s2, s3) VALUES (1970-01-01T08:00:00.015+08:00, 'device_2', 6.0, 7.0, 'WARN')",
        "CREATE TABLE table3(device_id STRING TAG, s1 DOUBLE FIELD, s2 DOUBLE FIELD, s3 STRING FIELD)",
        "INSERT INTO table3(time, device_id, s1, s2, s3) VALUES (1970-01-01T08:00:00.001+08:00, 'device_1', null, null, null)",
        "INSERT INTO table3(time, device_id, s1, s2, s3) VALUES (1970-01-01T08:00:00.003+08:00, 'device_1', null, null, null)",
        "INSERT INTO table3(time, device_id, s1, s2, s3) VALUES (1970-01-01T08:00:00.020+08:00, 'device_1', 40.0, 35.0, 'CRIT')",
        "CREATE TABLE table4(device_id STRING TAG, object_col BLOB FIELD)",
        "INSERT INTO table4(time, device_id, object_col) VALUES (1970-01-01T08:00:00.001+08:00, 'device_1', X'0102')",
        "CREATE TABLE table5(factory_id STRING TAG, device_id STRING TAG, s1 DOUBLE FIELD)",
        "INSERT INTO table5(time, factory_id, device_id, s1) VALUES (1970-01-01T08:00:00.001+08:00, 'F1', 'device_1', 10.0)",
        "INSERT INTO table5(time, factory_id, device_id, s1) VALUES (1970-01-01T08:00:00.005+08:00, 'F1', 'device_1', 15.0)",
        "INSERT INTO table5(time, factory_id, device_id, s1) VALUES (1970-01-01T08:00:00.009+08:00, 'F1', 'device_1', 5.0)",
        "INSERT INTO table5(time, factory_id, device_id, s1) VALUES (1970-01-01T08:00:00.002+08:00, 'F1', 'device_2', 20.0)",
        "INSERT INTO table5(time, factory_id, device_id, s1) VALUES (1970-01-01T08:00:00.011+08:00, 'F1', 'device_2', 25.0)",
        "INSERT INTO table5(time, factory_id, device_id, s1) VALUES (1970-01-01T08:00:00.003+08:00, 'F2', 'device_1', 30.0)",
        "CREATE TABLE sample_empty(device_id STRING TAG, v DOUBLE FIELD)",
        // derivative table function test data
        "CREATE TABLE derivative_types(device_id STRING TAG, int_val INT32 FIELD, long_val INT64 FIELD, float_val FLOAT FIELD, double_val DOUBLE FIELD)",
        "INSERT INTO derivative_types(time, device_id, int_val, long_val, float_val, double_val) VALUES (1, 'd1', 1, 10, 1.5, 1.25), (2, 'd1', 3, 30, 3.5, 3.75), (3, 'd1', 2, null, 2.5, null)",
        "CREATE TABLE derivative_dup(device_id STRING TAG, v DOUBLE FIELD)",
        "INSERT INTO derivative_dup(time, device_id, v) VALUES (1, 'd1', 1.0), (1, 'd2', 1.0), (2, 'd1', 2.0), (2, 'd2', 2.0), (3, 'd1', 3.0)",
        "CREATE TABLE derivative_null_ts(device_id STRING TAG, v DOUBLE FIELD, ts TIMESTAMP FIELD)",
        "INSERT INTO derivative_null_ts(time, device_id, v, ts) VALUES (1, 'd1', 1.0, 2021-01-01T00:00:01), (2, 'd1', 3.0, 2021-01-01T00:00:02), (3, 'd1', 100.0, null), (4, 'd1', 4.0, 2021-01-01T00:00:04)",
        "FLUSH",
        "CLEAR ATTRIBUTE CACHE",
      };

  protected static void insertData() {
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      for (String sql : sqls) {
        statement.execute(sql);
      }
    } catch (Exception e) {
      fail("insertData failed.");
    }
  }

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().getConfig().getCommonConfig().setSortBufferSize(512 * 1024);
    EnvFactory.getEnv().initClusterEnvironment();
    insertData();
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testHopFunction() {
    String[] expectedHeader =
        new String[] {"window_start", "window_end", "time", "stock_id", "price", "s1"};
    String[] retArray =
        new String[] {
          "2021-01-01T09:00:00.000Z,2021-01-01T09:10:00.000Z,2021-01-01T09:05:00.000Z,AAPL,100.0,101.0,",
          "2021-01-01T09:05:00.000Z,2021-01-01T09:15:00.000Z,2021-01-01T09:05:00.000Z,AAPL,100.0,101.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:10:00.000Z,2021-01-01T09:07:00.000Z,AAPL,103.0,101.0,",
          "2021-01-01T09:05:00.000Z,2021-01-01T09:15:00.000Z,2021-01-01T09:07:00.000Z,AAPL,103.0,101.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:10:00.000Z,2021-01-01T09:09:00.000Z,AAPL,102.0,101.0,",
          "2021-01-01T09:05:00.000Z,2021-01-01T09:15:00.000Z,2021-01-01T09:09:00.000Z,AAPL,102.0,101.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:10:00.000Z,2021-01-01T09:06:00.000Z,TESL,200.0,102.0,",
          "2021-01-01T09:05:00.000Z,2021-01-01T09:15:00.000Z,2021-01-01T09:06:00.000Z,TESL,200.0,102.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:10:00.000Z,2021-01-01T09:07:00.000Z,TESL,202.0,202.0,",
          "2021-01-01T09:05:00.000Z,2021-01-01T09:15:00.000Z,2021-01-01T09:07:00.000Z,TESL,202.0,202.0,",
          "2021-01-01T09:10:00.000Z,2021-01-01T09:20:00.000Z,2021-01-01T09:15:00.000Z,TESL,195.0,332.0,",
          "2021-01-01T09:15:00.000Z,2021-01-01T09:25:00.000Z,2021-01-01T09:15:00.000Z,TESL,195.0,332.0,",
        };
    tableResultSetEqualTest(
        "SELECT * FROM HOP(DATA => bid, TIMECOL => 'time', SLIDE => 5m, SIZE => 10m) ORDER BY stock_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
    assertTimeWindowOrdering(
        "HOP(DATA => bid, TIMECOL => 'time', SLIDE => 5m, SIZE => 10m)", expectedHeader, retArray);

    expectedHeader = new String[] {"window_start", "window_end", "stock_id", "sum"};
    retArray =
        new String[] {
          "2021-01-01T09:00:00.000Z,2021-01-01T09:10:00.000Z,AAPL,305.0,",
          "2021-01-01T09:05:00.000Z,2021-01-01T09:15:00.000Z,AAPL,305.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:10:00.000Z,TESL,402.0,",
          "2021-01-01T09:05:00.000Z,2021-01-01T09:15:00.000Z,TESL,402.0,",
          "2021-01-01T09:10:00.000Z,2021-01-01T09:20:00.000Z,TESL,195.0,",
          "2021-01-01T09:15:00.000Z,2021-01-01T09:25:00.000Z,TESL,195.0,",
        };
    tableResultSetEqualTest(
        "SELECT window_start, window_end, stock_id, sum(price) as sum FROM HOP(DATA => bid, TIMECOL => 'time', SLIDE => 5m, SIZE => 10m) GROUP BY window_start, window_end, stock_id ORDER BY stock_id, window_start",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    expectedHeader = new String[] {"window_start", "window_end", "stock_id", "sum"};
    retArray =
        new String[] {
          "2021-01-01T09:00:00.000Z,2021-01-01T10:00:00.000Z,AAPL,305.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T10:00:00.000Z,TESL,597.0,",
        };
    tableResultSetEqualTest(
        "SELECT window_start, window_end, stock_id, sum(price) as sum FROM HOP(DATA => bid, TIMECOL => 'time', SLIDE => 1h, SIZE => 1h) GROUP BY window_start, window_end, stock_id ORDER BY stock_id, window_start",
        expectedHeader,
        retArray,
        DATABASE_NAME);
    expectedHeader = new String[] {"window_start", "window_end", "stock_id", "sum"};
    retArray =
        new String[] {
          "2021-01-01T09:07:00.000Z,2021-01-01T09:08:00.000Z,AAPL,103.0,",
          "2021-01-01T09:09:00.000Z,2021-01-01T09:10:00.000Z,AAPL,102.0,",
          "2021-01-01T09:07:00.000Z,2021-01-01T09:08:00.000Z,TESL,202.0,",
          "2021-01-01T09:15:00.000Z,2021-01-01T09:16:00.000Z,TESL,195.0,",
        };
    tableResultSetEqualTest(
        "SELECT window_start, window_end, stock_id, sum(price) as sum FROM HOP(DATA => bid, TIMECOL => 'time', SLIDE => 1m, SIZE => 1m, ORIGIN => 2021-01-01T09:07:00) GROUP BY window_start, window_end, stock_id ORDER BY stock_id, window_start",
        expectedHeader,
        retArray,
        DATABASE_NAME);
    retArray =
        new String[] {
          "2021-01-01T09:07:00.000Z,2021-01-01T09:08:00.000Z,AAPL,103.0,",
          "2021-01-01T09:07:00.000Z,2021-01-01T09:08:00.000Z,TESL,202.0,",
        };
    tableResultSetEqualTest(
        "SELECT window_start, window_end, stock_id, sum(price) as sum FROM HOP(DATA => bid, TIMECOL => 'time', SLIDE => 1h, SIZE => 1m, ORIGIN => 2021-01-01T09:07:00) GROUP BY window_start, window_end, stock_id ORDER BY stock_id, window_start",
        expectedHeader,
        retArray,
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM HOP(DATA => bid, TIMECOL => 'time', SLIDE => -300000, SIZE => 600000) ORDER BY stock_id, time",
        "Invalid scalar argument SLIDE, should be a positive value",
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM HOP(DATA => bid, TIMECOL => 'time', SLIDE => 300000, SIZE => -600000) ORDER BY stock_id, time",
        "Invalid scalar argument SIZE, should be a positive value",
        DATABASE_NAME);
  }

  @Test
  public void testSessionFunction() {
    String[] expectedHeader =
        new String[] {"window_start", "window_end", "time", "stock_id", "price", "s1"};
    String[] retArray =
        new String[] {
          "2021-01-01T09:05:00.000Z,2021-01-01T09:09:00.000Z,2021-01-01T09:05:00.000Z,AAPL,100.0,101.0,",
          "2021-01-01T09:05:00.000Z,2021-01-01T09:09:00.000Z,2021-01-01T09:07:00.000Z,AAPL,103.0,101.0,",
          "2021-01-01T09:05:00.000Z,2021-01-01T09:09:00.000Z,2021-01-01T09:09:00.000Z,AAPL,102.0,101.0,",
          "2021-01-01T09:06:00.000Z,2021-01-01T09:07:00.000Z,2021-01-01T09:06:00.000Z,TESL,200.0,102.0,",
          "2021-01-01T09:06:00.000Z,2021-01-01T09:07:00.000Z,2021-01-01T09:07:00.000Z,TESL,202.0,202.0,",
          "2021-01-01T09:15:00.000Z,2021-01-01T09:15:00.000Z,2021-01-01T09:15:00.000Z,TESL,195.0,332.0,",
        };
    tableResultSetEqualTest(
        "SELECT * FROM SESSION(DATA => bid PARTITION BY stock_id ORDER BY time, TIMECOL => 'time', GAP => 2m) ORDER BY stock_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
    expectedHeader = new String[] {"window_start", "window_end", "stock_id", "sum"};
    retArray =
        new String[] {
          "2021-01-01T09:05:00.000Z,2021-01-01T09:09:00.000Z,AAPL,305.0,",
          "2021-01-01T09:06:00.000Z,2021-01-01T09:07:00.000Z,TESL,402.0,",
          "2021-01-01T09:15:00.000Z,2021-01-01T09:15:00.000Z,TESL,195.0,",
        };
    tableResultSetEqualTest(
        "SELECT window_start, window_end, stock_id, sum(price) as sum FROM SESSION(DATA => bid PARTITION BY stock_id ORDER BY time, GAP => 2m) GROUP BY window_start, window_end, stock_id ORDER BY stock_id, window_start",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testNestedSessionWithPermutedPartitionColumns() {
    String[] expectedHeader =
        new String[] {
          "window_start",
          "window_end",
          "inner_start",
          "inner_end",
          "time",
          "factory_id",
          "device_id",
          "s1"
        };
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.001Z,1970-01-01T00:00:00.001Z,1970-01-01T00:00:00.001Z,1970-01-01T00:00:00.009Z,1970-01-01T00:00:00.001Z,F1,device_1,10.0,",
          "1970-01-01T00:00:00.005Z,1970-01-01T00:00:00.005Z,1970-01-01T00:00:00.001Z,1970-01-01T00:00:00.009Z,1970-01-01T00:00:00.005Z,F1,device_1,15.0,",
          "1970-01-01T00:00:00.009Z,1970-01-01T00:00:00.009Z,1970-01-01T00:00:00.001Z,1970-01-01T00:00:00.009Z,1970-01-01T00:00:00.009Z,F1,device_1,5.0,",
          "1970-01-01T00:00:00.002Z,1970-01-01T00:00:00.002Z,1970-01-01T00:00:00.002Z,1970-01-01T00:00:00.002Z,1970-01-01T00:00:00.002Z,F1,device_2,20.0,",
          "1970-01-01T00:00:00.011Z,1970-01-01T00:00:00.011Z,1970-01-01T00:00:00.011Z,1970-01-01T00:00:00.011Z,1970-01-01T00:00:00.011Z,F1,device_2,25.0,",
          "1970-01-01T00:00:00.003Z,1970-01-01T00:00:00.003Z,1970-01-01T00:00:00.003Z,1970-01-01T00:00:00.003Z,1970-01-01T00:00:00.003Z,F2,device_1,30.0,"
        };
    // The outer PARTITION BY lists the same columns as the inner one in a different order; the
    // result must be identical to the same-order variant (next test).
    String sql =
        "SELECT window_start, window_end, inner_start, inner_end, time, factory_id, device_id, s1 "
            + "FROM SESSION(DATA => ("
            + "    SELECT window_start AS inner_start, window_end AS inner_end, time, factory_id, device_id, s1 "
            + "    FROM SESSION(DATA => table5 PARTITION BY (factory_id, device_id) ORDER BY time, GAP => 5ms)"
            + ") PARTITION BY (device_id, factory_id) ORDER BY time, GAP => 3ms) "
            + "ORDER BY factory_id, device_id, time";
    tableResultSetEqualTest(sql, expectedHeader, retArray, DATABASE_NAME);
  }

  @Test
  public void testNestedSessionWithSamePartitionColumnOrder() {
    String[] expectedHeader =
        new String[] {
          "window_start",
          "window_end",
          "inner_start",
          "inner_end",
          "time",
          "factory_id",
          "device_id",
          "s1"
        };
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.001Z,1970-01-01T00:00:00.001Z,1970-01-01T00:00:00.001Z,1970-01-01T00:00:00.009Z,1970-01-01T00:00:00.001Z,F1,device_1,10.0,",
          "1970-01-01T00:00:00.005Z,1970-01-01T00:00:00.005Z,1970-01-01T00:00:00.001Z,1970-01-01T00:00:00.009Z,1970-01-01T00:00:00.005Z,F1,device_1,15.0,",
          "1970-01-01T00:00:00.009Z,1970-01-01T00:00:00.009Z,1970-01-01T00:00:00.001Z,1970-01-01T00:00:00.009Z,1970-01-01T00:00:00.009Z,F1,device_1,5.0,",
          "1970-01-01T00:00:00.002Z,1970-01-01T00:00:00.002Z,1970-01-01T00:00:00.002Z,1970-01-01T00:00:00.002Z,1970-01-01T00:00:00.002Z,F1,device_2,20.0,",
          "1970-01-01T00:00:00.011Z,1970-01-01T00:00:00.011Z,1970-01-01T00:00:00.011Z,1970-01-01T00:00:00.011Z,1970-01-01T00:00:00.011Z,F1,device_2,25.0,",
          "1970-01-01T00:00:00.003Z,1970-01-01T00:00:00.003Z,1970-01-01T00:00:00.003Z,1970-01-01T00:00:00.003Z,1970-01-01T00:00:00.003Z,F2,device_1,30.0,"
        };
    // Reference case: both levels list the PARTITION BY columns in the same order.
    String sql =
        "SELECT window_start, window_end, inner_start, inner_end, time, factory_id, device_id, s1 "
            + "FROM SESSION(DATA => ("
            + "    SELECT window_start AS inner_start, window_end AS inner_end, time, factory_id, device_id, s1 "
            + "    FROM SESSION(DATA => table5 PARTITION BY (factory_id, device_id) ORDER BY time, GAP => 5ms)"
            + ") PARTITION BY (factory_id, device_id) ORDER BY time, GAP => 3ms) "
            + "ORDER BY factory_id, device_id, time";
    tableResultSetEqualTest(sql, expectedHeader, retArray, DATABASE_NAME);
  }

  @Test
  public void testThreeLevelNestedSessionWithPermutedPartitionColumns() {
    String[] expectedHeader =
        new String[] {"window_start", "window_end", "time", "factory_id", "device_id", "s1"};
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.001Z,1970-01-01T00:00:00.009Z,1970-01-01T00:00:00.001Z,F1,device_1,10.0,",
          "1970-01-01T00:00:00.001Z,1970-01-01T00:00:00.009Z,1970-01-01T00:00:00.005Z,F1,device_1,15.0,",
          "1970-01-01T00:00:00.001Z,1970-01-01T00:00:00.009Z,1970-01-01T00:00:00.009Z,F1,device_1,5.0,",
          "1970-01-01T00:00:00.002Z,1970-01-01T00:00:00.002Z,1970-01-01T00:00:00.002Z,F1,device_2,20.0,",
          "1970-01-01T00:00:00.011Z,1970-01-01T00:00:00.011Z,1970-01-01T00:00:00.011Z,F1,device_2,25.0,",
          "1970-01-01T00:00:00.003Z,1970-01-01T00:00:00.003Z,1970-01-01T00:00:00.003Z,F2,device_1,30.0,"
        };
    // Adjacent levels list the same PARTITION BY columns in different orders.
    String sql =
        "SELECT window_start, window_end, time, factory_id, device_id, s1 "
            + "FROM SESSION(DATA => ("
            + "    SELECT window_start AS mid_start, window_end AS mid_end, inner_start, inner_end, time, factory_id, device_id, s1 "
            + "    FROM SESSION(DATA => ("
            + "        SELECT window_start AS inner_start, window_end AS inner_end, time, factory_id, device_id, s1 "
            + "        FROM SESSION(DATA => table5 PARTITION BY (factory_id, device_id) ORDER BY time, GAP => 5ms)"
            + "    ) PARTITION BY (device_id, factory_id) ORDER BY time, GAP => 3ms)"
            + ") PARTITION BY (factory_id, device_id) ORDER BY time, GAP => 5ms) "
            + "ORDER BY factory_id, device_id, time";
    tableResultSetEqualTest(sql, expectedHeader, retArray, DATABASE_NAME);
  }

  @Test
  public void testVariationFunction() {
    String[] expectedHeader = new String[] {"window_index", "time", "stock_id", "price", "s1"};
    String[] retArray =
        new String[] {
          "0,2021-01-01T09:05:00.000Z,AAPL,100.0,101.0,",
          "1,2021-01-01T09:07:00.000Z,AAPL,103.0,101.0,",
          "1,2021-01-01T09:09:00.000Z,AAPL,102.0,101.0,",
          "0,2021-01-01T09:06:00.000Z,TESL,200.0,102.0,",
          "0,2021-01-01T09:07:00.000Z,TESL,202.0,202.0,",
          "1,2021-01-01T09:15:00.000Z,TESL,195.0,332.0,",
        };
    tableResultSetEqualTest(
        "SELECT * FROM VARIATION(DATA => bid PARTITION BY stock_id ORDER BY time, COL => 'price', DELTA => 2.0) ORDER BY stock_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
    expectedHeader = new String[] {"start_time", "end_time", "stock_id", "avg"};
    retArray =
        new String[] {
          "2021-01-01T09:05:00.000Z,2021-01-01T09:05:00.000Z,AAPL,100.0,",
          "2021-01-01T09:07:00.000Z,2021-01-01T09:09:00.000Z,AAPL,102.5,",
          "2021-01-01T09:06:00.000Z,2021-01-01T09:07:00.000Z,TESL,201.0,",
          "2021-01-01T09:15:00.000Z,2021-01-01T09:15:00.000Z,TESL,195.0,",
        };
    tableResultSetEqualTest(
        "SELECT first(time) as start_time, last(time) as end_time, stock_id, avg(price) as avg FROM VARIATION(DATA => bid PARTITION BY stock_id ORDER BY time, COL => 'price', DELTA => 2.0) GROUP BY window_index, stock_id ORDER BY stock_id, window_index",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testVariationWithMultiTypeAndNullValue() {
    // Test case 1: int_val with delta=1.0, ignore_null=false
    String[] expectedHeader = new String[] {"window_index", "time", "device_id", "int_val"};
    String[] retArray =
        new String[] {
          "0,2021-01-01T09:00:00.000Z,device1,1,",
          "0,2021-01-01T09:01:00.000Z,device1,2,",
          "1,2021-01-01T09:02:00.000Z,device1,3,",
          "2,2021-01-01T09:03:00.000Z,device1,null,",
          "2,2021-01-01T09:04:00.000Z,device1,null,",
          "3,2021-01-01T09:05:00.000Z,device1,3,"
        };
    tableResultSetEqualTest(
        "SELECT window_index, time, device_id, int_val FROM variation(multi_type order by time, 'int_val', 1.0, false) order by window_index, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // Test case 2: long_val column with delta=1.0, ignore_null=false
    expectedHeader = new String[] {"window_index", "time", "device_id", "long_val"};
    retArray =
        new String[] {
          "0,2021-01-01T09:00:00.000Z,device1,null,",
          "1,2021-01-01T09:01:00.000Z,device1,2,",
          "1,2021-01-01T09:02:00.000Z,device1,3,",
          "2,2021-01-01T09:03:00.000Z,device1,null,",
          "2,2021-01-01T09:04:00.000Z,device1,null,",
          "3,2021-01-01T09:05:00.000Z,device1,3,"
        };
    tableResultSetEqualTest(
        "SELECT window_index, time, device_id, long_val FROM variation(multi_type ORDER BY time, 'long_val', 1.0, false)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // Test case 3: float_val with delta=1.0, ignore_null=true
    expectedHeader = new String[] {"window_index", "time", "device_id", "float_val"};
    retArray =
        new String[] {
          "0,2021-01-01T09:00:00.000Z,device1,1.0,",
          "0,2021-01-01T09:01:00.000Z,device1,2.0,",
          "1,2021-01-01T09:02:00.000Z,device1,3.0,",
          "1,2021-01-01T09:03:00.000Z,device1,null,",
          "1,2021-01-01T09:04:00.000Z,device1,null,",
          "1,2021-01-01T09:05:00.000Z,device1,3.0,"
        };
    tableResultSetEqualTest(
        "SELECT window_index, time, device_id, float_val FROM variation(multi_type ORDER BY time, 'float_val', 1.0, true)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // Test case 4: double_val with delta=1.0, ignore_null=true
    expectedHeader = new String[] {"window_index", "time", "device_id", "double_val"};
    retArray =
        new String[] {
          "0,2021-01-01T09:00:00.000Z,device1,null,",
          "0,2021-01-01T09:01:00.000Z,device1,2.0,",
          "0,2021-01-01T09:02:00.000Z,device1,3.0,",
          "0,2021-01-01T09:03:00.000Z,device1,null,",
          "0,2021-01-01T09:04:00.000Z,device1,null,",
          "0,2021-01-01T09:05:00.000Z,device1,3.0,"
        };
    tableResultSetEqualTest(
        "SELECT window_index, time, device_id, double_val FROM variation(multi_type ORDER BY time, 'double_val', 1.0, true)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // Test case 5: bool_val with delta=0.0, ignore_null=true
    expectedHeader = new String[] {"window_index", "time", "device_id", "bool_val"};
    retArray =
        new String[] {
          "0,2021-01-01T09:00:00.000Z,device1,null,",
          "0,2021-01-01T09:01:00.000Z,device1,true,",
          "0,2021-01-01T09:02:00.000Z,device1,null,",
          "1,2021-01-01T09:03:00.000Z,device1,false,",
          "1,2021-01-01T09:04:00.000Z,device1,null,",
          "1,2021-01-01T09:05:00.000Z,device1,false,"
        };
    tableResultSetEqualTest(
        "SELECT window_index, time, device_id, bool_val FROM variation(multi_type ORDER BY time, 'bool_val', 0.0, true)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // Test case 6: str_val with delta=0.0, ignore_null=true
    expectedHeader = new String[] {"window_index", "time", "device_id", "str_val"};
    retArray =
        new String[] {
          "0,2021-01-01T09:00:00.000Z,device1,1,",
          "0,2021-01-01T09:01:00.000Z,device1,1,",
          "1,2021-01-01T09:02:00.000Z,device1,2,",
          "1,2021-01-01T09:03:00.000Z,device1,null,",
          "1,2021-01-01T09:04:00.000Z,device1,null,",
          "1,2021-01-01T09:05:00.000Z,device1,2,"
        };
    tableResultSetEqualTest(
        "SELECT window_index, time, device_id, str_val FROM variation(multi_type ORDER BY time, 'str_val', 0.0, true)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // Test case 7: blob_val with delta=0.0, ignore_null=false
    expectedHeader = new String[] {"window_index", "time", "device_id", "blob_val"};
    retArray =
        new String[] {
          "0,2021-01-01T09:00:00.000Z,device1,null,",
          "1,2021-01-01T09:01:00.000Z,device1,0x01,",
          "2,2021-01-01T09:02:00.000Z,device1,0x02,",
          "3,2021-01-01T09:03:00.000Z,device1,null,",
          "3,2021-01-01T09:04:00.000Z,device1,null,",
          "4,2021-01-01T09:05:00.000Z,device1,0x02,"
        };
    tableResultSetEqualTest(
        "SELECT window_index, time, device_id, blob_val FROM variation(multi_type ORDER BY time, 'blob_val', 0.0, false)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // Test case 8: ts_val with delta=0.0, ignore_null=false
    expectedHeader = new String[] {"window_index", "time", "device_id", "ts_val"};
    retArray =
        new String[] {
          "0,2021-01-01T09:00:00.000Z,device1,2021-01-01T09:00:00.000Z,",
          "0,2021-01-01T09:01:00.000Z,device1,2021-01-01T09:00:00.000Z,",
          "1,2021-01-01T09:02:00.000Z,device1,2021-01-01T10:00:00.000Z,",
          "2,2021-01-01T09:03:00.000Z,device1,null,",
          "2,2021-01-01T09:04:00.000Z,device1,null,",
          "3,2021-01-01T09:05:00.000Z,device1,2021-01-01T10:00:00.000Z,"
        };
    tableResultSetEqualTest(
        "SELECT window_index, time, device_id, ts_val FROM variation(DATA=>multi_type ORDER BY time, COL=>'ts_val', ignore_null=>false)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // Test case 9: date_val with delta=0.0, ignore_null=true (use default parameter)
    expectedHeader = new String[] {"window_index", "time", "device_id", "date_val"};
    retArray =
        new String[] {
          "0,2021-01-01T09:00:00.000Z,device1,null,",
          "0,2021-01-01T09:01:00.000Z,device1,2021-01-01,",
          "1,2021-01-01T09:02:00.000Z,device1,2021-01-02,",
          "1,2021-01-01T09:03:00.000Z,device1,null,",
          "1,2021-01-01T09:04:00.000Z,device1,null,",
          "1,2021-01-01T09:05:00.000Z,device1,2021-01-02,"
        };
    tableResultSetEqualTest(
        "SELECT window_index, time, device_id, date_val FROM variation(multi_type ORDER BY time, 'date_val', 0.0)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // Test case 10: check illegal type when delta!=0
    List<String> illegalCol =
        Arrays.asList("bool_val", "str_val", "blob_val", "ts_val", "date_val");
    for (String col : illegalCol) {
      tableAssertTestFail(
          "SELECT * FROM variation(multi_type, '" + col + "', 1.0, true)",
          "The column type must be numeric if DELTA is not 0",
          DATABASE_NAME);
    }
  }

  @Test
  public void testCapacityFunction() {
    String[] expectedHeader = new String[] {"window_index", "time", "stock_id", "price", "s1"};
    String[] retArray =
        new String[] {
          "0,2021-01-01T09:05:00.000Z,AAPL,100.0,101.0,",
          "0,2021-01-01T09:07:00.000Z,AAPL,103.0,101.0,",
          "1,2021-01-01T09:09:00.000Z,AAPL,102.0,101.0,",
          "0,2021-01-01T09:06:00.000Z,TESL,200.0,102.0,",
          "0,2021-01-01T09:07:00.000Z,TESL,202.0,202.0,",
          "1,2021-01-01T09:15:00.000Z,TESL,195.0,332.0,",
        };
    tableResultSetEqualTest(
        "SELECT * FROM CAPACITY(DATA => bid PARTITION BY stock_id ORDER BY time, SIZE => 2) ORDER BY stock_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
    expectedHeader = new String[] {"start_time", "end_time", "stock_id", "avg"};
    retArray =
        new String[] {
          "2021-01-01T09:05:00.000Z,2021-01-01T09:07:00.000Z,AAPL,101.5,",
          "2021-01-01T09:09:00.000Z,2021-01-01T09:09:00.000Z,AAPL,102.0,",
          "2021-01-01T09:06:00.000Z,2021-01-01T09:07:00.000Z,TESL,201.0,",
          "2021-01-01T09:15:00.000Z,2021-01-01T09:15:00.000Z,TESL,195.0,",
        };
    tableResultSetEqualTest(
        "SELECT first(time) as start_time, last(time) as end_time, stock_id, avg(price) as avg FROM CAPACITY(DATA => bid PARTITION BY stock_id ORDER BY time, SIZE => 2) GROUP BY window_index, stock_id ORDER BY stock_id, window_index",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // CAPACITY with SLIDE=2 (same as SIZE=2, should behave identically to no SLIDE)
    expectedHeader = new String[] {"window_index", "time", "stock_id", "price", "s1"};
    retArray =
        new String[] {
          "0,2021-01-01T09:05:00.000Z,AAPL,100.0,101.0,",
          "0,2021-01-01T09:07:00.000Z,AAPL,103.0,101.0,",
          "1,2021-01-01T09:09:00.000Z,AAPL,102.0,101.0,",
          "0,2021-01-01T09:06:00.000Z,TESL,200.0,102.0,",
          "0,2021-01-01T09:07:00.000Z,TESL,202.0,202.0,",
          "1,2021-01-01T09:15:00.000Z,TESL,195.0,332.0,",
        };
    tableResultSetEqualTest(
        "SELECT * FROM CAPACITY(DATA => bid PARTITION BY stock_id ORDER BY time, SIZE => 2, SLIDE => 2) ORDER BY stock_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // CAPACITY with SIZE=2, SLIDE=1 (overlapping windows)
    expectedHeader = new String[] {"window_index", "time", "stock_id", "price", "s1"};
    retArray =
        new String[] {
          "0,2021-01-01T09:05:00.000Z,AAPL,100.0,101.0,",
          "0,2021-01-01T09:07:00.000Z,AAPL,103.0,101.0,",
          "1,2021-01-01T09:07:00.000Z,AAPL,103.0,101.0,",
          "1,2021-01-01T09:09:00.000Z,AAPL,102.0,101.0,",
          "2,2021-01-01T09:09:00.000Z,AAPL,102.0,101.0,",
          "0,2021-01-01T09:06:00.000Z,TESL,200.0,102.0,",
          "0,2021-01-01T09:07:00.000Z,TESL,202.0,202.0,",
          "1,2021-01-01T09:07:00.000Z,TESL,202.0,202.0,",
          "1,2021-01-01T09:15:00.000Z,TESL,195.0,332.0,",
          "2,2021-01-01T09:15:00.000Z,TESL,195.0,332.0,",
        };
    tableResultSetEqualTest(
        "SELECT * FROM CAPACITY(DATA => bid PARTITION BY stock_id ORDER BY time, SIZE => 2, SLIDE => 1) ORDER BY stock_id, window_index, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
    assertSortedRows(
        "SELECT * FROM CAPACITY(DATA => bid PARTITION BY stock_id ORDER BY time, SIZE => 2, SLIDE => 1) ORDER BY stock_id DESC, time DESC, window_index DESC",
        expectedHeader,
        retArray,
        Comparator.comparing((String[] row) -> row[2])
            .thenComparing(row -> Instant.parse(row[1]))
            .thenComparingLong(row -> Long.parseLong(row[0]))
            .reversed());
    tableResultSetEqualTest(
        "SELECT stock_id FROM CAPACITY(DATA => bid PARTITION BY stock_id ORDER BY time, SIZE => 2, SLIDE => 1) ORDER BY stock_id",
        new String[] {"stock_id"},
        new String[] {
          "AAPL,", "AAPL,", "AAPL,", "AAPL,", "AAPL,",
          "TESL,", "TESL,", "TESL,", "TESL,", "TESL,"
        },
        DATABASE_NAME);

    // CAPACITY with SIZE=3, SLIDE=2 (overlapping windows, different params)
    expectedHeader = new String[] {"window_index", "time", "stock_id", "price", "s1"};
    retArray =
        new String[] {
          "0,2021-01-01T09:05:00.000Z,AAPL,100.0,101.0,",
          "0,2021-01-01T09:07:00.000Z,AAPL,103.0,101.0,",
          "0,2021-01-01T09:09:00.000Z,AAPL,102.0,101.0,",
          "1,2021-01-01T09:09:00.000Z,AAPL,102.0,101.0,",
          "0,2021-01-01T09:06:00.000Z,TESL,200.0,102.0,",
          "0,2021-01-01T09:07:00.000Z,TESL,202.0,202.0,",
          "0,2021-01-01T09:15:00.000Z,TESL,195.0,332.0,",
          "1,2021-01-01T09:15:00.000Z,TESL,195.0,332.0,",
        };
    tableResultSetEqualTest(
        "SELECT * FROM CAPACITY(DATA => bid PARTITION BY stock_id ORDER BY time, SIZE => 3, SLIDE => 2) ORDER BY stock_id, window_index, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // CAPACITY with SIZE=2, SLIDE=3 (gap windows, some rows discarded)
    expectedHeader = new String[] {"window_index", "time", "stock_id", "price", "s1"};
    retArray =
        new String[] {
          "0,2021-01-01T09:05:00.000Z,AAPL,100.0,101.0,",
          "0,2021-01-01T09:07:00.000Z,AAPL,103.0,101.0,",
          "0,2021-01-01T09:06:00.000Z,TESL,200.0,102.0,",
          "0,2021-01-01T09:07:00.000Z,TESL,202.0,202.0,",
        };
    tableResultSetEqualTest(
        "SELECT * FROM CAPACITY(DATA => bid PARTITION BY stock_id ORDER BY time, SIZE => 2, SLIDE => 3) ORDER BY stock_id, window_index, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // CAPACITY with SIZE=2, SLIDE=1 + GROUP BY (verify aggregation with overlapping windows)
    expectedHeader = new String[] {"stock_id", "window_index", "avg"};
    retArray =
        new String[] {
          "AAPL,0,101.5,",
          "AAPL,1,102.5,",
          "AAPL,2,102.0,",
          "TESL,0,201.0,",
          "TESL,1,198.5,",
          "TESL,2,195.0,",
        };
    tableResultSetEqualTest(
        "SELECT stock_id, window_index, avg(price) as avg FROM CAPACITY(DATA => bid PARTITION BY stock_id ORDER BY time, SIZE => 2, SLIDE => 1) GROUP BY window_index, stock_id ORDER BY stock_id, window_index",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // CAPACITY with negative SLIDE (error case)
    tableAssertTestFail(
        "SELECT * FROM CAPACITY(DATA => bid PARTITION BY stock_id ORDER BY time, SIZE => 2, SLIDE => -1) ORDER BY stock_id, time",
        "Invalid scalar argument SLIDE, should be a positive value",
        DATABASE_NAME);

    // CAPACITY with SLIDE=0 (error case)
    tableAssertTestFail(
        "SELECT * FROM CAPACITY(DATA => bid PARTITION BY stock_id ORDER BY time, SIZE => 2, SLIDE => 0) ORDER BY stock_id, time",
        "Invalid scalar argument SLIDE, should be a positive value",
        DATABASE_NAME);
  }

  @Test
  public void testTumbleFunction() {
    // TUMBLE (10m)
    String[] expectedHeader =
        new String[] {"window_start", "window_end", "time", "stock_id", "price", "s1"};
    String[] retArray =
        new String[] {
          "2021-01-01T09:00:00.000Z,2021-01-01T09:10:00.000Z,2021-01-01T09:05:00.000Z,AAPL,100.0,101.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:10:00.000Z,2021-01-01T09:07:00.000Z,AAPL,103.0,101.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:10:00.000Z,2021-01-01T09:09:00.000Z,AAPL,102.0,101.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:10:00.000Z,2021-01-01T09:06:00.000Z,TESL,200.0,102.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:10:00.000Z,2021-01-01T09:07:00.000Z,TESL,202.0,202.0,",
          "2021-01-01T09:10:00.000Z,2021-01-01T09:20:00.000Z,2021-01-01T09:15:00.000Z,TESL,195.0,332.0,",
        };
    tableResultSetEqualTest(
        "SELECT * FROM TUMBLE(DATA => bid, TIMECOL => 'time', SIZE => 10m) ORDER BY stock_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
    assertTimeWindowOrdering(
        "TUMBLE(DATA => bid, TIMECOL => 'time', SIZE => 10m)", expectedHeader, retArray);

    // TUMBLE (10m) + origin
    expectedHeader = new String[] {"window_start", "window_end", "time", "stock_id", "price", "s1"};
    retArray =
        new String[] {
          "2021-01-01T09:08:00.000Z,2021-01-01T09:18:00.000Z,2021-01-01T09:09:00.000Z,AAPL,102.0,101.0,",
          "2021-01-01T09:08:00.000Z,2021-01-01T09:18:00.000Z,2021-01-01T09:15:00.000Z,TESL,195.0,332.0,",
        };
    tableResultSetEqualTest(
        "SELECT * FROM TUMBLE(DATA => bid, TIMECOL => 'time', SIZE => 10m, ORIGIN => 2021-01-01T09:08:00) ORDER BY stock_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // TUMBLE (10m) + GROUP BY
    expectedHeader = new String[] {"window_start", "window_end", "stock_id", "sum"};
    retArray =
        new String[] {
          "2021-01-01T09:00:00.000Z,2021-01-01T09:10:00.000Z,AAPL,305.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:10:00.000Z,TESL,402.0,",
          "2021-01-01T09:10:00.000Z,2021-01-01T09:20:00.000Z,TESL,195.0,",
        };
    tableResultSetEqualTest(
        "SELECT window_start, window_end, stock_id, sum(price) as sum FROM TUMBLE(DATA => bid, TIMECOL => 'time', SIZE => 10m) GROUP BY window_start, window_end, stock_id ORDER BY stock_id, window_start",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // TUMBLE (1h) + GROUP BY
    expectedHeader = new String[] {"window_start", "window_end", "stock_id", "sum"};
    retArray =
        new String[] {
          "2021-01-01T09:00:00.000Z,2021-01-01T10:00:00.000Z,AAPL,305.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T10:00:00.000Z,TESL,597.0,",
        };
    tableResultSetEqualTest(
        "SELECT window_start, window_end, stock_id, sum(price) as sum FROM TUMBLE(DATA => bid, TIMECOL => 'time', SIZE => 1h) GROUP BY window_start, window_end, stock_id ORDER BY stock_id, window_start",
        expectedHeader,
        retArray,
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM TUMBLE(DATA => bid, TIMECOL => 'time', SIZE => 0m) ORDER BY stock_id, time",
        "Invalid scalar argument SIZE, should be a positive value",
        DATABASE_NAME);
  }

  @Test
  public void testCumulateFunction() {
    String[] expectedHeader =
        new String[] {"window_start", "window_end", "time", "stock_id", "price", "s1"};
    String[] retArray =
        new String[] {
          "2021-01-01T09:00:00.000Z,2021-01-01T09:06:00.000Z,2021-01-01T09:05:00.000Z,AAPL,100.0,101.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:12:00.000Z,2021-01-01T09:05:00.000Z,AAPL,100.0,101.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:12:00.000Z,2021-01-01T09:07:00.000Z,AAPL,103.0,101.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:12:00.000Z,2021-01-01T09:09:00.000Z,AAPL,102.0,101.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:12:00.000Z,2021-01-01T09:06:00.000Z,TESL,200.0,102.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:12:00.000Z,2021-01-01T09:07:00.000Z,TESL,202.0,202.0,",
          "2021-01-01T09:12:00.000Z,2021-01-01T09:18:00.000Z,2021-01-01T09:15:00.000Z,TESL,195.0,332.0,",
          "2021-01-01T09:12:00.000Z,2021-01-01T09:24:00.000Z,2021-01-01T09:15:00.000Z,TESL,195.0,332.0,",
        };
    tableResultSetEqualTest(
        "SELECT * FROM CUMULATE(DATA => bid, TIMECOL => 'time', STEP => 6m, SIZE => 12m) ORDER BY stock_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
    assertTimeWindowOrdering(
        "CUMULATE(DATA => bid, TIMECOL => 'time', STEP => 6m, SIZE => 12m)",
        expectedHeader,
        retArray);

    expectedHeader = new String[] {"window_start", "window_end", "time", "stock_id", "price", "s1"};
    retArray =
        new String[] {
          "2021-01-01T09:06:00.000Z,2021-01-01T09:12:00.000Z,2021-01-01T09:07:00.000Z,AAPL,103.0,101.0,",
          "2021-01-01T09:06:00.000Z,2021-01-01T09:18:00.000Z,2021-01-01T09:07:00.000Z,AAPL,103.0,101.0,",
          "2021-01-01T09:06:00.000Z,2021-01-01T09:12:00.000Z,2021-01-01T09:09:00.000Z,AAPL,102.0,101.0,",
          "2021-01-01T09:06:00.000Z,2021-01-01T09:18:00.000Z,2021-01-01T09:09:00.000Z,AAPL,102.0,101.0,",
          "2021-01-01T09:06:00.000Z,2021-01-01T09:12:00.000Z,2021-01-01T09:06:00.000Z,TESL,200.0,102.0,",
          "2021-01-01T09:06:00.000Z,2021-01-01T09:18:00.000Z,2021-01-01T09:06:00.000Z,TESL,200.0,102.0,",
          "2021-01-01T09:06:00.000Z,2021-01-01T09:12:00.000Z,2021-01-01T09:07:00.000Z,TESL,202.0,202.0,",
          "2021-01-01T09:06:00.000Z,2021-01-01T09:18:00.000Z,2021-01-01T09:07:00.000Z,TESL,202.0,202.0,",
          "2021-01-01T09:06:00.000Z,2021-01-01T09:18:00.000Z,2021-01-01T09:15:00.000Z,TESL,195.0,332.0,",
        };
    tableResultSetEqualTest(
        "SELECT * FROM CUMULATE(DATA => bid, TIMECOL => 'time', STEP => 6m, SIZE => 12m, ORIGIN => 2021-01-01T09:06:00) ORDER BY stock_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    expectedHeader = new String[] {"window_start", "window_end", "stock_id", "sum"};
    retArray =
        new String[] {
          "2021-01-01T09:00:00.000Z,2021-01-01T09:06:00.000Z,AAPL,100.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:12:00.000Z,AAPL,305.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T09:12:00.000Z,TESL,402.0,",
          "2021-01-01T09:12:00.000Z,2021-01-01T09:18:00.000Z,TESL,195.0,",
          "2021-01-01T09:12:00.000Z,2021-01-01T09:24:00.000Z,TESL,195.0,",
        };
    tableResultSetEqualTest(
        "SELECT window_start, window_end, stock_id, sum(price) as sum FROM CUMULATE(DATA => bid, TIMECOL => 'time', STEP => 6m, SIZE => 12m) GROUP BY window_start, window_end, stock_id ORDER BY stock_id, window_start, window_end",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    expectedHeader = new String[] {"window_start", "window_end", "stock_id", "sum"};
    retArray =
        new String[] {
          "2021-01-01T09:00:00.000Z,2021-01-01T10:00:00.000Z,AAPL,305.0,",
          "2021-01-01T09:00:00.000Z,2021-01-01T10:00:00.000Z,TESL,597.0,",
        };
    tableResultSetEqualTest(
        "SELECT window_start, window_end, stock_id, sum(price) as sum FROM CUMULATE(DATA => bid, TIMECOL => 'time', STEP => 1h, SIZE => 1h) GROUP BY window_start, window_end, stock_id ORDER BY stock_id, window_start",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // test UDFException
    tableAssertTestFail(
        "SELECT window_start, window_end, stock_id, sum(price) as sum FROM CUMULATE(DATA => bid, TIMECOL => 'time', STEP => 4m, SIZE => 10m) GROUP BY window_start, window_end, stock_id ORDER BY stock_id, window_start",
        "Cumulative table function requires size must be an integral multiple of step.",
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM CUMULATE(DATA => bid, TIMECOL => 'time', STEP => 0m, SIZE => 5m) ORDER BY stock_id, time",
        "Invalid scalar argument STEP, should be a positive value",
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM CUMULATE(DATA => bid, TIMECOL => 'time', STEP => 1m, SIZE => 0m) ORDER BY stock_id, time",
        "Invalid scalar argument SIZE, should be a positive value",
        DATABASE_NAME);
  }

  @Test
  public void testPatternMatchFunction() {
    String[] expectedHeader = new String[] {"match_index", "similarity", "time", "value", "value1"};

    // normal pattern query
    String[] retArray =
        new String[] {
          "0,0.7935566758468661,1970-01-01T00:00:00.001Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.002Z,2.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.003Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.004Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.005Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.006Z,1.2,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.007Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.008Z,1.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.013Z,2.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.014Z,3.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.015Z,4.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.016Z,2.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.017Z,1.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.018Z,1.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.019Z,1.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.020Z,1.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.021Z,1.0,0,",
          "2,0.2809566922077444,1970-01-01T00:00:00.041Z,1.0,0,",
          "2,0.2809566922077444,1970-01-01T00:00:00.042Z,2.0,0,",
          "2,0.2809566922077444,1970-01-01T00:00:00.043Z,3.0,0,",
          "2,0.2809566922077444,1970-01-01T00:00:00.044Z,4.0,0,",
          "2,0.2809566922077444,1970-01-01T00:00:00.045Z,3.0,0,",
          "2,0.2809566922077444,1970-01-01T00:00:00.046Z,2.0,0,",
          "2,0.2809566922077444,1970-01-01T00:00:00.047Z,2.0,0,",
          "2,0.2809566922077444,1970-01-01T00:00:00.048Z,2.0,0,",
          "2,0.2809566922077444,1970-01-01T00:00:00.049Z,2.0,0,",
          "2,0.2809566922077444,1970-01-01T00:00:00.050Z,2.0,0,",
          "2,0.2809566922077444,1970-01-01T00:00:00.051Z,2.0,0,",
          "2,0.2809566922077444,1970-01-01T00:00:00.052Z,2.0,0,",
        };
    tableResultSetEqualByDataTypeTest(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => '1.0,2.0,3.0,2.0,1.0,1.0,1.0,1.0,1.0', smooth => 0.5, threshold => 10.0, width => 1000.0, height => 500.0, smooth_On_Pattern => false)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // show how to use threshold
    retArray =
        new String[] {
          "0,0.2477352872264988,1970-01-01T00:00:00.013Z,2.0,0,",
          "0,0.2477352872264988,1970-01-01T00:00:00.014Z,3.0,0,",
          "0,0.2477352872264988,1970-01-01T00:00:00.015Z,4.0,0,",
          "0,0.2477352872264988,1970-01-01T00:00:00.016Z,2.0,0,",
          "0,0.2477352872264988,1970-01-01T00:00:00.017Z,1.0,0,",
          "0,0.2477352872264988,1970-01-01T00:00:00.018Z,1.0,0,",
          "0,0.2477352872264988,1970-01-01T00:00:00.019Z,1.0,0,",
          "0,0.2477352872264988,1970-01-01T00:00:00.020Z,1.0,0,",
          "0,0.2477352872264988,1970-01-01T00:00:00.021Z,1.0,0,",
          "1,0.2809566922077444,1970-01-01T00:00:00.041Z,1.0,0,",
          "1,0.2809566922077444,1970-01-01T00:00:00.042Z,2.0,0,",
          "1,0.2809566922077444,1970-01-01T00:00:00.043Z,3.0,0,",
          "1,0.2809566922077444,1970-01-01T00:00:00.044Z,4.0,0,",
          "1,0.2809566922077444,1970-01-01T00:00:00.045Z,3.0,0,",
          "1,0.2809566922077444,1970-01-01T00:00:00.046Z,2.0,0,",
          "1,0.2809566922077444,1970-01-01T00:00:00.047Z,2.0,0,",
          "1,0.2809566922077444,1970-01-01T00:00:00.048Z,2.0,0,",
          "1,0.2809566922077444,1970-01-01T00:00:00.049Z,2.0,0,",
          "1,0.2809566922077444,1970-01-01T00:00:00.050Z,2.0,0,",
          "1,0.2809566922077444,1970-01-01T00:00:00.051Z,2.0,0,",
          "1,0.2809566922077444,1970-01-01T00:00:00.052Z,2.0,0,",
        };
    tableResultSetEqualByDataTypeTest(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => '1.0,2.0,3.0,2.0,1.0,1.0,1.0,1.0,1.0', smooth => 0.5, threshold => 0.5, width => 1000.0, height => 500.0, smooth_On_Pattern => false)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // show how to use width
    retArray =
        new String[] {
          "0,0.7935566758468661,1970-01-01T00:00:00.001Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.002Z,2.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.003Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.004Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.005Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.006Z,1.2,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.007Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.008Z,1.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.013Z,2.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.014Z,3.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.015Z,4.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.016Z,2.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.017Z,1.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.018Z,1.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.019Z,1.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.020Z,1.0,0,",
          "1,0.2477352872264988,1970-01-01T00:00:00.021Z,1.0,0,",
        };
    tableResultSetEqualByDataTypeTest(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => '1.0,2.0,3.0,2.0,1.0,1.0,1.0,1.0,1.0', smooth => 0.5, threshold => 10.0, width => 10.0, height => 500.0, smooth_On_Pattern => false)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // show how to use height
    retArray =
        new String[] {
          "0,0.7935566758468661,1970-01-01T00:00:00.001Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.002Z,2.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.003Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.004Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.005Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.006Z,1.2,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.007Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.008Z,1.0,0,",
        };
    tableResultSetEqualByDataTypeTest(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => '1.0,2.0,3.0,2.0,1.0,1.0,1.0,1.0,1.0', smooth => 0.5, threshold => 10.0, width => 1000.0, height => 2.0, smooth_On_Pattern => false)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // show + repeat pattern
    retArray =
        new String[] {
          "0,0.7935566758468661,1970-01-01T00:00:00.001Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.002Z,2.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.003Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.004Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.005Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.006Z,1.2,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.007Z,1.0,0,",
          "0,0.7935566758468661,1970-01-01T00:00:00.008Z,1.0,0,",
          "1,1.0871707204492282,1970-01-01T00:00:00.008Z,1.0,0,",
          "1,1.0871707204492282,1970-01-01T00:00:00.009Z,2.0,0,",
          "1,1.0871707204492282,1970-01-01T00:00:00.010Z,3.0,0,",
          "1,1.0871707204492282,1970-01-01T00:00:00.011Z,4.0,0,",
          "1,1.0871707204492282,1970-01-01T00:00:00.012Z,3.0,0,",
          "1,1.0871707204492282,1970-01-01T00:00:00.013Z,2.0,0,",
          "1,1.0871707204492282,1970-01-01T00:00:00.014Z,3.0,0,",
          "1,1.0871707204492282,1970-01-01T00:00:00.015Z,4.0,0,",
          "1,1.0871707204492282,1970-01-01T00:00:00.016Z,2.0,0,",
          "1,1.0871707204492282,1970-01-01T00:00:00.017Z,1.0,0,",
          "1,1.0871707204492282,1970-01-01T00:00:00.018Z,1.0,0,",
          "1,1.0871707204492282,1970-01-01T00:00:00.019Z,1.0,0,",
          "1,1.0871707204492282,1970-01-01T00:00:00.020Z,1.0,0,",
          "1,1.0871707204492282,1970-01-01T00:00:00.021Z,1.0,0,",
          "2,0.2477352872264988,1970-01-01T00:00:00.013Z,2.0,0,",
          "2,0.2477352872264988,1970-01-01T00:00:00.014Z,3.0,0,",
          "2,0.2477352872264988,1970-01-01T00:00:00.015Z,4.0,0,",
          "2,0.2477352872264988,1970-01-01T00:00:00.016Z,2.0,0,",
          "2,0.2477352872264988,1970-01-01T00:00:00.017Z,1.0,0,",
          "2,0.2477352872264988,1970-01-01T00:00:00.018Z,1.0,0,",
          "2,0.2477352872264988,1970-01-01T00:00:00.019Z,1.0,0,",
          "2,0.2477352872264988,1970-01-01T00:00:00.020Z,1.0,0,",
          "2,0.2477352872264988,1970-01-01T00:00:00.021Z,1.0,0,",
          "3,0.2809566922077444,1970-01-01T00:00:00.041Z,1.0,0,",
          "3,0.2809566922077444,1970-01-01T00:00:00.042Z,2.0,0,",
          "3,0.2809566922077444,1970-01-01T00:00:00.043Z,3.0,0,",
          "3,0.2809566922077444,1970-01-01T00:00:00.044Z,4.0,0,",
          "3,0.2809566922077444,1970-01-01T00:00:00.045Z,3.0,0,",
          "3,0.2809566922077444,1970-01-01T00:00:00.046Z,2.0,0,",
          "3,0.2809566922077444,1970-01-01T00:00:00.047Z,2.0,0,",
          "3,0.2809566922077444,1970-01-01T00:00:00.048Z,2.0,0,",
          "3,0.2809566922077444,1970-01-01T00:00:00.049Z,2.0,0,",
          "3,0.2809566922077444,1970-01-01T00:00:00.050Z,2.0,0,",
          "3,0.2809566922077444,1970-01-01T00:00:00.051Z,2.0,0,",
          "3,0.2809566922077444,1970-01-01T00:00:00.052Z,2.0,0,",
        };
    tableResultSetEqualByDataTypeTest(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => '1.0,{2.0,3.0,2.0}+,1.0,1.0,1.0,1.0,1.0', smooth => 0.5, threshold => 100.0, width => 1000.0, height => 500.0, smooth_On_Pattern => false)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // show * repeat pattern
    retArray =
        new String[] {
          "0,0.2,1970-01-01T00:00:00.003Z,1.0,0,",
          "0,0.2,1970-01-01T00:00:00.004Z,1.0,0,",
          "0,0.2,1970-01-01T00:00:00.005Z,1.0,0,",
          "0,0.2,1970-01-01T00:00:00.006Z,1.2,0,",
          "0,0.2,1970-01-01T00:00:00.007Z,1.0,0,",
          "0,0.2,1970-01-01T00:00:00.008Z,1.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.003Z,1.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.004Z,1.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.005Z,1.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.006Z,1.2,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.007Z,1.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.008Z,1.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.009Z,2.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.010Z,3.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.011Z,4.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.012Z,3.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.013Z,2.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.014Z,3.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.015Z,4.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.016Z,2.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.017Z,1.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.018Z,1.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.019Z,1.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.020Z,1.0,0,",
          "1,1.9485993002889601,1970-01-01T00:00:00.021Z,1.0,0,",
          "2,0.0,1970-01-01T00:00:00.017Z,1.0,0,",
          "2,0.0,1970-01-01T00:00:00.018Z,1.0,0,",
          "2,0.0,1970-01-01T00:00:00.019Z,1.0,0,",
          "2,0.0,1970-01-01T00:00:00.020Z,1.0,0,",
          "2,0.0,1970-01-01T00:00:00.021Z,1.0,0,",
          "3,0.0,1970-01-01T00:00:00.046Z,2.0,0,",
          "3,0.0,1970-01-01T00:00:00.047Z,2.0,0,",
          "3,0.0,1970-01-01T00:00:00.048Z,2.0,0,",
          "3,0.0,1970-01-01T00:00:00.049Z,2.0,0,",
          "3,0.0,1970-01-01T00:00:00.050Z,2.0,0,",
          "3,0.0,1970-01-01T00:00:00.051Z,2.0,0,",
          "3,0.0,1970-01-01T00:00:00.052Z,2.0,0,",
        };
    tableResultSetEqualByDataTypeTest(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => '1.0,1.0,{1.0,2.0,3.0,2.0}*,1.0,1.0,1.0,1.0,1.0', smooth => 0.5, threshold => 100.0, width => 1000.0, height => 500.0, smooth_On_Pattern => false)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // normal series query
    retArray =
        new String[] {
          "0,0.0,1970-01-01T00:00:00.001Z,1.0,0,",
          "0,0.0,1970-01-01T00:00:00.002Z,2.0,0,",
          "0,0.0,1970-01-01T00:00:00.003Z,1.0,0,",
          "1,0.247436148458054,1970-01-01T00:00:00.008Z,1.0,0,",
          "1,0.247436148458054,1970-01-01T00:00:00.009Z,2.0,0,",
          "1,0.247436148458054,1970-01-01T00:00:00.010Z,3.0,0,",
          "1,0.247436148458054,1970-01-01T00:00:00.011Z,4.0,0,",
          "1,0.247436148458054,1970-01-01T00:00:00.012Z,3.0,0,",
          "1,0.247436148458054,1970-01-01T00:00:00.013Z,2.0,0,",
          "2,0.2477352872264988,1970-01-01T00:00:00.013Z,2.0,0,",
          "2,0.2477352872264988,1970-01-01T00:00:00.014Z,3.0,0,",
          "2,0.2477352872264988,1970-01-01T00:00:00.015Z,4.0,0,",
          "2,0.2477352872264988,1970-01-01T00:00:00.016Z,2.0,0,",
          "2,0.2477352872264988,1970-01-01T00:00:00.017Z,1.0,0,",
          "3,0.247436148458054,1970-01-01T00:00:00.041Z,1.0,0,",
          "3,0.247436148458054,1970-01-01T00:00:00.042Z,2.0,0,",
          "3,0.247436148458054,1970-01-01T00:00:00.043Z,3.0,0,",
          "3,0.247436148458054,1970-01-01T00:00:00.044Z,4.0,0,",
          "3,0.247436148458054,1970-01-01T00:00:00.045Z,3.0,0,",
          "3,0.247436148458054,1970-01-01T00:00:00.046Z,2.0,0,",
        };
    tableResultSetEqualByDataTypeTest(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => '1,2.0,1.0', smooth => 0.5, threshold => 100.0, width => 1000.0, height => 500.0, smooth_On_Pattern => true)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // show how to use smooth
    retArray =
        new String[] {
          "0,0.36000000000000015,1970-01-01T00:00:00.003Z,1.0,0,",
          "0,0.36000000000000015,1970-01-01T00:00:00.004Z,1.0,0,",
          "0,0.36000000000000015,1970-01-01T00:00:00.005Z,1.0,0,",
          "0,0.36000000000000015,1970-01-01T00:00:00.006Z,1.2,0,",
          "0,0.36000000000000015,1970-01-01T00:00:00.007Z,1.0,0,",
          "0,0.36000000000000015,1970-01-01T00:00:00.008Z,1.0,0,",
          "1,0.5000000000000004,1970-01-01T00:00:00.017Z,1.0,0,",
          "1,0.5000000000000004,1970-01-01T00:00:00.018Z,1.0,0,",
          "1,0.5000000000000004,1970-01-01T00:00:00.019Z,1.0,0,",
          "1,0.5000000000000004,1970-01-01T00:00:00.020Z,1.0,0,",
          "1,0.5000000000000004,1970-01-01T00:00:00.021Z,1.0,0,",
          "2,0.5,1970-01-01T00:00:00.046Z,2.0,0,",
          "2,0.5,1970-01-01T00:00:00.047Z,2.0,0,",
          "2,0.5,1970-01-01T00:00:00.048Z,2.0,0,",
          "2,0.5,1970-01-01T00:00:00.049Z,2.0,0,",
          "2,0.5,1970-01-01T00:00:00.050Z,2.0,0,",
          "2,0.5,1970-01-01T00:00:00.051Z,2.0,0,",
          "2,0.5,1970-01-01T00:00:00.052Z,2.0,0,",
        };
    tableResultSetEqualByDataTypeTest(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => '1.0,1.2,1.0', smooth => 0.5, threshold => 1.0, width => 1000.0, height => 500.0, smooth_On_Pattern => true)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // test flat pattern with smooth=0.0 should not crash (was IndexOutOfBoundsException due to
    // NaN from 0/0)
    // pattern '1,1,1,1,1,2,3,4,3' is flat->up->down, no data segment matches this sign sequence
    retArray = new String[] {};
    tableResultSetEqualByDataTypeTest(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => '1.0,1.0,1.0,1.0,1.0,2.0,3.0,4.0,3.0', smooth => 0.0, threshold => 1.0, smooth_on_pattern => false)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    // test negative smooth should be rejected
    tableAssertTestFail(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => '1.0,2.0,1.0', smooth => -0.5, threshold => 10.0, width => 1000.0, height => 500.0, smooth_on_pattern => false)",
        "smooth must be a non-negative number",
        DATABASE_NAME);

    // test negative threshold should be rejected
    tableAssertTestFail(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => '1.0,2.0,1.0', smooth => 0.5, threshold => -1.1, width => 1000.0, height => 500.0, smooth_on_pattern => false)",
        "threshold must be a non-negative number",
        DATABASE_NAME);

    // test negative width should be rejected
    tableAssertTestFail(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => '1.0,2.0,1.0', smooth => 0.5, threshold => 10.0, width => -1.0, height => 500.0, smooth_on_pattern => false)",
        "width must be a non-negative number",
        DATABASE_NAME);

    // test negative height should be rejected
    tableAssertTestFail(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => '1.0,2.0,1.0', smooth => 0.5, threshold => 10.0, width => 1000.0, height => -10.0, smooth_on_pattern => false)",
        "height must be a non-negative number",
        DATABASE_NAME);

    // test invalid pattern with non-numeric characters should be rejected
    tableAssertTestFail(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => 'abc,def,ghi', smooth => 0.5, threshold => 10.0, width => 1000.0, height => 500.0, smooth_on_pattern => false)",
        "Invalid pattern",
        DATABASE_NAME);

    // test empty pattern should be rejected
    tableAssertTestFail(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => '', smooth => 0.5, threshold => 10.0, width => 1000.0, height => 500.0, smooth_on_pattern => false)",
        "Invalid pattern",
        DATABASE_NAME);

    // test single-point pattern should be rejected (need at least 2 points)
    tableAssertTestFail(
        "select * from pattern_match(data => t1 ORDER BY time, time_col => 'time', data_col => 'value', pattern => '1', smooth => 0.5, threshold => 10.0, width => 1000.0, height => 500.0, smooth_on_pattern => false)",
        "Invalid pattern",
        DATABASE_NAME);
  }

  @Test
  public void testPatternMatchEmptyRepetitionGroups() throws SQLException {
    assertInvalidPatternMatchPatterns(
        new String[] {
          "1,{,}+,1",
          "1,{}+,1",
          "1,{ , , }*,1",
          "{,}+,1,2",
          "1,2,{,}+",
          "1,{2,{,}+,3}+,1",
          "1,{{,}*}+,1"
        },
        "Repetition groups must contain at least one numeric data point.");
  }

  @Test
  public void testPatternMatchMisplacedRepetitionSigns() throws SQLException {
    assertInvalidPatternMatchPatterns(
        new String[] {
          "1,+,2",
          "1,*,2",
          "1, + ,2",
          "1, * ,2",
          "+,1,2",
          "*,1,2",
          "1,2,+",
          "1,2,*",
          "1+,2",
          "1*,2",
          "1,{2,+,3}+,1",
          "1,{2,*,3}*,1",
          "1,{2,3}++,1",
          "1,{2,3}+*,1",
          "1,{2,3}*+,1",
          "1,{2,3}**,1"
        },
        "Repetition signs '+' and '*' must immediately follow '}'.");
  }

  private void assertInvalidPatternMatchPatterns(String[] patterns, String expectedMessage)
      throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      for (String data : new String[] {"t1", "(SELECT * FROM t1 WHERE time < 0)"}) {
        for (String pattern : patterns) {
          SQLException exception =
              assertThrows(
                  SQLException.class,
                  () ->
                      statement.execute(
                          "SELECT * FROM pattern_match(data => "
                              + data
                              + " ORDER BY time, data_col => 'value', pattern => '"
                              + pattern
                              + "', smooth => 0.0, threshold => 100.0)"));
          assertEquals(
              exception.getMessage(),
              TSStatusCode.SEMANTIC_ERROR.getStatusCode(),
              exception.getErrorCode());
          assertTrue(
              exception.getMessage(),
              exception
                  .getMessage()
                  .contains("Invalid pattern: '" + pattern + "'. " + expectedMessage));
        }
      }
    }
  }

  @Test
  public void testPatternMatchPartitions() {
    assertPatternMatchPartitions("1,2,3,2,1");
  }

  @Test
  public void testPatternMatchRegexPartitions() {
    assertPatternMatchPartitions("1,{2,3,2}+,1");
  }

  private void assertPatternMatchPartitions(String pattern) {
    String[] expectedHeader = {"match_index", "time", "device_id", "value"};
    // Singleton partitions before, between, and after the matching devices produce no rows.
    String[] expectedRows = {
      "0,1970-01-01T00:00:00.001Z,d1,1.0,",
      "0,1970-01-01T00:00:00.002Z,d1,2.0,",
      "0,1970-01-01T00:00:00.003Z,d1,3.0,",
      "0,1970-01-01T00:00:00.004Z,d1,2.0,",
      "0,1970-01-01T00:00:00.005Z,d1,1.0,",
      "0,1970-01-01T00:00:00.001Z,d2,10.0,",
      "0,1970-01-01T00:00:00.002Z,d2,20.0,",
      "0,1970-01-01T00:00:00.003Z,d2,30.0,",
      "0,1970-01-01T00:00:00.004Z,d2,20.0,",
      "0,1970-01-01T00:00:00.005Z,d2,10.0,"
    };
    tableResultSetEqualTest(
        "SELECT match_index, time, device_id, value FROM pattern_match("
            + "DATA => (SELECT time, device_id, value FROM pattern_partitions) "
            + "PARTITION BY device_id ORDER BY time, DATA_COL => 'value', PATTERN => '"
            + pattern
            + "', SMOOTH => 0.0, THRESHOLD => 100.0, WIDTH => 1000.0, HEIGHT => 1000.0, "
            + "SMOOTH_ON_PATTERN => false) ORDER BY match_index, device_id, time",
        expectedHeader,
        expectedRows,
        DATABASE_NAME);
  }

  @Test
  public void testPatternMatchRegressionFixes() {
    // 1. Vertical scale invariance: 10x scaled waveform d2 matches with exact similarity 0.0.
    String[] scaleHeader = {"match_index", "similarity", "device_id", "time", "value"};
    String[] scaleExpected = {
      "0,0.0,d1,1970-01-01T00:00:00.001Z,1.0,",
      "0,0.0,d1,1970-01-01T00:00:00.002Z,2.0,",
      "0,0.0,d1,1970-01-01T00:00:00.003Z,3.0,",
      "0,0.0,d1,1970-01-01T00:00:00.004Z,2.0,",
      "0,0.0,d1,1970-01-01T00:00:00.005Z,1.0,",
      "0,0.0,d2,1970-01-01T00:00:00.001Z,10.0,",
      "0,0.0,d2,1970-01-01T00:00:00.002Z,20.0,",
      "0,0.0,d2,1970-01-01T00:00:00.003Z,30.0,",
      "0,0.0,d2,1970-01-01T00:00:00.004Z,20.0,",
      "0,0.0,d2,1970-01-01T00:00:00.005Z,10.0,"
    };
    for (String pattern : new String[] {"1,2,3,2,1", "1,{2,3,2}+,1"}) {
      tableResultSetEqualByDataTypeTest(
          "SELECT match_index, similarity, device_id, time, value FROM pattern_match("
              + "DATA => (SELECT time, device_id, value FROM pattern_partitions) "
              + "PARTITION BY device_id ORDER BY time, DATA_COL => 'value', PATTERN => '"
              + pattern
              + "', SMOOTH => 0.0, THRESHOLD => 1.0) ORDER BY device_id, time",
          scaleHeader,
          scaleExpected,
          DATABASE_NAME);
    }

    // 2. Overlapping constant multi-peak pattern returns all 3 overlapping matches.
    String[] overlapHeader = {"match_index", "similarity", "time", "value", "tag_no"};
    String[] overlapExpected = {
      "0,0.0,1970-01-01T00:00:00.001Z,1.0,10,",
      "0,0.0,1970-01-01T00:00:00.002Z,3.0,20,",
      "0,0.0,1970-01-01T00:00:00.003Z,1.0,30,",
      "0,0.0,1970-01-01T00:00:00.004Z,3.0,40,",
      "0,0.0,1970-01-01T00:00:00.005Z,1.0,50,",
      "1,0.0,1970-01-01T00:00:00.003Z,1.0,30,",
      "1,0.0,1970-01-01T00:00:00.004Z,3.0,40,",
      "1,0.0,1970-01-01T00:00:00.005Z,1.0,50,",
      "1,0.0,1970-01-01T00:00:00.006Z,3.0,60,",
      "1,0.0,1970-01-01T00:00:00.007Z,1.0,70,",
      "2,0.0,1970-01-01T00:00:00.005Z,1.0,50,",
      "2,0.0,1970-01-01T00:00:00.006Z,3.0,60,",
      "2,0.0,1970-01-01T00:00:00.007Z,1.0,70,",
      "2,0.0,1970-01-01T00:00:00.008Z,3.0,80,",
      "2,0.0,1970-01-01T00:00:00.009Z,1.0,90,"
    };
    tableResultSetEqualByDataTypeTest(
        "SELECT match_index, similarity, time, value, tag_no FROM pattern_match("
            + "DATA => (SELECT time, value, tag_no FROM pattern_regression WHERE device_id = 'overlap') "
            + "ORDER BY time, DATA_COL => 'value', PATTERN => '1,3,1,3,1', SMOOTH => 0.0, THRESHOLD => 1.0) "
            + "ORDER BY match_index, time",
        overlapHeader,
        overlapExpected,
        DATABASE_NAME);

    // 3. NULL values are skipped cleanly while pass-through columns stay aligned.
    String[] nullExpected = {
      "0,0.0,1970-01-01T00:00:00.002Z,1.0,2,",
      "0,0.0,1970-01-01T00:00:00.003Z,2.0,3,",
      "0,0.0,1970-01-01T00:00:00.004Z,3.0,4,",
      "0,0.0,1970-01-01T00:00:00.005Z,2.0,5,",
      "0,0.0,1970-01-01T00:00:00.006Z,1.0,6,"
    };
    tableResultSetEqualByDataTypeTest(
        "SELECT match_index, similarity, time, value, tag_no FROM pattern_match("
            + "DATA => (SELECT time, value, tag_no FROM pattern_regression WHERE device_id = 'with_null') "
            + "ORDER BY time, DATA_COL => 'value', PATTERN => '1,2,3,2,1', SMOOTH => 0.0, THRESHOLD => 1.0) "
            + "ORDER BY match_index, time",
        overlapHeader,
        nullExpected,
        DATABASE_NAME);

    // 4. Nested repetition and width-bounded * regex execute cleanly without NPE or blowup.
    String[] countHeader = {"_col0"};
    tableResultSetEqualTest(
        "SELECT count(*) FROM pattern_match("
            + "DATA => (SELECT time, value FROM pattern_regression WHERE device_id = 'nested') "
            + "ORDER BY time, DATA_COL => 'value', PATTERN => '1,{{2,3,2}+}+,1', SMOOTH => 0.0, THRESHOLD => 100.0)",
        countHeader,
        new String[] {"19,"},
        DATABASE_NAME);
    tableResultSetEqualTest(
        "SELECT count(*) FROM pattern_match("
            + "DATA => t1 ORDER BY time, DATA_COL => 'value', "
            + "PATTERN => '1.0,1.0,{1.0,2.0,3.0,2.0}*,1.0,1.0,1.0,1.0,1.0', "
            + "SMOOTH => 0.5, THRESHOLD => 100.0, WIDTH => 10.0)",
        countHeader,
        new String[] {"18,"},
        DATABASE_NAME);

    // 5. Same-sign nested repetition '3,{{1,2,1}+}+,2' matches '3,{1,2,1}+,2' without duplicate
    // matches (3 matches = 17 rows, not 4 matches = 24 rows).
    for (String sameSignPattern : new String[] {"3,{1,2,1}+,2", "3,{{1,2,1}+}+,2"}) {
      tableResultSetEqualTest(
          "SELECT count(*) FROM pattern_match("
              + "DATA => (SELECT time, value FROM pattern_regression WHERE device_id = 'same_sign_nested') "
              + "ORDER BY time, DATA_COL => 'value', PATTERN => '"
              + sameSignPattern
              + "', SMOOTH => 0.0, THRESHOLD => 100.0)",
          countHeader,
          new String[] {"17,"},
          DATABASE_NAME);
    }

    // 6. Section shape-error cache does not reuse unclamped SE when smoothValue clamps
    // localHeightDown on a subsequent candidate window.
    for (String deviceId : new String[] {"se_cache_suffix", "se_cache_smooth"}) {
      tableResultSetEqualTest(
          "SELECT count(*) FROM pattern_match("
              + "DATA => (SELECT time, value FROM pattern_regression WHERE device_id = '"
              + deviceId
              + "') ORDER BY time, DATA_COL => 'value', PATTERN => '{0,1.6,8,0}+,10,0', "
              + "SMOOTH => 5.0, THRESHOLD => 0.2)",
          countHeader,
          new String[] {"0,"},
          DATABASE_NAME);
    }
  }

  @Test
  public void testM4TimeWindowMode() {
    String[] expectedHeader =
        new String[] {
          "window_start",
          "window_end",
          "device_id",
          "s1_time",
          "s1",
          "s2_time",
          "s2",
          "s3_time",
          "s3"
        };
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_1,1970-01-01T00:00:00.001Z,15.0,1970-01-01T00:00:00.001Z,12.0,1970-01-01T00:00:00.001Z,OK,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_1,1970-01-01T00:00:00.003Z,5.0,null,null,1970-01-01T00:00:00.006Z,WARN,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_1,1970-01-01T00:00:00.006Z,30.0,null,null,1970-01-01T00:00:00.009Z,OK,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_1,1970-01-01T00:00:00.009Z,10.0,null,null,null,null,",
          "1970-01-01T00:00:00.020Z,1970-01-01T00:00:00.030Z,device_1,1970-01-01T00:00:00.020Z,40.0,1970-01-01T00:00:00.020Z,35.0,1970-01-01T00:00:00.020Z,CRIT,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_2,1970-01-01T00:00:00.002Z,8.0,1970-01-01T00:00:00.002Z,8.0,1970-01-01T00:00:00.002Z,OK,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_2,1970-01-01T00:00:00.005Z,25.0,1970-01-01T00:00:00.005Z,24.0,1970-01-01T00:00:00.005Z,WARN,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_2,1970-01-01T00:00:00.008Z,12.0,1970-01-01T00:00:00.008Z,13.0,1970-01-01T00:00:00.008Z,OK,",
          "1970-01-01T00:00:00.010Z,1970-01-01T00:00:00.020Z,device_2,1970-01-01T00:00:00.011Z,18.0,1970-01-01T00:00:00.011Z,19.0,1970-01-01T00:00:00.011Z,OK,",
          "1970-01-01T00:00:00.010Z,1970-01-01T00:00:00.020Z,device_2,1970-01-01T00:00:00.015Z,6.0,1970-01-01T00:00:00.015Z,7.0,1970-01-01T00:00:00.015Z,WARN,"
        };
    tableResultSetEqualTest(
        "SELECT window_start, window_end, device_id, s1_time, s1, s2_time, s2, s3_time, s3 "
            + "FROM M4(DATA => table1 PARTITION BY device_id ORDER BY time, "
            + "TIMECOL => 'time', SIZE => 10ms) "
            + "ORDER BY device_id, window_start, s1_time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testM4TimeWindowModeSelectStar() {
    String[] expectedHeader =
        new String[] {
          "window_start",
          "window_end",
          "device_id",
          "s1_time",
          "s1",
          "s2_time",
          "s2",
          "s3_time",
          "s3"
        };
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_1,1970-01-01T00:00:00.001Z,15.0,1970-01-01T00:00:00.001Z,12.0,1970-01-01T00:00:00.001Z,OK,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_1,1970-01-01T00:00:00.003Z,5.0,null,null,1970-01-01T00:00:00.006Z,WARN,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_1,1970-01-01T00:00:00.006Z,30.0,null,null,1970-01-01T00:00:00.009Z,OK,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_1,1970-01-01T00:00:00.009Z,10.0,null,null,null,null,",
          "1970-01-01T00:00:00.020Z,1970-01-01T00:00:00.030Z,device_1,1970-01-01T00:00:00.020Z,40.0,1970-01-01T00:00:00.020Z,35.0,1970-01-01T00:00:00.020Z,CRIT,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_2,1970-01-01T00:00:00.002Z,8.0,1970-01-01T00:00:00.002Z,8.0,1970-01-01T00:00:00.002Z,OK,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_2,1970-01-01T00:00:00.005Z,25.0,1970-01-01T00:00:00.005Z,24.0,1970-01-01T00:00:00.005Z,WARN,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_2,1970-01-01T00:00:00.008Z,12.0,1970-01-01T00:00:00.008Z,13.0,1970-01-01T00:00:00.008Z,OK,",
          "1970-01-01T00:00:00.010Z,1970-01-01T00:00:00.020Z,device_2,1970-01-01T00:00:00.011Z,18.0,1970-01-01T00:00:00.011Z,19.0,1970-01-01T00:00:00.011Z,OK,",
          "1970-01-01T00:00:00.010Z,1970-01-01T00:00:00.020Z,device_2,1970-01-01T00:00:00.015Z,6.0,1970-01-01T00:00:00.015Z,7.0,1970-01-01T00:00:00.015Z,WARN,"
        };
    tableResultSetEqualTest(
        "SELECT * "
            + "FROM M4(DATA => table1 PARTITION BY device_id ORDER BY time, "
            + "TIMECOL => 'time', SIZE => 10ms) "
            + "ORDER BY device_id, window_start, s1_time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testM4TimeWindowModeByPosition() {
    String[] expectedHeader =
        new String[] {"window_start", "window_end", "device_id", "s1_time", "s1"};
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_1,1970-01-01T00:00:00.001Z,15.0,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_1,1970-01-01T00:00:00.003Z,5.0,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_1,1970-01-01T00:00:00.006Z,30.0,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,device_1,1970-01-01T00:00:00.009Z,10.0,"
        };
    tableResultSetEqualTest(
        "SELECT window_start, window_end, device_id, s1_time, s1 "
            + "FROM M4(table1 PARTITION BY device_id ORDER BY time, 'time', 10ms) "
            + "WHERE device_id = 'device_1' AND window_start = 0 "
            + "ORDER BY s1_time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testM4TimeWindowWithSlide() {
    String[] expectedHeader =
        new String[] {
          "window_start",
          "window_end",
          "device_id",
          "s1_time",
          "s1",
          "s2_time",
          "s2",
          "s3_time",
          "s3"
        };
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.005Z,device_1,1970-01-01T00:00:00.001Z,15.0,1970-01-01T00:00:00.001Z,12.0,1970-01-01T00:00:00.001Z,OK,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.005Z,device_1,1970-01-01T00:00:00.003Z,5.0,null,null,1970-01-01T00:00:00.003Z,OK,",
          "1970-01-01T00:00:00.020Z,1970-01-01T00:00:00.025Z,device_1,1970-01-01T00:00:00.020Z,40.0,1970-01-01T00:00:00.020Z,35.0,1970-01-01T00:00:00.020Z,CRIT,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.005Z,device_2,1970-01-01T00:00:00.002Z,8.0,1970-01-01T00:00:00.002Z,8.0,1970-01-01T00:00:00.002Z,OK,",
          "1970-01-01T00:00:00.010Z,1970-01-01T00:00:00.015Z,device_2,1970-01-01T00:00:00.011Z,18.0,1970-01-01T00:00:00.011Z,19.0,1970-01-01T00:00:00.011Z,OK,"
        };
    tableResultSetEqualTest(
        "SELECT window_start, window_end, device_id, s1_time, s1, s2_time, s2, s3_time, s3 "
            + "FROM M4(DATA => table1 PARTITION BY device_id ORDER BY time, "
            + "TIMECOL => 'time', SIZE => 5ms, SLIDE => 10ms) "
            + "ORDER BY device_id, window_start, s1_time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testM4CountWindowMode() {
    String[] expectedHeader =
        new String[] {
          "window_index", "device_id", "s1_time", "s1", "s2_time", "s2", "s3_time", "s3"
        };
    String[] retArray =
        new String[] {
          "0,device_1,1970-01-01T00:00:00.001Z,15.0,1970-01-01T00:00:00.001Z,12.0,1970-01-01T00:00:00.001Z,OK,",
          "0,device_1,1970-01-01T00:00:00.003Z,5.0,null,null,1970-01-01T00:00:00.003Z,OK,",
          "1,device_1,1970-01-01T00:00:00.006Z,30.0,null,null,1970-01-01T00:00:00.006Z,WARN,",
          "1,device_1,1970-01-01T00:00:00.009Z,10.0,null,null,1970-01-01T00:00:00.009Z,OK,",
          "2,device_1,1970-01-01T00:00:00.020Z,40.0,1970-01-01T00:00:00.020Z,35.0,1970-01-01T00:00:00.020Z,CRIT,",
          "0,device_2,1970-01-01T00:00:00.002Z,8.0,1970-01-01T00:00:00.002Z,8.0,1970-01-01T00:00:00.002Z,OK,",
          "0,device_2,1970-01-01T00:00:00.005Z,25.0,1970-01-01T00:00:00.005Z,24.0,1970-01-01T00:00:00.005Z,WARN,",
          "1,device_2,1970-01-01T00:00:00.008Z,12.0,1970-01-01T00:00:00.008Z,13.0,1970-01-01T00:00:00.008Z,OK,",
          "1,device_2,1970-01-01T00:00:00.011Z,18.0,1970-01-01T00:00:00.011Z,19.0,1970-01-01T00:00:00.011Z,OK,",
          "2,device_2,1970-01-01T00:00:00.015Z,6.0,1970-01-01T00:00:00.015Z,7.0,1970-01-01T00:00:00.015Z,WARN,"
        };
    tableResultSetEqualTest(
        "SELECT * "
            + "FROM M4(DATA => table1 PARTITION BY device_id ORDER BY time, "
            + "TIMECOL => 'time', SIZE => 2) "
            + "ORDER BY device_id, window_index, s1_time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testM4Origin() {
    String[] expectedHeader =
        new String[] {"window_start", "window_end", "device_id", "s1_time", "s1"};
    String[] retArray =
        new String[] {
          "1969-12-31T23:59:59.995Z,1970-01-01T00:00:00.005Z,device_1,1970-01-01T00:00:00.001Z,15.0,",
          "1969-12-31T23:59:59.995Z,1970-01-01T00:00:00.005Z,device_1,1970-01-01T00:00:00.003Z,5.0,",
          "1970-01-01T00:00:00.005Z,1970-01-01T00:00:00.015Z,device_1,1970-01-01T00:00:00.006Z,30.0,",
          "1970-01-01T00:00:00.005Z,1970-01-01T00:00:00.015Z,device_1,1970-01-01T00:00:00.009Z,10.0,",
          "1970-01-01T00:00:00.015Z,1970-01-01T00:00:00.025Z,device_1,1970-01-01T00:00:00.020Z,40.0,"
        };
    tableResultSetEqualTest(
        "SELECT window_start, window_end, device_id, s1_time, s1 "
            + "FROM M4(DATA => table1 PARTITION BY device_id ORDER BY time, "
            + "TIMECOL => 'time', ORIGIN => 1970-01-01T08:00:00.005+08:00, SIZE => 10ms) "
            + "WHERE device_id = 'device_1' ORDER BY window_start, s1_time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testM4MultiplePartitionColumns() {
    String[] expectedHeader =
        new String[] {"window_start", "window_end", "factory_id", "device_id", "s1_time", "s1"};
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,F1,device_1,1970-01-01T00:00:00.001Z,10.0,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,F1,device_1,1970-01-01T00:00:00.005Z,15.0,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,F1,device_1,1970-01-01T00:00:00.009Z,5.0,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,F1,device_2,1970-01-01T00:00:00.002Z,20.0,",
          "1970-01-01T00:00:00.010Z,1970-01-01T00:00:00.020Z,F1,device_2,1970-01-01T00:00:00.011Z,25.0,",
          "1970-01-01T00:00:00.000Z,1970-01-01T00:00:00.010Z,F2,device_1,1970-01-01T00:00:00.003Z,30.0,"
        };
    tableResultSetEqualTest(
        "SELECT window_start, window_end, factory_id, device_id, s1_time, s1 "
            + "FROM M4(DATA => table5 PARTITION BY (factory_id, device_id) ORDER BY time, "
            + "TIMECOL => 'time', SIZE => 10ms) "
            + "ORDER BY factory_id, device_id, window_start, s1_time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testM4AllNullWindowSkipped() {
    String[] expectedHeader =
        new String[] {
          "window_start",
          "window_end",
          "device_id",
          "s1_time",
          "s1",
          "s2_time",
          "s2",
          "s3_time",
          "s3"
        };
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.020Z,1970-01-01T00:00:00.030Z,device_1,1970-01-01T00:00:00.020Z,40.0,1970-01-01T00:00:00.020Z,35.0,1970-01-01T00:00:00.020Z,CRIT,"
        };
    tableResultSetEqualTest(
        "SELECT window_start, window_end, device_id, s1_time, s1, s2_time, s2, s3_time, s3 "
            + "FROM M4(DATA => table3 PARTITION BY device_id ORDER BY time, "
            + "TIMECOL => 'time', SIZE => 10ms) "
            + "ORDER BY device_id, window_start, s1_time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testM4MissingSize() {
    tableAssertTestFail(
        "SELECT * FROM M4(DATA => table1 PARTITION BY device_id ORDER BY time, TIMECOL => 'time')",
        "701: Missing required argument: SIZE",
        DATABASE_NAME);
  }

  @Test
  public void testM4MissingOrderBy() {
    tableAssertTestFail(
        "SELECT * FROM M4(DATA => table1 PARTITION BY device_id, TIMECOL => 'time', SIZE => 10ms)",
        "701: Table argument with set semantics requires an ORDER BY clause.",
        DATABASE_NAME);
  }

  @Test
  public void testM4UnexpectedOrderBy() {
    tableAssertTestFail(
        "SELECT * FROM M4(DATA => table1 PARTITION BY device_id ORDER BY s1, TIMECOL => 'time', SIZE => 10ms)",
        "701: The ORDER BY clause of the DATA argument must contain exactly the time column specified by the TIMECOL argument.",
        DATABASE_NAME);
  }

  @Test
  public void testM4TimeColumnNotFound() {
    tableAssertTestFail(
        "SELECT * FROM M4(DATA => table1 PARTITION BY device_id ORDER BY time, TIMECOL => 'timestamp', SIZE => 10ms)",
        "701: Required column [timestamp] not found in the source table argument.",
        DATABASE_NAME);
  }

  @Test
  public void testM4IllegalValueType() {
    tableAssertTestFail(
        "SELECT * FROM M4(DATA => table4 PARTITION BY device_id ORDER BY time, TIMECOL => 'time', SIZE => 10ms)",
        "701: The type of the column [object_col] is not comparable.",
        DATABASE_NAME);
  }

  @Test
  public void testM4CountWindowRejectsOrigin() {
    tableAssertTestFail(
        "SELECT * FROM M4(DATA => table1 PARTITION BY device_id ORDER BY time, TIMECOL => 'time', SIZE => 5, ORIGIN => 1970-01-01T08:00:00.000+08:00)",
        "701: The ORIGIN argument is only supported in time window mode.",
        DATABASE_NAME);
  }

  @Test
  public void testM4DescendingOrderByRejected() {
    tableAssertTestFail(
        "SELECT * FROM M4(DATA => table1 PARTITION BY device_id ORDER BY time DESC, TIMECOL => 'time', SIZE => 10ms)",
        "701: The ORDER BY clause of the DATA argument must be in ascending order.",
        DATABASE_NAME);
  }

  @Test
  public void testM4RejectsNegativeSize() {
    tableAssertTestFail(
        "SELECT * FROM M4(DATA => table1 PARTITION BY device_id ORDER BY time, TIMECOL => 'time', SIZE => -1)",
        "701: Invalid scalar argument SIZE, should be a positive value",
        DATABASE_NAME);
  }

  @Test
  public void testM4RejectsFloatSize() {
    tableAssertTestFail(
        "SELECT * FROM M4(DATA => table1 PARTITION BY device_id ORDER BY time, TIMECOL => 'time', SIZE => 1.5)",
        "701: Invalid scalar argument 'SIZE'. Expected type INT64, got Double",
        DATABASE_NAME);
  }

  @Test
  public void testM4RejectsNonTimestampTimecol() {
    tableAssertTestFail(
        "SELECT * FROM M4(DATA => table1 PARTITION BY device_id ORDER BY time, TIMECOL => 's1', SIZE => 10ms)",
        "701: The type of the column [s1] is not as expected.",
        DATABASE_NAME);
  }

  @Test
  public void testLowPassWithOnePartition() {
    String[] expectedHeader = new String[] {"stock_id", "time", "lowpass(price)", "lowpass(s1)"};
    String[] retArray =
        new String[] {
          "AAPL,2021-01-01T09:05:00.000Z,101.66666666666667,101.0,",
          "AAPL,2021-01-01T09:07:00.000Z,101.66666666666667,101.0,",
          "AAPL,2021-01-01T09:09:00.000Z,101.66666666666667,101.0,",
          "TESL,2021-01-01T09:06:00.000Z,199.0,212.0,",
          "TESL,2021-01-01T09:07:00.000Z,199.0,212.0,",
          "TESL,2021-01-01T09:15:00.000Z,199.0,212.0,"
        };
    tableResultSetEqualWithTolerance(
        "SELECT * FROM LOWPASS(DATA => bid PARTITION BY stock_id ORDER BY time, "
            + "TIMECOL => 'time', WPASS => 0.5) ORDER BY stock_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testLowPassWithNullValues() {
    String[] expectedHeader = new String[] {"device_id", "time", "lowpass(s2)"};
    String[] retArray =
        new String[] {
          "device_1,1970-01-01T00:00:00.001Z,23.5,",
          "device_1,1970-01-01T00:00:00.003Z,null,",
          "device_1,1970-01-01T00:00:00.006Z,null,",
          "device_1,1970-01-01T00:00:00.009Z,null,",
          "device_1,1970-01-01T00:00:00.020Z,23.5,"
        };
    tableResultSetEqualWithTolerance(
        "SELECT * FROM LOWPASS(DATA => "
            + "(SELECT time, device_id, s2 FROM table1 WHERE device_id = 'device_1') "
            + "PARTITION BY device_id ORDER BY time, TIMECOL => 'time', WPASS => 0.5) "
            + "ORDER BY time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testLowPassWithMultiplePartitionColumns() {
    String[] expectedHeader = new String[] {"factory_id", "device_id", "time", "lowpass(s1)"};
    String[] retArray =
        new String[] {
          "F1,device_1,1970-01-01T00:00:00.001Z,10.0,",
          "F1,device_1,1970-01-01T00:00:00.005Z,10.0,",
          "F1,device_1,1970-01-01T00:00:00.009Z,10.0,",
          "F1,device_2,1970-01-01T00:00:00.002Z,22.5,",
          "F1,device_2,1970-01-01T00:00:00.011Z,22.5,",
          "F2,device_1,1970-01-01T00:00:00.003Z,30.0,"
        };
    tableResultSetEqualWithTolerance(
        "SELECT * FROM LOWPASS(DATA => table5 "
            + "PARTITION BY (factory_id, device_id) ORDER BY time, "
            + "TIMECOL => 'time', WPASS => 0.5) ORDER BY factory_id, device_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testLowPassRejectsUnsupportedCalculationColumnType() {
    tableAssertTestFail(
        "SELECT * FROM LOWPASS(DATA => (SELECT time, device_id, s3 FROM table1) "
            + "PARTITION BY device_id ORDER BY time, TIMECOL => 'time', WPASS => 0.5)",
        "701: Only column with double, float, int32, int64 can be calculated by the function, s3 is the STRING.",
        DATABASE_NAME);
  }

  @Test
  public void testLowPassWithNullArgument() {
    tableAssertTestFail(
        "SELECT * FROM LOWPASS(DATA => (SELECT time, device_id, s3 FROM table1) "
            + "PARTITION BY device_id ORDER BY time, TIMECOL => 'time', WPASS => null)",
        "701: The parameter WPASS cannot be actively filled with null.",
        DATABASE_NAME);
  }

  @Test
  public void testHighWithOnePartition() {
    String[] expectedHeader = new String[] {"stock_id", "time", "highpass(price)", "highpass(s1)"};
    String[] retArray =
        new String[] {
          "AAPL,2021-01-01T09:05:00.000Z,-1.6666666666666667,0.0,",
          "AAPL,2021-01-01T09:07:00.000Z,1.3333333333333333,0.0,",
          "AAPL,2021-01-01T09:09:00.000Z,0.3333333333333333,0.0,",
          "TESL,2021-01-01T09:06:00.000Z,1.0,-110.0,",
          "TESL,2021-01-01T09:07:00.000Z,3.0,-10.0,",
          "TESL,2021-01-01T09:15:00.000Z,-4.0,120.0,"
        };
    tableResultSetEqualWithTolerance(
        "SELECT * FROM HIGHPASS(DATA => bid PARTITION BY stock_id ORDER BY time, "
            + "TIMECOL => 'time', WPASS => 0.5) ORDER BY stock_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testHighPassWithNullValues() {
    String[] expectedHeader = new String[] {"device_id", "time", "highpass(s2)"};
    String[] retArray =
        new String[] {
          "device_1,1970-01-01T00:00:00.001Z,-11.5,",
          "device_1,1970-01-01T00:00:00.003Z,null,",
          "device_1,1970-01-01T00:00:00.006Z,null,",
          "device_1,1970-01-01T00:00:00.009Z,null,",
          "device_1,1970-01-01T00:00:00.020Z,11.5,"
        };
    tableResultSetEqualWithTolerance(
        "SELECT * FROM HIGHPASS(DATA => "
            + "(SELECT time, device_id, s2 FROM table1 WHERE device_id = 'device_1') "
            + "PARTITION BY device_id ORDER BY time, TIMECOL => 'time', WPASS => 0.5) "
            + "ORDER BY time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testHighPassWithMultiplePartitionColumns() {
    String[] expectedHeader = new String[] {"factory_id", "device_id", "time", "highpass(s1)"};
    String[] retArray =
        new String[] {
          "F1,device_1,1970-01-01T00:00:00.001Z,0.0,",
          "F1,device_1,1970-01-01T00:00:00.005Z,5.0,",
          "F1,device_1,1970-01-01T00:00:00.009Z,-5.0,",
          "F1,device_2,1970-01-01T00:00:00.002Z,-2.5,",
          "F1,device_2,1970-01-01T00:00:00.011Z,2.5,",
          "F2,device_1,1970-01-01T00:00:00.003Z,0.0,"
        };
    tableResultSetEqualWithTolerance(
        "SELECT * FROM HIGHPASS(DATA => table5 "
            + "PARTITION BY (factory_id, device_id) ORDER BY time, "
            + "TIMECOL => 'time', WPASS => 0.5) ORDER BY factory_id, device_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testHighPassRejectsUnsupportedCalculationColumnType() {
    tableAssertTestFail(
        "SELECT * FROM HIGHPASS(DATA => (SELECT time, device_id, s3 FROM table1) "
            + "PARTITION BY device_id ORDER BY time, TIMECOL => 'time', WPASS => 0.5)",
        "701: Only column with double, float, int32, int64 can be calculated by the function, s3 is the STRING.",
        DATABASE_NAME);
  }

  @Test
  public void testXCorrP0() {
    String[] expectedHeader = new String[] {"stock_id", "xcorr(price, s1)"};
    String[] retArray =
        new String[] {
          "AAPL,10100.0,",
          "AAPL,10251.5,",
          "AAPL,10268.333333333334,",
          "AAPL,10352.5,",
          "AAPL,10302.0,",
          "TESL,66400.0,",
          "TESL,53732.0,",
          "TESL,41981.333333333336,",
          "TESL,29997.0,",
          "TESL,19890.0,"
        };
    tableResultSetEqualTest(
        "SELECT * FROM XCORR(DATA => bid PARTITION BY stock_id ORDER BY time, "
            + "TIMECOL => 'time') ORDER BY stock_id",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testXCorrWithNullValues() {
    String[] expectedHeader = new String[] {"device_id", "xcorr(s1, s2)"};
    String[] retArray =
        new String[] {
          "device_1,525.0,",
          "device_1,175.0,",
          "device_1,1050.0,",
          "device_1,350.0,",
          "device_1,790.0,",
          "device_1,60.0,",
          "device_1,360.0,",
          "device_1,120.0,",
          "device_1,480.0,"
        };
    tableResultSetEqualTest(
        "SELECT * FROM XCORR(DATA => "
            + "(SELECT time, device_id, s1, s2 FROM table1 WHERE device_id = 'device_1') "
            + "PARTITION BY device_id ORDER BY time, TIMECOL => 'time')",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testXCorrWithMultiplePartitionColumns() {
    String[] expectedHeader = new String[] {"factory_id", "device_id", "xcorr(s1, s2)"};
    String[] retArray =
        new String[] {
          "F1,device_1,50.0,",
          "F1,device_1,112.5,",
          "F1,device_1,116.66666666666667,",
          "F1,device_1,112.5,",
          "F1,device_1,50.0,",
          "F1,device_2,500.0,",
          "F1,device_2,512.5,",
          "F1,device_2,500.0,",
          "F2,device_1,900.0,"
        };
    tableResultSetEqualTest(
        "SELECT * FROM XCORR(DATA => "
            + "(SELECT time, factory_id, device_id, s1, s1 AS s2 FROM table5) "
            + "PARTITION BY (factory_id, device_id) ORDER BY time, TIMECOL => 'time') "
            + "ORDER BY factory_id, device_id",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testXCorrRejectsUnsupportedCalculationColumnType() {
    tableAssertTestFail(
        "SELECT * FROM XCORR(DATA => (SELECT time, device_id, s1, s3 FROM table1) "
            + "PARTITION BY device_id ORDER BY time, TIMECOL => 'time')",
        "701: Only column with double, float, int32, int64 can be calculated by the function, s3 is the STRING.",
        DATABASE_NAME);
  }

  @Test
  public void testXCorrRejectsUnexpectedCalculationColumnCount() {
    tableAssertTestFail(
        "SELECT * FROM XCORR(DATA => (select time, device_id, int_val, long_val, float_val from multi_type) PARTITION BY device_id ORDER BY time, TIMECOL => 'time')",
        "701: XCorr requires exactly two calculation columns, but found 3.",
        DATABASE_NAME);
  }

  @Test
  public void testSampleFunctionReturnsAllRowsWhenNExceedsPartitionSize() {
    String[] expectedHeader = new String[] {"device_id", "time", "s1", "s2", "s3"};
    String[] retArray =
        new String[] {
          "device_1,1970-01-01T00:00:00.001Z,15.0,12.0,OK,",
          "device_1,1970-01-01T00:00:00.003Z,5.0,null,OK,",
          "device_1,1970-01-01T00:00:00.006Z,30.0,null,WARN,",
          "device_1,1970-01-01T00:00:00.009Z,10.0,null,OK,",
          "device_1,1970-01-01T00:00:00.020Z,40.0,35.0,CRIT,",
          "device_2,1970-01-01T00:00:00.002Z,8.0,8.0,OK,",
          "device_2,1970-01-01T00:00:00.005Z,25.0,24.0,WARN,",
          "device_2,1970-01-01T00:00:00.008Z,12.0,13.0,OK,",
          "device_2,1970-01-01T00:00:00.011Z,18.0,19.0,OK,",
          "device_2,1970-01-01T00:00:00.015Z,6.0,7.0,WARN,"
        };
    // N exceeds the rows of every partition and also equals the upper bound of N: all rows are
    // returned, partition columns come first and null values are kept as they are.
    tableResultSetEqualTest(
        "SELECT * FROM SAMPLE(DATA => table1 PARTITION BY device_id ORDER BY time, N => 65536) "
            + "ORDER BY device_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testSampleFunctionWithoutPartitionBy() {
    String[] expectedHeader = new String[] {"time", "device_id", "s1"};
    String[] retArray =
        new String[] {
          "1970-01-01T00:00:00.001Z,device_1,15.0,",
          "1970-01-01T00:00:00.002Z,device_2,8.0,",
          "1970-01-01T00:00:00.003Z,device_1,5.0,",
          "1970-01-01T00:00:00.005Z,device_2,25.0,",
          "1970-01-01T00:00:00.006Z,device_1,30.0,",
          "1970-01-01T00:00:00.008Z,device_2,12.0,",
          "1970-01-01T00:00:00.009Z,device_1,10.0,",
          "1970-01-01T00:00:00.011Z,device_2,18.0,",
          "1970-01-01T00:00:00.015Z,device_2,6.0,",
          "1970-01-01T00:00:00.020Z,device_1,40.0,"
        };
    // Without PARTITION BY the whole table is a single partition, no extra column is produced and
    // the input order of the columns is preserved.
    tableResultSetEqualTest(
        "SELECT * FROM SAMPLE(DATA => (SELECT time, device_id, s1 FROM table1) ORDER BY time, "
            + "N => 100) ORDER BY time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testSampleFunctionWithMultiplePartitionColumns() {
    String[] expectedHeader = new String[] {"factory_id", "device_id", "time", "s1"};
    String[] retArray =
        new String[] {
          "F1,device_1,1970-01-01T00:00:00.001Z,10.0,",
          "F1,device_1,1970-01-01T00:00:00.005Z,15.0,",
          "F1,device_1,1970-01-01T00:00:00.009Z,5.0,",
          "F1,device_2,1970-01-01T00:00:00.002Z,20.0,",
          "F1,device_2,1970-01-01T00:00:00.011Z,25.0,",
          "F2,device_1,1970-01-01T00:00:00.003Z,30.0,"
        };
    // The output columns follow the order of PARTITION BY, not the original column order.
    tableResultSetEqualTest(
        "SELECT * FROM SAMPLE(DATA => table5 PARTITION BY (factory_id, device_id) ORDER BY time, "
            + "N => 100) ORDER BY factory_id, device_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testSampleFunctionKeepsAllColumnTypes() {
    String[] expectedHeader =
        new String[] {
          "device_id",
          "time",
          "int_val",
          "long_val",
          "float_val",
          "double_val",
          "bool_val",
          "str_val",
          "blob_val",
          "ts_val",
          "date_val"
        };
    String[] retArray =
        new String[] {
          "device1,2021-01-01T09:00:00.000Z,1,null,1.0,null,null,1,null,2021-01-01T09:00:00.000Z,null,",
          "device1,2021-01-01T09:01:00.000Z,2,2,2.0,2.0,true,1,0x01,2021-01-01T09:00:00.000Z,2021-01-01,",
          "device1,2021-01-01T09:02:00.000Z,3,3,3.0,3.0,null,2,0x02,2021-01-01T10:00:00.000Z,2021-01-02,",
          "device1,2021-01-01T09:03:00.000Z,null,null,null,null,false,null,null,null,null,",
          "device1,2021-01-01T09:04:00.000Z,null,null,null,null,null,null,null,null,null,",
          "device1,2021-01-01T09:05:00.000Z,3,3,3.0,3.0,false,2,0x02,2021-01-01T10:00:00.000Z,2021-01-02,"
        };
    tableResultSetEqualTest(
        "SELECT * FROM SAMPLE(DATA => multi_type PARTITION BY device_id ORDER BY time, N => 100) "
            + "ORDER BY time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testSampleFunctionWhenNLessThanPartitionSize() {
    String[] expectedHeader = new String[] {"device_id", "time", "s1", "s2", "s3"};
    Set<String> validRows =
        new HashSet<>(
            Arrays.asList(
                "device_1,1970-01-01T00:00:00.001Z,15.0,12.0,OK",
                "device_1,1970-01-01T00:00:00.003Z,5.0,null,OK",
                "device_1,1970-01-01T00:00:00.006Z,30.0,null,WARN",
                "device_1,1970-01-01T00:00:00.009Z,10.0,null,OK",
                "device_1,1970-01-01T00:00:00.020Z,40.0,35.0,CRIT"));

    List<List<String[]>> rowsPerNode =
        queryRowsPerNode(
            "SELECT * FROM SAMPLE(DATA => (SELECT time, device_id, s1, s2, s3 FROM table1 "
                + "WHERE device_id = 'device_1') PARTITION BY device_id ORDER BY time, N => 2)",
            expectedHeader);

    // Each node may sample different rows. Check the row count, row integrity and relative order
    // independently for every node instead of requiring identical samples across nodes.
    assertTrue("no node results", !rowsPerNode.isEmpty());
    for (List<String[]> rows : rowsPerNode) {
      assertEquals(2, rows.size());
      Set<String> sampledTimes = new HashSet<>();
      Instant previousTime = null;
      for (String[] row : rows) {
        String joinedRow = String.join(",", row);
        assertTrue("unexpected sampled row: " + joinedRow, validRows.contains(joinedRow));
        assertTrue("duplicate sampled row: " + row[1], sampledTimes.add(row[1]));
        Instant time = Instant.parse(row[1]);
        if (previousTime != null) {
          assertTrue("sampled rows are not in input order", previousTime.isBefore(time));
        }
        previousTime = time;
      }
    }
  }

  @Test
  public void testSampleFunctionOnEmptyTable() {
    tableResultSetEqualTest(
        "SELECT * FROM SAMPLE(DATA => sample_empty PARTITION BY device_id ORDER BY time, N => 10)",
        new String[] {"device_id", "time", "v"},
        new String[] {},
        DATABASE_NAME);
  }

  @Test
  public void testSampleFunctionInvalidArguments() {
    tableAssertTestFail(
        "SELECT * FROM SAMPLE(DATA => table1 PARTITION BY device_id ORDER BY time, N => 0)",
        "N must be a positive integer.",
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM SAMPLE(DATA => table1 PARTITION BY device_id ORDER BY time, N => -1)",
        "N must be a positive integer.",
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM SAMPLE(DATA => table1 PARTITION BY device_id ORDER BY time, N => 1.5)",
        "Expected type INT32",
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM SAMPLE(DATA => table1 PARTITION BY device_id ORDER BY time, N => null)",
        "The parameter N cannot be actively filled with null.",
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM SAMPLE(DATA => table1 PARTITION BY device_id ORDER BY time, N => 65537)",
        "N must not exceed 65536",
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM SAMPLE(DATA => table1 PARTITION BY device_id ORDER BY time)",
        "Missing required argument: N",
        DATABASE_NAME);
  }

  @Test
  public void testDerivativeFunctionWithUnit() {
    String[] expectedHeader =
        new String[] {"stock_id", "time", "derivative(price)", "derivative(s1)"};
    String[] retArray =
        new String[] {
          "AAPL,2021-01-01T09:07:00.000Z,3.0,0.0,",
          "AAPL,2021-01-01T09:09:00.000Z,-1.0,0.0,",
          "TESL,2021-01-01T09:07:00.000Z,4.0,200.0,",
          "TESL,2021-01-01T09:15:00.000Z,-1.75,32.5,"
        };
    // unit => 2m normalizes the change to (v2 - v1) / (delta time / 2 minutes), and the output
    // time of a row is the time of the second point of the pair.
    tableResultSetEqualWithTolerance(
        "SELECT * FROM DERIVATIVE(DATA => bid PARTITION BY stock_id ORDER BY time, unit => 2m) "
            + "ORDER BY stock_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testDerivativeFunctionWithTwoTagPartitions() {
    String[] expectedHeader = new String[] {"factory_id", "device_id", "time", "derivative(s1)"};
    String[] retArray =
        new String[] {
          "F1,device_1,1970-01-01T00:00:00.005Z,1.25,",
          "F1,device_1,1970-01-01T00:00:00.009Z,-2.5,",
          "F1,device_2,1970-01-01T00:00:00.011Z,0.5555555555555556,"
        };
    // Two partition columns isolate the series of every (factory, device) pair, and unit 1ms
    // normalizes the change to the change per millisecond.
    tableResultSetEqualWithTolerance(
        "SELECT * FROM DERIVATIVE(DATA => table5 PARTITION BY (factory_id, device_id) "
            + "ORDER BY time, unit => 1ms) ORDER BY factory_id, device_id, time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testDerivativeFunctionWithAllNumericTypes() {
    String[] expectedHeader =
        new String[] {
          "device_id",
          "time",
          "derivative(int_val)",
          "derivative(long_val)",
          "derivative(float_val)",
          "derivative(double_val)"
        };
    String[] retArray =
        new String[] {
          "d1,1970-01-01T00:00:00.002Z,2000.0,20000.0,2000.0,2500.0,",
          "d1,1970-01-01T00:00:00.003Z,-1000.0,null,-1000.0,null,"
        };
    // int32/int64/float/double columns all take part in the calculation, and a null on either side
    // only nulls that column of the pair.
    tableResultSetEqualWithTolerance(
        "SELECT * FROM DERIVATIVE(DATA => derivative_types PARTITION BY device_id ORDER BY time) "
            + "ORDER BY time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testDerivativeFunctionWhenTimestampIsDuplicated() {
    String[] expectedHeader = new String[] {"time", "derivative(v)"};
    String[] retArray =
        new String[] {"1970-01-01T00:00:00.002Z,1000.0,", "1970-01-01T00:00:00.003Z,1000.0,"};
    // Without PARTITION BY, d1 and d2 rows with the same timestamp are adjacent after sorting. The
    // later row overwrites the earlier one, so the pair produces no output and the time never goes
    // backwards.
    tableResultSetEqualWithTolerance(
        "SELECT * FROM DERIVATIVE(DATA => (SELECT time, v FROM derivative_dup) ORDER BY time) "
            + "ORDER BY time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testDerivativeFunctionDropsNullTimestamp() {
    String[] expectedHeader = new String[] {"device_id", "ts", "derivative(v)"};
    String[] retArray =
        new String[] {"d1,2021-01-01T00:00:02.000Z,2.0,", "d1,2021-01-01T00:00:04.000Z,0.5,"};
    // The ORDER BY column does not have to be the time column of the table: here it is the
    // nullable ts field, and the row whose ts is null is dropped before pairing.
    tableResultSetEqualWithTolerance(
        "SELECT * FROM DERIVATIVE(DATA => (SELECT device_id, v, ts FROM derivative_null_ts) "
            + "PARTITION BY device_id ORDER BY ts) ORDER BY ts",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  @Test
  public void testDerivativeFunctionInvalidArguments() {
    tableAssertTestFail(
        "SELECT * FROM DERIVATIVE(DATA => (SELECT time, v FROM derivative_dup))",
        "Table argument with set semantics requires an ORDER BY clause.",
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM DERIVATIVE(DATA => (SELECT time, v FROM derivative_dup) ORDER BY (time, v))",
        "The ORDER BY clause of the DATA argument must contain exactly one TIMESTAMP column.",
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM DERIVATIVE(DATA => (SELECT time, v FROM derivative_dup) ORDER BY v)",
        "The type of the column [v] is not as expected.",
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM DERIVATIVE(DATA => (SELECT time, v FROM derivative_dup) ORDER BY time DESC)",
        "The ORDER BY clause of the DATA argument must be in ascending order.",
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM DERIVATIVE(DATA => (SELECT time FROM derivative_dup) ORDER BY time)",
        "No columns could be calculated.",
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM DERIVATIVE(DATA => (SELECT time, device_id, v FROM derivative_dup) "
            + "ORDER BY time)",
        "Only column with double, float, int32, int64 can be calculated by the function, device_id is the STRING.",
        DATABASE_NAME);
    tableAssertTestFail(
        "SELECT * FROM DERIVATIVE(DATA => bid PARTITION BY stock_id ORDER BY time, unit => 0)",
        "should be a positive duration of at least 1",
        DATABASE_NAME);
  }

  private static List<List<String[]>> queryRowsPerNode(String sql, String[] expectedHeader) {
    List<List<String[]>> rowsPerNode = new ArrayList<>();
    try (Connection connection = EnvFactory.getEnv().getTableConnection()) {
      connection.setClientInfo("time_zone", "+00:00");
      try (Statement statement = connection.createStatement()) {
        statement.execute("USE " + DATABASE_NAME);
        try (ResultSet clusterResultSet = statement.executeQuery(sql)) {
          for (ResultSet resultSet : ClusterTestResultSet.getNodeResultSets(clusterResultSet)) {
            List<String[]> rows = new ArrayList<>();
            ResultSetMetaData metaData = resultSet.getMetaData();
            assertEquals(expectedHeader.length, metaData.getColumnCount());
            for (int i = 1; i <= metaData.getColumnCount(); i++) {
              assertEquals(expectedHeader[i - 1], metaData.getColumnName(i));
            }
            while (resultSet.next()) {
              String[] row = new String[expectedHeader.length];
              for (int i = 1; i <= expectedHeader.length; i++) {
                row[i - 1] = resultSet.getString(i);
              }
              rows.add(row);
            }
            rowsPerNode.add(rows);
          }
        }
      }
    } catch (SQLException e) {
      fail(e.getMessage());
    }
    return rowsPerNode;
  }

  private static void assertTimeWindowOrdering(
      String function, String[] expectedHeader, String[] expectedRows) {
    // A row can belong to several windows. Device/time no longer uniquely identifies a TVF row,
    // so the descending window keys must still be sorted, even after all TAGs and TIME.
    assertSortedRows(
        "SELECT * FROM "
            + function
            + " ORDER BY stock_id, time, window_start DESC, window_end DESC",
        expectedHeader,
        expectedRows,
        Comparator.comparing((String[] row) -> row[3])
            .thenComparing(row -> Instant.parse(row[2]))
            .thenComparing(row -> Instant.parse(row[0]), Comparator.reverseOrder())
            .thenComparing(row -> Instant.parse(row[1]), Comparator.reverseOrder()));
    assertSortedRows(
        "SELECT * FROM "
            + function
            + " ORDER BY window_start DESC, stock_id, time DESC, window_end DESC",
        expectedHeader,
        expectedRows,
        Comparator.comparing((String[] row) -> Instant.parse(row[0]), Comparator.reverseOrder())
            .thenComparing(row -> row[3])
            .thenComparing(row -> Instant.parse(row[2]), Comparator.reverseOrder())
            .thenComparing(row -> Instant.parse(row[1]), Comparator.reverseOrder()));

    // Project away generated columns to exercise elimination for a descending pass-through order.
    String[] passThroughRows =
        Arrays.stream(expectedRows)
            .map(row -> row.split(","))
            .map(row -> row[3] + "," + row[2] + "," + row[4] + "," + row[5] + ",")
            .toArray(String[]::new);
    assertSortedRows(
        "SELECT stock_id, time, price, s1 FROM " + function + " ORDER BY stock_id DESC, time DESC",
        new String[] {"stock_id", "time", "price", "s1"},
        passThroughRows,
        Comparator.comparing((String[] row) -> row[0])
            .thenComparing(row -> Instant.parse(row[1]))
            .reversed());
  }

  private static void assertSortedRows(
      String sql, String[] header, String[] rows, Comparator<String[]> comparator) {
    String[] sortedRows =
        Arrays.stream(rows)
            .map(row -> row.split(","))
            .sorted(comparator)
            .map(row -> String.join(",", row) + ",")
            .toArray(String[]::new);
    tableResultSetEqualTest(sql, header, sortedRows, DATABASE_NAME);
  }

  private static void tableResultSetEqualWithTolerance(
      String sql, String[] expectedHeader, String[] expectedRetArray, String database) {
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      connection.setClientInfo("time_zone", "+00:00");
      statement.execute("USE " + database);
      try (ResultSet resultSet = statement.executeQuery(sql)) {
        ResultSetMetaData metaData = resultSet.getMetaData();
        assertEquals(expectedHeader.length, metaData.getColumnCount());
        for (int i = 1; i <= metaData.getColumnCount(); i++) {
          assertEquals(expectedHeader[i - 1], metaData.getColumnName(i));
        }

        int rowIndex = 0;
        while (resultSet.next()) {
          String[] expectedColumns = expectedRetArray[rowIndex].split(",", -1);
          for (int i = 1; i <= expectedHeader.length; i++) {
            String expected = expectedColumns[i - 1];
            if (resultSet.getString(i) == null) {
              assertEquals("null", expected);
            } else if (metaData.getColumnType(i) == Types.DOUBLE) {
              assertEquals(Double.parseDouble(expected), resultSet.getDouble(i), DELTA);
            } else {
              assertEquals(expected, resultSet.getString(i));
            }
          }
          rowIndex++;
        }
        assertEquals(expectedRetArray.length, rowIndex);
      }
    } catch (SQLException e) {
      fail(e.getMessage());
    }
  }
}
