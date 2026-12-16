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

package org.apache.iotdb.relational.it.insertquery;

import org.apache.iotdb.db.it.utils.TestUtils;
import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;

import org.apache.tsfile.read.common.RowRecord;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import static org.apache.iotdb.itbase.runtime.ClusterTestResultSet.getNodeResultSets;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.fail;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class, TableClusterIT.class})
public class IoTDBInsertQueryIT {

  private static final String[] creationSqls =
      new String[] {
        "CREATE DATABASE IF NOT EXISTS test",
        "USE test",
        "CREATE TABLE IF NOT EXISTS vehicle0(deviceId STRING TAG, manufacturer STRING TAG, s0 INT32 FIELD, s1 INT64 FIELD, s2 FLOAT FIELD, s3 TEXT FIELD, s4 BOOLEAN FIELD)",
        "CREATE TABLE IF NOT EXISTS tb_0(s0 INT32 FIELD, s1 TEXT FIELD, deviceId STRING TAG)",
      };
  private static final String insertValuesTemplate = "(%d,'d%d','%s',%d,%d,%f,'%d',%b)";

  private static final String insertIntoQuery = "INSERT INTO vehicle%d SELECT * FROM vehicle0";

  private static final String createTableTemplate =
      "CREATE TABLE IF NOT EXISTS vehicle%d(deviceId STRING TAG, manufacturer STRING TAG, s0 INT32 FIELD, s1 INT64 FIELD, s2 FLOAT FIELD, s3 TEXT FIELD, s4 BOOLEAN FIELD)";

  private static final String dropTableTemplate = "DROP TABLE IF EXISTS vehicle%d";

  private static final String[] manufacturers = {"huawei", "ZTE"};

  @BeforeClass
  public static void setUpClass() {
    Locale.setDefault(Locale.ENGLISH);

    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setPartitionInterval(1000)
        .setMemtableSizeThreshold(10000)
        .setSelectIntoInsertTabletPlanRowLimit(200);
    EnvFactory.getEnv().initClusterEnvironment();
  }

  @Before
  public void setUp() throws SQLException {
    prepareDatabase();
    prepareData();
  }

  @After
  public void tearDown() {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      TestUtils.dropDatabaseWithRetry(statement, "test");
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }

  @AfterClass
  public static void tearDownClass() {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  protected static void prepareDatabase() {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {

      for (String sql : creationSqls) {
        statement.execute(sql);
      }
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }

  /** Copy all prepared rows with SELECT, TABLE and descending source order, preserving values. */
  @Test
  public void testSimple() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      List<String> expectedHeader = new ArrayList<>();
      List<String> expectedRetArray = new ArrayList<>();

      statement.execute("USE test");
      ResultSet resultSet =
          statement.executeQuery("select * from vehicle0 order by time, deviceId, manufacturer");
      buildExpectedResult(resultSet, expectedHeader, expectedRetArray);

      // insert into vehicle1 select * from vehicle0
      statement.execute(String.format(createTableTemplate, 1));
      statement.execute("INSERT INTO vehicle1 SELECT * FROM vehicle0");
      ResultSet r1 =
          statement.executeQuery(
              String.format("SELECT * FROM vehicle%d order by time, deviceId, manufacturer", 1));
      resultSetEqualTest(r1, expectedHeader, expectedRetArray);

      // insert into vehicle2 table vehicle0
      statement.execute(String.format(createTableTemplate, 2));
      statement.execute("INSERT INTO vehicle2 TABLE vehicle0");
      ResultSet r2 =
          statement.executeQuery(
              String.format("SELECT * FROM vehicle%d order by time, deviceId, manufacturer", 2));
      resultSetEqualTest(r2, expectedHeader, expectedRetArray);

      // insert into vehicle3 (select * from vehicle0 order by time desc)
      statement.execute(String.format(createTableTemplate, 3));
      statement.execute("INSERT INTO vehicle3 (SELECT * FROM vehicle0 order by time desc)");
      ResultSet r3 =
          statement.executeQuery(
              String.format("SELECT * FROM vehicle%d order by time, deviceId, manufacturer", 3));
      resultSetEqualTest(r3, expectedHeader, expectedRetArray);

      // drop tables
      for (int tableId = 1; tableId <= 3; tableId++) {
        statement.execute(String.format(dropTableTemplate, tableId));
      }
    }
  }

  /**
   * End-to-end check for a table-model {@code INSERT INTO ... SELECT} whose source tablet is not in
   * ascending time order. The destination device is flushed at time 39, then the query feeds it
   * another tablet: on the unfixed code the row at time 15 is classified as sequence data, a
   * sequence TsFile overlapping [10,39] is created, and the query returns 15 after 39 (or twice).
   *
   * <p>The out-of-order input depends on the nested-loop cross join emitting the rows in probe
   * order, i.e. {@code [100, 15]}. If the optimizer ever emits those rows in time order this test
   * no longer reproduces the situation and would pass trivially; {@code
   * InsertTabletStatementGeneratorTest} guards the sort itself independently of the plan shape.
   */
  @Test
  public void testInsertIntoQueryWithOutOfOrderTabletDoesNotOverlapSequenceFiles()
      throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE test");
      statement.execute("CREATE TABLE overlap_dst(id STRING TAG, s INT32 FIELD)");
      statement.execute("CREATE TABLE overlap_src(id STRING TAG, s INT32 FIELD)");

      for (int time = 10; time <= 39; time++) {
        statement.execute(
            String.format("INSERT INTO overlap_dst(time,id,s) VALUES(%d,'x',%d)", time, time));
      }
      statement.execute("FLUSH");

      statement.execute("INSERT INTO overlap_src(time,id,s) VALUES(100,'x',1),(15,'x',2)");
      statement.execute(
          "INSERT INTO overlap_dst (SELECT b.time, b.id, b.s FROM overlap_src a, overlap_src b "
              + "WHERE a.id='x' AND b.id='x' AND a.time<>b.time)");
      statement.execute("FLUSH");

      List<Long> expectedTimes = new ArrayList<>();
      for (long time = 10; time <= 39; time++) {
        expectedTimes.add(time);
      }
      expectedTimes.add(100L);

      try (ResultSet resultSet =
          statement.executeQuery("SELECT time,s FROM overlap_dst WHERE id='x'")) {
        List<Long> actualTimes = new ArrayList<>();
        while (resultSet.next()) {
          long time = resultSet.getLong(1);
          actualTimes.add(time);
          if (time == 15) {
            Assert.assertEquals(2, resultSet.getInt(2));
          }
        }
        Assert.assertEquals(expectedTimes, actualTimes);
      }

      // descending: the latest row 100 first, then 39 down to 10
      List<Long> expectedDescTimes = new ArrayList<>();
      expectedDescTimes.add(100L);
      for (long time = 39; time >= 10; time--) {
        expectedDescTimes.add(time);
      }

      try (ResultSet resultSet =
          statement.executeQuery(
              "SELECT time,s FROM overlap_dst WHERE id='x' ORDER BY time DESC")) {
        List<Long> actualTimes = new ArrayList<>();
        while (resultSet.next()) {
          actualTimes.add(resultSet.getLong(1));
        }
        Assert.assertEquals(expectedDescTimes, actualTimes);
      }
    }
  }

  /** A batch has no result set to fetch, so the rows must be written when the batch returns. */
  @Test
  public void testInsertQueryInBatch() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      List<String> expectedHeader = new ArrayList<>();
      List<String> expectedRetArray = new ArrayList<>();

      statement.execute("USE test");
      ResultSet resultSet =
          statement.executeQuery("select * from vehicle0 order by time, deviceId, manufacturer");
      buildExpectedResult(resultSet, expectedHeader, expectedRetArray);

      statement.execute(String.format(createTableTemplate, 1));
      String insertQuery = String.format(insertIntoQuery, 1);
      statement.addBatch(insertQuery);
      statement.executeBatch();
      statement.clearBatch();

      // 3 devices with 400 rows each, see prepareData
      try (ResultSet countResult = statement.executeQuery("SELECT count(*) FROM vehicle1")) {
        Assert.assertTrue(countResult.next());
        assertEquals(1200, countResult.getLong(1));
      }
      ResultSet r1 =
          statement.executeQuery(
              String.format("SELECT * FROM vehicle%d order by time, deviceId, manufacturer", 1));
      resultSetEqualTest(r1, expectedHeader, expectedRetArray);

      // Nobody can fetch or close the statement of a batch, so it must not stay registered.
      try (ResultSet queries =
          statement.executeQuery(
              "SELECT statement FROM information_schema.queries WHERE statement = '"
                  + insertQuery
                  + "'")) {
        assertFalse(queries.next());
      }

      statement.execute(String.format(dropTableTemplate, 1));
    }
  }

  /** Insert a table's own rows at shifted timestamps and verify that its row count doubles. */
  @Test
  public void testInsertIntoSourceTable() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE test");
      // prepare vehicle1
      statement.execute(String.format(createTableTemplate, 1));
      statement.execute("INSERT INTO vehicle1 SELECT * FROM vehicle0");

      // vehicle1 row count
      ResultSet resultSet = statement.executeQuery("select count(*) from vehicle1");
      if (!resultSet.next()) {
        fail("Should get count value!");
      }
      long count = resultSet.getLong(1);

      statement.execute(
          "INSERT INTO vehicle1(time,deviceId,manufacturer,s0,s1,s2,s3,s4) SELECT time+1000,deviceId,manufacturer,s0,s1,s2,s3,s4 FROM vehicle1");
      resultSet = statement.executeQuery("select count(*) from vehicle1");
      if (!resultSet.next()) {
        fail("Should get count value!");
      }
      long newCount = resultSet.getLong(1);
      assertEquals(count * 2, newCount);

      statement.execute(String.format(dropTableTemplate, 1));
    }
  }

  /** Copy rows whose source schema declares the tag last, preserving column categories and data. */
  @Test
  public void testTagCategory() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      List<String> expectedHeader = new ArrayList<>();
      List<String> expectedRetArray = new ArrayList<>();

      statement.execute("USE test");
      ResultSet resultSet = statement.executeQuery("select * from tb_0 order by time, deviceId");
      buildExpectedResult(resultSet, expectedHeader, expectedRetArray);

      statement.execute(
          "CREATE TABLE IF NOT EXISTS tb_1(s0 INT32 FIELD, s1 TEXT FIELD, deviceId STRING TAG)");
      statement.execute("INSERT INTO tb_1 SELECT * FROM tb_0");
      ResultSet r1 = statement.executeQuery("select * from tb_1 order by time, deviceId");
      resultSetEqualTest(r1, expectedHeader, expectedRetArray);

      statement.execute("DROP TABLE IF EXISTS tb_1");
    }
  }

  /** Copy rows using fully qualified source and target names without selecting a database. */
  @Test
  public void testQualifiedName() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      List<String> expectedHeader = new ArrayList<>();
      List<String> expectedRetArray = new ArrayList<>();
      ResultSet resultSet =
          statement.executeQuery(
              "SELECT * FROM test.vehicle0 order by time, deviceId, manufacturer");
      buildExpectedResult(resultSet, expectedHeader, expectedRetArray);

      statement.execute(
          "CREATE TABLE test.vehicle1(deviceId STRING TAG, manufacturer STRING TAG, s0 INT32 FIELD, s1 INT64 FIELD, s2 FLOAT FIELD, s3 TEXT FIELD, s4 BOOLEAN FIELD)");
      statement.execute("INSERT INTO test.vehicle1 SELECT * FROM test.vehicle0");
      ResultSet r1 =
          statement.executeQuery(
              String.format(
                  "SELECT * FROM test.vehicle%d order by time, deviceId, manufacturer", 1));
      resultSetEqualTest(r1, expectedHeader, expectedRetArray);

      statement.execute(String.format("DROP TABLE IF EXISTS test.vehicle%d", 1));
    }
  }

  /** Reject copies without time or field columns, and fill omitted tags and fields with null. */
  @Test
  public void testPartialColumn() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE test");
      statement.execute(
          "CREATE TABLE IF NOT EXISTS vehicle1(deviceId STRING TAG, manufacturer STRING TAG, s1 INT64 FIELD, s2 FLOAT FIELD)");

      // without time column
      try {
        statement.execute(
            "INSERT INTO vehicle1(deviceId, manufacturer, s1) SELECT deviceId, manufacturer, s1 FROM vehicle0");
        fail("No exception!");
      } catch (Exception e) {
        Assert.assertTrue(
            e.getMessage(), e.getMessage().contains("701: time column can not be null"));
      }

      // without field column
      try {
        statement.execute(
            "INSERT INTO vehicle1(time, deviceId, manufacturer) SELECT time, deviceId, manufacturer FROM vehicle0");
        fail("No exception!");
      } catch (Exception e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("701: No Field column present"));
      }

      // It is allowed to insert without tags
      statement.execute("INSERT INTO vehicle1(time, s1, s2) SELECT time, s1, s2 FROM vehicle0");
      try (ResultSet clusterResult =
          statement.executeQuery("SELECT deviceId, manufacturer FROM vehicle1")) {
        for (ResultSet resultSet : getNodeResultSets(clusterResult)) {
          while (resultSet.next()) {
            for (int i = 1; i <= 2; i++) {
              assertNull(resultSet.getString(i));
            }
          }
        }
      }

      // insert partial tag & fields
      statement.execute("DELETE FROM vehicle1");
      statement.execute(
          "INSERT INTO vehicle1(time, s2, manufacturer) SELECT time, s2, manufacturer FROM vehicle0");
      try (ResultSet clusterResult =
          statement.executeQuery("SELECT deviceId, manufacturer, s1, s2 FROM vehicle1")) {
        for (ResultSet resultSet : getNodeResultSets(clusterResult)) {
          while (resultSet.next()) {
            for (int i = 1; i <= 4; i++) {
              if (i % 2 == 1) {
                assertNull(resultSet.getString(i));
              } else {
                assertNotNull(resultSet.getString(i));
              }
            }
          }
        }
      }

      // drop table vehicle1
      statement.execute(String.format(dropTableTemplate, 1));
    }
  }

  /** Require both source SELECT and target INSERT privileges before allowing a copy. */
  @Test
  public void testPrivileges() throws SQLException {
    Connection adminCon = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
    Statement adminStmt = adminCon.createStatement();
    try {
      // create user
      adminStmt.execute("CREATE USER tmpuser 'IoTDB!Test2024'");
      // create table vehicle1
      adminStmt.execute("USE test");
      adminStmt.execute(String.format(createTableTemplate, 1));
      adminStmt.execute("GRANT INSERT ON test.vehicle1 TO USER tmpuser");

      try (Connection connection =
              EnvFactory.getEnv()
                  .getConnection("tmpuser", "IoTDB!Test2024", BaseEnv.TABLE_SQL_DIALECT);
          Statement statement = connection.createStatement()) {
        statement.execute("USE test");
        // insert into vehicle1 select * from vehicle0
        statement.execute(String.format(insertIntoQuery, 1));
        fail("No exception!");
      } catch (Exception e) {
        Assert.assertTrue(
            e.getMessage(),
            e.getMessage()
                .contains(
                    "803: Access Denied: No permissions for this operation, please add privilege SELECT ON test.vehicle0"));
      }

      // select privilege on vehicle0 but no write privilege on vehicle1
      adminStmt.execute("REVOKE INSERT ON test.vehicle1 FROM USER tmpuser");
      adminStmt.execute("GRANT SELECT ON test.vehicle0 TO USER tmpuser");

      try (Connection connection =
              EnvFactory.getEnv()
                  .getConnection("tmpuser", "IoTDB!Test2024", BaseEnv.TABLE_SQL_DIALECT);
          Statement statement = connection.createStatement()) {
        statement.execute("USE test");
        // insert into vehicle1 select * from vehicle0
        statement.execute(String.format(insertIntoQuery, 1));
        fail("No exception!");
      } catch (Exception e) {
        Assert.assertTrue(
            e.getMessage(),
            e.getMessage()
                .contains(
                    "803: Access Denied: No permissions for this operation, please add privilege INSERT ON test.vehicle1"));
      }

      // grant write privilege on vehicle1 again
      adminStmt.execute("GRANT INSERT ON test.vehicle1 TO USER tmpuser");
      // adminStmt.execute("GRANT WRITE_DATA ON test.vehicle1 TO USER tmpuser");
      try (Connection connection =
              EnvFactory.getEnv()
                  .getConnection("tmpuser", "IoTDB!Test2024", BaseEnv.TABLE_SQL_DIALECT);
          Statement statement = connection.createStatement()) {
        statement.execute("USE test");
        // insert into vehicle1 select * from vehicle0
        statement.execute(String.format(insertIntoQuery, 1));
      }

    } finally {
      adminStmt.execute("DROP USER tmpuser");
      adminStmt.execute(String.format(dropTableTemplate, 1));
    }
  }

  /** Insert 50 ms tumbling-window aggregates and compare their values with the source query. */
  @Test
  public void testAggregate() throws SQLException {
    String querySql =
        "SELECT window_start as time, deviceid, manufacturer, max(s1) as max_s1, sum(s2) as sum_s2 FROM TUMBLE(DATA => vehicle0, TIMECOL => 'time', SIZE => 50ms) GROUP BY window_start, window_end, deviceId, manufacturer ORDER BY window_start, deviceId, manufacturer";
    String insertIntoQuerySql = "INSERT INTO vehicle1 (" + querySql + ")";

    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      List<String> expectedHeader = new ArrayList<>();
      List<String> expectedRetArray = new ArrayList<>();
      statement.execute("USE test");
      ResultSet resultSet = statement.executeQuery(querySql);
      buildExpectedResult(resultSet, expectedHeader, expectedRetArray);

      // create table vehicle1 and run insert into query
      statement.execute(
          "CREATE TABLE IF NOT EXISTS vehicle1(deviceId STRING TAG, manufacturer STRING TAG, max_s1 INT64 FIELD, sum_s2 DOUBLE FIELD)");
      statement.execute(insertIntoQuerySql);

      ResultSet r1 =
          statement.executeQuery(
              String.format("SELECT * FROM vehicle%d ORDER BY time, deviceId, manufacturer", 1));
      resultSetEqualTest(r1, expectedHeader, expectedRetArray);

      // drop table vehicle1
      statement.execute(String.format(dropTableTemplate, 1));
    }
  }

  /** Reject INSERT SELECT when its target table has not been created. */
  @Test
  public void testTableNotExists() {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE test");

      // insert into vehicle1 select * from vehicle0
      statement.execute(String.format(insertIntoQuery, 1));
      fail("No exception!");
    } catch (Exception e) {
      Assert.assertTrue(
          e.getMessage(), e.getMessage().contains("550: Table 'test.vehicle1' does not exist"));
    }
  }

  /** Promote compatible source values instead of rejecting the INSERT SELECT. */
  @Test
  public void testCompatibleTypePromotion() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE test");
      statement.execute(
          "CREATE TABLE vehicle1(deviceId STRING TAG, manufacturer STRING TAG, s0 INT64 FIELD, s1 INT64 FIELD, s2 FLOAT FIELD, s3 TEXT FIELD, s4 BOOLEAN FIELD)");
      statement.execute(String.format(insertIntoQuery, 1));

      List<String> expectedHeader = new ArrayList<>();
      List<String> expectedRetArray = new ArrayList<>();
      try (ResultSet source =
          statement.executeQuery("SELECT s0 FROM vehicle0 ORDER BY time, deviceId, manufacturer")) {
        buildExpectedResult(source, expectedHeader, expectedRetArray);
      }
      try (ResultSet target =
          statement.executeQuery("SELECT s0 FROM vehicle1 ORDER BY time, deviceId, manufacturer")) {
        resultSetEqualTest(target, expectedHeader, expectedRetArray);
      }
    }
  }

  /** Convert numeric and DATE values to text and preserve null rows. */
  @Test
  public void testCompatibleTextConversionAndNull() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE test");
      statement.execute(
          "CREATE TABLE type_source(deviceId STRING TAG, intValue INT32 FIELD, otherInt INT32 FIELD, dateValue DATE FIELD)");
      statement.execute(
          "CREATE TABLE type_target(deviceId STRING TAG, intText TEXT FIELD, dateString STRING FIELD, doubleValue DOUBLE FIELD)");
      statement.execute(
          "INSERT INTO type_source(time, deviceId, intValue, otherInt, dateValue) VALUES(1, 'd1', 123, 456, '2024-01-01'), (2, 'd1', NULL, NULL, NULL)");

      statement.execute(
          "INSERT INTO type_target SELECT time, deviceId, intValue, dateValue, otherInt FROM type_source");

      try (ResultSet resultSet =
          statement.executeQuery(
              "SELECT intText, dateString, doubleValue FROM type_target ORDER BY time")) {
        Assert.assertTrue(resultSet.next());
        assertEquals("123", resultSet.getString("intText"));
        assertEquals("2024-01-01", resultSet.getString("dateString"));
        assertEquals(456.0, resultSet.getDouble("doubleValue"), 0.0);
        Assert.assertTrue(resultSet.next());
        assertNull(resultSet.getString("intText"));
        assertNull(resultSet.getString("dateString"));
        resultSet.getDouble("doubleValue");
        Assert.assertTrue(resultSet.wasNull());
        assertFalse(resultSet.next());
      }
    }
  }

  /**
   * Preserve YYYY-MM-DD formatting for DATE columns across exchanges, literals, casts, and shared
   * channels.
   */
  @Test
  public void testDateToTextPreservesFormatAcrossExchangeAndExpressions() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE test");
      statement.execute(
          "CREATE TABLE date_src(device_id STRING TAG, d DATE FIELD, raw_date STRING FIELD)");
      statement.execute(
          "CREATE TABLE date_dst(device_id STRING TAG, d_str STRING FIELD, d_text TEXT FIELD, lit_str STRING FIELD, cast_str TEXT FIELD)");
      statement.execute(
          "CREATE TABLE date_null_dst(device_id STRING TAG, d_str STRING FIELD, d_text TEXT FIELD, lit_str STRING FIELD)");

      StringBuilder batchInsert =
          new StringBuilder("INSERT INTO date_src(time, device_id, d, raw_date) VALUES ");
      int rowNum = 0;
      for (int day = 1; day <= 12; day++) {
        for (int dev = 0; dev < 6; dev++) {
          if (rowNum > 0) {
            batchInsert.append(',');
          }
          long ts = day * 1000L + dev;
          batchInsert.append(
              String.format(
                  Locale.ENGLISH,
                  "(%d, 'd%d', '2024-01-%02d', '2024-03-%02d')",
                  ts,
                  dev,
                  day,
                  day));
          rowNum++;
        }
      }
      statement.execute(batchInsert.toString());
      statement.execute("FLUSH");

      // Non-device LIMIT over multiple devices/regions exercises ExchangeNode + shared channels +
      // CAST/literal folding.
      statement.execute(
          "INSERT INTO date_dst SELECT time, device_id, d, d, CAST('2024-02-29' AS DATE), CAST(raw_date AS DATE) FROM date_src LIMIT 72");

      int count = 0;
      try (ResultSet resultSet =
          statement.executeQuery(
              "SELECT time, device_id, d_str, d_text, lit_str, cast_str FROM date_dst ORDER BY time, device_id")) {
        while (resultSet.next()) {
          long ts = resultSet.getLong(1);
          int day = (int) (ts / 1000L);
          String expectedDate = String.format(Locale.ENGLISH, "2024-01-%02d", day);
          String expectedCast = String.format(Locale.ENGLISH, "2024-03-%02d", day);
          assertEquals(expectedDate, resultSet.getString("d_str"));
          assertEquals(expectedDate, resultSet.getString("d_text"));
          assertEquals("2024-02-29", resultSet.getString("lit_str"));
          assertEquals(expectedCast, resultSet.getString("cast_str"));
          count++;
        }
      }
      assertEquals(72, count);

      statement.execute(
          "INSERT INTO date_src(time, device_id, d, raw_date) VALUES (99999, 'd0', NULL, NULL)");
      statement.execute(
          "INSERT INTO date_null_dst SELECT time, device_id, d, d, CAST('2024-02-29' AS DATE) FROM date_src WHERE time = 99999");
      try (ResultSet resultSet =
          statement.executeQuery("SELECT d_str, d_text, lit_str FROM date_null_dst")) {
        Assert.assertTrue(resultSet.next());
        assertNull(resultSet.getString("d_str"));
        assertNull(resultSet.getString("d_text"));
        assertEquals("2024-02-29", resultSet.getString("lit_str"));
        assertFalse(resultSet.next());
      }
    }
  }

  /**
   * Reject NULL and out-of-precision integer timestamps when promoted to the target time column.
   */
  @Test
  public void testIntegerTimePromotionNullAndPrecisionValidation() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE test");
      statement.execute(
          "CREATE TABLE time_src(device_id STRING TAG, tick INT32 FIELD, micro_tick INT64 FIELD, v INT32 FIELD)");
      statement.execute("CREATE TABLE time_dst(device_id STRING TAG, v INT32 FIELD)");

      // Sentinel row at time=0 ensures NULL timestamp coercion cannot overwrite existing data.
      statement.execute("INSERT INTO time_dst(time, device_id, v) VALUES (0, 'd1', 999)");
      statement.execute(
          "INSERT INTO time_src(time, device_id, tick, micro_tick, v) VALUES (1, 'd1', NULL, 100, 22), (2, 'd1', 500, 1700000000000000, 33)");

      try {
        statement.execute(
            "INSERT INTO time_dst(time, device_id, v) SELECT tick, device_id, v FROM time_src WHERE time = 1");
        fail("Expected NULL timestamp failure");
      } catch (Exception e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("701: Timestamp cannot be null"));
      }

      try (ResultSet resultSet =
          statement.executeQuery("SELECT time, device_id, v FROM time_dst ORDER BY time")) {
        Assert.assertTrue(resultSet.next());
        assertEquals(0L, resultSet.getLong(1));
        assertEquals(999, resultSet.getInt(3));
        assertFalse(resultSet.next());
      }

      try {
        statement.execute(
            "INSERT INTO time_dst(time, device_id, v) SELECT micro_tick, device_id, v FROM time_src WHERE time = 2");
        fail("Expected timestamp precision failure");
      } catch (Exception e) {
        Assert.assertTrue(
            e.getMessage(),
            e.getMessage().contains("701:") && e.getMessage().contains("1700000000000000"));
      }

      statement.execute(
          "INSERT INTO time_dst(time, device_id, v) SELECT tick, device_id, v FROM time_src WHERE time = 2");
      try (ResultSet resultSet =
          statement.executeQuery("SELECT time, device_id, v FROM time_dst ORDER BY time")) {
        Assert.assertTrue(resultSet.next());
        assertEquals(0L, resultSet.getLong(1));
        assertEquals(999, resultSet.getInt(3));
        Assert.assertTrue(resultSet.next());
        assertEquals(500L, resultSet.getLong(1));
        assertEquals(33, resultSet.getInt(3));
        assertFalse(resultSet.next());
      }
    }
  }

  /**
   * Preserve exact TIMESTAMP-to-TIMESTAMP copies when timestamp precision checking is re-enabled,
   * while continuing to reject out-of-precision promoted integer constants.
   */
  @Test
  public void testNativeTimestampCopyPreservedWhenPrecisionCheckReEnabled() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE test");
      try {
        statement.execute("CREATE TABLE native_time_src (v INT32 FIELD)");
        statement.execute("CREATE TABLE native_time_dst (v INT32 FIELD)");
        statement.execute(
            "CREATE TABLE native_time_dist_src (device_id STRING TAG, v INT32 FIELD)");
        statement.execute(
            "CREATE TABLE native_time_dist_dst (device_id STRING TAG, v INT32 FIELD)");
        statement.execute("CREATE TABLE native_time_rle_dst (v INT32 FIELD)");
        statement.execute("CREATE TABLE native_time_rle_reject_dst (v INT32 FIELD)");

        setTimestampPrecisionCheckEnabled(statement, false);
        statement.execute("INSERT INTO native_time_src (time, v) VALUES (1700000000000000, 42)");

        StringBuilder distInsert =
            new StringBuilder("INSERT INTO native_time_dist_src (time, device_id, v) VALUES ");
        int rowIdx = 0;
        for (int dev = 0; dev < 6; dev++) {
          for (int i = 0; i < 2; i++) {
            if (rowIdx > 0) {
              distInsert.append(',');
            }
            long ts = 1_700_000_000_000_000L + dev * 10L + i;
            distInsert.append(String.format(Locale.ENGLISH, "(%d, 'd%d', %d)", ts, dev, rowIdx));
            rowIdx++;
          }
        }
        statement.execute(distInsert.toString());
        statement.execute("FLUSH");

        setTimestampPrecisionCheckEnabled(statement, true);

        // 1. Plain TIMESTAMP -> TIMESTAMP copy succeeds even when precision check is re-enabled.
        statement.execute("INSERT INTO native_time_dst SELECT time, v FROM native_time_src");
        try (ResultSet resultSet =
            statement.executeQuery("SELECT time, v FROM native_time_dst ORDER BY time")) {
          Assert.assertTrue(resultSet.next());
          assertEquals(1_700_000_000_000_000L, resultSet.getLong(1));
          assertEquals(42, resultSet.getInt(2));
          assertFalse(resultSet.next());
        }

        // 2. Distributed ExchangeNode copy across devices preserves logical TIMESTAMP type.
        statement.execute(
            "INSERT INTO native_time_dist_dst SELECT time, device_id, v FROM native_time_dist_src LIMIT 12");
        int distCount = 0;
        try (ResultSet resultSet =
            statement.executeQuery(
                "SELECT time, device_id, v FROM native_time_dist_dst ORDER BY time, device_id")) {
          while (resultSet.next()) {
            long ts = resultSet.getLong(1);
            long offset = ts - 1_700_000_000_000_000L;
            int dev = (int) (offset / 10L);
            int i = (int) (offset % 10L);
            assertEquals("d" + dev, resultSet.getString(2));
            assertEquals(dev * 2 + i, resultSet.getInt(3));
            distCount++;
          }
        }
        assertEquals(12, distCount);

        // 3. RLE TIMESTAMP constant path succeeds when precision check is enabled.
        statement.execute(
            "INSERT INTO native_time_rle_dst SELECT CAST(1700000000000000 AS TIMESTAMP), v FROM native_time_src");
        try (ResultSet resultSet =
            statement.executeQuery("SELECT time, v FROM native_time_rle_dst ORDER BY time")) {
          Assert.assertTrue(resultSet.next());
          assertEquals(1_700_000_000_000_000L, resultSet.getLong(1));
          assertEquals(42, resultSet.getInt(2));
          assertFalse(resultSet.next());
        }

        // 4. RLE INT64 constant path is still rejected when precision check is enabled.
        try {
          statement.execute(
              "INSERT INTO native_time_rle_reject_dst SELECT 1700000000000000, v FROM native_time_src");
          fail("Expected out-of-precision INT64 RLE timestamp to be rejected");
        } catch (Exception e) {
          Assert.assertTrue(
              e.getMessage(),
              e.getMessage().contains("701:") && e.getMessage().contains("1700000000000000"));
        }
        try (ResultSet resultSet =
            statement.executeQuery("SELECT count(*) FROM native_time_rle_reject_dst")) {
          Assert.assertTrue(resultSet.next());
          assertEquals(0L, resultSet.getLong(1));
        }
      } finally {
        setTimestampPrecisionCheckEnabled(statement, true);
      }
    }
  }

  private static void setTimestampPrecisionCheckEnabled(Statement statement, boolean enabled)
      throws SQLException {
    try {
      statement.execute(
          String.format("SET CONFIGURATION timestamp_precision_check_enabled='%s'", enabled));
    } catch (SQLException e) {
      // run in IDE will trigger this, ignore it
      if (e.getMessage() == null
          || !e.getMessage().contains("Unable to find the configuration file")) {
        throw e;
      }
    }
  }

  /**
   * Support multiple destination columns (including time) reading one source column across batches.
   */
  @Test
  public void testSharedSourceColumnAndMultiBatchPromotion() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE test");
      statement.execute(
          "CREATE TABLE dup_dst(device_id STRING TAG, wide INT64 FIELD, formatted STRING FIELD, text_copy TEXT FIELD)");
      statement.execute(
          "INSERT INTO dup_dst(time, device_id, wide, formatted, text_copy) SELECT time, deviceId, s0, s0, s0 FROM vehicle0");

      int count = 0;
      try (ResultSet resultSet =
          statement.executeQuery(
              "SELECT time, wide, formatted, text_copy FROM dup_dst ORDER BY time, device_id")) {
        while (resultSet.next()) {
          long ts = resultSet.getLong(1);
          assertEquals(ts, resultSet.getLong(2));
          assertEquals(Long.toString(ts), resultSet.getString(3));
          assertEquals(Long.toString(ts), resultSet.getString(4));
          count++;
        }
      }
      assertEquals(1200, count);

      statement.execute(
          "CREATE TABLE time_and_val_dst(device_id STRING TAG, formatted STRING FIELD)");
      statement.execute(
          "INSERT INTO time_and_val_dst(time, device_id, formatted) SELECT s0, deviceId, s0 FROM vehicle0 WHERE deviceId = 'd0' LIMIT 50");

      int promotedCount = 0;
      try (ResultSet resultSet =
          statement.executeQuery("SELECT time, formatted FROM time_and_val_dst ORDER BY time")) {
        while (resultSet.next()) {
          assertEquals(Long.toString(resultSet.getLong(1)), resultSet.getString(2));
          promotedCount++;
        }
      }
      assertEquals(50, promotedCount);
    }
  }

  /**
   * Verify multi-batch tablet splitting (> rowLimit) with DATE promotion across ExchangeNode and
   * out-of-order TAG columns triggering downstream swapColumn().
   */
  @Test
  public void testMultiBatchDatePromotionWithTagReordering() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE test");
      statement.execute(
          "CREATE TABLE mb_date_src(device_id STRING TAG, region_tag STRING TAG, d DATE FIELD, tag_num INT32 FIELD)");
      statement.execute(
          "CREATE TABLE mb_date_dst(device_id STRING TAG, d_str STRING FIELD, d_text TEXT FIELD)");
      statement.execute("CREATE TABLE mb_int_tag_dst(tag_id STRING TAG, d_str STRING FIELD)");
      statement.execute(
          "CREATE TABLE mb_multi_tag_dst(t1 STRING TAG, t2 STRING TAG, d_str STRING FIELD)");

      // 450 rows > selectIntoInsertTabletPlanRowLimit(200) -> 3 tablets across 6 devices.
      LocalDate startDate = LocalDate.of(2024, 1, 1);
      for (int batch = 0; batch < 5; batch++) {
        StringBuilder insertSql =
            new StringBuilder(
                "INSERT INTO mb_date_src(time, device_id, region_tag, d, tag_num) VALUES ");
        int batchRows = 0;
        for (int dayOffset = batch * 15; dayOffset < (batch + 1) * 15; dayOffset++) {
          String dateLiteral = startDate.plusDays(dayOffset).toString();
          for (int dev = 0; dev < 6; dev++) {
            if (batchRows > 0) {
              insertSql.append(',');
            }
            long ts = (dayOffset + 1L) * 1000L + dev;
            insertSql.append(
                String.format(
                    Locale.ENGLISH,
                    "(%d, 'd%d', 'r%d', '%s', %d)",
                    ts,
                    dev,
                    dev % 2,
                    dateLiteral,
                    dev));
            batchRows++;
          }
        }
        statement.execute(insertSql.toString());
      }
      statement.execute("FLUSH");

      // Scenario 1: DATE FIELD before STRING TAG + LIMIT over multi-device regions (ExchangeNode).
      statement.execute(
          "INSERT INTO mb_date_dst(time, d_str, d_text, device_id) SELECT time, d, d, device_id FROM mb_date_src LIMIT 450");
      int count1 = 0;
      try (ResultSet resultSet =
          statement.executeQuery(
              "SELECT time, device_id, d_str, d_text FROM mb_date_dst ORDER BY time, device_id")) {
        while (resultSet.next()) {
          long ts = resultSet.getLong(1);
          int dayOffset = (int) (ts / 1000L) - 1;
          int dev = (int) (ts % 1000L);
          String expectedDate = startDate.plusDays(dayOffset).toString();
          assertEquals("d" + dev, resultSet.getString("device_id"));
          assertEquals(expectedDate, resultSet.getString("d_str"));
          assertEquals(expectedDate, resultSet.getString("d_text"));
          count1++;
        }
      }
      assertEquals(450, count1);

      // Scenario 2: DATE FIELD before non-string (INT32 -> STRING) TAG across 3 tablets.
      statement.execute(
          "INSERT INTO mb_int_tag_dst(time, d_str, tag_id) SELECT time, d, tag_num FROM mb_date_src LIMIT 450");
      int count2 = 0;
      try (ResultSet resultSet =
          statement.executeQuery(
              "SELECT time, tag_id, d_str FROM mb_int_tag_dst ORDER BY time, tag_id")) {
        while (resultSet.next()) {
          long ts = resultSet.getLong(1);
          int dayOffset = (int) (ts / 1000L) - 1;
          int dev = (int) (ts % 1000L);
          assertEquals(Integer.toString(dev), resultSet.getString("tag_id"));
          assertEquals(startDate.plusDays(dayOffset).toString(), resultSet.getString("d_str"));
          count2++;
        }
      }
      assertEquals(450, count2);

      // Scenario 3: Multi-TAG reversed order with DATE FIELD in between across 3 tablets.
      statement.execute(
          "INSERT INTO mb_multi_tag_dst(time, t2, d_str, t1) SELECT time, region_tag, d, device_id FROM mb_date_src LIMIT 450");
      int count3 = 0;
      try (ResultSet resultSet =
          statement.executeQuery(
              "SELECT time, t1, t2, d_str FROM mb_multi_tag_dst ORDER BY time, t1, t2")) {
        while (resultSet.next()) {
          long ts = resultSet.getLong(1);
          int dayOffset = (int) (ts / 1000L) - 1;
          int dev = (int) (ts % 1000L);
          assertEquals("d" + dev, resultSet.getString("t1"));
          assertEquals("r" + (dev % 2), resultSet.getString("t2"));
          assertEquals(startDate.plusDays(dayOffset).toString(), resultSet.getString("d_str"));
          count3++;
        }
      }
      assertEquals(450, count3);
    }
  }

  /**
   * Lock storage-aligned conversion contracts for TIMESTAMP -> STRING/TEXT, BLOB <-> STRING/TEXT,
   * and non-string values promoted into TAG/ATTRIBUTE columns.
   */
  @Test
  public void testCompatibleEdgeTypeConversions()
      throws SQLException, IoTDBConnectionException, StatementExecutionException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE test");
      statement.execute(
          "CREATE TABLE edge_src(device_id STRING TAG, ts TIMESTAMP FIELD, utf8_blob BLOB FIELD, raw_blob BLOB FIELD, raw_str STRING FIELD, raw_text TEXT FIELD, int_val INT32 FIELD, d DATE FIELD)");
      statement.execute(
          "CREATE TABLE edge_dst(tag_from_int STRING TAG, attr_from_date STRING ATTRIBUTE, ts_str STRING FIELD, ts_text TEXT FIELD, utf8_blob_str STRING FIELD, raw_blob_text TEXT FIELD, str_to_blob BLOB FIELD, text_to_blob BLOB FIELD)");

      statement.execute(
          "INSERT INTO edge_src(time, device_id, ts, utf8_blob, raw_blob, raw_str, raw_text, int_val, d) VALUES "
              + "(10, 'd1', 1704067200000, X'68656c6c6f', X'cafebabe', 'hello', 'world', 42, '2024-02-29'), "
              + "(20, 'd2', NULL, NULL, NULL, NULL, NULL, 43, NULL)");

      statement.execute(
          "INSERT INTO edge_dst(time, tag_from_int, attr_from_date, ts_str, ts_text, utf8_blob_str, raw_blob_text, str_to_blob, text_to_blob) "
              + "SELECT time, int_val, d, ts, ts, utf8_blob, raw_blob, raw_str, raw_text FROM edge_src");

      // BLOB must not promote into a TAG column because invalid UTF-8 bytes collide via
      // Binary.toString() during device ID construction.
      try {
        statement.execute(
            "INSERT INTO edge_dst(time, tag_from_int, ts_str) SELECT time, raw_blob, ts FROM edge_src");
        fail("Expected BLOB -> STRING TAG promotion to be rejected");
      } catch (Exception e) {
        Assert.assertTrue(
            e.getMessage(),
            e.getMessage().contains("701: Insert query has mismatched column types"));
      }

      byte[] expectedRawBlob = new byte[] {(byte) 0xCA, (byte) 0xFE, (byte) 0xBA, (byte) 0xBE};
      byte[] expectedHelloBytes = "hello".getBytes(StandardCharsets.UTF_8);
      byte[] expectedWorldBytes = "world".getBytes(StandardCharsets.UTF_8);

      try (ITableSession session = EnvFactory.getEnv().getTableSessionConnection();
          SessionDataSet dataSet =
              session.executeQueryStatement(
                  "SELECT time, tag_from_int, attr_from_date, ts_str, ts_text, utf8_blob_str, raw_blob_text, str_to_blob, text_to_blob FROM test.edge_dst ORDER BY time")) {
        Assert.assertTrue(dataSet.hasNext());
        RowRecord row1 = dataSet.next();
        assertEquals(10L, row1.getFields().get(0).getLongV());
        assertEquals("42", row1.getFields().get(1).getStringValue());
        assertEquals("2024-02-29", row1.getFields().get(2).getStringValue());
        assertEquals("1704067200000", row1.getFields().get(3).getStringValue());
        assertEquals("1704067200000", row1.getFields().get(4).getStringValue());
        assertEquals("hello", row1.getFields().get(5).getStringValue());
        assertArrayEquals(expectedRawBlob, row1.getFields().get(6).getBinaryV().getValues());
        assertArrayEquals(expectedHelloBytes, row1.getFields().get(7).getBinaryV().getValues());
        assertArrayEquals(expectedWorldBytes, row1.getFields().get(8).getBinaryV().getValues());

        Assert.assertTrue(dataSet.hasNext());
        RowRecord row2 = dataSet.next();
        assertEquals(20L, row2.getFields().get(0).getLongV());
        assertEquals("43", row2.getFields().get(1).getStringValue());
        for (int col = 2; col <= 8; col++) {
          assertNull(row2.getFields().get(col).getDataType());
        }
        assertFalse(dataSet.hasNext());
      }
    }
  }

  /** Reject source and target types that are not in the compatibility table. */
  @Test
  public void testIncompatibleTypePromotionRejected() throws SQLException {
    String errMsg =
        "701: Insert query has mismatched column types: Table: [TIMESTAMP, STRING, STRING, INT64, INT64, INT64, TEXT, BOOLEAN], Query: [TIMESTAMP, STRING, STRING, INT32, INT64, FLOAT, TEXT, BOOLEAN]";
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE test");
      statement.execute(
          "CREATE TABLE vehicle1(deviceId STRING TAG, manufacturer STRING TAG, s0 INT64 FIELD, s1 INT64 FIELD, s2 INT64 FIELD, s3 TEXT FIELD, s4 BOOLEAN FIELD)");
      statement.execute(String.format(insertIntoQuery, 1));
      fail("No exception!");
    } catch (Exception e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains(errMsg));
    }
  }

  /** Reject a copy when the target schema has fewer columns than the source query. */
  @Test
  public void testColumnTypeMismatch2() throws SQLException {
    String errMsg =
        "701: Insert query has mismatched column types: Table: [TIMESTAMP, STRING, STRING, INT32, INT64, FLOAT, TEXT], Query: [TIMESTAMP, STRING, STRING, INT32, INT64, FLOAT, TEXT, BOOLEAN]";
    Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
    Statement statement = connection.createStatement();
    try {
      statement.execute("USE test");
      // create table
      statement.execute(
          "CREATE TABLE IF NOT EXISTS vehicle1(deviceId STRING TAG, manufacturer STRING TAG, s0 INT32 FIELD, s1 INT64 FIELD, s2 FLOAT FIELD, s3 TEXT FIELD)");
      // insert into vehicle1 select * from vehicle0
      statement.execute(String.format(insertIntoQuery, 1));
      fail("No exception!");
    } catch (Exception e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains(errMsg));
    } finally {
      statement.execute(String.format(dropTableTemplate, 1));
    }
  }

  /**
   * Reject INSERT statements passed to EXPLAIN or EXPLAIN ANALYZE with the expected parse errors.
   */
  @Test
  public void testExplain() throws SQLException {
    Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
    Statement statement = connection.createStatement();
    try {
      statement.execute("USE test");
      statement.execute("EXPLAIN " + String.format(insertIntoQuery, 1));
      fail("No exception!");
    } catch (Exception e) {
      Assert.assertTrue(
          e.getMessage(),
          e.getMessage()
              .contains(
                  "700: line 1:9: mismatched input 'INSERT'. Expecting: '(', 'ANALYZE', 'COPY', 'EXECUTE', <query>"));
    }

    try {
      statement.execute("USE test");
      statement.execute("EXPLAIN ANALYZE " + String.format(insertIntoQuery, 1));
      fail("No exception!");
    } catch (Exception e) {
      Assert.assertTrue(
          e.getMessage(),
          e.getMessage()
              .contains(
                  "700: line 1:17: mismatched input 'INSERT'. Expecting: '(', 'COPY', 'EXECUTE', 'VERBOSE', <query>"));
    }
  }

  /** Copy through the table Session non-query API and verify all 1200 rows and numeric values. */
  @Test
  public void testNonQueryStatement() throws IoTDBConnectionException, StatementExecutionException {
    try (ITableSession session = EnvFactory.getEnv().getTableSessionConnection()) {
      session.executeNonQueryStatement("use test");
      session.executeNonQueryStatement(String.format(createTableTemplate, 1));

      // insert into vehicle1 select * from vehicle0
      session.executeNonQueryStatement(String.format(insertIntoQuery, 1));
      SessionDataSet dataSet =
          session.executeQueryStatement(
              "SELECT * FROM vehicle1 order by time, deviceId, manufacturer");
      assertEquals(dataSet.getColumnNames().size(), 8);
      assertEquals(dataSet.getColumnNames().get(0), "time");
      assertEquals(dataSet.getColumnNames().get(3), "s0");
      assertEquals(dataSet.getColumnNames().get(4), "s1");
      int cnt = 0;
      while (dataSet.hasNext()) {
        RowRecord rowRecord = dataSet.next();
        long time = rowRecord.getFields().get(0).getLongV();
        assertEquals(time, rowRecord.getFields().get(3).getIntV());
        assertEquals(time, rowRecord.getFields().get(4).getLongV());
        cnt++;
      }
      Assert.assertEquals(1200, cnt);
      session.executeNonQueryStatement(String.format(dropTableTemplate, 1));
    }
  }

  /** Passing INSERT SELECT to the query API must fail with the expected missing-column metadata. */
  @Test
  public void testQueryStatement() throws IoTDBConnectionException, StatementExecutionException {
    ITableSession session = EnvFactory.getEnv().getTableSessionConnection();
    try {
      session.executeNonQueryStatement("use test");
      session.executeNonQueryStatement(String.format(createTableTemplate, 1));
      SessionDataSet dataSet = session.executeQueryStatement(String.format(insertIntoQuery, 1));
      fail("No exception!");
    } catch (Exception e) {
      if (e.getMessage() != null) {
        Assert.assertTrue(
            e.getMessage(),
            e.getMessage()
                .contains(
                    "Cannot invoke \"java.util.List.size()\" because \"columnNameList\" is null"));
      }
    } finally {
      session.executeNonQueryStatement(String.format(dropTableTemplate, 1));
      session.close();
    }
  }

  /** Copy a boolean field from a schema with its tag last into a schema with its tag first. */
  @Test
  public void testDeviceTagLast() {
    try (ITableSession session = EnvFactory.getEnv().getTableSessionConnection()) {
      session.executeNonQueryStatement("use test");
      session.executeNonQueryStatement(
          "create table source(s1 boolean field, device_id string tag)");
      session.executeNonQueryStatement(
          "insert into source(time, device_id, s1) values(1, 'd1', false)");
      session.executeNonQueryStatement(
          "create table target(device_id string tag, s1 boolean field)");

      session.executeNonQueryStatement(
          "INSERT INTO target(time, device_id, s1) SELECT time, device_id, s1 FROM source");
      try (SessionDataSet dataSet =
          session.executeQueryStatement("SELECT time, device_id, s1 FROM target")) {
        assertEquals(3, dataSet.getColumnNames().size());
        SessionDataSet.DataIterator iterator = dataSet.iterator();
        int count = 0;
        while (iterator.next()) {
          count++;
          assertEquals(1, iterator.getInt(1));
          assertEquals("d1", iterator.getString(2));
          assertFalse(iterator.getBoolean(3));
        }
        assertEquals(1, count);
      }
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }

  private void buildExpectedResult(
      ResultSet resultSet, List<String> expectedHeader, List<String> expectedRetArray)
      throws SQLException {
    ResultSetMetaData metaData = resultSet.getMetaData();
    for (int i = 1; i <= metaData.getColumnCount(); i++) {
      expectedHeader.add(metaData.getColumnName(i));
    }

    while (resultSet.next()) {
      StringBuilder builder = new StringBuilder();
      for (int i = 1; i <= metaData.getColumnCount(); i++) {
        builder.append(resultSet.getString(i)).append(",");
      }
      expectedRetArray.add(builder.toString());
    }
  }

  private void resultSetEqualTest(
      ResultSet resultSet, List<String> expectedHeader, List<String> expectedRetArray)
      throws SQLException {
    // meta data
    ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
    for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
      assertEquals(expectedHeader.get(i - 1), resultSetMetaData.getColumnName(i));
    }
    assertEquals(expectedHeader.size(), resultSetMetaData.getColumnCount());

    int cnt = 0;
    while (resultSet.next()) {
      StringBuilder builder = new StringBuilder();
      for (int i = 1; i <= expectedHeader.size(); i++) {
        builder.append(resultSet.getString(i)).append(",");
      }
      assertEquals(expectedRetArray.get(cnt), builder.toString());
      cnt++;
    }
  }

  protected static void prepareData() throws SQLException {
    int deviceNum = 3;
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("use test");
      // prepare seq file
      for (int d = 0; d < deviceNum; d++) {
        insertRange(statement, d, 201, 300);
      }
      statement.execute("flush");

      // prepare unseq File
      for (int d = 0; d < deviceNum; d++) {
        insertRange(statement, d, 1, 100);
      }
      statement.execute("flush");

      for (int d = 0; d < deviceNum; d++) {
        // prepare BufferWrite cache
        insertRange(statement, d, 301, 400);
        // prepare Overflow cache
        insertRange(statement, d, 101, 200);
      }
    }
  }

  private static void insertRange(Statement statement, int deviceId, int startTime, int endTime)
      throws SQLException {
    // These writes only prepare the source tables. Batch each 100-row device/time range while
    // preserving every value, each table's write order and the explicit flush boundaries above.
    StringBuilder vehicleInsert =
        new StringBuilder(
            "INSERT INTO vehicle0(time,deviceId,manufacturer,s0,s1,s2,s3,s4) VALUES ");
    StringBuilder tagLastInsert = new StringBuilder("INSERT INTO tb_0 VALUES ");
    for (int time = startTime; time <= endTime; time++) {
      if (time > startTime) {
        vehicleInsert.append(',');
        tagLastInsert.append(',');
      }
      vehicleInsert.append(
          String.format(
              insertValuesTemplate,
              time,
              deviceId,
              manufacturers[time % 2],
              time,
              time,
              (double) time,
              time,
              time % 2 == 0));
      tagLastInsert.append(String.format("(%d,%d,'%d','d%d')", time, time, time, deviceId));
    }
    statement.execute(vehicleInsert.toString());
    statement.execute(tagLastInsert.toString());
  }
}
