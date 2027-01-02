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

package org.apache.iotdb.relational.it.query.old.query;

import org.apache.iotdb.calc.i18n.CalcMessages;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Assert;
import org.junit.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.iotdb.db.it.utils.TestUtils.defaultFormatDataTime;
import static org.apache.iotdb.db.it.utils.TestUtils.prepareTableData;
import static org.apache.iotdb.db.it.utils.TestUtils.tableAssertTestFail;
import static org.apache.iotdb.db.it.utils.TestUtils.tableResultSetEqualTest;
import static org.junit.Assert.fail;

public abstract class IoTDBInTableIT extends IoTDBOldQueryITBase {
  public static void prepareInTableFixture() {
    prepareTableData(sqls);
  }

  private static final String DATABASE_NAME = "test_in_table";
  private static String[] sqls =
      new String[] {
        "CREATE DATABASE " + DATABASE_NAME,
        "USE " + DATABASE_NAME,
        "CREATE TABLE sg(device1 STRING TAG, device2 STRING TAG, qrcode TEXT FIELD, date_v DATE FIELD, blob_v BLOB FIELD, timestamp_v TIMESTAMP FIELD)",
        "insert into sg(time,device1,device2,qrcode,date_v,blob_v,timestamp_v) values(1509465600000,'d1','s1','qrcode001', '2024-08-01', X'abc0',1509465600000)",
        "insert into sg(time,device1,device2,qrcode,date_v,blob_v,timestamp_v) values(1509465660000,'d1','s1','qrcode002', '2024-08-02', X'abc1',1509465660000)",
        "insert into sg(time,device1,device2,qrcode,date_v,blob_v,timestamp_v) values(1509465720000,'d1','s1','qrcode003', '2024-08-03', X'abc2',1509465720000)",
        "insert into sg(time,device1,device2,qrcode,date_v,blob_v,timestamp_v) values(1509465780000,'d1','s1','qrcode004', '2024-08-04', X'abc3',1509465780000)",
        "insert into sg(time,device1,device2,qrcode,date_v,blob_v,timestamp_v) values(1509465720000,'d1','s2','qrcode002', '2024-08-05', X'abc4',1509465720000)",
        "insert into sg(time,device1,device2,qrcode,date_v,blob_v,timestamp_v) values(1509465780000,'d1','s2','qrcode003', '2024-08-06', X'abc5',1509465780000)",
        "insert into sg(time,device1,device2,qrcode,date_v,blob_v,timestamp_v) values(1509465840000,'d1','s2','qrcode004', '2024-08-07', X'abc6',1509465840000)",
        "insert into sg(time,device1,device2,qrcode,date_v,blob_v,timestamp_v) values(1509465900000,'d1','s2','qrcode005', '2024-08-08', X'abc7',1509465900000)",
        "insert into sg(time,device1,device2,qrcode,date_v,blob_v,timestamp_v) values(1509465780000,'d2','s1','qrcode002', '2024-08-09', X'abc8',1509465780000)",
        "insert into sg(time,device1,device2,qrcode,date_v,blob_v,timestamp_v) values(1509465840000,'d2','s1','qrcode003', '2024-08-10', X'abc9',1509465840000)",
        "insert into sg(time,device1,device2,qrcode,date_v,blob_v,timestamp_v) values(1509465900000,'d2','s1','qrcode004', '2024-08-11', X'abca',1509465900000)",
        "insert into sg(time,device1,device2,qrcode,date_v,blob_v,timestamp_v) values(1509465960000,'d2','s1','qrcode005', '2024-08-12', X'abcb',1509465960000)",
        "CREATE TABLE table1(device STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD, s3 FLOAT FIELD, s4 DOUBLE FIELD, s5 BOOLEAN FIELD)",
        "insert into table1(time, device, s1, s2, s3, s4, s5) values(1, 'd1', 10, 100, 10.5, 10.5, true)",
        "insert into table1(time, device, s1, s2, s3, s4, s5) values(2, 'd2', 20, 200, 20.5, 20.5, false)",
        "insert into table1(time, device, s1, s2, s3, s4, s5) values(3, 'd3', 30, 300, 30.5, 30.5, true)",
        "CREATE TABLE dynamic_in (id STRING TAG, x DOUBLE FIELD, y DOUBLE FIELD)",
        "INSERT INTO dynamic_in(time, id, x, y) VALUES "
            + "(1, 'd', 1.0, 2.0), (2, 'd', -2.0, 0.0), (3, 'd', 1.0, 1.0), (4, 'd', 99.0, NULL)",
        "CREATE TABLE mixed_in (i INT32 FIELD, l INT64 FIELD, d DOUBLE FIELD)",
        "INSERT INTO mixed_in(time, i, l, d) VALUES (1, 30, 4294967326, 30.5)",
        "INSERT INTO mixed_in(time, i, l, d) VALUES "
            + "(2, 29, 9223372036854775807, 9223372036854775808.0)",
        "INSERT INTO mixed_in(time, i, l, d) VALUES (3, 28, 28, 28.0)",
      };

  @Test
  public void testDynamicInWithMaskedRow() {
    tableResultSetEqualTest(
        "SELECT CASE WHEN x > 0 THEN x IN (x, 99.0) ELSE FALSE END AS hit "
            + "FROM dynamic_in WHERE time <= 2 ORDER BY time",
        new String[] {"hit"},
        new String[] {"true,", "false,"},
        DATABASE_NAME);
  }

  @Test
  public void testDynamicInWithTwoCandidatesInCase() {
    tableResultSetEqualTest(
        "SELECT CASE WHEN x > 0 THEN x IN (x, y) ELSE FALSE END AS hit "
            + "FROM dynamic_in WHERE time <= 2 ORDER BY time",
        new String[] {"hit"},
        new String[] {"true,", "false,"},
        DATABASE_NAME);
  }

  @Test
  public void testDynamicInWithNullInAnotherRow() {
    tableResultSetEqualTest(
        "SELECT x IN (y, 99.0) AS hit FROM dynamic_in WHERE time >= 3 ORDER BY time",
        new String[] {"hit"},
        new String[] {"true,", "true,"},
        DATABASE_NAME);
  }

  @Test
  public void testDynamicInAndNotInWithNullCandidate() {
    tableResultSetEqualTest(
        "SELECT x IN (y, 1.0) AS hit, x NOT IN (y, 1.0) AS miss FROM dynamic_in ORDER BY time",
        new String[] {"hit", "miss"},
        new String[] {"true,false,", "false,true,", "true,false,", "null,null,"},
        DATABASE_NAME);
  }

  @Test
  public void testDynamicNotInFiltersUnknown() {
    tableResultSetEqualTest(
        "SELECT x FROM dynamic_in WHERE x NOT IN (y, 1.0) ORDER BY time DESC",
        new String[] {"x"},
        new String[] {"-2.0,"},
        DATABASE_NAME);
  }

  @Test
  public void testDynamicInDoesNotNarrowCandidate() {
    String[] header = new String[] {"i"};
    // (int) 4294967326 == 30
    tableResultSetEqualTest(
        "SELECT i FROM mixed_in WHERE i IN (20, l)", header, new String[] {"28,"}, DATABASE_NAME);
    // (int) 30.5 == 30
    tableResultSetEqualTest(
        "SELECT i FROM mixed_in WHERE i IN (20, d)", header, new String[] {"28,"}, DATABASE_NAME);
    tableResultSetEqualTest(
        "SELECT i FROM mixed_in WHERE i IN (20, i + 0.5)", header, new String[] {}, DATABASE_NAME);
    // (long) 9223372036854775808.0 == 9223372036854775807
    tableResultSetEqualTest(
        "SELECT i FROM mixed_in WHERE l IN (0, d)", header, new String[] {"28,"}, DATABASE_NAME);
  }

  @Test
  public void testInWithNullLiteral() {
    tableResultSetEqualTest(
        "SELECT x IN (NULL, y) AS hit, x NOT IN (NULL, 1.0) AS miss "
            + "FROM dynamic_in ORDER BY time",
        new String[] {"hit", "miss"},
        new String[] {"null,false,", "null,null,", "true,false,", "null,null,"},
        DATABASE_NAME);
  }

  @Test
  public void testInWithNullLiteralInFilter() {
    tableResultSetEqualTest(
        "SELECT x FROM dynamic_in WHERE x IN (NULL, 1.0) ORDER BY time",
        new String[] {"x"},
        new String[] {"1.0,", "1.0,"},
        DATABASE_NAME);
    tableResultSetEqualTest(
        "SELECT x FROM dynamic_in WHERE time IN (2, NULL)",
        new String[] {"x"},
        new String[] {"-2.0,"},
        DATABASE_NAME);
    tableResultSetEqualTest(
        "SELECT COUNT(*) AS n FROM dynamic_in WHERE id NOT IN ('other', NULL)",
        new String[] {"n"},
        new String[] {"0,"},
        DATABASE_NAME);
  }

  @Test
  public void testInWithConstantsOnly() {
    tableResultSetEqualTest(
        "SELECT x IN (1.0, 99.0) AS hit FROM dynamic_in ORDER BY time",
        new String[] {"hit"},
        new String[] {"true,", "false,", "true,", "true,"},
        DATABASE_NAME);
  }

  @Test
  public void testCastException() {
    tableAssertTestFail(
        "select * from table1 where s1 in ('test')",
        TSStatusCode.SEMANTIC_ERROR.getStatusCode()
            + ": IN value and list items must be the same type or coercible to a common type.",
        DATABASE_NAME);
    tableAssertTestFail(
        "select * from table1 where s2 in ('test')",
        TSStatusCode.SEMANTIC_ERROR.getStatusCode()
            + ": IN value and list items must be the same type or coercible to a common type.",
        DATABASE_NAME);
    tableAssertTestFail(
        "select * from table1 where s3 in ('test')",
        TSStatusCode.SEMANTIC_ERROR.getStatusCode()
            + ": IN value and list items must be the same type or coercible to a common type.",
        DATABASE_NAME);
    tableAssertTestFail(
        "select * from table1 where s4 in ('test')",
        TSStatusCode.SEMANTIC_ERROR.getStatusCode()
            + ": IN value and list items must be the same type or coercible to a common type.",
        DATABASE_NAME);
    tableAssertTestFail(
        "select * from table1 where s5 in ('test')",
        TSStatusCode.SEMANTIC_ERROR.getStatusCode()
            + ": IN value and list items must be the same type or coercible to a common type.",
        DATABASE_NAME);
  }

  @Test
  public void testInExpressionTypeMismatch() {
    // In expression context (not pushed down into the table scan filter) the IN transformer
    // casts every list item to the column type. Items of a different literal kind cannot be
    // converted there and must be reported as a semantic error instead of a raw
    // ClassCastException. Shapes follow the originally reported failures:
    //   CASE WHEN temperature = 18 OR temperature = 27 THEN ... (normalized to IN (18, 27))
    //   COUNT(DISTINCT CASE WHEN temperature = 18 OR temperature = 27 THEN ...)
    //   SUM(CASE WHEN temperature = 21 OR temperature = 30 THEN ...)
    String intToFloat =
        TSStatusCode.SEMANTIC_ERROR.getStatusCode()
            + ": "
            + String.format(
                CalcMessages.IN_LIST_LITERAL_CANNOT_BE_CONVERTED_TO_TYPE, "INT32", "FLOAT");
    String intToDouble =
        TSStatusCode.SEMANTIC_ERROR.getStatusCode()
            + ": "
            + String.format(
                CalcMessages.IN_LIST_LITERAL_CANNOT_BE_CONVERTED_TO_TYPE, "INT32", "DOUBLE");
    String doubleToInt64 =
        TSStatusCode.SEMANTIC_ERROR.getStatusCode()
            + ": "
            + String.format(
                CalcMessages.IN_LIST_LITERAL_CANNOT_BE_CONVERTED_TO_TYPE, "DOUBLE", "INT64");
    tableAssertTestFail(
        "select case when s3 = 18 or s3 = 27 then 1 else 0 end from table1",
        intToFloat,
        DATABASE_NAME);
    tableAssertTestFail(
        "select case when s3 in (18, 27) then 1 else 0 end from table1", intToFloat, DATABASE_NAME);
    tableAssertTestFail(
        "select count(device), sum(case when s4 = 21 or s4 = 30 then 1 else 0 end) from table1 group by device",
        intToDouble,
        DATABASE_NAME);
    tableAssertTestFail("select s3 in (18, 27) from table1", intToFloat, DATABASE_NAME);
    tableAssertTestFail("select s3 in (18, 27.5) from table1", intToFloat, DATABASE_NAME);
    tableAssertTestFail(
        "select case when s2 in (1.5, 2.5) then 1 else 0 end from table1",
        doubleToInt64,
        DATABASE_NAME);
    // Pushed down as a table scan filter, the items are converted by column type. Unchanged.
    tableResultSetEqualTest(
        "select count(*) from table1 where s3 in (18, 27)",
        new String[] {"_col0"},
        new String[] {"0,"},
        DATABASE_NAME);
  }

  @Test
  public void selectWithAlignByDeviceTest() {
    String[] retArray =
        new String[] {
          defaultFormatDataTime(1509465660000L) + ",d1,s1,qrcode002,",
          defaultFormatDataTime(1509465780000L) + ",d1,s1,qrcode004,",
          defaultFormatDataTime(1509465720000L) + ",d1,s2,qrcode002,",
          defaultFormatDataTime(1509465840000L) + ",d1,s2,qrcode004,",
          defaultFormatDataTime(1509465780000L) + ",d2,s1,qrcode002,",
          defaultFormatDataTime(1509465900000L) + ",d2,s1,qrcode004,",
        };

    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {

      statement.execute("USE " + DATABASE_NAME);
      try (ResultSet resultSet =
          statement.executeQuery(
              "select time,device1,device2,qrcode from sg where qrcode in ('d1','s1','qrcode002','qrcode004') order by device1,device2")) {
        ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
        List<Integer> actualIndexToExpectedIndexList =
            checkHeader(
                resultSetMetaData,
                "time,device1,device2,qrcode,",
                new int[] {
                  Types.TIMESTAMP, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR,
                });

        int cnt = 0;
        while (resultSet.next()) {
          String[] expectedStrings = retArray[cnt].split(",");
          StringBuilder expectedBuilder = new StringBuilder();
          StringBuilder actualBuilder = new StringBuilder();
          for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
            actualBuilder.append(resultSet.getString(i)).append(",");
            expectedBuilder
                .append(expectedStrings[actualIndexToExpectedIndexList.get(i - 1)])
                .append(",");
          }
          Assert.assertEquals(expectedBuilder.toString(), actualBuilder.toString());
          cnt++;
        }
        Assert.assertEquals(6, cnt);
      }

      // DATE IN
      try (ResultSet resultSet =
          statement.executeQuery(
              "select date_v from sg where date_v in (CAST('2024-08-05' AS DATE), CAST('2024-08-12' AS DATE), CAST('2024-08-22' AS DATE)) order by date_v")) {
        ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
        checkHeader(
            resultSetMetaData,
            "date_v,",
            new int[] {
              Types.DATE,
            });

        int cnt = 0;
        String expectedString = "2024-08-05,2024-08-12,";
        StringBuilder actualBuilder = new StringBuilder();
        while (resultSet.next()) {
          for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
            actualBuilder.append(resultSet.getString(i)).append(",");
          }
          cnt++;
        }
        Assert.assertEquals(expectedString, actualBuilder.toString());
        Assert.assertEquals(2, cnt);
      }

      // BLOB IN
      try (ResultSet resultSet =
          statement.executeQuery(
              "select blob_v from sg where blob_v in (X'abc3', X'abca', X'bbbb') order by blob_v")) {
        ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
        checkHeader(
            resultSetMetaData,
            "blob_v,",
            new int[] {
              Types.BLOB,
            });

        String expectedString = "0xabc3,0xabca,";
        StringBuilder actualBuilder = new StringBuilder();
        int cnt = 0;
        while (resultSet.next()) {
          for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
            actualBuilder.append(resultSet.getString(i)).append(",");
          }
          cnt++;
        }
        Assert.assertEquals(expectedString, actualBuilder.toString());
        Assert.assertEquals(2, cnt);
      }

    } catch (Exception e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  @Test
  public void testTimestampIn() {
    // select time,device1,device2,timestamp_v from sg where timestamp_v in (1509465600000)
    // 1509465600000,'d1','s1',
    String[] expectedHeader = new String[] {"time", "device1", "device2", "timestamp_v"};
    String[] retArray =
        new String[] {
          "2017-10-31T16:00:00.000Z,d1,s1,2017-10-31T16:00:00.000Z,",
        };
    tableResultSetEqualTest(
        "select time,device1,device2,timestamp_v from sg where timestamp_v in (1509465600000)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    tableResultSetEqualTest(
        "select time,device1,device2,timestamp_v from sg where timestamp_v=1509465600000",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    tableResultSetEqualTest(
        "select time,device1,device2,timestamp_v from sg where timestamp_v=2017-11-01T00:00:00.000+08:00",
        expectedHeader,
        retArray,
        DATABASE_NAME);
    tableResultSetEqualTest(
        "select time,device1,device2,timestamp_v from sg where timestamp_v=CAST('2017-11-01T00:00:00.000+08:00' AS TIMESTAMP)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    tableResultSetEqualTest(
        "select time,device1,device2,timestamp_v from sg where timestamp_v in (1509465600000.0)",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    tableResultSetEqualTest(
        "select time,device1,device2,timestamp_v from sg where timestamp_v=1509465600000.0",
        expectedHeader,
        retArray,
        DATABASE_NAME);

    retArray =
        new String[] {
          "2017-10-31T16:03:00.000Z,d1,s1,2017-10-31T16:03:00.000Z,",
          "2017-10-31T16:03:00.000Z,d1,s2,2017-10-31T16:03:00.000Z,",
          "2017-10-31T16:04:00.000Z,d1,s2,2017-10-31T16:04:00.000Z,",
          "2017-10-31T16:05:00.000Z,d1,s2,2017-10-31T16:05:00.000Z,",
          "2017-10-31T16:03:00.000Z,d2,s1,2017-10-31T16:03:00.000Z,",
          "2017-10-31T16:04:00.000Z,d2,s1,2017-10-31T16:04:00.000Z,",
          "2017-10-31T16:05:00.000Z,d2,s1,2017-10-31T16:05:00.000Z,",
          "2017-10-31T16:06:00.000Z,d2,s1,2017-10-31T16:06:00.000Z,",
        };
    tableResultSetEqualTest(
        "select time,device1,device2,timestamp_v from sg where timestamp_v not in (2017-11-01T00:00:00.000+08:00,1509465660000.0,CAST('2017-11-01T00:02:00.000+08:00' AS TIMESTAMP)) order by device1,device2,time",
        expectedHeader,
        retArray,
        DATABASE_NAME);
  }

  private List<Integer> checkHeader(
      ResultSetMetaData resultSetMetaData, String expectedHeaderStrings, int[] expectedTypes)
      throws SQLException {
    String[] expectedHeaders = expectedHeaderStrings.split(",");
    Map<String, Integer> expectedHeaderToTypeIndexMap = new HashMap<>();
    for (int i = 0; i < expectedHeaders.length; ++i) {
      expectedHeaderToTypeIndexMap.put(expectedHeaders[i], i);
    }

    List<Integer> actualIndexToExpectedIndexList = new ArrayList<>();
    for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
      Integer typeIndex = expectedHeaderToTypeIndexMap.get(resultSetMetaData.getColumnName(i));
      Assert.assertNotNull(typeIndex);
      Assert.assertEquals(expectedTypes[typeIndex], resultSetMetaData.getColumnType(i));
      actualIndexToExpectedIndexList.add(typeIndex);
    }
    return actualIndexToExpectedIndexList;
  }
}
