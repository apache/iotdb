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

import org.apache.iotdb.commons.schema.column.ColumnHeaderConstant;
import org.apache.iotdb.isession.ISession;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.junit.AfterClass;
import org.junit.Assert;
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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.iotdb.db.it.utils.TestUtils.assertTestFail;
import static org.apache.iotdb.db.it.utils.TestUtils.prepareData;
import static org.apache.iotdb.db.it.utils.TestUtils.prepareTableData;
import static org.apache.iotdb.db.it.utils.TestUtils.resultSetEqualTest;
import static org.apache.iotdb.db.it.utils.TestUtils.tableResultSetEqualTest;
import static org.apache.iotdb.itbase.constant.TestConstant.DEVICE;
import static org.apache.iotdb.itbase.constant.TestConstant.TIMESTAMP_STR;
import static org.apache.iotdb.itbase.constant.TestConstant.count;
import static org.apache.iotdb.itbase.constant.TestConstant.s1;
import static org.apache.iotdb.itbase.constant.TestConstant.s2;
import static org.junit.Assert.fail;

@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class, ClusterIT.class})
public class IoTDBQueryDemoIT {

  private static String[] sqls =
      new String[] {
        "CREATE DATABASE root.ln",
        "create timeseries root.ln.wf01.wt01.status with datatype=BOOLEAN,encoding=PLAIN",
        "insert into root.ln.wf01.wt01(timestamp,status) values(1509465600000,true)",
        "insert into root.ln.wf01.wt01(timestamp,status) values(1509465660000,true)",
        "insert into root.ln.wf01.wt01(timestamp,status) values(1509465720000,false)",
        "insert into root.ln.wf01.wt01(timestamp,status) values(1509465780000,false)",
        "insert into root.ln.wf01.wt01(timestamp,status) values(1509465840000,false)",
        "insert into root.ln.wf01.wt01(timestamp,status) values(1509465900000,false)",
        "insert into root.ln.wf01.wt01(timestamp,status) values(1509465960000,false)",
        "insert into root.ln.wf01.wt01(timestamp,status) values(1509466020000,false)",
        "insert into root.ln.wf01.wt01(timestamp,status) values(1509466080000,false)",
        "insert into root.ln.wf01.wt01(timestamp,status) values(1509466140000,false)",
        "create timeseries root.ln.wf01.wt01.temperature with datatype=FLOAT,encoding=RLE",
        "insert into root.ln.wf01.wt01(timestamp,temperature) values(1509465600000,25.957603)",
        "insert into root.ln.wf01.wt01(timestamp,temperature) values(1509465660000,24.359503)",
        "insert into root.ln.wf01.wt01(timestamp,temperature) values(1509465720000,20.092794)",
        "insert into root.ln.wf01.wt01(timestamp,temperature) values(1509465780000,20.182663)",
        "insert into root.ln.wf01.wt01(timestamp,temperature) values(1509465840000,21.125198)",
        "insert into root.ln.wf01.wt01(timestamp,temperature) values(1509465900000,22.720892)",
        "insert into root.ln.wf01.wt01(timestamp,temperature) values(1509465960000,20.71);",
        "insert into root.ln.wf01.wt01(timestamp,temperature) values(1509466020000,21.451046);",
        "insert into root.ln.wf01.wt01(timestamp,temperature) values(1509466080000,22.57987);",
        "insert into root.ln.wf01.wt01(timestamp,temperature) values(1509466140000,20.98177);",
        "create timeseries root.ln.wf02.wt02.hardware with datatype=TEXT,encoding=PLAIN",
        "insert into root.ln.wf02.wt02(timestamp,hardware) values(1509465600000,'v2')",
        "insert into root.ln.wf02.wt02(timestamp,hardware) values(1509465660000,'v2')",
        "insert into root.ln.wf02.wt02(timestamp,hardware) values(1509465720000,'v1')",
        "insert into root.ln.wf02.wt02(timestamp,hardware) values(1509465780000,'v1')",
        "insert into root.ln.wf02.wt02(timestamp,hardware) values(1509465840000,'v1')",
        "insert into root.ln.wf02.wt02(timestamp,hardware) values(1509465900000,'v1')",
        "insert into root.ln.wf02.wt02(timestamp,hardware) values(1509465960000,'v1')",
        "insert into root.ln.wf02.wt02(timestamp,hardware) values(1509466020000,'v1')",
        "insert into root.ln.wf02.wt02(timestamp,hardware) values(1509466080000,'v1')",
        "insert into root.ln.wf02.wt02(timestamp,hardware) values(1509466140000,'v1')",
        "create timeseries root.ln.wf02.wt02.status with datatype=BOOLEAN,encoding=PLAIN",
        "insert into root.ln.wf02.wt02(timestamp,status) values(1509465600000,true)",
        "insert into root.ln.wf02.wt02(timestamp,status) values(1509465660000,true)",
        "insert into root.ln.wf02.wt02(timestamp,status) values(1509465720000,false)",
        "insert into root.ln.wf02.wt02(timestamp,status) values(1509465780000,false)",
        "insert into root.ln.wf02.wt02(timestamp,status) values(1509465840000,false)",
        "insert into root.ln.wf02.wt02(timestamp,status) values(1509465900000,false)",
        "insert into root.ln.wf02.wt02(timestamp,status) values(1509465960000,false)",
        "insert into root.ln.wf02.wt02(timestamp,status) values(1509466020000,false)",
        "insert into root.ln.wf02.wt02(timestamp,status) values(1509466080000,false)",
        "insert into root.ln.wf02.wt02(timestamp,status) values(1509466140000,false)",
        "CREATE DATABASE root.sgcc",
        "create timeseries root.sgcc.wf03.wt01.status with datatype=BOOLEAN,encoding=PLAIN",
        "insert into root.sgcc.wf03.wt01(timestamp,status) values(1509465600000,true)",
        "insert into root.sgcc.wf03.wt01(timestamp,status) values(1509465660000,true)",
        "insert into root.sgcc.wf03.wt01(timestamp,status) values(1509465720000,false)",
        "insert into root.sgcc.wf03.wt01(timestamp,status) values(1509465780000,false)",
        "insert into root.sgcc.wf03.wt01(timestamp,status) values(1509465840000,false)",
        "insert into root.sgcc.wf03.wt01(timestamp,status) values(1509465900000,false)",
        "insert into root.sgcc.wf03.wt01(timestamp,status) values(1509465960000,false)",
        "insert into root.sgcc.wf03.wt01(timestamp,status) values(1509466020000,false)",
        "insert into root.sgcc.wf03.wt01(timestamp,status) values(1509466080000,false)",
        "insert into root.sgcc.wf03.wt01(timestamp,status) values(1509466140000,false)",
        "create timeseries root.sgcc.wf03.wt01.temperature with datatype=FLOAT,encoding=RLE",
        "insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509465600000,25.957603)",
        "insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509465660000,24.359503)",
        "insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509465720000,20.092794)",
        "insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509465780000,20.182663)",
        "insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509465840000,21.125198)",
        "insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509465900000,22.720892)",
        "insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509465960000,20.71)",
        "insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509466020000,21.451046)",
        "insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509466080000,22.57987)",
        "insert into root.sgcc.wf03.wt01(timestamp,temperature) values(1509466140000,20.98177)",
        "insert into root.sg.d1(time,s1) values(1,1)",
        "insert into root.sg.d2(time,s1,s2) values(1,1,1)",
        "insert into root.no_select.d1(time,s1) values(1,1)",
        "insert into root.no_select.d2(time,s1,s2) values(1,1,1)",
        "CREATE DATABASE root.t1",
        "CREATE TIMESERIES root.t1.wf01.wt01.status WITH DATATYPE=TEXT, ENCODING=PLAIN",
        "CREATE TIMESERIES root.t1.wf01.wt01.temperature WITH DATATYPE=FLOAT, ENCODING=RLE",
        "CREATE TIMESERIES root.t1.wf01.wt02.status WITH DATATYPE=TEXT, ENCODING=PLAIN",
        "insert into root.t1.wf01.wt01 (time,status,temperature) values (1509465600000,'1',12.1)",
        "insert into root.t1.wf01.wt01 (time,status,temperature) values (1509465660000,'14',13.1)",
        "insert into root.t1.wf01.wt01 (time,status,temperature) values (1509465720000,'616',5.5)",
        "insert into root.t1.wf01.wt01 (time,status,temperature) values (1509465780000,'626',8.1)",
        "insert into root.t1.wf01.wt01 (time,status,temperature) values (1509465840000,'6116',4.3)",
        "insert into root.t1.wf01.wt01 (time,status,temperature) values (1509465900000,'6%16',10.3)",
        "insert into root.t1.wf01.wt01 (time,status,temperature) values (1509465960000,'8[sS]*',11.3)",
        "insert into root.t1.wf01.wt01 (time,status,temperature) values (1509466020000,'%123',18.3)",
        "insert into root.t1.wf01.wt01 (time,status,temperature) values (1509466080000,'123%',18.3)",
        "insert into root.t1.wf01.wt01 (time,status,temperature) values (1509466090000,'\\\\\\\\',10.3)",
        "insert into root.t1.wf01.wt02 (time,status) values (1509465600000,'14')"
      };

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().initClusterEnvironment();

    importData();
    prepareData(RESULT_SET_SQLS);
    prepareData(SCHEMA_EXPRESSION_SQLS);
    prepareTableData(LAST_BY_TABLE_SQLS);
    prepareData(IN_TEST_SQLS);
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  private static void importData() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {

      for (String sql : sqls) {
        statement.execute(sql);
      }
    } catch (Exception e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  @Test
  public void selectTest() {
    String[] retArray =
        new String[] {
          "1509465600000,true,25.96,v2,true,true,25.96,",
          "1509465660000,true,24.36,v2,true,true,24.36,",
          "1509465720000,false,20.09,v1,false,false,20.09,",
          "1509465780000,false,20.18,v1,false,false,20.18,",
          "1509465840000,false,21.13,v1,false,false,21.13,",
          "1509465900000,false,22.72,v1,false,false,22.72,",
          "1509465960000,false,20.71,v1,false,false,20.71,",
          "1509466020000,false,21.45,v1,false,false,21.45,",
          "1509466080000,false,22.58,v1,false,false,22.58,",
          "1509466140000,false,20.98,v1,false,false,20.98,",
        };

    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {

      ResultSet resultSet =
          statement.executeQuery("select * from root.ln.**,root.sgcc.** where time>10");
      ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
      List<Integer> actualIndexToExpectedIndexList =
          checkHeader(
              resultSetMetaData,
              "Time,root.ln.wf01.wt01.status,root.ln.wf01.wt01.temperature,"
                  + "root.ln.wf02.wt02.hardware,root.ln.wf02.wt02.status,root.sgcc.wf03.wt01.status,"
                  + "root.sgcc.wf03.wt01.temperature,",
              new int[] {
                Types.TIMESTAMP,
                Types.BOOLEAN,
                Types.FLOAT,
                Types.VARCHAR,
                Types.BOOLEAN,
                Types.BOOLEAN,
                Types.FLOAT,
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
      Assert.assertEquals(10, cnt);
    } catch (Exception e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  @Test
  public void LimitTest() {
    String[] retArray =
        new String[] {
          "1509465780000,false,20.18,v1,false,false,20.18,",
          "1509465840000,false,21.13,v1,false,false,21.13,",
          "1509465900000,false,22.72,v1,false,false,22.72,",
          "1509465960000,false,20.71,v1,false,false,20.71,",
          "1509466020000,false,21.45,v1,false,false,21.45,",
        };

    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {

      // test 1: fetchSize < limitNumber
      statement.setFetchSize(4);
      Assert.assertEquals(4, statement.getFetchSize());

      ResultSet resultSet =
          statement.executeQuery(
              "select * from root.ln.**,root.sgcc.** where time>10 limit 5 offset 3");
      ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
      List<Integer> actualIndexToExpectedIndexList =
          checkHeader(
              resultSetMetaData,
              "Time,root.ln.wf01.wt01.status,root.ln.wf01.wt01.temperature,"
                  + "root.ln.wf02.wt02.hardware,root.ln.wf02.wt02.status,root.sgcc.wf03.wt01.status,"
                  + "root.sgcc.wf03.wt01.temperature,",
              new int[] {
                Types.TIMESTAMP,
                Types.BOOLEAN,
                Types.FLOAT,
                Types.VARCHAR,
                Types.BOOLEAN,
                Types.BOOLEAN,
                Types.FLOAT,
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
      Assert.assertEquals(5, cnt);

      // test 1: fetchSize > limitNumber
      statement.setFetchSize(10000);
      Assert.assertEquals(10000, statement.getFetchSize());
      resultSet =
          statement.executeQuery(
              "select * from root.ln.**,root.sgcc.** where time>10 limit 5 offset 3");

      resultSetMetaData = resultSet.getMetaData();
      actualIndexToExpectedIndexList =
          checkHeader(
              resultSetMetaData,
              "Time,root.ln.wf01.wt01.status,root.ln.wf01.wt01.temperature,"
                  + "root.ln.wf02.wt02.hardware,root.ln.wf02.wt02.status,root.sgcc.wf03.wt01.status,"
                  + "root.sgcc.wf03.wt01.temperature,",
              new int[] {
                Types.TIMESTAMP,
                Types.BOOLEAN,
                Types.FLOAT,
                Types.VARCHAR,
                Types.BOOLEAN,
                Types.BOOLEAN,
                Types.FLOAT,
              });

      cnt = 0;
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
      Assert.assertEquals(5, cnt);

    } catch (Exception e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  @Test
  public void InTest() {
    String[] retArray =
        new String[] {
          "1509465780000,false,20.18,v1,false,false,20.18,",
          "1509465840000,false,21.13,v1,false,false,21.13,",
          "1509465900000,false,22.72,v1,false,false,22.72,",
          "1509465960000,false,20.71,v1,false,false,20.71,",
          "1509466020000,false,21.45,v1,false,false,21.45,",
        };

    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {

      // test 1: fetchSize < limitNumber
      statement.setFetchSize(4);
      Assert.assertEquals(4, statement.getFetchSize());
      ResultSet resultSet =
          statement.executeQuery(
              "select * from root.ln.**,root.sgcc.** where time in (1509465780000, 1509465840000, 1509465900000, 1509465960000, 1509466020000)");
      ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
      List<Integer> actualIndexToExpectedIndexList =
          checkHeader(
              resultSetMetaData,
              "Time,root.ln.wf01.wt01.status,root.ln.wf01.wt01.temperature,"
                  + "root.ln.wf02.wt02.hardware,root.ln.wf02.wt02.status,root.sgcc.wf03.wt01.status,"
                  + "root.sgcc.wf03.wt01.temperature,",
              new int[] {
                Types.TIMESTAMP,
                Types.BOOLEAN,
                Types.FLOAT,
                Types.VARCHAR,
                Types.BOOLEAN,
                Types.BOOLEAN,
                Types.FLOAT,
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
      Assert.assertEquals(5, cnt);

      retArray =
          new String[] {
            "1509465600000,true,25.96,v2,true,true,25.96,",
            "1509465660000,true,24.36,v2,true,true,24.36,",
            "1509465720000,false,20.09,v1,false,false,20.09,",
            "1509466080000,false,22.58,v1,false,false,22.58,",
            "1509466140000,false,20.98,v1,false,false,20.98,",
          };
      resultSet =
          statement.executeQuery(
              "select * from root.ln.**,root.sgcc.** where time not in (1509465780000, 1509465840000, 1509465900000, 1509465960000, 1509466020000)");

      resultSetMetaData = resultSet.getMetaData();
      actualIndexToExpectedIndexList =
          checkHeader(
              resultSetMetaData,
              "Time,root.ln.wf01.wt01.status,root.ln.wf01.wt01.temperature,"
                  + "root.ln.wf02.wt02.hardware,root.ln.wf02.wt02.status,root.sgcc.wf03.wt01.status,"
                  + "root.sgcc.wf03.wt01.temperature,",
              new int[] {
                Types.TIMESTAMP,
                Types.BOOLEAN,
                Types.FLOAT,
                Types.VARCHAR,
                Types.BOOLEAN,
                Types.BOOLEAN,
                Types.FLOAT,
              });

      cnt = 0;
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
      Assert.assertEquals(5, cnt);

      retArray =
          new String[] {
            "1509465780000,false,20.18,v1,false,false,20.18,",
            "1509465960000,false,20.71,v1,false,false,20.71,",
            "1509466080000,false,22.58,v1,false,false,22.58,",
          };

      resultSet =
          statement.executeQuery(
              "select * from root.ln.**,root.sgcc.** where root.ln.wf01.wt01.temperature in (20.18, 20.71, 22.58)");

      resultSetMetaData = resultSet.getMetaData();
      actualIndexToExpectedIndexList =
          checkHeader(
              resultSetMetaData,
              "Time,root.ln.wf01.wt01.status,root.ln.wf01.wt01.temperature,"
                  + "root.ln.wf02.wt02.hardware,root.ln.wf02.wt02.status,root.sgcc.wf03.wt01.status,"
                  + "root.sgcc.wf03.wt01.temperature,",
              new int[] {
                Types.TIMESTAMP,
                Types.BOOLEAN,
                Types.FLOAT,
                Types.VARCHAR,
                Types.BOOLEAN,
                Types.BOOLEAN,
                Types.FLOAT,
              });

      cnt = 0;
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
      Assert.assertEquals(3, cnt);
    } catch (Exception e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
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

  private String outputResultStr(ResultSet resultSet) throws SQLException {
    StringBuilder resultBuilder = new StringBuilder();
    while (resultSet.next()) {
      resultBuilder.append(resultSet.getString(2)).append(",");
    }
    String result = resultBuilder.toString();
    return result.substring(0, result.length() - 1);
  }

  @Test
  public void testRightTextQuery() {
    // Text type uses the equal operator to query the correct result
    String[] retArray =
        new String[] {
          "1509465600000,v2,", "1509465660000,v2,",
        };
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      ResultSet resultSet =
          statement.executeQuery("select hardware from root.ln.wf02.wt02 where hardware = 'v2'");
      ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
      List<Integer> actualIndexToExpectedIndexList =
          checkHeader(
              resultSetMetaData,
              "Time,root.ln.wf02.wt02.hardware,",
              new int[] {
                Types.TIMESTAMP, Types.VARCHAR,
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
      Assert.assertEquals(2, cnt);

      resultSet =
          statement.executeQuery("select hardware from root.ln.wf02.wt02 where hardware = 'v2'");
      resultSetMetaData = resultSet.getMetaData();
      cnt = 0;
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
      Assert.assertEquals(2, cnt);

    } catch (Exception e) {
      Assert.assertNull(e.getMessage());
    }
  }

  @Test
  public void RegexpTest() {
    String[] retArray =
        new String[] {
          "1509465600000,v2,true,", "1509465660000,v2,true,", "1509465720000,v1,false,",
        };

    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {

      statement.setFetchSize(4);
      Assert.assertEquals(4, statement.getFetchSize());
      // Matches a string consisting of one lowercase letter and one digit. such as: "v1","v2"
      ResultSet resultSet =
          statement.executeQuery(
              "select hardware,status from root.ln.wf02.wt02 where hardware regexp '^[a-z][0-9]$' and time < 1509465780000");
      ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
      List<Integer> actualIndexToExpectedIndexList =
          checkHeader(
              resultSetMetaData,
              "Time," + "root.ln.wf02.wt02.hardware,root.ln.wf02.wt02.status,",
              new int[] {
                Types.TIMESTAMP, Types.VARCHAR, Types.BOOLEAN,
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
      Assert.assertEquals(3, cnt);

      retArray =
          new String[] {
            "1509465600000,v2,true,",
            "1509465660000,v2,true,",
            "1509465720000,v1,false,",
            "1509465780000,v1,false,",
            "1509465840000,v1,false,",
            "1509465900000,v1,false,",
            "1509465960000,v1,false,",
            "1509466020000,v1,false,",
            "1509466080000,v1,false,",
            "1509466140000,v1,false,",
          };
      resultSet =
          statement.executeQuery(
              "select hardware,status from root.ln.wf02.wt02 where hardware regexp 'v*' ");

      resultSetMetaData = resultSet.getMetaData();
      actualIndexToExpectedIndexList =
          checkHeader(
              resultSetMetaData,
              "Time," + "root.ln.wf02.wt02.hardware,root.ln.wf02.wt02.status,",
              new int[] {
                Types.TIMESTAMP, Types.VARCHAR, Types.BOOLEAN,
              });

      cnt = 0;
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
      Assert.assertEquals(10, cnt);

    } catch (Exception e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  @Test
  public void RegexpNonExistTest() {

    // Match nonexistent string.'s.' is indicates that the starting with s and the last is any
    // single character
    String[] retArray =
        new String[] {
          "1509465600000,v2,true,",
          "1509465660000,v2,true,",
          "1509465720000,v1,false,",
          "1509465780000,v1,false,",
          "1509465840000,v1,false,",
          "1509465900000,v1,false,",
          "1509465960000,v1,false,",
          "1509466020000,v1,false,",
          "1509466080000,v1,false,",
          "1509466140000,v1,false,",
        };
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {

      ResultSet resultSet =
          statement.executeQuery(
              "select hardware,status from root.ln.wf02.wt02 where hardware regexp 's.' ");
      ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
      List<Integer> actualIndexToExpectedIndexList =
          checkHeader(
              resultSetMetaData,
              "Time," + "root.ln.wf02.wt02.hardware,root.ln.wf02.wt02.status,",
              new int[] {
                Types.TIMESTAMP, Types.VARCHAR, Types.BOOLEAN,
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
      Assert.assertEquals(0, cnt);

    } catch (Exception e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  @Test
  public void selectWithTimeTest() {
    try (ISession session = EnvFactory.getEnv().getSessionConnection()) {
      session.executeRawDataQuery(
          ImmutableList.of("root.ln.wf01.wt01.time", "root.ln.wf01.wt01.temperature"), 0, 100);

      fail();
    } catch (Exception e) {
      e.getMessage().contains("509: root.ln.wf01.wt01.time is not a legal path");
    }

    String expectedErrMsg =
        "701: Time column is no need to appear in SELECT Clause explicitly, it will always be returned if possible";
    assertTestFail("select time from root.ln.wf01.wt01", expectedErrMsg);
    assertTestFail("select time, temperature from root.ln.wf01.wt01", expectedErrMsg);
    assertTestFail("select time from root.ln.wf01.wt01 where temperature > 1", expectedErrMsg);
    // parse error when process 'wt01.time'
    assertTestFail(
        "select wt01.time, wt01.temperature from root.ln.wf01",
        "700: Error occurred while parsing SQL to physical plan");
  }

  // When s2 is absent from one device, aligned-by-device queries preserve both devices and return
  // null for the missing field. The s2-only filter still returns no rows for that device.
  @Test
  public void testAlignByDevice() {
    String[] expectedHeader = new String[] {TIMESTAMP_STR};
    String[] retArray = new String[] {};
    resultSetEqualTest(
        "select s2 from root.no_select.d1 where s1>0 align by device", expectedHeader, retArray);

    resultSetEqualTest(
        "select count(s2) from root.no_select.d1 where s1>0 align by device",
        expectedHeader,
        retArray);

    expectedHeader = new String[] {DEVICE, count(s1), count(s2)};
    retArray = new String[] {"root.no_select.d1,1,null,", "root.no_select.d2,1,1,"};
    resultSetEqualTest(
        "select count(s1), count(s2) from root.no_select.* where s1>0 align by device",
        expectedHeader,
        retArray);

    expectedHeader = new String[] {TIMESTAMP_STR, DEVICE, s1, s2};
    retArray = new String[] {"1,root.no_select.d1,1.0,null,", "1,root.no_select.d2,1.0,1.0,"};
    resultSetEqualTest(
        "select s1, s2 from root.no_select.* where s1>0 align by device", expectedHeader, retArray);
  }

  // When d1 has s1 but no s2, time-aligned queries selecting s2 return empty results.
  @Test
  public void testAlignByTime() {
    String[] expectedHeader = new String[] {TIMESTAMP_STR};
    String[] retArray = new String[] {};
    resultSetEqualTest("select s2 from root.no_select.d1 where s1>0", expectedHeader, retArray);

    resultSetEqualTest(
        "select count(s2) from root.no_select.d1 where s1>0", expectedHeader, retArray);
  }

  private static final String[] RESULT_SET_SQLS = {
    "CREATE DATABASE root.rs",
    "CREATE TIMESERIES root.rs.wf01.wt01.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN",
    "CREATE TIMESERIES root.rs.wf01.wt01.temperature WITH DATATYPE=FLOAT, ENCODING=RLE",
    "CREATE TIMESERIES root.rs.wf01.wt01.`type` WITH DATATYPE=INT32, ENCODING=RLE",
    "CREATE TIMESERIES root.rs.wf01.wt01.grade WITH DATATYPE=INT64, ENCODING=RLE",
    "CREATE TIMESERIES root.rs.wf01.wt02.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN",
    "CREATE TIMESERIES root.rs.wf01.wt02.temperature WITH DATATYPE=FLOAT, ENCODING=RLE",
    "CREATE TIMESERIES root.rs.wf01.wt02.`type` WITH DATATYPE=INT32, ENCODING=RLE",
    "CREATE TIMESERIES root.rs.wf01.wt02.grade WITH DATATYPE=INT64, ENCODING=RLE",
    "CREATE TIMESERIES root.rs_text_status.dev.status WITH DATATYPE=text,ENCODING=PLAIN",
    "insert into root.rs_text_status.dev(time,status) values(1,3.14)"
  };

  private static final String[] SCHEMA_EXPRESSION_SQLS = {
    "CREATE DATABASE root.schema_expr",
    "CREATE TIMESERIES root.schema_expr.d1.s1 with datatype=INT32,encoding=PLAIN",
    "CREATE TIMESERIES root.schema_expr.d1.s2 with datatype=INT64,encoding=PLAIN",
    "CREATE TIMESERIES root.schema_expr.d1.s3 with datatype=DOUBLE,encoding=PLAIN",
    "insert into root.schema_expr.d1(time, s1, s2, s3) values (1, 1, 2, 3.0)"
  };

  private static final String LAST_BY_DATABASE = "test_last_by_in_group_agg";

  private static final String[] LAST_BY_TABLE_SQLS = {
    "CREATE DATABASE " + LAST_BY_DATABASE,
    "USE " + LAST_BY_DATABASE,
    "CREATE TABLE table_a("
        + "s_int INT32 FIELD, "
        + "s_long INT64 FIELD, "
        + "s_float FLOAT FIELD, "
        + "s_double DOUBLE FIELD, "
        + "s_bool BOOLEAN FIELD, "
        + "s_string STRING FIELD, "
        + "time_type TIMESTAMP FIELD, "
        + "y_criteria INT32 FIELD, "
        + "partition STRING FIELD)",
    "CREATE TABLE table_b(time TIMESTAMP TIME, s_back INT32 FIELD)",
    "INSERT INTO table_a(time, s_int, s_long, s_float, s_double, s_bool, s_string, time_type, y_criteria, partition) VALUES "
        + "(1,-99,-99,-99.0,-99.0,true,'-99s',NULL,-99,'p1'),"
        + "(2,-200,-200,-200.0,-200.0,true,'-200s',-200,-200,'p1'),"
        + "(3,-100,-100,-100.0,-100.0,true,'-100s',-100,-100,'p1'),"
        + "(4,-10,-10,-10.0,-10.0,true,'-10s',-10,-10,'p1'),"
        + "(5,-5,-5,-5.0,-5.0,false,'-5s',-5,-5,'p1'),"
        + "(6,-88,-88,-88.0,-88.0,true,'-88s',NULL,-88,'p2'),"
        + "(7,-5,-5,-5.0,-5.0,false,'-5s',-5,NULL,'p2'),"
        + "(8,-8,-8,-8.0,-8.0,false,'-8s',-8,NULL,'p2'),"
        + "(9,-10,-10,-10.0,-10.0,true,'-10s',-10,-10,'p2'),"
        + "(10,-20,-20,-20.0,-20.0,true,'-20s',-20,-20,'p2'),"
        + "(11,-77,-77,-77.0,-77.0,true,'-77s',NULL,-77,'p3'),"
        + "(12,NULL,NULL,-5.0,-5.0,NULL,NULL,-5,-5,'p3'),"
        + "(13,-10,-10,-10.0,-10.0,true,'-10s',-10,NULL,'p3'),"
        + "(14,-20,-20,-20.0,-20.0,true,'-20s',-20,-20,'p3'),"
        + "(15,-66,-66,-66.0,-66.0,true,'-66s',NULL,NULL,'p4'),"
        + "(16,-5,-5,-5.0,-5.0,false,'-5s',-5,NULL,'p4'),"
        + "(17,-10,-10,-10.0,-10.0,true,'-10s',-10,NULL,'p4'),"
        + "(18,-20,-20,-20.0,-20.0,true,'-20s',-20,NULL,'p4'),"
        + "(19,-10,-10,-10.0,-10.0,true,'-10s',NULL,NULL,'p5'),"
        + "(20,-50,-50,-50.0,-50.0,false,'-50s',NULL,-50,'p5')"
  };

  private static final String[] IN_TEST_SQLS = {
    "CREATE DATABASE root.in_it.sg",
    "create timeseries root.in_it.sg.d1.s1.qrcode with datatype=TEXT,encoding=PLAIN",
    "insert into root.in_it.sg.d1.s1(timestamp,qrcode) values(1509465600000,'qrcode001')",
    "insert into root.in_it.sg.d1.s1(timestamp,qrcode) values(1509465660000,'qrcode002')",
    "insert into root.in_it.sg.d1.s1(timestamp,qrcode) values(1509465720000,'qrcode003')",
    "insert into root.in_it.sg.d1.s1(timestamp,qrcode) values(1509465780000,'qrcode004')",
    "create timeseries root.in_it.sg.d1.s2.qrcode with datatype=TEXT,encoding=PLAIN",
    "insert into root.in_it.sg.d1.s2(timestamp,qrcode) values(1509465720000,'qrcode002')",
    "insert into root.in_it.sg.d1.s2(timestamp,qrcode) values(1509465780000,'qrcode003')",
    "insert into root.in_it.sg.d1.s2(timestamp,qrcode) values(1509465840000,'qrcode004')",
    "insert into root.in_it.sg.d1.s2(timestamp,qrcode) values(1509465900000,'qrcode005')",
    "create timeseries root.in_it.sg.d2.s1.qrcode with datatype=TEXT,encoding=PLAIN",
    "insert into root.in_it.sg.d2.s1(timestamp,qrcode) values(1509465780000,'qrcode002')",
    "insert into root.in_it.sg.d2.s1(timestamp,qrcode) values(1509465840000,'qrcode003')",
    "insert into root.in_it.sg.d2.s1(timestamp,qrcode) values(1509465900000,'qrcode004')",
    "insert into root.in_it.sg.d2.s1(timestamp,qrcode) values(1509465960000,'qrcode005')",
    "CREATE DATABASE root.in_it.test",
    "create timeseries root.in_it.test.s1 with datatype=INT32,encoding=PLAIN",
    "create timeseries root.in_it.test.s2 with datatype=INT64,encoding=PLAIN",
    "create timeseries root.in_it.test.s3 with datatype=FLOAT,encoding=PLAIN",
    "create timeseries root.in_it.test.s4 with datatype=DOUBLE,encoding=PLAIN",
    "create timeseries root.in_it.test.s5 with datatype=BOOLEAN,encoding=PLAIN"
  };

  private static final String[] EMPTY_RESULT_SET = new String[] {};

  // JDBC converts returned INT64 values to int and INT32 values to long without losing the result.
  @Test
  public void intAndLongConversionTest() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(
          "insert into root.rs.wf01.wt01(timestamp, status, `type`, grade) values (1000, true, 1, 1000)");
      statement.execute(
          "insert into root.rs.wf01.wt01(timestamp, status, `type`, grade) values (2000, false, 2, 2000)");

      try (ResultSet resultSet =
          statement.executeQuery("select count(status) from root.rs.wf01.wt01")) {
        resultSet.next();
        Assert.assertEquals(2L, resultSet.getInt(1));
      }

      try (ResultSet resultSet =
          statement.executeQuery(
              "select `type` from root.rs.wf01.wt01 where time = 1000 limit 1")) {
        resultSet.next();
        Assert.assertEquals(1, resultSet.getLong(2));
      }

      try (ResultSet resultSet =
          statement.executeQuery("select grade from root.rs.wf01.wt01 where time = 1000 limit 1")) {
        resultSet.next();
        Assert.assertEquals(1000, resultSet.getInt(2));
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  // ResultSet metadata reports the timestamp and TEXT column with their JDBC and IoTDB types.
  @Test
  public void columnTypeTest() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery("select status from root.rs_text_status.dev")) {
      Assert.assertTrue(resultSet.next());
      ResultSetMetaData metaData = resultSet.getMetaData();
      Assert.assertEquals(2, metaData.getColumnCount());
      Assert.assertEquals("Time", metaData.getColumnName(1));
      Assert.assertEquals(Types.TIMESTAMP, metaData.getColumnType(1));
      Assert.assertEquals("TIMESTAMP", metaData.getColumnTypeName(1));
      Assert.assertEquals("root.rs_text_status.dev.status", metaData.getColumnName(2));
      Assert.assertEquals(Types.VARCHAR, metaData.getColumnType(2));
      Assert.assertEquals("TEXT", metaData.getColumnTypeName(2));
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  // Selecting an uncreated device returns a time-only schema and no rows.
  @Test
  public void emptyQueryTest1() {
    resultSetEqualTest(
        "select * from root.rs_empty.d1", ColumnHeaderConstant.TIME + ",", EMPTY_RESULT_SET);
  }

  // Selecting an empty, created device returns its declared columns and no rows.
  @Test
  public void emptyQueryTest2() {
    String expectedHeader =
        ColumnHeaderConstant.TIME
            + ",root.rs.wf01.wt02.grade,root.rs.wf01.wt02.temperature,"
            + "root.rs.wf01.wt02.type,root.rs.wf01.wt02.status,";
    resultSetEqualTest("select * from root.rs.wf01.wt02", expectedHeader, EMPTY_RESULT_SET);
  }

  // SHOW TIMESERIES for an empty test-owned path returns the standard schema without rows.
  @Test
  public void emptyShowTimeseriesTest() {
    String expectedHeader =
        ColumnHeaderConstant.TIMESERIES
            + ","
            + ColumnHeaderConstant.ALIAS
            + ","
            + ColumnHeaderConstant.DATABASE
            + ","
            + ColumnHeaderConstant.DATATYPE
            + ","
            + ColumnHeaderConstant.ENCODING
            + ","
            + ColumnHeaderConstant.COMPRESSION
            + ","
            + ColumnHeaderConstant.TAGS
            + ","
            + ColumnHeaderConstant.ATTRIBUTES
            + ","
            + ColumnHeaderConstant.DEADBAND
            + ","
            + ColumnHeaderConstant.DEADBAND_PARAMETERS
            + ","
            + ColumnHeaderConstant.VIEW_TYPE
            + ",";
    resultSetEqualTest("show timeseries root.rs_empty_show.**", expectedHeader, EMPTY_RESULT_SET);
  }

  // SHOW DEVICES for an empty test-owned path returns the standard schema without rows.
  @Test
  public void emptyShowDeviceTest() {
    String expectedHeader =
        ColumnHeaderConstant.DEVICE
            + ","
            + ColumnHeaderConstant.IS_ALIGNED
            + ","
            + ColumnHeaderConstant.TEMPLATE
            + ","
            + ColumnHeaderConstant.COLUMN_TTL
            + ",";
    resultSetEqualTest("show devices root.rs_empty_show.**", expectedHeader, EMPTY_RESULT_SET);
  }

  // Missing timestamps in two fields do not create null timestamp values in a wildcard query.
  @Test
  public void timeWasNullTest() throws Exception {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(
          "CREATE TIMESERIES root.rs_null.d1.s1 WITH DATATYPE=INT64, ENCODING=RLE, COMPRESSOR=SNAPPY");
      statement.execute(
          "CREATE TIMESERIES root.rs_null.d1.s2 WITH DATATYPE=INT64, ENCODING=RLE, COMPRESSOR=SNAPPY");
      statement.execute(
          "CREATE TIMESERIES root.rs_null.d1.s3 WITH DATATYPE=INT64, ENCODING=RLE, COMPRESSOR=SNAPPY");
      for (int i = 0; i < 10; i++) {
        statement.addBatch(
            "insert into root.rs_null.d1(timestamp, s1, s2) values(" + i + "," + 1 + "," + 1 + ")");
      }
      statement.execute("insert into root.rs_null.d1(timestamp, s3) values(103, 1)");
      statement.execute("insert into root.rs_null.d1(timestamp, s3) values(104, 1)");
      statement.execute("insert into root.rs_null.d1(timestamp, s3) values(105, 1)");
      statement.executeBatch();
      try (ResultSet resultSet = statement.executeQuery("select * from root.**")) {
        ResultSetMetaData metaData = resultSet.getMetaData();
        while (resultSet.next()) {
          for (int columnIndex = 1; columnIndex <= metaData.getColumnCount(); columnIndex++) {
            if (metaData.getColumnType(columnIndex) == Types.TIMESTAMP) {
              Assert.assertFalse(resultSet.wasNull());
            }
          }
        }
      }
    }
  }

  // Selecting LAST from a test-owned path without data returns its header and no rows.
  @Test
  public void emptyLastQueryTest() {
    String expectedHeader =
        ColumnHeaderConstant.TIME
            + ","
            + ColumnHeaderConstant.TIMESERIES
            + ","
            + ColumnHeaderConstant.VALUE
            + ","
            + ColumnHeaderConstant.DATATYPE
            + ",";
    resultSetEqualTest(
        "select last s1 from root.rs_empty_last.d1", expectedHeader, EMPTY_RESULT_SET);
  }

  // LIKE supports exact, wildcard and escaped metacharacter matching for text values containing
  // digits, percent signs, brackets and backslashes.
  @Test
  public void testLike() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      ResultSet resultSet =
          statement.executeQuery("select status from root.t1.wf01.wt01 where status not like '1'");
      Assert.assertEquals(
          "14,616,626,6116,6%16,8[sS]*,%123,123%,\\\\\\\\", outputResultStr(resultSet));

      resultSet =
          statement.executeQuery("select status from root.t1.wf01.wt01 where status like '%'");
      Assert.assertEquals(
          "1,14,616,626,6116,6%16,8[sS]*,%123,123%,\\\\\\\\", outputResultStr(resultSet));

      resultSet =
          statement.executeQuery("select status from root.t1.wf01.wt01 where status like '1%'");
      Assert.assertEquals("1,14,123%", outputResultStr(resultSet));

      resultSet =
          statement.executeQuery("select status from root.t1.wf01.wt01 where status like '%1%'");
      Assert.assertEquals("1,14,616,6116,6%16,%123,123%", outputResultStr(resultSet));

      resultSet =
          statement.executeQuery("select status from root.t1.wf01.wt01 where status like '6%6'");
      Assert.assertEquals("616,626,6116,6%16", outputResultStr(resultSet));

      resultSet =
          statement.executeQuery("select status from root.t1.wf01.wt01 where status like '1_'");
      Assert.assertEquals("14", outputResultStr(resultSet));

      resultSet =
          statement.executeQuery("select status from root.t1.wf01.wt01 where status like '6_1%'");
      Assert.assertEquals("6116,6%16", outputResultStr(resultSet));

      resultSet =
          statement.executeQuery(
              "select status from root.t1.wf01.wt01 where status like '6\\%%' escape '\\'");
      Assert.assertEquals("6%16", outputResultStr(resultSet));

      resultSet =
          statement.executeQuery(
              "select status from root.t1.wf01.wt01 where status like '\\%%' escape '\\'");
      Assert.assertEquals("%123", outputResultStr(resultSet));

      resultSet =
          statement.executeQuery(
              "select status from root.t1.wf01.wt01 where status like '%\\%' escape '\\'");
      Assert.assertEquals("123%", outputResultStr(resultSet));

      resultSet =
          statement.executeQuery(
              "select status from root.t1.wf01.wt01 where status like '%\\\\\\\\%'");
      Assert.assertEquals("\\\\\\\\", outputResultStr(resultSet));
    }
  }

  // Applying LIKE to the FLOAT temperature column is rejected with an exception.
  @Test(expected = Exception.class)
  public void testLikeNonTextCloumn() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.executeQuery("select * from root.t1.wf01.wt01 where temperature like '1'");
    }
  }

  // An aligned-by-device LIKE query returns the matching text value from both matching devices.
  @Test
  public void selectLikeAlignByDevice() {
    String[] expectedRows = {
      "1509465660000,root.t1.wf01.wt01,14,", "1509465600000,root.t1.wf01.wt02,14,"
    };
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                "select status from root.t1.wf01.wt0* where status like '14%' align by device")) {
      ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
      List<Integer> actualIndexToExpectedIndexList =
          checkHeader(
              resultSetMetaData,
              "Time,Device,status,",
              new int[] {Types.TIMESTAMP, Types.VARCHAR, Types.VARCHAR});

      int rowCount = 0;
      while (resultSet.next()) {
        String[] expectedValues = expectedRows[rowCount].split(",");
        StringBuilder expectedBuilder = new StringBuilder();
        StringBuilder actualBuilder = new StringBuilder();
        for (int columnIndex = 1;
            columnIndex <= resultSetMetaData.getColumnCount();
            columnIndex++) {
          actualBuilder.append(resultSet.getString(columnIndex)).append(",");
          expectedBuilder
              .append(expectedValues[actualIndexToExpectedIndexList.get(columnIndex - 1)])
              .append(",");
        }
        Assert.assertEquals(expectedBuilder.toString(), actualBuilder.toString());
        rowCount++;
      }
      Assert.assertEquals(2, rowCount);
    } catch (Exception e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  // An aligned-by-device regexp query returns all status values beginning with the digit 1.
  @Test
  public void selectRegexpAlignByDevice() {
    String[] expectedRows = {
      "1509465600000,root.t1.wf01.wt01,1,",
      "1509465660000,root.t1.wf01.wt01,14,",
      "1509466080000,root.t1.wf01.wt01,123%,",
      "1509465600000,root.t1.wf01.wt02,14,"
    };

    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                "select status from root.t1.wf01.wt0* where status regexp '^1.*' align by device")) {
      ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
      List<Integer> actualIndexToExpectedIndexList =
          checkHeader(
              resultSetMetaData,
              "Time,Device,status,",
              new int[] {Types.TIMESTAMP, Types.VARCHAR, Types.VARCHAR});

      int rowCount = 0;
      while (resultSet.next()) {
        String[] expectedValues = expectedRows[rowCount].split(",");
        StringBuilder expectedBuilder = new StringBuilder();
        StringBuilder actualBuilder = new StringBuilder();
        for (int columnIndex = 1;
            columnIndex <= resultSetMetaData.getColumnCount();
            columnIndex++) {
          actualBuilder.append(resultSet.getString(columnIndex)).append(",");
          expectedBuilder
              .append(expectedValues[actualIndexToExpectedIndexList.get(columnIndex - 1)])
              .append(",");
        }
        Assert.assertEquals(expectedBuilder.toString(), actualBuilder.toString());
        rowCount++;
      }
      Assert.assertEquals(4, rowCount);
    } catch (Exception e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  // Arithmetic expressions in SELECT metadata retain fully qualified paths and nested operators.
  @Test
  public void testSchemaExpression() {
    String[] expressions = {
      "s1+s2",
      "-s1+s2",
      "-(s1+s3)",
      "!(s1>s2)",
      "-(-(s1))",
      "((s1+s2)*s3)",
      "-2+s1",
      "!true||s1>0",
      "-(-1)+s1",
      "sin(s1)+s1",
      "((s1+1)*2-1)%2+1.5+s2"
    };
    String[] completeExpressions = {
      "root.schema_expr.d1.s1+root.schema_expr.d1.s2",
      "-root.schema_expr.d1.s1+root.schema_expr.d1.s2",
      "-(root.schema_expr.d1.s1+root.schema_expr.d1.s3)",
      "!(root.schema_expr.d1.s1>root.schema_expr.d1.s2)",
      "-(-root.schema_expr.d1.s1)",
      "(root.schema_expr.d1.s1+root.schema_expr.d1.s2)*root.schema_expr.d1.s3",
      "-2+root.schema_expr.d1.s1",
      "!true|root.schema_expr.d1.s1>0",
      "-(-1)+root.schema_expr.d1.s1",
      "sin(root.schema_expr.d1.s1)+root.schema_expr.d1.s1",
      "((root.schema_expr.d1.s1+1)*2-1)%2+1.5+root.schema_expr.d1.s2",
    };
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                String.format(
                    "select %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s from root.schema_expr.d1",
                    (Object[]) expressions))) {
      Assert.assertEquals(1 + expressions.length, resultSet.getMetaData().getColumnCount());
      for (int i = 0; i < expressions.length; ++i) {
        Assert.assertEquals(
            completeExpressions[i], resultSet.getMetaData().getColumnName(i + 2).replace(" ", ""));
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  // LAST_BY skips null values and respects grouping, both with and without an explicit time input.
  @Test
  public void testGroupedLastByAggregation() {
    String[] expectedHeader = {"partition", "_col1", "_col2", "_col3", "_col4", "_col5", "_col6"};
    String[] expectedRows = {
      "p1,-5,-5,-5.0,-5.0,false,-5s,",
      "p2,-10,-10,-10.0,-10.0,true,-10s,",
      "p3,null,null,-5.0,-5.0,null,null,",
      "p4,null,null,null,null,null,null,",
      "p5,-50,-50,-50.0,-50.0,false,-50s,"
    };

    tableResultSetEqualTest(
        "select partition, "
            + "last_by(s_int, y_criteria, time), "
            + "last_by(s_long, y_criteria, time), "
            + "last_by(s_float, y_criteria, time), "
            + "last_by(s_double, y_criteria, time), "
            + "last_by(s_bool, y_criteria, time), "
            + "last_by(s_string, y_criteria, time) "
            + "from "
            + "(select time_type as time, s_int, s_long, s_float, s_double, s_bool, s_string, y_criteria, partition "
            + "from table_a left join table_b on table_a.time=table_b.time) "
            + "group by partition order by partition",
        expectedHeader,
        expectedRows,
        LAST_BY_DATABASE);

    tableResultSetEqualTest(
        "select partition, "
            + "last_by(s_int, y_criteria), "
            + "last_by(s_long, y_criteria), "
            + "last_by(s_float, y_criteria), "
            + "last_by(s_double, y_criteria), "
            + "last_by(s_bool, y_criteria), "
            + "last_by(s_string, y_criteria) "
            + "from "
            + "(select time_type, s_int, s_long, s_float, s_double, s_bool, s_string, y_criteria, partition "
            + "from table_a left join table_b on table_a.time=table_b.time) "
            + "group by partition order by partition",
        expectedHeader,
        expectedRows,
        LAST_BY_DATABASE);

    tableResultSetEqualTest(
        "select partition, "
            + "last_by(s_int, y_criteria, time_type), "
            + "last_by(s_long, y_criteria, time_type), "
            + "last_by(s_float, y_criteria, time_type), "
            + "last_by(s_double, y_criteria, time_type), "
            + "last_by(s_bool, y_criteria, time_type), "
            + "last_by(s_string, y_criteria, time_type) "
            + "from table_a group by partition order by partition",
        expectedHeader,
        expectedRows,
        LAST_BY_DATABASE);
  }

  // IN rejects a nonnumeric string against numeric and boolean measurement types.
  @Test
  public void testCastException() {
    assertTestFail(
        "select * from root.in_it.** where s1 in (\"test\")",
        TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode()
            + ": \"test\" cannot be cast to [INT32]");
    assertTestFail(
        "select * from root.in_it.** where s2 in (\"test\")",
        TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode()
            + ": \"test\" cannot be cast to [INT64]");
    assertTestFail(
        "select * from root.in_it.** where s3 in (\"test\")",
        TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode()
            + ": \"test\" cannot be cast to [FLOAT]");
    assertTestFail(
        "select * from root.in_it.** where s4 in (\"test\")",
        TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode()
            + ": \"test\" cannot be cast to [DOUBLE]");
    assertTestFail(
        "select * from root.in_it.** where s5 in (\"test\")",
        TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode()
            + ": \"test\" cannot be cast to [BOOLEAN]");
  }

  // IN on a wildcard device path returns matching values from every selected sub-device.
  @Test
  public void selectWithStarTest1() {
    String[] expectedRows = {"1509465720000,qrcode003,qrcode002,"};
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                "select qrcode from root.in_it.sg.d1.* where qrcode in ('qrcode002', 'qrcode003')")) {
      ResultSetMetaData metaData = resultSet.getMetaData();
      List<Integer> actualIndexToExpectedIndexList =
          checkHeader(
              metaData,
              "Time,root.in_it.sg.d1.s1.qrcode,root.in_it.sg.d1.s2.qrcode,",
              new int[] {Types.TIMESTAMP, Types.VARCHAR, Types.VARCHAR});
      int rowCount = 0;
      while (resultSet.next()) {
        String[] expectedValues = expectedRows[rowCount].split(",");
        StringBuilder expectedBuilder = new StringBuilder();
        StringBuilder actualBuilder = new StringBuilder();
        for (int columnIndex = 1; columnIndex <= metaData.getColumnCount(); columnIndex++) {
          actualBuilder.append(resultSet.getString(columnIndex)).append(",");
          expectedBuilder
              .append(expectedValues[actualIndexToExpectedIndexList.get(columnIndex - 1)])
              .append(",");
        }
        Assert.assertEquals(expectedBuilder.toString(), actualBuilder.toString());
        rowCount++;
      }
      Assert.assertEquals(1, rowCount);
    } catch (Exception e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  // IN over wildcard database paths keeps timestamp-aligned values from all matching devices.
  @Test
  public void selectWithStarTest2() {
    String[] expectedRows = {"1509465780000,qrcode004,qrcode003,qrcode002,"};
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                "select qrcode from root.in_it.sg.*.* where qrcode in ('qrcode002', 'qrcode003', 'qrcode004')")) {
      ResultSetMetaData metaData = resultSet.getMetaData();
      List<Integer> actualIndexToExpectedIndexList =
          checkHeader(
              metaData,
              "Time,root.in_it.sg.d1.s1.qrcode,root.in_it.sg.d1.s2.qrcode,root.in_it.sg.d2.s1.qrcode,",
              new int[] {Types.TIMESTAMP, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR});
      int rowCount = 0;
      while (resultSet.next()) {
        String[] expectedValues = expectedRows[rowCount].split(",");
        StringBuilder expectedBuilder = new StringBuilder();
        StringBuilder actualBuilder = new StringBuilder();
        for (int columnIndex = 1; columnIndex <= metaData.getColumnCount(); columnIndex++) {
          actualBuilder.append(resultSet.getString(columnIndex)).append(",");
          expectedBuilder
              .append(expectedValues[actualIndexToExpectedIndexList.get(columnIndex - 1)])
              .append(",");
        }
        Assert.assertEquals(expectedBuilder.toString(), actualBuilder.toString());
        rowCount++;
      }
      Assert.assertEquals(1, rowCount);
    } catch (Exception e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  // ALIGNED BY DEVICE preserves matching IN values and their originating device paths.
  @Test
  public void selectWithAlignByDeviceTest() {
    String[] expectedRows = {
      "1509465660000,root.in_it.sg.d1.s1,qrcode002,",
      "1509465780000,root.in_it.sg.d1.s1,qrcode004,",
      "1509465720000,root.in_it.sg.d1.s2,qrcode002,",
      "1509465840000,root.in_it.sg.d1.s2,qrcode004,",
      "1509465780000,root.in_it.sg.d2.s1,qrcode002,",
      "1509465900000,root.in_it.sg.d2.s1,qrcode004,"
    };
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                "select qrcode from root.in_it.sg.*.* where qrcode in ('qrcode002', 'qrcode004') align by device")) {
      ResultSetMetaData metaData = resultSet.getMetaData();
      List<Integer> actualIndexToExpectedIndexList =
          checkHeader(
              metaData,
              "Time,Device,qrcode,",
              new int[] {Types.TIMESTAMP, Types.VARCHAR, Types.VARCHAR});
      int rowCount = 0;
      while (resultSet.next()) {
        String[] expectedValues = expectedRows[rowCount].split(",");
        StringBuilder expectedBuilder = new StringBuilder();
        StringBuilder actualBuilder = new StringBuilder();
        for (int columnIndex = 1; columnIndex <= metaData.getColumnCount(); columnIndex++) {
          actualBuilder.append(resultSet.getString(columnIndex)).append(",");
          expectedBuilder
              .append(expectedValues[actualIndexToExpectedIndexList.get(columnIndex - 1)])
              .append(",");
        }
        Assert.assertEquals(expectedBuilder.toString(), actualBuilder.toString());
        rowCount++;
      }
      Assert.assertEquals(6, rowCount);
    } catch (Exception e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }
}
