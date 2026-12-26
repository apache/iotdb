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

package org.apache.iotdb.db.it.aligned;

import org.apache.iotdb.db.it.utils.TestUtils;
import org.apache.iotdb.it.env.EnvFactory;

import org.junit.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

public abstract class IoTDBAlignedDeletionTestBase extends IoTDBAlignedLastQueryTestBase {

  protected static void prepareMismatchData() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {

      statement.execute(
          "insert into root.deletion_mismatch.d1(time, s1, s2) aligned values (1, 1, true)");
      statement.execute("flush");
      TestUtils.deleteTimeSeries(statement, "delete timeseries root.deletion_mismatch.d1.s2");
      statement.execute(
          "insert into root.deletion_mismatch.d1(time, s1, s2) aligned values (10, 10, 100)");
      statement.execute("flush");
    } catch (Exception e) {
      fail(e.getMessage());
      e.printStackTrace();
    }
  }

  // Deleting and recreating s2 with INT64 leaves the old row null and returns the new value.
  @Test
  public void selectMismatchedAlignedColumnsAfterDeletion() {
    // data at timestamp [1,2] has been deleted and should not be kept in result
    String[] retArray = {
      "1,1.0,null", "10,10.0,100.0",
    };

    String[] columnNames = {"root.deletion_mismatch.d1.s1", "root.deletion_mismatch.d1.s2"};

    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery("select s1, s2 from root.deletion_mismatch.d1")) {

      ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
      // The keys are result column names and the values are their JDBC column indexes.
      Map<String, Integer> columnIndexes = new HashMap<>();
      for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
        columnIndexes.put(resultSetMetaData.getColumnName(i), i);
      }
      assertEquals(columnNames.length + 1, resultSetMetaData.getColumnCount());
      int cnt = 0;
      while (resultSet.next()) {
        StringBuilder builder = new StringBuilder();
        builder.append(resultSet.getString(1));
        for (String columnName : columnNames) {
          int index = columnIndexes.get(columnName);
          builder.append(",").append(resultSet.getString(index));
        }
        assertEquals(retArray[cnt], builder.toString());
        cnt++;
      }
      assertEquals(retArray.length, cnt);
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  protected static void prepareCountData() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("insert into root.count.d1(time, s1) aligned values (1,1), (2,2)");
      statement.execute("flush");
      statement.execute("delete from root.count.d1.s1 where time > 1");
    } catch (Exception e) {
      fail(e.getMessage());
      e.printStackTrace();
    }
  }

  // Repeated COUNT queries still see one value after deleting the later aligned point.
  @Test
  public void countAlignedValueAfterRepeatedDeletion() {
    String[] expectedValues = new String[] {"1"};
    String[] columnNames = {"count(root.count.d1.s1)"};
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      for (int queryNumber = 0; queryNumber < 2; queryNumber++) {
        try (ResultSet resultSet = statement.executeQuery("select count(s1) from root.count.d1")) {
          ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
          // The keys are result column names and the values are their JDBC column indexes.
          Map<String, Integer> columnIndexes = new HashMap<>();
          for (int columnIndex = 1;
              columnIndex <= resultSetMetaData.getColumnCount();
              columnIndex++) {
            columnIndexes.put(resultSetMetaData.getColumnName(columnIndex), columnIndex);
          }

          int resultRowCount = 0;
          while (resultSet.next()) {
            String[] actualValues = new String[columnNames.length];
            for (int valueIndex = 0; valueIndex < columnNames.length; valueIndex++) {
              actualValues[valueIndex] =
                  resultSet.getString(columnIndexes.get(columnNames[valueIndex]));
            }
            assertArrayEquals(expectedValues, actualValues);
            resultRowCount++;
          }
          assertEquals(1, resultRowCount);
        }
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }
}
