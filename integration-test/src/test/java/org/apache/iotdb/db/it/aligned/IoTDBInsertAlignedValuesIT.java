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

import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class, ClusterIT.class})
public class IoTDBInsertAlignedValuesIT {

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().getConfig().getCommonConfig().setAutoCreateSchemaEnabled(true);
    EnvFactory.getEnv().initClusterEnvironment();
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  private static void executeQuietly(Statement statement, String sql) {
    try {
      statement.execute(sql);
    } catch (SQLException ignored) {
      // ignore: cleanup may fail if target does not exist
    }
  }

  @Test
  public void testInsertAlignedValues() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.addBatch(
            "insert into root.t1.wf01.wt01(time, status, temperature) aligned values (4000, true, 17.1)");
        statement.addBatch(
            "insert into root.t1.wf01.wt01(time, status, temperature) aligned values (5000, true, 20.1)");
        statement.addBatch(
            "insert into root.t1.wf01.wt01(time, status, temperature) aligned values (6000, true, 22)");
        statement.executeBatch();

        try (ResultSet resultSet = statement.executeQuery("select status from root.t1.wf01.wt01")) {
          assertTrue(resultSet.next());
          assertTrue(resultSet.getBoolean(2));
          assertTrue(resultSet.next());
          assertTrue(resultSet.getBoolean(2));
          assertTrue(resultSet.next());
          assertTrue(resultSet.getBoolean(2));
          assertFalse(resultSet.next());
        }

        try (ResultSet resultSet =
            statement.executeQuery("select status, temperature from root.t1.wf01.wt01")) {

          assertTrue(resultSet.next());
          assertEquals(4000, resultSet.getLong(1));
          assertTrue(resultSet.getBoolean(2));
          assertEquals(17.1, resultSet.getDouble(3), 0.1);

          assertTrue(resultSet.next());
          assertEquals(5000, resultSet.getLong(1));
          assertTrue(resultSet.getBoolean(2));
          assertEquals(20.1, resultSet.getDouble(3), 0.1);

          assertTrue(resultSet.next());
          assertEquals(6000, resultSet.getLong(1));
          assertTrue(resultSet.getBoolean(2));
          assertEquals(22, resultSet.getDouble(3), 0.1);

          assertFalse(resultSet.next());
        }
      } finally {
        executeQuietly(statement, "DELETE DATABASE root.t1");
      }
    }
  }

  @Test
  public void testInsertAlignedNullableValues() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.addBatch(
            "insert into root.t1.wf01.wt01(time, status, temperature) aligned values (4000, true, 17.1)");
        statement.addBatch(
            "insert into root.t1.wf01.wt01(time, status) aligned values (5000, true)");
        statement.addBatch(
            "insert into root.t1.wf01.wt01(time, temperature) aligned values (6000, 22)");
        statement.executeBatch();

        try (ResultSet resultSet = statement.executeQuery("select status from root.t1.wf01.wt01")) {
          assertTrue(resultSet.next());
          assertTrue(resultSet.getBoolean(2));
          assertTrue(resultSet.next());
          assertTrue(resultSet.getBoolean(2));
          assertFalse(resultSet.next());
        }

        try (ResultSet resultSet =
            statement.executeQuery("select status, temperature from root.t1.wf01.wt01")) {

          assertTrue(resultSet.next());
          assertEquals(4000, resultSet.getLong(1));
          assertTrue(resultSet.getBoolean(2));
          assertEquals(17.1, resultSet.getDouble(3), 0.1);

          assertTrue(resultSet.next());
          assertEquals(5000, resultSet.getLong(1));
          assertTrue(resultSet.getBoolean(2));
          assertNull(resultSet.getObject(3));

          assertTrue(resultSet.next());
          assertEquals(6000, resultSet.getLong(1));
          assertNull(resultSet.getObject(2));
          assertEquals(22.0d, resultSet.getObject(3));

          assertFalse(resultSet.next());
        }
      } finally {
        executeQuietly(statement, "DELETE DATABASE root.t1");
      }
    }
  }

  // The time column can appear first, between measurements, or as a quoted final column.
  @Test
  public void testInsertTimeAtAnyIndex() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.addBatch("insert into root.db.d1(s1, s2, time) aligned values (2, 3, 1)");
      statement.addBatch("insert into root.db.d1(s1, time, s2) aligned values (20, 10, 30)");
      statement.addBatch("insert into root.db.d1(`time`, s1, s2) aligned values (100, 200, 300)");
      statement.executeBatch();

      try (ResultSet resultSet = statement.executeQuery("select s1 from root.db.d1")) {
        assertTrue(resultSet.next());
        assertEquals(1, resultSet.getLong(1));
        assertEquals(2, resultSet.getDouble(2), 0.00001);
        assertTrue(resultSet.next());
        assertEquals(10, resultSet.getLong(1));
        assertEquals(20, resultSet.getDouble(2), 0.00001);
        assertTrue(resultSet.next());
        assertEquals(100, resultSet.getLong(1));
        assertEquals(200, resultSet.getDouble(2), 0.00001);
        assertFalse(resultSet.next());
      }
    }
  }

  // Repeating the time column in an aligned INSERT is rejected.
  @Test
  public void testInsertMultiTime() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.addBatch(
            "insert into root.db.d1(s1, s2, time, time) aligned values (2, 3, 1, 1)");
        statement.executeBatch();
        fail();
      } catch (SQLException e) {
        // The statement must fail because an aligned row can have only one time column.
      }
    } catch (SQLException e) {
      fail();
    }
  }

  @Test
  public void testUpdatingAlignedValues() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.addBatch(
            "insert into root.t1.wf01.wt01(time, status, temperature) aligned values (4000, true, 17.1)");
        statement.addBatch(
            "insert into root.t1.wf01.wt01(time, status) aligned values (5000, true)");
        statement.addBatch(
            "insert into root.t1.wf01.wt01(time, temperature) aligned values (5000, 20.1)");
        statement.addBatch(
            "insert into root.t1.wf01.wt01(time, temperature) aligned values (6000, 22)");
        statement.executeBatch();

        try (ResultSet resultSet = statement.executeQuery("select status from root.t1.wf01.wt01")) {
          assertTrue(resultSet.next());
          assertTrue(resultSet.getBoolean(2));
          assertTrue(resultSet.next());
          assertTrue(resultSet.getBoolean(2));
          assertFalse(resultSet.next());
        }

        try (ResultSet resultSet =
            statement.executeQuery("select status, temperature from root.t1.wf01.wt01")) {

          assertTrue(resultSet.next());
          assertEquals(4000, resultSet.getLong(1));
          assertTrue(resultSet.getBoolean(2));
          assertEquals(17.1, resultSet.getDouble(3), 0.1);

          assertTrue(resultSet.next());
          assertEquals(5000, resultSet.getLong(1));
          assertTrue(resultSet.getBoolean(2));
          assertEquals(20.1, resultSet.getDouble(3), 0.1);

          assertTrue(resultSet.next());
          assertEquals(6000, resultSet.getLong(1));
          assertNull(resultSet.getObject(2));
          assertEquals(22.0d, resultSet.getObject(3));

          assertFalse(resultSet.next());
        }

        statement.execute("flush");
        try (ResultSet resultSet = statement.executeQuery("select status from root.t1.wf01.wt01")) {
          assertTrue(resultSet.next());
          assertTrue(resultSet.getBoolean(2));
          assertTrue(resultSet.next());
          assertTrue(resultSet.getBoolean(2));
          assertFalse(resultSet.next());
        }

        try (ResultSet resultSet =
            statement.executeQuery("select status, temperature from root.t1.wf01.wt01")) {

          assertTrue(resultSet.next());
          assertEquals(4000, resultSet.getLong(1));
          assertTrue(resultSet.getBoolean(2));
          assertEquals(17.1, resultSet.getDouble(3), 0.1);

          assertTrue(resultSet.next());
          assertEquals(5000, resultSet.getLong(1));
          assertTrue(resultSet.getBoolean(2));
          assertEquals(20.1, resultSet.getDouble(3), 0.1);

          assertTrue(resultSet.next());
          assertEquals(6000, resultSet.getLong(1));
          assertNull(resultSet.getObject(2));
          assertEquals(22.0d, resultSet.getObject(3));

          assertFalse(resultSet.next());
        }
      } finally {
        executeQuietly(statement, "DELETE DATABASE root.t1");
      }
    }
  }

  @Test
  public void testInsertAlignedValuesWithSameTimestamp() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.addBatch("insert into root.sg.d1(time,s2) aligned values(1,2)");
        statement.addBatch("insert into root.sg.d1(time,s1) aligned values(1,2)");
        statement.executeBatch();

        try (ResultSet resultSet = statement.executeQuery("select s1, s2 from root.sg.d1")) {

          assertTrue(resultSet.next());
          assertEquals(1, resultSet.getLong(1));
          assertEquals(2.0d, resultSet.getObject(2));
          assertEquals(2.0d, resultSet.getObject(3));

          assertFalse(resultSet.next());
        }

        statement.execute("flush");
        try (ResultSet resultSet = statement.executeQuery("select s1, s2 from root.sg.d1")) {

          assertTrue(resultSet.next());
          assertEquals(1, resultSet.getLong(1));
          assertEquals(2.0d, resultSet.getObject(2));
          assertEquals(2.0d, resultSet.getObject(3));

          assertFalse(resultSet.next());
        }
      } finally {
        executeQuietly(statement, "DELETE DATABASE root.sg");
      }
    }
  }

  @Test
  public void testInsertWithWrongMeasurementNum1() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            "insert into root.t1.wf01.wt01(time, status, temperature) aligned values(11000, 100)");
        fail();
      } catch (SQLException e) {
        assertTrue(
            e.getMessage()
                .contains(
                    "the measurementList's size 2 is not consistent with the valueList's size 1"));
      } finally {
        executeQuietly(statement, "DELETE DATABASE root.t1");
      }
    }
  }

  @Test
  public void testInsertWithWrongMeasurementNum2() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            "insert into root.t1.wf01.wt01(time, status, temperature) aligned values(11000, 100, 300, 400)");
        fail();
      } catch (SQLException e) {
        assertTrue(
            e.getMessage(),
            e.getMessage()
                .contains(
                    "the measurementList's size 2 is not consistent with the valueList's size 3"));
      } finally {
        executeQuietly(statement, "DELETE DATABASE root.t1");
      }
    } catch (SQLException e) {
      fail(e.getMessage());
    }
  }

  @Test(expected = Exception.class)
  public void testInsertWithWrongType() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            "CREATE ALIGNED TIMESERIES root.lz.dev.GPS(latitude INT32 encoding=PLAIN compressor=SNAPPY, longitude INT32 encoding=PLAIN compressor=SNAPPY) ");
        statement.execute(
            "insert into root.lz.dev.GPS(time,latitude,longitude) aligned values(1,1.3,6.7)");
        fail();
      } finally {
        executeQuietly(statement, "DELETE DATABASE root.lz");
      }
    }
  }

  @Test
  public void testInsertAlignedTimeseriesWithoutAligned() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            "CREATE ALIGNED TIMESERIES root.lz.dev.GPS2(latitude INT32 encoding=PLAIN compressor=SNAPPY, longitude INT32 encoding=PLAIN compressor=SNAPPY) ");
        statement.execute(
            "insert into root.lz.dev.GPS2(time,latitude,longitude) values(1,123,456)");
        // it's supported.
      } finally {
        executeQuietly(statement, "DELETE DATABASE root.lz");
      }
    }
  }

  @Test
  public void testInsertTimeseriesWithUnMatchedAlignedType() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute("create ALIGNED timeseries root.db.d_aligned(s01 INT64 encoding=RLE)");
        statement.execute("insert into root.db.d_aligned(time, s01) aligned values (4000, 123)");
        statement.execute("insert into root.db.d_aligned(time, s01) values (5000, 456)");
        statement.execute("create timeseries root.db.d_not_aligned.s01 INT64 encoding=RLE");
        statement.execute("insert into root.db.d_not_aligned(time, s01) values (4000, 987)");
        statement.execute(
            "insert into root.db.d_not_aligned(time, s01) aligned values (5000, 654)");

        try (ResultSet resultSet = statement.executeQuery("select s01 from root.db.d_aligned")) {
          assertTrue(resultSet.next());
          assertEquals(4000, resultSet.getLong(1));
          assertEquals(123, resultSet.getLong(2));

          assertTrue(resultSet.next());
          assertEquals(5000, resultSet.getLong(1));
          assertEquals(456, resultSet.getLong(2));

          assertFalse(resultSet.next());
        }

        try (ResultSet resultSet =
            statement.executeQuery("select s01 from root.db.d_not_aligned")) {
          assertTrue(resultSet.next());
          assertEquals(4000, resultSet.getLong(1));
          assertEquals(987, resultSet.getLong(2));

          assertTrue(resultSet.next());
          assertEquals(5000, resultSet.getLong(1));
          assertEquals(654, resultSet.getLong(2));

          assertFalse(resultSet.next());
        }
      } finally {
        executeQuietly(statement, "DELETE DATABASE root.db");
      }
    }
  }

  @Test
  public void testInsertNonAlignedTimeseriesWithAligned() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute("CREATE TIMESERIES root.lz.dev.GPS3.latitude with datatype=INT32");
        statement.execute("CREATE TIMESERIES root.lz.dev.GPS3.longitude with datatype=INT32");
        statement.execute(
            "insert into root.lz.dev.GPS3(time,latitude,longitude) aligned values(1,123,456)");
        // it's supported.
      } finally {
        executeQuietly(statement, "DELETE DATABASE root.lz");
      }
    }
  }

  @Test
  public void testInsertAlignedValuesWithThreeLevelPath() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute("insert into root.sg_device(time, status) aligned values (4000, true)");

        try (ResultSet resultSet = statement.executeQuery("select ** from root.sg_device")) {
          assertTrue(resultSet.next());
          assertTrue(resultSet.getBoolean(2));
          assertFalse(resultSet.next());
        }
      } finally {
        executeQuietly(statement, "DELETE DATABASE root.sg_device");
      }
    }
  }

  @Test
  public void testInsertWithDuplicatedMeasurements() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            "insert into root.t1.wf01.wt01(time, s3, status, status) aligned values(100, true, 20.1, 20.2)");
        fail();
      } catch (SQLException e) {
        assertTrue(
            e.getMessage(),
            e.getMessage().contains("Insertion contains duplicated measurement: status"));
      } finally {
        executeQuietly(statement, "DELETE DATABASE root.t1");
      }
    } catch (SQLException e) {
      fail(e.getMessage());
    }
  }

  @Test
  public void testInsertMultiRows() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            "insert into root.sg1.d1(time, s1, s2) aligned values(10, 2, 2), (11, 3, '3'), (12,12.11,false);");
        fail();
      } catch (SQLException e) {
        assertTrue(e.getMessage(), e.getMessage().contains("data type is not consistent"));
      } finally {
        executeQuietly(statement, "DELETE DATABASE root.sg1");
      }
    } catch (SQLException e) {
      fail(e.getMessage());
    }
  }

  @Test
  public void testInsertLargeNumber() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            "insert into root.sg1.d1(time, s98, s99) aligned values(10, 2, 271840880000000000000000)");
      } catch (SQLException e) {
        fail();
      } finally {
        executeQuietly(statement, "DELETE DATABASE root.sg1");
      }
    } catch (SQLException e) {
      fail(e.getMessage());
    }
  }
}
