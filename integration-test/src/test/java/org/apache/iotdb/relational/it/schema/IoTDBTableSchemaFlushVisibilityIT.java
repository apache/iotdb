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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.relational.it.schema;

import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.apache.iotdb.itbase.env.BaseEnv.TABLE_SQL_DIALECT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

@RunWith(IoTDBTestRunner.class)
@Category(TableClusterIT.class)
public class IoTDBTableSchemaFlushVisibilityIT {

  private static final String DATABASE = "table_schema_flush_visibility";
  private static final String TABLE = DATABASE + ".sensor";

  @BeforeClass
  public static void setUpClass() throws SQLException {
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setConfigNodeConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        .setSchemaRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        .setDataRegionConsensusProtocolClass(ConsensusFactory.IOT_CONSENSUS)
        .setSchemaReplicationFactor(3)
        .setDataReplicationFactor(3);
    EnvFactory.getEnv().initClusterEnvironment(1, 3);
  }

  @AfterClass
  public static void tearDownClass() {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testHistoricalRowsSurviveRepeatedAlterAndFlush() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE " + DATABASE);
      statement.execute(
          "CREATE TABLE "
              + TABLE
              + " (device_id STRING TAG, location STRING ATTRIBUTE, s0 INT32 FIELD)");
      statement.execute(
          "INSERT INTO "
              + TABLE
              + " (time, device_id, location, s0) VALUES (1, 'device_1', 'Beijing', 1)");
      statement.execute("FLUSH");

      statement.execute("ALTER TABLE " + TABLE + " ADD COLUMN tag2 STRING TAG");
      statement.execute(
          "INSERT INTO "
              + TABLE
              + " (time, device_id, location, s0, tag2) "
              + "VALUES (2, 'device_2', 'Shanghai', 2, 'tag_2')");
      statement.execute("FLUSH");

      statement.execute("ALTER TABLE " + TABLE + " ADD COLUMN f2 INT32 FIELD");
      statement.execute(
          "INSERT INTO "
              + TABLE
              + " (time, device_id, location, s0, f2) "
              + "VALUES (211, 'device_1', 'Shanghai', 10, 33)");
      statement.execute("FLUSH");

      statement.execute("ALTER TABLE " + TABLE + " ADD COLUMN a2 STRING ATTRIBUTE");
      statement.execute(
          "INSERT INTO "
              + TABLE
              + " (time, device_id, s0, a2) VALUES (411, 'device_1', 40, 'a2 attr')");
      statement.execute("FLUSH");

      try (ResultSet resultSet =
          statement.executeQuery(
              "SELECT time, device_id, location, a2, s0, tag2, f2 FROM "
                  + TABLE
                  + " ORDER BY time, device_id")) {
        assertRow(resultSet, 1, "device_1", "Shanghai", "a2 attr", 1, null, null);
        assertRow(resultSet, 2, "device_2", "Shanghai", null, 2, "tag_2", null);
        assertRow(resultSet, 211, "device_1", "Shanghai", "a2 attr", 10, null, 33);
        assertRow(resultSet, 411, "device_1", "Shanghai", "a2 attr", 40, null, null);
        assertFalse(resultSet.next());
      }
    }
  }

  private void assertRow(
      final ResultSet resultSet,
      final long expectedTime,
      final String expectedDevice,
      final String expectedLocation,
      final String expectedA2,
      final int expectedValue,
      final String expectedTag,
      final Integer expectedF2)
      throws SQLException {
    assertTrue("Missing row at time " + expectedTime, resultSet.next());
    assertEquals(expectedTime, resultSet.getLong("time"));
    assertEquals(expectedDevice, resultSet.getString("device_id"));
    assertEquals(expectedLocation, resultSet.getString("location"));
    assertEquals(expectedA2, resultSet.getString("a2"));
    assertEquals(expectedValue, resultSet.getInt("s0"));
    assertEquals(expectedTag, resultSet.getString("tag2"));
    if (expectedF2 == null) {
      assertNull(resultSet.getObject("f2"));
    } else {
      assertEquals(expectedF2, resultSet.getObject("f2"));
    }
  }
}
