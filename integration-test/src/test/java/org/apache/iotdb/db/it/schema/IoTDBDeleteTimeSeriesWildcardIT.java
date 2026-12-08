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

package org.apache.iotdb.db.it.schema;

import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.TimeUnit;

import static org.apache.iotdb.consensus.ConsensusFactory.IOT_CONSENSUS;
import static org.apache.iotdb.consensus.ConsensusFactory.RATIS_CONSENSUS;
import static org.awaitility.Awaitility.await;

@RunWith(IoTDBTestRunner.class)
@Category({ClusterIT.class})
public class IoTDBDeleteTimeSeriesWildcardIT {

  @Before
  public void setUp() {
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setConfigNodeConsensusProtocolClass(RATIS_CONSENSUS)
        .setSchemaRegionConsensusProtocolClass(RATIS_CONSENSUS)
        .setDataRegionConsensusProtocolClass(IOT_CONSENSUS)
        .setSchemaReplicationFactor(3)
        .setDataReplicationFactor(2);
    EnvFactory.getEnv().initClusterEnvironment(3, 3);
  }

  @After
  public void tearDown() {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void newDataAfterWildcardDeleteTimeSeriesTest() throws Exception {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      for (String database : new String[] {"root.k1", "root.k3"}) {
        verifyDeleteAndRewrite(statement, database);
      }
      await()
          .during(12, TimeUnit.SECONDS)
          .atMost(15, TimeUnit.SECONDS)
          .untilAsserted(
              () -> {
                for (String database : new String[] {"root.k1", "root.k3"}) {
                  assertNewData(statement, database);
                }
              });
    }
  }

  private void verifyDeleteAndRewrite(Statement statement, String database) throws SQLException {
    statement.execute("CREATE DATABASE " + database);
    statement.execute(
        "INSERT INTO " + database + ".a1(timestamp,s0s) VALUES(2026-09-09T10:00:00,'a1')");
    statement.execute(
        "INSERT INTO " + database + ".b1(timestamp,s9) VALUES(2026-09-09T10:00:00,'b1')");
    statement.execute(
        "INSERT INTO " + database + ".b1(timestamp,s9) VALUES(2026-09-09T10:01:00,'b2')");
    statement.execute(
        "INSERT INTO " + database + ".c1(timestamp,x9) VALUES(2026-09-09T10:00:00,'c1')");
    statement.execute(
        "INSERT INTO " + database + ".c1(timestamp,x9) VALUES(2026-09-09T10:01:00,'c2')");
    statement.execute(
        "INSERT INTO " + database + ".d1(timestamp,x9) VALUES(2026-09-09T10:00:00,'d1')");
    statement.execute(
        "INSERT INTO " + database + ".d1(timestamp,x9) VALUES(2026-09-09T10:01:00,'d2')");
    statement.execute("FLUSH");

    try {
      statement.execute("DELETE TIMESERIES " + database + ".a1.s*s");
      Assert.fail("Expected the invalid wildcard pattern to be rejected");
    } catch (SQLException expected) {
    }
    statement.execute("DELETE TIMESERIES " + database + ".b1.s*");
    statement.execute("DELETE TIMESERIES " + database + ".c1.*9");
    statement.execute("DELETE TIMESERIES " + database + ".d1.*9*");

    statement.execute(
        "INSERT INTO " + database + ".b1(timestamp,s9) VALUES(2026-10-09T10:00:00,'nb')");
    statement.execute(
        "INSERT INTO " + database + ".c1(timestamp,x9) VALUES(2026-10-09T10:00:00,'nc')");
    statement.execute(
        "INSERT INTO " + database + ".d1(timestamp,x9) VALUES(2026-10-09T10:00:00,'nd')");

    assertOnlyValue(statement, "SELECT s9 FROM " + database + ".b1", "nb");
    assertOnlyValue(statement, "SELECT x9 FROM " + database + ".c1", "nc");
    assertOnlyValue(statement, "SELECT x9 FROM " + database + ".d1", "nd");

    statement.execute("FLUSH");

    assertNewData(statement, database);
  }

  private void assertNewData(Statement statement, String database) throws SQLException {
    assertOnlyValue(statement, "SELECT s9 FROM " + database + ".b1", "nb");
    assertOnlyValue(statement, "SELECT x9 FROM " + database + ".c1", "nc");
    assertOnlyValue(statement, "SELECT x9 FROM " + database + ".d1", "nd");
  }

  private void assertOnlyValue(Statement statement, String sql, String expectedValue)
      throws SQLException {
    try (ResultSet resultSet = statement.executeQuery(sql)) {
      Assert.assertTrue(resultSet.next());
      Assert.assertEquals(expectedValue, resultSet.getString(2));
      Assert.assertFalse(resultSet.next());
    }
  }
}
