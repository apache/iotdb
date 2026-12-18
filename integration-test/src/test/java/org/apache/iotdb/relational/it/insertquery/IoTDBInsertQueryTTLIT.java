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

import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.rpc.TSStatusCode;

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
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class, TableClusterIT.class})
public class IoTDBInsertQueryTTLIT {
  @BeforeClass
  public static void setUp() {
    // Both devices must share a region so the split contains expired and live rows together.
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setDataRegionGroupExtensionPolicy("CUSTOM")
        .setDefaultDataRegionGroupNumPerDatabase(1);
    EnvFactory.getEnv().initClusterEnvironment();
  }

  @AfterClass
  public static void tearDown() {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testRejectedRowsStayAbsentAfterRemovingTTL() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE insert_query_ttl");
      statement.execute("USE insert_query_ttl");
      statement.execute("CREATE TABLE src_ttl(id STRING TAG, v INT32 FIELD)");
      statement.execute("CREATE TABLE dst_ttl(id STRING TAG, v INT32 FIELD) WITH (ttl=3600000)");
      long now = System.currentTimeMillis();
      statement.execute(
          "INSERT INTO src_ttl(time,id,v) VALUES("
              + (now - 7_200_000)
              + ",'a',1),("
              + (now - 7_500_000)
              + ",'b',2),("
              + now
              + ",'b',3)");
      // Sorting by time produces b(expired), a(expired), b(live). Regrouping by device
      // would put the expired row for a after the first live row.
      SQLException error =
          assertThrows(
              SQLException.class,
              () ->
                  statement.execute(
                      "INSERT INTO dst_ttl (SELECT time,id,v FROM src_ttl ORDER BY v LIMIT 3)"));
      assertEquals(
          error.getMessage(), TSStatusCode.OUT_OF_TTL.getStatusCode(), error.getErrorCode());
      assertOnlyLiveRow(statement);
      statement.execute("ALTER TABLE dst_ttl SET PROPERTIES ttl='INF'");
      assertOnlyLiveRow(statement);
      statement.execute("FLUSH");
      assertOnlyLiveRow(statement);
    }
  }

  private static void assertOnlyLiveRow(Statement statement) throws SQLException {
    try (ResultSet result = statement.executeQuery("SELECT id,v FROM dst_ttl ORDER BY v")) {
      assertTrue(result.next());
      assertEquals("b", result.getString(1));
      assertEquals(3, result.getInt(2));
      assertFalse(result.next());
    }
  }
}
