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

package org.apache.iotdb.relational.it.schema;

import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import static org.apache.iotdb.db.it.utils.TestUtils.assertResultSetEqualUnordered;
import static org.apache.iotdb.db.it.utils.TestUtils.prepareTableData;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class, TableClusterIT.class})
public class IoTDBCaseDeviceCacheIT {
  private static final String DATABASE = "case_device_cache";
  private static final String CASE_RESULT = "CASE WHEN src = 'match' THEN 'match' ELSE 'other' END";

  @BeforeClass
  public static void setUp() throws Exception {
    // CUSTOM fixes the region count; PROACTIVE treats the default count as a minimum.
    // Keep devices in one schema region to exercise mixed-row and repeated batches.
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setSchemaRegionGroupExtensionPolicy("CUSTOM")
        .setDefaultSchemaRegionGroupNumPerDatabase(1);
    EnvFactory.getEnv().getConfig().getCommonConfig().setMaxTsBlockLineNumber(2);
    EnvFactory.getEnv().initClusterEnvironment();
    prepareTableData(new String[] {"CREATE DATABASE " + DATABASE});
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testDevicePredicatesAcrossBatches() throws Exception {
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      createTable(statement, "predicate_cache");
      for (String predicate : new String[] {CASE_RESULT + " = src", "src = " + CASE_RESULT}) {
        assertResultSetEqualUnordered(
            statement.executeQuery("SHOW DEVICES FROM predicate_cache WHERE " + predicate),
            "id,src,a,b,",
            List.of(
                "d0,match,null,null,",
                "d1,match,null,null,",
                "d2,other,null,null,",
                "d3,other,null,null,"));
        assertResultSetEqualUnordered(
            statement.executeQuery("COUNT DEVICES FROM predicate_cache WHERE " + predicate),
            "count(devices),",
            List.of("4,"));
      }
    }
  }

  @Test
  public void testAttributeProjectionAcrossBatches() throws Exception {
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      createTable(statement, "projection_cache");
      statement.execute("UPDATE projection_cache SET a = " + CASE_RESULT + ", b = src");
      assertResultSetEqualUnordered(
          statement.executeQuery("SHOW DEVICES FROM projection_cache"),
          "id,src,a,b,",
          List.of(
              "d0,match,match,match,",
              "d1,match,match,match,",
              "d2,other,other,other,",
              "d3,other,other,other,"));
    }
  }

  @Test
  public void testAttributeConcatRetainsInputClearedByCase() throws Exception {
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      createTable(statement, "concat_cache");
      statement.execute(
          "UPDATE concat_cache SET b = concat(src, "
              + "CASE WHEN src = 'match' THEN '-m' ELSE '-o' END)");
      assertResultSetEqualUnordered(
          statement.executeQuery("SHOW DEVICES FROM concat_cache"),
          "id,src,a,b,",
          List.of(
              "d0,match,null,match-m,",
              "d1,match,null,match-m,",
              "d2,other,null,other-o,",
              "d3,other,null,other-o,"));
    }
  }

  private static void createTable(Statement statement, String table) throws SQLException {
    statement.execute("USE " + DATABASE);
    statement.execute(
        "CREATE TABLE "
            + table
            + " (id STRING TAG, src STRING ATTRIBUTE, a STRING ATTRIBUTE, b STRING ATTRIBUTE, v DOUBLE FIELD)");
    statement.execute(
        "INSERT INTO "
            + table
            + "(time, id, src, v) VALUES (1, 'd0', 'match', 1), (2, 'd1', 'match', 1), "
            + "(3, 'd2', 'other', 1), (4, 'd3', 'other', 1)");
  }
}
