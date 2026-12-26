/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.it.udf;

import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.itbase.constant.BuiltinAggregationFunctionEnum;
import org.apache.iotdb.itbase.constant.BuiltinScalarFunctionEnum;
import org.apache.iotdb.itbase.constant.BuiltinTimeSeriesGeneratingFunctionEnum;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.File;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class, ClusterIT.class})
public class IoTDBUDFManagementIT {

  private static final int NATIVE_FUNCTIONS_COUNT =
      BuiltinAggregationFunctionEnum.getNativeFunctionNames().size();
  private static final int BUILTIN_FUNCTIONS_COUNT =
      BuiltinTimeSeriesGeneratingFunctionEnum.values().length;

  private static final int BUILTIN_SCALAR_FUNCTIONS_COUNT =
      BuiltinScalarFunctionEnum.values().length;

  private static final String FUNCTION_TYPE_NATIVE = "native";
  private static final String FUNCTION_TYPE_BUILTIN_UDTF = "built-in UDTF";
  private static final String FUNCTION_TYPE_EXTERNAL_UDTF = "external UDTF";

  private static final String UDF_LIB_PREFIX =
      System.getProperty("user.dir")
          + File.separator
          + "target"
          + File.separator
          + "test-classes"
          + File.separator;

  private static final String UDF_JAR_PREFIX = new File(UDF_LIB_PREFIX).toURI().toString();

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().initClusterEnvironment();
  }

  @AfterClass
  public static void tearDown() {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  private static void dropFunctionQuietly(Statement statement, String name) {
    try {
      statement.execute("DROP FUNCTION " + name);
    } catch (SQLException ignored) {
      // function may not exist; ignore
    }
  }

  @Test
  public void testShowCreateFunction() throws SQLException {
    final String name = "show_create_tree_udf";
    final String className = "org.apache.iotdb.db.query.udf.example.Adder";
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE FUNCTION " + name + " AS '" + className + "'");
      try (ResultSet resultSet = statement.executeQuery("SHOW CREATE FUNCTION " + name)) {
        assertTrue(resultSet.next());
        assertEquals("SHOW_CREATE_TREE_UDF", resultSet.getString(1));
        assertEquals(
            "CREATE FUNCTION `SHOW_CREATE_TREE_UDF` AS '" + className + "'",
            resultSet.getString(2));
        assertFalse(resultSet.next());
      } finally {
        dropFunctionQuietly(statement, name);
      }
    }
  }

  @Test
  public void testCreateReflectShowDrop() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute("create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'");
        statement.executeQuery("select udf(*, *) from root.vehicle");

        try (ResultSet resultSet = statement.executeQuery("show functions")) {
          assertEquals(4, resultSet.getMetaData().getColumnCount());
          int count = 0;
          while (resultSet.next()) {
            StringBuilder stringBuilder = new StringBuilder();
            for (int i = 1; i <= resultSet.getMetaData().getColumnCount(); ++i) {
              stringBuilder.append(resultSet.getString(i)).append(",");
            }
            String result = stringBuilder.toString();
            if (result.contains(FUNCTION_TYPE_NATIVE)) {
              continue;
            }
            ++count;
          }
          Assert.assertEquals(1 + BUILTIN_FUNCTIONS_COUNT + BUILTIN_SCALAR_FUNCTIONS_COUNT, count);
        }
      } finally {
        dropFunctionQuietly(statement, "udf");
      }
    } catch (SQLException throwable) {
      fail(throwable.getMessage());
    }
  }

  @Test
  public void testCreateAndDropSeveralTimes() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute("create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'");
        statement.executeQuery("select udf(*, *) from root.vehicle");

        try (ResultSet resultSet = statement.executeQuery("show functions")) {
          int count = 0;
          while (resultSet.next()) {
            ++count;
          }
          Assert.assertEquals(
              1 + NATIVE_FUNCTIONS_COUNT + BUILTIN_FUNCTIONS_COUNT + BUILTIN_SCALAR_FUNCTIONS_COUNT,
              count);
          assertEquals(4, resultSet.getMetaData().getColumnCount());
          statement.execute("drop function udf");

          statement.execute("create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'");
          statement.executeQuery("select udf(*, *) from root.vehicle");
        }

        try (ResultSet resultSet = statement.executeQuery("show functions")) {
          int count = 0;
          while (resultSet.next()) {
            ++count;
          }
          Assert.assertEquals(
              1 + NATIVE_FUNCTIONS_COUNT + BUILTIN_FUNCTIONS_COUNT + BUILTIN_SCALAR_FUNCTIONS_COUNT,
              count);
          assertEquals(4, resultSet.getMetaData().getColumnCount());
        }
      } finally {
        dropFunctionQuietly(statement, "udf");
      }
    } catch (SQLException throwable) {
      fail(throwable.getMessage());
    }
  }

  @Test
  public void testReflectBeforeCreate() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.executeQuery("select udf(*, *) from root.vehicle");
    } catch (SQLException throwable) {
      assertTrue(throwable.getMessage().contains("Failed to reflect UDF instance"));
    }
  }

  @Test
  public void testReflectAfterDrop() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'");
      statement.execute("drop function udf");
      statement.executeQuery("select udf(*, *) from root.vehicle");
    } catch (SQLException throwable) {
      assertTrue(throwable.getMessage().contains("Failed to reflect UDF instance"));
    }
  }

  @Test
  public void testCreateFunctionWithBuiltinFunctionName1() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("create function aVg as 'org.apache.iotdb.db.query.udf.example.Adder'");
      fail();
    } catch (SQLException throwable) {
      assertTrue(
          throwable
              .getMessage()
              .contains("the given function name conflicts with the built-in function name"));
    }
  }

  @Test
  public void testCreateFunctionWithBuiltinFunctionName2() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(
          "create function MAX_VALUE as 'org.apache.iotdb.db.query.udf.example.Adder'");
      fail();
    } catch (SQLException throwable) {
      assertTrue(
          throwable
              .getMessage()
              .contains("the given function name conflicts with the built-in function name"));
    }
  }

  @Test
  public void testCreateFunction1() throws SQLException { // create function twice
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute("create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'");

        try {
          statement.execute("create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'");
          fail();
        } catch (SQLException throwable) {
          assertTrue(throwable.getMessage().contains("Failed to create"));
        }
      } finally {
        dropFunctionQuietly(statement, "udf");
      }
    }
  }

  @Test
  public void testCreateFunction3() throws SQLException { // create function twice
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute("create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'");

        try {
          statement.execute("create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'");
          fail();
        } catch (SQLException throwable) {
          assertTrue(throwable.getMessage().contains("the same name UDF has been created"));
        }
      } finally {
        dropFunctionQuietly(statement, "udf");
      }
    }
  }

  @Test
  public void testCreateFunctionWithURI() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            String.format(
                "create function udf as 'org.apache.iotdb.db.query.udf.example.Adder' using URI '%s'",
                UDF_JAR_PREFIX + "udf-example.jar"));

        statement.execute(
            String.format(
                "create function udf1 as 'org.apache.iotdb.db.query.udf.example.Adder' using URI '%s'",
                UDF_JAR_PREFIX + "udf-example.jar"));

        try (ResultSet resultSet = statement.executeQuery("show functions")) {
          int count = 0;
          while (resultSet.next()) {
            ++count;
          }
          Assert.assertEquals(
              2 + NATIVE_FUNCTIONS_COUNT + BUILTIN_FUNCTIONS_COUNT + BUILTIN_SCALAR_FUNCTIONS_COUNT,
              count);
          assertEquals(4, resultSet.getMetaData().getColumnCount());
        } catch (Exception e) {
          fail();
        }
      } finally {
        dropFunctionQuietly(statement, "udf");
        dropFunctionQuietly(statement, "udf1");
      }
    }
  }

  @Test
  public void testCreateFunctionWithInvalidURI() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            String.format(
                "create function udf as 'org.apache.iotdb.db.query.udf.example.Adder' using URI '%s'",
                ""));
        fail();
      } catch (Exception e) {
        assertTrue(e.getMessage().contains("URI"));
      }

      try {
        statement.execute(
            String.format(
                "create function udf as 'org.apache.iotdb.db.query.udf.example.Adder' using URI '%s'",
                "file:///data/udf/upload-test.jar"));
        fail();
      } catch (Exception e) {
        assertTrue(e.getMessage().contains("URI"));
      }
    } catch (SQLException throwable) {
      fail();
    }
  }

  @Test
  public void testDropFunction1() throws SQLException { // create + drop twice
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'");
      statement.execute("drop function udf");

      try {
        // drop UDF that does not exist will not throw exception now.
        statement.execute("drop function udf");
      } catch (SQLException throwable) {
        assertTrue(throwable.getMessage().contains("this UDF has not been created"));
      }
    }
  }

  @Test
  public void testDropFunction2() { // drop
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      // drop UDF that does not exist will not throw exception now.
      statement.execute("drop function udf");
    } catch (SQLException throwable) {
      assertTrue(throwable.getMessage().contains("this UDF has not been created"));
    }
  }

  @Test
  public void testDropFunctionIfExists() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("drop function if exists if_exists_udf");
      statement.execute(
          "create function if_exists_udf as 'org.apache.iotdb.db.query.udf.example.Adder'");
      statement.execute("drop function if exists if_exists_udf");
      statement.execute("drop function if exists if_exists_udf");
    }
  }

  @Test
  public void testDropBuiltInFunction() throws SQLException { // drop
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute("drop function abs");
        fail();
      } catch (SQLException throwable) {
        assertTrue(
            throwable.getMessage().contains("Built-in function ABS can not be deregistered"));
      }
      // ensure that abs is not dropped
      statement.execute("INSERT INTO root.vehicle.d1(time, s1) VALUES(1, -10.0)");
      try (ResultSet rs = statement.executeQuery("SELECT ABS(s1) FROM root.vehicle.d1")) {
        Assert.assertTrue(rs.next());
        Assert.assertEquals(1, rs.getLong(1));
        Assert.assertEquals(10.0F, rs.getDouble(2), 0.00001);
        Assert.assertFalse(rs.next());
      }
    }
  }

  @Test
  public void testDropBuiltinFunction1() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("drop function sin");
      fail();
    } catch (SQLException throwable) {
      assertTrue(throwable.getMessage().contains("Built-in function SIN can not be deregistered"));
    }
  }

  @Test
  public void testCreateBuiltinFunction() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("create function sin as 'org.apache.iotdb.db.query.udf.example.Adder'");
      fail();
    } catch (SQLException throwable) {
      assertTrue(
          throwable
              .getMessage()
              .contains("the given function name conflicts with the built-in function name"));
    }
  }

  @Test
  public void testReflectBuiltinFunction() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute("create function adder as 'org.apache.iotdb.db.query.udf.example.Adder'");
        statement.executeQuery("select adder(*, *) from root.vehicle");
      } finally {
        dropFunctionQuietly(statement, "adder");
      }
    } catch (SQLException throwable) {
      fail(throwable.getMessage());
    }
  }

  @Test
  public void testShowBuiltinFunction() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute("create function udf as 'org.apache.iotdb.db.query.udf.example.Adder'");

        try (ResultSet resultSet = statement.executeQuery("show functions")) {
          assertEquals(4, resultSet.getMetaData().getColumnCount());
          int count = 0;
          while (resultSet.next()) {
            StringBuilder stringBuilder = new StringBuilder();
            for (int i = 1; i <= resultSet.getMetaData().getColumnCount(); ++i) {
              stringBuilder.append(resultSet.getString(i)).append(",");
            }
            String result = stringBuilder.toString();
            if (result.contains(FUNCTION_TYPE_NATIVE)) {
              continue;
            }

            if (result.contains(FUNCTION_TYPE_EXTERNAL_UDTF)) {
              Assert.assertEquals(
                  String.format(
                      "UDF,%s,org.apache.iotdb.db.query.udf.example.Adder,AVAILABLE,",
                      FUNCTION_TYPE_EXTERNAL_UDTF),
                  result);
              ++count;
            } else if (result.contains(FUNCTION_TYPE_BUILTIN_UDTF)) {
              ++count;
            }
          }
          Assert.assertEquals(1 + BUILTIN_FUNCTIONS_COUNT, count);
        }
      } finally {
        dropFunctionQuietly(statement, "udf");
      }
    } catch (SQLException throwable) {
      fail(throwable.getMessage());
    }
  }
}
