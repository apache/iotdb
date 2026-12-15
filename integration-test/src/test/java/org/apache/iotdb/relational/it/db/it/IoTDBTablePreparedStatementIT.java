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

package org.apache.iotdb.relational.it.db.it;

import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.itbase.runtime.ClusterTestConnection;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;

import static org.apache.iotdb.db.it.utils.TestUtils.tableResultSetEqualTest;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public abstract class IoTDBTablePreparedStatementIT extends IoTDBFFTTableFunctionIT {
  private static final String DATABASE_NAME = "test_prepared";
  private static final String[] sqls =
      new String[] {
        "CREATE DATABASE " + DATABASE_NAME,
        "USE " + DATABASE_NAME,
        "CREATE TABLE test_table(id INT64 FIELD, name STRING FIELD, value DOUBLE FIELD)",
        "INSERT INTO test_table VALUES (2025-01-01T00:00:00, 1, 'Alice', 100.5)",
        "INSERT INTO test_table VALUES (2025-01-01T00:01:00, 2, 'Bob', 200.3)",
        "INSERT INTO test_table VALUES (2025-01-01T00:02:00, 3, 'Charlie', 300.7)",
        "INSERT INTO test_table VALUES (2025-01-01T00:03:00, 4, 'David', 400.2)",
        "INSERT INTO test_table VALUES (2025-01-01T00:04:00, 5, 'Eve', 500.9)",
      };

  protected static void insertData() {
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      for (String sql : sqls) {
        statement.execute(sql);
      }
    } catch (Exception e) {
      fail("insertData failed: " + e.getMessage());
    }
  }

  static void preparePreparedStatementFixture() {
    insertData();
  }

  /**
   * Execute a prepared statement query and verify the result. For PreparedStatement EXECUTE
   * queries, use the write connection directly instead of tableResultSetEqualTest, because
   * PreparedStatements are session-scoped and tableResultSetEqualTest may route queries to
   * different nodes where the PreparedStatement doesn't exist.
   */
  private static void executePreparedStatementAndVerify(
      Connection connection,
      Statement statement,
      String executeSql,
      String[] expectedHeader,
      String[] expectedRetArray)
      throws SQLException {
    // Execute with parameters using write connection directly
    // In cluster test, we need to use write connection to ensure same session
    if (connection instanceof ClusterTestConnection) {
      // Use write connection directly for PreparedStatement queries
      try (Statement writeStatement =
              ((ClusterTestConnection) connection)
                  .writeConnection
                  .getUnderlyingConnection()
                  .createStatement();
          ResultSet resultSet = writeStatement.executeQuery(executeSql)) {
        ResultSetMetaData metaData = resultSet.getMetaData();

        // Verify header
        assertEquals(expectedHeader.length, metaData.getColumnCount());
        for (int i = 1; i <= metaData.getColumnCount(); i++) {
          assertEquals(expectedHeader[i - 1], metaData.getColumnName(i));
        }

        // Verify data
        int cnt = 0;
        while (resultSet.next()) {
          StringBuilder builder = new StringBuilder();
          for (int i = 1; i <= expectedHeader.length; i++) {
            builder.append(resultSet.getString(i)).append(",");
          }
          assertEquals(expectedRetArray[cnt], builder.toString());
          cnt++;
        }
        assertEquals(expectedRetArray.length, cnt);
      }
    } else {
      try (ResultSet resultSet = statement.executeQuery(executeSql)) {
        ResultSetMetaData metaData = resultSet.getMetaData();

        // Verify header
        assertEquals(expectedHeader.length, metaData.getColumnCount());
        for (int i = 1; i <= metaData.getColumnCount(); i++) {
          assertEquals(expectedHeader[i - 1], metaData.getColumnName(i));
        }

        // Verify data
        int cnt = 0;
        while (resultSet.next()) {
          StringBuilder builder = new StringBuilder();
          for (int i = 1; i <= expectedHeader.length; i++) {
            builder.append(resultSet.getString(i)).append(",");
          }
          assertEquals(expectedRetArray[cnt], builder.toString());
          cnt++;
        }
        assertEquals(expectedRetArray.length, cnt);
      }
    }
  }

  @Test
  public void testPrepareAndExecute() {
    String[] expectedHeader = new String[] {"time", "id", "name", "value"};
    String[] retArray = new String[] {"2025-01-01T00:01:00.000Z,2,Bob,200.3,"};
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      // Prepare a statement
      statement.execute("PREPARE stmt1 FROM SELECT * FROM test_table WHERE id = ?");
      // Execute with parameter using write connection directly
      executePreparedStatementAndVerify(
          connection, statement, "EXECUTE stmt1 USING 2", expectedHeader, retArray);
      // Deallocate
      statement.execute("DEALLOCATE PREPARE stmt1");
    } catch (SQLException e) {
      fail("testPrepareAndExecute failed: " + e.getMessage());
    }
  }

  @Test
  public void testPrepareAndExecuteMultipleTimes() {
    String[] expectedHeader = new String[] {"time", "id", "name", "value"};
    String[] retArray1 = new String[] {"2025-01-01T00:00:00.000Z,1,Alice,100.5,"};
    String[] retArray2 = new String[] {"2025-01-01T00:02:00.000Z,3,Charlie,300.7,"};
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      // Prepare a statement
      statement.execute("PREPARE stmt2 FROM SELECT * FROM test_table WHERE id = ?");
      // Execute multiple times with different parameters using write connection directly
      executePreparedStatementAndVerify(
          connection, statement, "EXECUTE stmt2 USING 1", expectedHeader, retArray1);
      executePreparedStatementAndVerify(
          connection, statement, "EXECUTE stmt2 USING 3", expectedHeader, retArray2);
      // Deallocate
      statement.execute("DEALLOCATE PREPARE stmt2");
    } catch (SQLException e) {
      fail("testPrepareAndExecuteMultipleTimes failed: " + e.getMessage());
    }
  }

  @Test
  public void testPrepareWithMultipleParameters() {
    String[] expectedHeader = new String[] {"time", "id", "name", "value"};
    String[] retArray = new String[] {"2025-01-01T00:01:00.000Z,2,Bob,200.3,"};
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      // Prepare a statement with multiple parameters
      statement.execute("PREPARE stmt3 FROM SELECT * FROM test_table WHERE id = ? AND value > ?");
      // Execute with multiple parameters using write connection directly
      executePreparedStatementAndVerify(
          connection, statement, "EXECUTE stmt3 USING 2, 150.0", expectedHeader, retArray);
      // Deallocate
      statement.execute("DEALLOCATE PREPARE stmt3");
    } catch (SQLException e) {
      fail("testPrepareWithMultipleParameters failed: " + e.getMessage());
    }
  }

  @Test
  public void testExecuteImmediate() {
    String[] expectedHeader = new String[] {"time", "id", "name", "value"};
    String[] retArray = new String[] {"2025-01-01T00:03:00.000Z,4,David,400.2,"};
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      // Execute immediate with SQL string and parameters
      tableResultSetEqualTest(
          "EXECUTE IMMEDIATE 'SELECT * FROM test_table WHERE id = ?' USING 4",
          expectedHeader,
          retArray,
          DATABASE_NAME);
    } catch (SQLException e) {
      fail("testExecuteImmediate failed: " + e.getMessage());
    }
  }

  @Test
  public void testExecuteImmediateWithoutParameters() {
    String[] expectedHeader = new String[] {"_col0"};
    String[] retArray = new String[] {"5,"};
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      // Execute immediate without parameters
      tableResultSetEqualTest(
          "EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM test_table'",
          expectedHeader,
          retArray,
          DATABASE_NAME);
    } catch (SQLException e) {
      fail("testExecuteImmediateWithoutParameters failed: " + e.getMessage());
    }
  }

  @Test
  public void testExecuteImmediateWithMultipleParameters() {
    String[] expectedHeader = new String[] {"time", "id", "name", "value"};
    String[] retArray = new String[] {"2025-01-01T00:04:00.000Z,5,Eve,500.9,"};
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      // Execute immediate with multiple parameters
      tableResultSetEqualTest(
          "EXECUTE IMMEDIATE 'SELECT * FROM test_table WHERE id = ? AND value > ?' USING 5, 450.0",
          expectedHeader,
          retArray,
          DATABASE_NAME);
    } catch (SQLException e) {
      fail("testExecuteImmediateWithMultipleParameters failed: " + e.getMessage());
    }
  }

  @Test
  public void testDeallocateNonExistentStatement() {
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      // Try to deallocate a non-existent statement
      SQLException exception =
          assertThrows(
              SQLException.class, () -> statement.execute("DEALLOCATE PREPARE non_existent_stmt"));
      assertTrue(
          exception.getMessage().contains("does not exist")
              || exception.getMessage().contains("Prepared statement"));
    } catch (SQLException e) {
      fail("testDeallocateNonExistentStatement failed: " + e.getMessage());
    }
  }

  @Test
  public void testExecuteNonExistentStatement() {
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      // Try to execute a non-existent statement
      SQLException exception =
          assertThrows(
              SQLException.class, () -> statement.execute("EXECUTE non_existent_stmt USING 1"));
      assertTrue(
          exception.getMessage().contains("does not exist")
              || exception.getMessage().contains("Prepared statement"));
    } catch (SQLException e) {
      fail("testExecuteNonExistentStatement failed: " + e.getMessage());
    }
  }

  @Test
  public void testMultiplePreparedStatements() {
    String[] expectedHeader1 = new String[] {"time", "id", "name", "value"};
    String[] retArray1 = new String[] {"2025-01-01T00:00:00.000Z,1,Alice,100.5,"};
    String[] expectedHeader2 = new String[] {"_col0"};
    String[] retArray2 = new String[] {"4,"};
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      // Prepare multiple statements
      statement.execute("PREPARE stmt4 FROM SELECT * FROM test_table WHERE id = ?");
      statement.execute("PREPARE stmt5 FROM SELECT COUNT(*) FROM test_table WHERE value > ?");
      // Execute both statements using write connection directly
      executePreparedStatementAndVerify(
          connection, statement, "EXECUTE stmt4 USING 1", expectedHeader1, retArray1);
      executePreparedStatementAndVerify(
          connection, statement, "EXECUTE stmt5 USING 200.0", expectedHeader2, retArray2);
      // Deallocate both
      statement.execute("DEALLOCATE PREPARE stmt4");
      statement.execute("DEALLOCATE PREPARE stmt5");
    } catch (SQLException e) {
      fail("testMultiplePreparedStatements failed: " + e.getMessage());
    }
  }

  @Test
  public void testPrepareDuplicateName() {
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      // Prepare a statement
      statement.execute("PREPARE stmt6 FROM SELECT * FROM test_table WHERE id = ?");
      // Try to prepare another statement with the same name
      SQLException exception =
          assertThrows(
              SQLException.class,
              () -> statement.execute("PREPARE stmt6 FROM SELECT * FROM test_table WHERE id = ?"));
      assertTrue(
          exception.getMessage().contains("already exists")
              || exception.getMessage().contains("Prepared statement"));
      // Cleanup
      statement.execute("DEALLOCATE PREPARE stmt6");
    } catch (SQLException e) {
      fail("testPrepareDuplicateName failed: " + e.getMessage());
    }
  }

  @Test
  public void testPrepareAndExecuteWithAggregation() {
    String[] expectedHeader = new String[] {"_col0"};
    String[] retArray = new String[] {"300.40000000000003,"};
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      // Prepare a statement with aggregation
      statement.execute(
          "PREPARE stmt7 FROM SELECT AVG(value) FROM test_table WHERE id >= ? AND id <= ?");
      // Execute with parameters using write connection directly
      executePreparedStatementAndVerify(
          connection, statement, "EXECUTE stmt7 USING 2, 4", expectedHeader, retArray);
      // Deallocate
      statement.execute("DEALLOCATE PREPARE stmt7");
    } catch (SQLException e) {
      fail("testPrepareAndExecuteWithAggregation failed: " + e.getMessage());
    }
  }

  @Test
  public void testPrepareAndExecuteWithStringParameter() {
    String[] expectedHeader = new String[] {"time", "id", "name", "value"};
    String[] retArray = new String[] {"2025-01-01T00:02:00.000Z,3,Charlie,300.7,"};
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      // Prepare a statement with string parameter
      statement.execute("PREPARE stmt8 FROM SELECT * FROM test_table WHERE name = ?");
      // Execute with string parameter using write connection directly
      executePreparedStatementAndVerify(
          connection, statement, "EXECUTE stmt8 USING 'Charlie'", expectedHeader, retArray);
      // Deallocate
      statement.execute("DEALLOCATE PREPARE stmt8");
    } catch (SQLException e) {
      fail("testPrepareAndExecuteWithStringParameter failed: " + e.getMessage());
    }
  }

  @Test
  public void testPrepareAndExecuteWithReorderedProjection() {
    String[] expectedHeader = new String[] {"value", "name"};
    String[] retArray = new String[] {"200.3,Bob,"};
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      // Projection order differs from the table's column order
      statement.execute("PREPARE stmt9 FROM SELECT value, name FROM test_table WHERE id = ?");
      executePreparedStatementAndVerify(
          connection, statement, "EXECUTE stmt9 USING 2", expectedHeader, retArray);
      statement.execute("DEALLOCATE PREPARE stmt9");
    } catch (SQLException e) {
      fail("testPrepareAndExecuteWithReorderedProjection failed: " + e.getMessage());
    }
  }

  @Test
  public void testPrepareAndExecuteWithRepeatedProjection() {
    String[] expectedHeader = new String[] {"x", "y"};
    String[] retArray = new String[] {"Bob,Bob,"};
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      // The same physical column is projected twice under different aliases
      statement.execute(
          "PREPARE stmt10 FROM SELECT name AS x, name AS y FROM test_table WHERE id = ?");
      executePreparedStatementAndVerify(
          connection, statement, "EXECUTE stmt10 USING 2", expectedHeader, retArray);
      statement.execute("DEALLOCATE PREPARE stmt10");
    } catch (SQLException e) {
      fail("testPrepareAndExecuteWithRepeatedProjection failed: " + e.getMessage());
    }
  }

  @Test
  public void testPrepareAndExecuteImmediateWithCteQuery() {
    String[] expectedHeader = new String[] {"name"};
    String[] retArray = new String[] {"Bob,"};
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE_NAME);
      statement.execute(
          "PREPARE cte_stmt FROM WITH cte AS (SELECT id, name FROM test_table) "
              + "SELECT name FROM cte WHERE id = ?");
      executePreparedStatementAndVerify(
          connection, statement, "EXECUTE cte_stmt USING 2", expectedHeader, retArray);
      statement.execute("DEALLOCATE PREPARE cte_stmt");

      tableResultSetEqualTest(
          "EXECUTE IMMEDIATE 'WITH cte AS (SELECT id, name FROM test_table) "
              + "SELECT name FROM cte WHERE id = ?' USING 2",
          expectedHeader,
          retArray,
          DATABASE_NAME);
    } catch (SQLException e) {
      fail("testPrepareAndExecuteImmediateWithCteQuery failed: " + e.getMessage());
    }
  }

  @Test
  public void testPrepareRejectsNonQueryStatements() {
    String[] nonQuerySqls =
        new String[] {
          "INSERT INTO test_table (time, id, name, value) VALUES (1735660950000, 10, 'd022', 1.0)",
          "INSERT INTO test_table (time, id, name, value) VALUES (?, ?, ?, ?)",
          "INSERT INTO test_table SELECT * FROM test_table",
          "UPDATE test_table SET name = 'updated' WHERE id = 1",
          "DELETE FROM test_table WHERE id = 1",
          "CREATE TABLE non_query_t (id INT64 FIELD)",
          "DROP TABLE test_table",
          "SHOW TABLES",
          "FLUSH",
          "SHOW CONFIGURATION",
          "EXPLAIN SELECT * FROM test_table",
          "EXPLAIN ANALYZE SELECT * FROM test_table",
          "PREPARE nested_stmt FROM SELECT * FROM test_table"
        };
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      // Also verify rejection before USE database so INSERT reports the PREPARE semantic error.
      SQLException noDbException =
          assertThrows(
              SQLException.class,
              () ->
                  statement.execute(
                      "PREPARE p_no_db FROM INSERT INTO test_table (time, id, name, value) "
                          + "VALUES (1735660950000, 10, 'd022', 1.0)"));
      assertEquals(TSStatusCode.SEMANTIC_ERROR.getStatusCode(), noDbException.getErrorCode());
      assertTrue(
          noDbException.getMessage(),
          noDbException
              .getMessage()
              .contains(
                  DataNodeQueryMessages.EXCEPTION_PREPARE_ONLY_SUPPORTS_QUERY_STATEMENTS_ED0809F1));

      statement.execute("USE " + DATABASE_NAME);
      for (int i = 0; i < nonQuerySqls.length; i++) {
        String name = "p_non_query_" + i;
        String prepareSql = "PREPARE " + name + " FROM " + nonQuerySqls[i];
        SQLException exception =
            assertThrows(prepareSql, SQLException.class, () -> statement.execute(prepareSql));
        assertEquals(
            prepareSql, TSStatusCode.SEMANTIC_ERROR.getStatusCode(), exception.getErrorCode());
        assertTrue(
            prepareSql + " -> " + exception.getMessage(),
            exception
                .getMessage()
                .contains(
                    DataNodeQueryMessages
                        .EXCEPTION_PREPARE_ONLY_SUPPORTS_QUERY_STATEMENTS_ED0809F1));
      }

      SQLException executeException =
          assertThrows(SQLException.class, () -> statement.execute("EXECUTE p_non_query_0"));
      assertEquals(TSStatusCode.SEMANTIC_ERROR.getStatusCode(), executeException.getErrorCode());
      assertTrue(
          executeException.getMessage(),
          executeException
              .getMessage()
              .contains(
                  String.format(
                      DataNodeQueryMessages.PREPARED_STATEMENT_S_DOES_NOT_EXIST, "p_non_query_0")));
    } catch (SQLException e) {
      fail("testPrepareRejectsNonQueryStatements failed: " + e.getMessage());
    }
  }

  @Test
  public void testExecuteImmediateRejectsNonQueryStatements() {
    String[] nonQuerySqls =
        new String[] {
          "INSERT INTO test_table (time, id, name, value) VALUES (1735660950000, 10, ''d022'', 1.0)",
          "UPDATE test_table SET name = ''updated'' WHERE id = 1",
          "DELETE FROM test_table WHERE id = 1",
          "CREATE TABLE non_query_imm_t (id INT64 FIELD)",
          "SHOW TABLES",
          "FLUSH",
          "SHOW CONFIGURATION",
          "EXPLAIN SELECT * FROM test_table"
        };
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      SQLException noDbException =
          assertThrows(
              SQLException.class,
              () ->
                  statement.execute(
                      "EXECUTE IMMEDIATE 'INSERT INTO test_table (time, id, name, value) "
                          + "VALUES (1735660950000, 10, ''d022'', 1.0)'"));
      assertEquals(TSStatusCode.SEMANTIC_ERROR.getStatusCode(), noDbException.getErrorCode());
      assertTrue(
          noDbException.getMessage(),
          noDbException
              .getMessage()
              .contains(
                  DataNodeQueryMessages
                      .EXCEPTION_EXECUTE_IMMEDIATE_ONLY_SUPPORTS_QUERY_STATEMENTS_8AB6F313));

      statement.execute("USE " + DATABASE_NAME);
      for (String targetSql : nonQuerySqls) {
        String executeImmediateSql = "EXECUTE IMMEDIATE '" + targetSql + "'";
        SQLException exception =
            assertThrows(
                executeImmediateSql,
                SQLException.class,
                () -> statement.execute(executeImmediateSql));
        assertEquals(
            executeImmediateSql,
            TSStatusCode.SEMANTIC_ERROR.getStatusCode(),
            exception.getErrorCode());
        assertTrue(
            executeImmediateSql + " -> " + exception.getMessage(),
            exception
                .getMessage()
                .contains(
                    DataNodeQueryMessages
                        .EXCEPTION_EXECUTE_IMMEDIATE_ONLY_SUPPORTS_QUERY_STATEMENTS_8AB6F313));
      }
    } catch (SQLException e) {
      fail("testExecuteImmediateRejectsNonQueryStatements failed: " + e.getMessage());
    }
  }
}
