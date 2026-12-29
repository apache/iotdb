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

package org.apache.iotdb.db.it.utils;

import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.commons.cluster.RegionStatus;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.PathPatternTree;
import org.apache.iotdb.commons.schema.InternalDatabaseUtils;
import org.apache.iotdb.commons.schema.column.ColumnHeaderConstant;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.db.queryengine.plan.parser.StatementGenerator;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.DropColumn;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.DeleteTimeSeriesStatement;
import org.apache.iotdb.isession.ISession;
import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.env.AbstractEnv;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.itbase.exception.InconsistentDataException;
import org.apache.iotdb.itbase.exception.ParallelRequestTimeoutException;
import org.apache.iotdb.itbase.runtime.ClusterTestConnection;
import org.apache.iotdb.itbase.runtime.ClusterTestResultSet;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.read.common.RowRecord;
import org.awaitility.core.ConditionFactory;
import org.junit.Assert;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.text.DateFormat;
import java.time.Duration;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.iotdb.itbase.constant.TestConstant.DELTA;
import static org.apache.iotdb.itbase.constant.TestConstant.NULL;
import static org.apache.iotdb.itbase.constant.TestConstant.TIMESTAMP_STR;
import static org.apache.iotdb.itbase.env.BaseEnv.TABLE_SQL_DIALECT;
import static org.apache.iotdb.itbase.env.BaseEnv.TREE_SQL_DIALECT;
import static org.apache.iotdb.itbase.runtime.ClusterTestResultSet.getNodeResultSets;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class TestUtils {

  private static final Logger LOGGER = LoggerFactory.getLogger(TestUtils.class);
  private static final int MAX_RESULT_SET_DIFF_ROWS = 20;
  private static final int DATABASE_RETRY_TIMEOUT_SECONDS = 120;
  // Retry promptly while asynchronous data becomes visible, without continuously querying.
  private static final long DATA_ASSERTION_POLL_INTERVAL_MILLIS = 100;

  public static final ZoneId DEFAULT_ZONE_ID = ZoneId.ofOffset("UTC", ZoneOffset.of("Z"));

  public static final String TIME_PRECISION_IN_MS = "ms";

  public static final String TIME_PRECISION_IN_US = "us";

  public static final String TIME_PRECISION_IN_NS = "ns";

  static boolean isHalfTimeoutElapsed(final long elapsedTimeInMillis, final long timeoutSeconds) {
    return elapsedTimeInMillis > TimeUnit.SECONDS.toMillis(timeoutSeconds) / 2;
  }

  /**
   * Creates a statement on the write node without comparing results across DataNodes.
   *
   * <p>Use this for node-local diagnostics or changing progress snapshots. Closing the statement
   * does not close the supplied connection.
   */
  public static Statement createSingleNodeStatement(final Connection connection)
      throws SQLException {
    final Connection singleNodeConnection =
        connection instanceof ClusterTestConnection
            ? ((ClusterTestConnection) connection).writeConnection.getUnderlyingConnection()
            : connection;
    return singleNodeConnection.createStatement();
  }

  /** Drops a table and waits for the asynchronous procedure to finish on a single DataNode. */
  public static void dropTable(
      final Connection connection, final String database, final String tableName)
      throws SQLException {
    try (final Statement statement = createSingleNodeStatement(connection)) {
      statement.execute("DROP TABLE " + database + "." + tableName);
      final String query = latestTableDropQuery(database, tableName);
      awaitTableDrop(database, tableName)
          .until(
              () -> {
                try (final ResultSet resultSet = statement.executeQuery(query)) {
                  if (!resultSet.next()) {
                    return false;
                  }
                  final String state = resultSet.getString(1);
                  if ("ROLLEDBACK".equals(state)) {
                    throw new SQLException(resultSet.getString(2));
                  }
                  return "SUCCESS".equals(state);
                }
              });
    }
  }

  /** Keeps the drop and its progress queries on the caller's table session. */
  public static void dropTable(
      final ITableSession session, final String database, final String tableName)
      throws IoTDBConnectionException, StatementExecutionException {
    session.executeNonQueryStatement("DROP TABLE " + database + "." + tableName);
    final String query = latestTableDropQuery(database, tableName);
    awaitTableDrop(database, tableName)
        .until(
            () -> {
              try (final SessionDataSet result = session.executeQueryStatement(query)) {
                final SessionDataSet.DataIterator rows = result.iterator();
                if (!rows.next()) {
                  return false;
                }
                final String state = rows.getString(1);
                if ("ROLLEDBACK".equals(state)) {
                  throw new StatementExecutionException(rows.getString(2));
                }
                return "SUCCESS".equals(state);
              }
            });
  }

  private static ConditionFactory awaitTableDrop(final String database, final String tableName) {
    return await("DROP TABLE " + database + "." + tableName)
        .atMost(60, TimeUnit.SECONDS)
        .pollInSameThread()
        .pollInterval(20, TimeUnit.MILLISECONDS);
  }

  private static String latestTableDropQuery(final String database, final String tableName) {
    // Completed procedures remain visible when a test reuses the same table name.
    return "SELECT state, error_message FROM information_schema.drop_table_procedures "
        + "WHERE database = '"
        + database.replace("'", "''")
        + "' AND table_name = '"
        + tableName.replace("'", "''")
        + "' ORDER BY procedure_id DESC LIMIT 1";
  }

  public static String defaultFormatDataTime(long time) {
    return RpcUtils.formatDatetime(
        RpcUtils.DEFAULT_TIME_FORMAT, TIME_PRECISION_IN_MS, time, DEFAULT_ZONE_ID);
  }

  /** Submits deletion using the caller's credentials, then waits for its durable task. */
  public static void deleteTimeSeries(final Statement statement, final String sql)
      throws SQLException {
    statement.execute(sql);
    waitForTimeSeriesDeletion(EnvFactory.getEnv(), sql);
  }

  public static void deleteTimeSeries(final ISession session, final String sql)
      throws IoTDBConnectionException, StatementExecutionException {
    session.executeNonQueryStatement(sql);
    try {
      waitForTimeSeriesDeletion(EnvFactory.getEnv(), sql);
    } catch (SQLException e) {
      throw new StatementExecutionException(e);
    }
  }

  public static void deleteTimeSeries(final ITableSession session, final String sql)
      throws IoTDBConnectionException, StatementExecutionException {
    session.executeNonQueryStatement(sql);
    try {
      waitForTimeSeriesDeletion(EnvFactory.getEnv(), sql);
    } catch (SQLException e) {
      throw new StatementExecutionException(e);
    }
  }

  public static void waitForColumnDeletion(
      final BaseEnv env, final String database, final String table, final String column)
      throws SQLException {
    try (final Connection connection = env.getConnection(TABLE_SQL_DIALECT);
        final Statement statement = createSingleNodeStatement(connection)) {
      waitForColumnDeletion(statement, database + "." + table, column);
    }
  }

  public static void waitForTimeSeriesDeletion(final BaseEnv env, final String sql)
      throws SQLException {
    // Use the administrator only for diagnostics; submission keeps the original user's authority.
    try (final Connection connection = env.getConnection();
        final Statement statement = createSingleNodeStatement(connection)) {
      waitForTimeSeriesDeletion(statement, sql);
    }
  }

  public static void waitForTimeSeriesDeletion(final Statement statement, final String sql)
      throws SQLException {
    final DeleteTimeSeriesStatement deletion =
        (DeleteTimeSeriesStatement) StatementGenerator.createStatement(sql, DEFAULT_ZONE_ID);
    final PathPatternTree tree = new PathPatternTree();
    deletion.getPathPatternList().forEach(tree::appendPathPattern);
    tree.constructTree();
    final String paths = tree.getAllPathPatterns().toString();
    await()
        .atMost(60, TimeUnit.SECONDS)
        .pollInSameThread()
        .pollInterval(20, TimeUnit.MILLISECONDS)
        .until(
            () -> {
              long latestId = -1;
              String state = null;
              String error = null;
              try (final ResultSet result =
                  statement.executeQuery("SHOW DELETE TIMESERIES PROGRESS")) {
                while (result.next()) {
                  if (paths.equals(result.getString("Paths"))
                      && result.getLong("ProcedureId") > latestId) {
                    latestId = result.getLong("ProcedureId");
                    state = result.getString("State");
                    error = result.getString("ErrorMessage");
                  }
                }
              }
              if ("ROLLEDBACK".equals(state)) {
                throw new SQLException(error);
              }
              return "SUCCESS".equals(state);
            });
  }

  /** Waits for column removal and for the durable task to release conflicting table changes. */
  public static void waitForColumnDeletion(
      final Statement statement, final String table, final String column) {
    await()
        .atMost(60, TimeUnit.SECONDS)
        .pollInSameThread()
        .pollInterval(20, TimeUnit.MILLISECONDS)
        // DESCRIBE may disagree across DataNodes while the asynchronous column drop propagates.
        .ignoreException(InconsistentDataException.class)
        .until(
            () -> {
              try (final ResultSet result =
                  statement.executeQuery("DESCRIBE " + table + " DETAILS")) {
                while (result.next()) {
                  if (column.equals(result.getString(1))) {
                    return false;
                  }
                }
              }
              // Schema removal precedes the terminal procedure store update. No read-only schema
              // query exposes root cleanup, so probe the absent column with an idempotent no-op.
              try {
                statement.execute(
                    "ALTER TABLE "
                        + table
                        + " DROP COLUMN IF EXISTS \""
                        + column.replace("\"", "\"\"")
                        + "\"");
                return true;
              } catch (SQLException e) {
                if (e.getErrorCode() == TSStatusCode.OVERLAP_WITH_EXISTING_TASK.getStatusCode()) {
                  return false;
                }
                throw e;
              }
            });
  }

  public static void dropColumn(
      final Statement statement, final String sql, final String table, final String column)
      throws SQLException {
    statement.execute(sql);
    try (final Statement progress = createSingleNodeStatement(statement.getConnection())) {
      waitForColumnDeletion(progress, table, column);
    }
  }

  public static void dropColumn(final Statement statement, final String sql) throws SQLException {
    final DropColumn drop =
        (DropColumn) new SqlParser().createStatement(sql, DEFAULT_ZONE_ID, null);
    final String table =
        drop.getTable().getParts().stream()
            .map(part -> "\"" + part.replace("\"", "\"\"") + "\"")
            .collect(Collectors.joining("."));
    dropColumn(statement, sql, table, drop.getField().getValue());
  }

  private static void executeNonQueryAndWait(
      final BaseEnv env, final Statement statement, final String sql, final String dialect)
      throws SQLException {
    if (TABLE_SQL_DIALECT.equals(dialect)
        && sql.matches("(?is)^\\s*ALTER\\s+TABLE\\s+.*\\s+DROP\\s+COLUMN\\s+.*")) {
      dropColumn(statement, sql);
    } else {
      statement.execute(sql);
      if (!TABLE_SQL_DIALECT.equals(dialect)
          && sql.matches("(?is)^\\s*(DELETE|DROP)\\s+TIMESERIES\\s+(?!OF\\b)\\S.*")) {
        waitForTimeSeriesDeletion(env, sql);
      }
    }
  }

  public static void prepareData(String[] sqls) {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      for (String sql : sqls) {
        statement.addBatch(sql);
      }
      statement.executeBatch();
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void prepareData(List<String> sqls) {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      for (String sql : sqls) {
        statement.addBatch(sql);
      }
      statement.executeBatch();
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void prepareTableData(String[] sqls) {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      for (String sql : sqls) {
        statement.addBatch(sql);
      }
      statement.executeBatch();
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void prepareTableData(List<String> sqls) {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      for (String sql : sqls) {
        statement.addBatch(sql);
      }
      statement.executeBatch();
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void resultSetEqualTest(String sql, double[][] retArray, String[] columnNames) {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {

      try (ResultSet resultSet = statement.executeQuery(sql)) {
        ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
        Map<String, Integer> map = new HashMap<>();
        for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
          map.put(resultSetMetaData.getColumnName(i), i);
        }
        // if result has more than one rows, "Time" is included in columnNames
        assertEquals(
            retArray.length > 1 ? columnNames.length + 1 : columnNames.length,
            resultSetMetaData.getColumnCount());
        int cnt = 0;
        while (resultSet.next()) {
          double[] ans = new double[columnNames.length];
          // No need to add time column for aggregation query
          for (int i = 0; i < columnNames.length; i++) {
            String columnName = columnNames[i];
            int index = map.get(columnName);
            String result = resultSet.getString(index);
            ans[i] = result == null ? NULL : Double.parseDouble(result);
          }
          assertArrayEquals(retArray[cnt], ans, DELTA);
          cnt++;
        }
        assertEquals(retArray.length, cnt);
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void resultSetEqualTest(
      String sql, String expectedHeader, Set<String> expectedRetSet) {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try (ResultSet resultSet = statement.executeQuery(sql)) {
        assertResultSetEqual(resultSet, expectedHeader, expectedRetSet);
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void resultSetEqualTest(
      String sql,
      String expectedHeader,
      String[] expectedRetArray,
      DateFormat df,
      String userName,
      String password,
      TimeUnit currPrecision) {
    try (Connection connection = EnvFactory.getEnv().getConnection(userName, password);
        Statement statement = connection.createStatement()) {
      connection.setClientInfo("time_zone", "+00:00");
      try (ResultSet resultSet = statement.executeQuery(sql)) {
        assertResultSetEqual(resultSet, expectedHeader, expectedRetArray, df, currPrecision);
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void resultSetEqualTest(
      String sql, String expectedHeader, String[] expectedRetArray) {
    resultSetEqualTest(
        sql,
        expectedHeader,
        expectedRetArray,
        null,
        SessionConfig.DEFAULT_USER,
        SessionConfig.DEFAULT_PASSWORD,
        TimeUnit.MILLISECONDS);
  }

  public static void resultSetEqualTest(
      String sql, String[] expectedHeader, String[] expectedRetArray) {
    resultSetEqualTest(sql, expectedHeader, expectedRetArray, null);
  }

  /**
   * Executes a tree-model query and checks unordered rows on every read node, including duplicate
   * multiplicity.
   *
   * <p>Delegates to {@link #assertResultSetEqualUnordered(ResultSet, String, List)}, which uses
   * {@link ClusterTestResultSet#getNodeResultSets(ResultSet)} to obtain each DataNode's underlying
   * result set. Iterating those results bypasses the cluster wrapper's default cross-node,
   * row-by-row comparison.
   *
   * <p>Use only when the query's final result does not require a particular row order or select a
   * nondeterministic subset of rows.
   */
  public static void treeResultSetEqualTestUnordered(
      String sql, String[] expectedHeader, String[] expectedRetArray) {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      connection.setClientInfo("time_zone", "+00:00");
      try (ResultSet resultSet = statement.executeQuery(sql)) {
        assertResultSetEqualUnordered(
            resultSet, String.join(",", expectedHeader) + ",", Arrays.asList(expectedRetArray));
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  /**
   * Executes a table-model query and checks unordered rows on every read node, including duplicate
   * multiplicity. Selects {@code database} before the query when it is non-null.
   *
   * <p>Delegates to {@link #assertResultSetEqualUnordered(ResultSet, String, List)}, which uses
   * {@link ClusterTestResultSet#getNodeResultSets(ResultSet)} to obtain each DataNode's underlying
   * result set. Iterating those results bypasses the cluster wrapper's default cross-node,
   * row-by-row comparison.
   *
   * <p>Use only when the query's final result does not require a particular row order or select a
   * nondeterministic subset of rows.
   */
  public static void tableResultSetEqualTestUnordered(
      String sql, String[] expectedHeader, String[] expectedRetArray, String database) {
    try (Connection connection = EnvFactory.getEnv().getTableConnection()) {
      connection.setClientInfo("time_zone", "+00:00");
      try (Statement statement = connection.createStatement()) {
        if (database != null) {
          statement.execute("use " + database);
        }
        try (ResultSet resultSet = statement.executeQuery(sql)) {
          assertResultSetEqualUnordered(
              resultSet, String.join(",", expectedHeader) + ",", Arrays.asList(expectedRetArray));
        }
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void tableResultSetEqualTest(
      String sql, String[] expectedHeader, String[] expectedRetArray, String database) {
    tableResultSetEqualTest(
        sql,
        expectedHeader,
        expectedRetArray,
        SessionConfig.DEFAULT_USER,
        SessionConfig.DEFAULT_PASSWORD,
        database,
        "+00:00");
  }

  public static void tableResultSetEqualByDataTypeTest(
      String sql, String[] expectedHeader, String[] expectedRetArray, String database) {
    tableResultSetEqualByDataTypeTest(
        sql,
        expectedHeader,
        expectedRetArray,
        SessionConfig.DEFAULT_USER,
        SessionConfig.DEFAULT_PASSWORD,
        database,
        "+00:00");
  }

  public static void tableResultSetEqualTest(
      String sql,
      String timeZone,
      String[] expectedHeader,
      String[] expectedRetArray,
      String database) {
    tableResultSetEqualTest(
        sql,
        expectedHeader,
        expectedRetArray,
        SessionConfig.DEFAULT_USER,
        SessionConfig.DEFAULT_PASSWORD,
        database,
        timeZone);
  }

  public static void tableResultSetEqualTest(
      String sql,
      String[] expectedHeader,
      String[] expectedRetArray,
      String userName,
      String password,
      String database) {
    tableResultSetEqualTest(
        sql, expectedHeader, expectedRetArray, userName, password, database, "+00:00");
  }

  public static void tableResultSetEqualTest(
      String sql,
      String[] expectedHeader,
      String[] expectedRetArray,
      String userName,
      String password,
      String database,
      String timeZone) {
    try (Connection connection =
        EnvFactory.getEnv().getConnection(userName, password, BaseEnv.TABLE_SQL_DIALECT)) {
      connection.setClientInfo("time_zone", timeZone);
      try (Statement statement = connection.createStatement()) {
        if (database != null) {
          statement.execute("use " + database);
        }
        try (ResultSet resultSet = statement.executeQuery(sql)) {
          tableResultSetEqual(resultSet, expectedHeader, expectedRetArray);
        }
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void tableResultSetEqual(
      ResultSet resultSet, String[] expectedHeader, String[] expectedRetArray) throws SQLException {
    ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
    for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
      assertEquals(expectedHeader[i - 1], resultSetMetaData.getColumnName(i));
    }
    assertEquals(expectedHeader.length, resultSetMetaData.getColumnCount());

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

  public static void tableResultSetEqualByDataTypeTest(
      String sql,
      String[] expectedHeader,
      String[] expectedRetArray,
      String userName,
      String password,
      String database,
      String timeZone) {
    try (Connection connection =
        EnvFactory.getEnv().getConnection(userName, password, BaseEnv.TABLE_SQL_DIALECT)) {
      connection.setClientInfo("time_zone", timeZone);
      try (Statement statement = connection.createStatement()) {
        statement.execute("use " + database);
        try (ResultSet resultSet = statement.executeQuery(sql)) {
          ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
          for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
            assertEquals(expectedHeader[i - 1], resultSetMetaData.getColumnName(i));
          }
          assertEquals(expectedHeader.length, resultSetMetaData.getColumnCount());

          int cnt = 0;
          while (resultSet.next()) {
            for (int i = 1; i <= expectedHeader.length; i++) {
              if (resultSetMetaData.getColumnType(i) == Types.BOOLEAN) {
                assertEquals(
                    Boolean.valueOf(expectedRetArray[cnt].split(",")[i - 1]),
                    resultSet.getBoolean(i));
              } else if (resultSetMetaData.getColumnType(i) == Types.INTEGER) {
                assertEquals(
                    Optional.of(Integer.valueOf(expectedRetArray[cnt].split(",")[i - 1])),
                    Optional.of(resultSet.getInt(i)));
              } else if (resultSetMetaData.getColumnType(i) == Types.DOUBLE) {
                assertEquals(
                    Double.valueOf(expectedRetArray[cnt].split(",")[i - 1]),
                    resultSet.getDouble(i),
                    DELTA);
              } else if (resultSetMetaData.getColumnType(i) == Types.VARCHAR) {
                assertEquals(expectedRetArray[cnt].split(",")[i - 1], resultSet.getString(i));
              }
            }
            cnt++;
          }
          assertEquals(expectedRetArray.length, cnt);
        }
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void tableExecuteTest(String sql, String userName, String password) {
    try (Connection connection =
        EnvFactory.getEnv().getConnection(userName, password, BaseEnv.TABLE_SQL_DIALECT)) {
      connection.setClientInfo("time_zone", "+00:00");
      try (Statement statement = connection.createStatement()) {
        statement.execute(sql);
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void tableQueryNoVerifyResultTest(
      String sql, String[] expectedHeader, String userName, String password) {
    try (Connection connection =
        EnvFactory.getEnv().getConnection(userName, password, BaseEnv.TABLE_SQL_DIALECT)) {
      connection.setClientInfo("time_zone", "+00:00");
      try (Statement statement = connection.createStatement()) {
        try (ResultSet resultSet = statement.executeQuery(sql)) {
          ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
          for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
            assertEquals(expectedHeader[i - 1], resultSetMetaData.getColumnName(i));
          }
          assertEquals(expectedHeader.length, resultSetMetaData.getColumnCount());
        }
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void tableResultSetEqualTest(
      String sql,
      String[] expectedHeader,
      String[] expectedRetArray,
      String userName,
      String password) {
    try (Connection connection =
        EnvFactory.getEnv().getConnection(userName, password, BaseEnv.TABLE_SQL_DIALECT)) {
      connection.setClientInfo("time_zone", "+00:00");
      try (Statement statement = connection.createStatement()) {
        try (ResultSet resultSet = statement.executeQuery(sql)) {
          ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
          for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
            assertEquals(expectedHeader[i - 1], resultSetMetaData.getColumnName(i));
          }
          assertEquals(expectedHeader.length, resultSetMetaData.getColumnCount());

          int cnt = 0;
          while (resultSet.next()) {
            StringBuilder builder = new StringBuilder();
            for (int i = 1; i <= expectedHeader.length; i++) {
              builder.append(resultSet.getString(i)).append(",");
            }
            assertEquals(expectedRetArray[cnt], builder.toString());
            // System.out.println(String.format("\"%s\",", builder.toString()));
            cnt++;
          }
          assertEquals(expectedRetArray.length, cnt);
        }
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void tableResultSetFuzzyTest(
      String sql, String[] expectedHeader, int expectedCount, String database) {
    tableResultSetFuzzyTest(
        sql,
        expectedHeader,
        expectedCount,
        SessionConfig.DEFAULT_USER,
        SessionConfig.DEFAULT_PASSWORD,
        database);
  }

  public static void tableResultSetFuzzyTest(
      String sql,
      String[] expectedHeader,
      int expectedCount,
      String userName,
      String password,
      String database) {
    try (Connection connection =
        EnvFactory.getEnv().getConnection(userName, password, BaseEnv.TABLE_SQL_DIALECT)) {
      connection.setClientInfo("time_zone", "+00:00");
      try (Statement statement = connection.createStatement()) {
        statement.execute("use " + database);
        try (ResultSet resultSet = statement.executeQuery(sql)) {
          ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
          for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
            assertEquals(expectedHeader[i - 1], resultSetMetaData.getColumnName(i));
          }
          assertEquals(expectedHeader.length, resultSetMetaData.getColumnCount());

          int cnt = 0;
          while (resultSet.next()) {
            cnt++;
          }
          assertEquals(expectedCount, cnt);
        }
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void tableAssertTestFail(String sql, String errMsg, String databaseName) {
    tableAssertTestFail(
        sql, errMsg, SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD, databaseName);
  }

  public static void tableAssertTestFail(
      String sql, String errMsg, String userName, String password, String databaseName) {
    try (Connection connection =
            EnvFactory.getEnv().getConnection(userName, password, BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("use " + databaseName);
      SQLException exception = assertQueryFails(statement, sql);
      Assert.assertTrue(exception.getMessage(), exception.getMessage().contains(errMsg));
    } catch (SQLException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains(errMsg));
    }
  }

  public static void tableAssertTestFail(
      String sql, String errMsg, String userName, String password) {
    try (Connection connection =
            EnvFactory.getEnv().getConnection(userName, password, BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      SQLException exception = assertQueryFails(statement, sql);
      Assert.assertTrue(exception.getMessage(), exception.getMessage().contains(errMsg));
    } catch (SQLException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains(errMsg));
    }
  }

  /** Executes a query expected to fail, consuming every result batch before accepting the error. */
  public static SQLException assertQueryFails(final Statement statement, final String sql) {
    return Assert.assertThrows(
        SQLException.class,
        () -> {
          try (final ResultSet resultSet = statement.executeQuery(sql)) {
            drainResultSet(resultSet);
          }
        });
  }

  /**
   * Reads to the end of the result set so the JDBC client fetches every result batch. A query can
   * return its initial rows successfully and report an execution error only when a later batch is
   * requested by {@link ResultSet#next()}.
   */
  public static void drainResultSet(final ResultSet resultSet) throws SQLException {
    while (resultSet.next()) {}
  }

  public static void resultSetEqualTest(
      String sql,
      String[] expectedHeader,
      String[] expectedRetArray,
      String userName,
      String password) {
    resultSetEqualTest(sql, expectedHeader, expectedRetArray, null, userName, password);
  }

  public static void resultSetEqualTest(
      String sql, String[] expectedHeader, String[] expectedRetArray, DateFormat df) {
    StringBuilder header = new StringBuilder();
    for (String s : expectedHeader) {
      header.append(s).append(",");
    }
    resultSetEqualTest(
        sql,
        header.toString(),
        expectedRetArray,
        df,
        SessionConfig.DEFAULT_USER,
        SessionConfig.DEFAULT_PASSWORD,
        TimeUnit.MILLISECONDS);
  }

  public static void resultSetEqualTest(
      String sql,
      String[] expectedHeader,
      String[] expectedRetArray,
      DateFormat df,
      TimeUnit currPrecision) {
    StringBuilder header = new StringBuilder();
    for (String s : expectedHeader) {
      header.append(s).append(",");
    }
    resultSetEqualTest(
        sql,
        header.toString(),
        expectedRetArray,
        df,
        SessionConfig.DEFAULT_USER,
        SessionConfig.DEFAULT_PASSWORD,
        currPrecision);
  }

  public static void resultSetEqualTest(
      String sql,
      String[] expectedHeader,
      String[] expectedRetArray,
      DateFormat df,
      String userName,
      String password) {
    StringBuilder header = new StringBuilder();
    for (String s : expectedHeader) {
      header.append(s).append(",");
    }
    resultSetEqualTest(
        sql, header.toString(), expectedRetArray, df, userName, password, TimeUnit.MILLISECONDS);
  }

  public static void resultSetEqualWithDescOrderTest(
      String sql, String[] expectedHeader, String[] expectedRetArray) {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {

      int cnt;
      try (ResultSet resultSet = statement.executeQuery(sql)) {
        ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
        for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
          assertEquals(expectedHeader[i - 1], resultSetMetaData.getColumnName(i));
        }

        cnt = 0;
        while (resultSet.next()) {
          StringBuilder builder = new StringBuilder();
          for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
            builder.append(resultSet.getString(expectedHeader[i - 1])).append(",");
          }
          assertEquals(expectedRetArray[cnt], builder.toString());
          cnt++;
        }
        Assert.assertEquals(expectedRetArray.length, cnt);
      }

      try (ResultSet resultSet = statement.executeQuery(sql + " order by time desc")) {
        ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
        for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
          assertEquals(expectedHeader[i - 1], resultSetMetaData.getColumnName(i));
        }

        cnt = expectedRetArray.length;
        while (resultSet.next()) {
          StringBuilder builder = new StringBuilder();
          for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
            builder.append(resultSet.getString(expectedHeader[i - 1])).append(",");
          }
          assertEquals(expectedRetArray[cnt - 1], builder.toString());
          cnt--;
        }
        Assert.assertEquals(0, cnt);
      }
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void assertTestFail(String sql, String errMsg) {
    assertTestFail(sql, errMsg, SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD);
  }

  public static void assertTestFail(String sql, String errMsg, String userName, String password) {
    assertTestFail(EnvFactory.getEnv(), sql, errMsg, userName, password);
  }

  public static void assertTestFail(
      BaseEnv env, String sql, String errMsg, String userName, String password) {
    try (Connection connection = env.getConnection(userName, password);
        Statement statement = connection.createStatement()) {
      SQLException exception = assertQueryFails(statement, sql);
      Assert.assertTrue(exception.getMessage(), exception.getMessage().contains(errMsg));
    } catch (SQLException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains(errMsg));
    }
  }

  public static void assertTableTestFail(
      final BaseEnv env,
      final String sql,
      final String errMsg,
      final String userName,
      final String password,
      final String db) {
    try (final Connection connection =
            env.getConnection(userName, password, BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      if (Objects.nonNull(db)) {
        statement.execute("use " + "\"" + db + "\"");
      }
      SQLException exception = assertQueryFails(statement, sql);
      Assert.assertTrue(exception.getMessage(), exception.getMessage().contains(errMsg));
    } catch (final SQLException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains(errMsg));
    }
  }

  public static void assertNonQueryTestFail(String sql, String errMsg) {
    assertNonQueryTestFail(sql, errMsg, SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD);
  }

  public static void assertTableNonQueryTestFail(String sql, String errMsg, String dbName) {
    assertTableNonQueryTestFail(
        sql, errMsg, SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD, dbName);
  }

  public static void assertNonQueryTestFail(
      String sql, String errMsg, String userName, String password) {
    assertNonQueryTestFail(EnvFactory.getEnv(), sql, errMsg, userName, password);
  }

  public static void assertTableNonQueryTestFail(
      String sql, String errMsg, String userName, String password) {
    assertTableNonQueryTestFail(EnvFactory.getEnv(), sql, errMsg, userName, password);
  }

  public static void assertNonQueryTestFail(Statement statement, String sql, String errMsg) {
    try {
      statement.execute(sql);
      fail("No exception!");
    } catch (SQLException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains(errMsg));
    }
  }

  public static void assertTableNonQueryTestFail(
      String sql, String errMsg, String userName, String password, String dbName) {
    assertTableNonQueryTestFail(EnvFactory.getEnv(), sql, errMsg, userName, password, dbName);
  }

  public static void assertNonQueryTestFail(
      BaseEnv env, String sql, String errMsg, String userName, String password) {
    try (Connection connection = env.getConnection(userName, password);
        Statement statement = connection.createStatement()) {
      statement.execute(sql);
      fail("No exception!");
    } catch (SQLException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains(errMsg));
    }
  }

  public static void assertTableNonQueryTestFail(
      BaseEnv env, String sql, String errMsg, String userName, String password) {
    try (Connection connection = env.getConnection(userName, password, BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute(sql);
      fail("No exception!");
    } catch (SQLException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains(errMsg));
    }
  }

  public static void assertTableNonQueryTestFail(
      BaseEnv env, String sql, String errMsg, String userName, String password, String db) {
    try (Connection connection = env.getConnection(userName, password, BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      if (Objects.nonNull(db)) {
        statement.execute("use " + "\"" + db + "\"");
      }
      statement.execute(sql);
      fail("No exception!");
    } catch (SQLException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains(errMsg));
    }
  }

  public static void assertResultSetSize(final ResultSet actualResultSet, final int size) {
    try {
      int count = 0;
      while (actualResultSet.next()) {
        ++count;
      }
      Assert.assertEquals(size, count);
    } catch (final Exception e) {
      e.printStackTrace();
      Assert.fail(String.valueOf(e));
    }
  }

  public static void assertResultSetEqual(
      ResultSet actualResultSet, String expectedHeader, String[] expectedRetArray) {
    assertResultSetEqual(
        actualResultSet, expectedHeader, expectedRetArray, null, TimeUnit.MILLISECONDS);
  }

  public static void assertResultSetEqual(
      final ResultSet actualResultSet,
      final String expectedHeader,
      final Collection<String> expectedResult,
      final boolean printResult) {
    if (expectedResult instanceof Set) {
      List<ResultSet> nodeResults = getNodeResultSets(actualResultSet);
      if (nodeResults.size() != 1 || nodeResults.get(0) != actualResultSet) {
        for (ResultSet nodeResult : nodeResults) {
          assertResultSetEqual(nodeResult, expectedHeader, expectedResult, printResult);
        }
        return;
      }
    }
    try {
      final ResultSetMetaData resultSetMetaData = actualResultSet.getMetaData();
      final StringBuilder header = new StringBuilder();
      for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
        header.append(resultSetMetaData.getColumnName(i)).append(",");
      }
      assertEquals(expectedHeader, header.toString());
      if (printResult) {
        System.out.println(header);
      }

      final Collection<String> actualRetSet =
          expectedResult instanceof Set ? new HashSet<>() : new ArrayList<>();

      int rowCount = 0;
      while (actualResultSet.next()) {
        if (printResult) {
          System.out.println("Row " + rowCount++);
        }
        StringBuilder builder = new StringBuilder();
        for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
          builder.append(actualResultSet.getString(i)).append(",");
          if (printResult) {
            System.out.println(
                "Column "
                    + i
                    + "("
                    + resultSetMetaData.getColumnName(i)
                    + ")"
                    + ": "
                    + actualResultSet.getString(i));
          }
        }
        actualRetSet.add(builder.toString());
        if (printResult) {
          System.out.println(builder);
        }
      }
      if (expectedResult instanceof Set) {
        assertStringSetEqual((Set<String>) expectedResult, (Set<String>) actualRetSet);
      } else {
        assertEquals(expectedResult, actualRetSet);
      }
    } catch (final Exception e) {
      e.printStackTrace();
      Assert.fail(String.valueOf(e));
    }
  }

  public static void assertResultSetEqual(
      final ResultSet actualResultSet,
      final String expectedHeader,
      final Collection<String> expectedResult) {
    assertResultSetEqual(actualResultSet, expectedHeader, expectedResult, false);
  }

  public static void assertResultSetEqual(
      ResultSet actualResultSet,
      String expectedHeader,
      Set<String> expectedRetSet,
      Consumer consumer) {
    assertResultSetEqual(actualResultSet, expectedHeader, expectedRetSet, false);
  }

  /**
   * Checks unordered rows on every node, preserving duplicate multiplicity.
   *
   * <p>The caller is responsible for ensuring that the query's final result has no ordering or
   * arbitrary slice semantics that require deterministic row order.
   */
  public static void assertResultSetEqualUnordered(
      ResultSet resultSet, String expectedHeader, List<String> expectedRows) throws SQLException {
    List<String> sortedExpected = new ArrayList<>(expectedRows);
    Collections.sort(sortedExpected);
    for (ResultSet nodeResult : getNodeResultSets(resultSet)) {
      ResultSetMetaData metadata = nodeResult.getMetaData();
      StringBuilder header = new StringBuilder();
      for (int i = 1; i <= metadata.getColumnCount(); i++) {
        header.append(metadata.getColumnName(i)).append(",");
      }
      assertEquals(expectedHeader, header.toString());
      List<String> actualRows = new ArrayList<>();
      while (nodeResult.next()) {
        StringBuilder row = new StringBuilder();
        for (int i = 1; i <= metadata.getColumnCount(); i++) {
          row.append(nodeResult.getString(i)).append(",");
        }
        actualRows.add(row.toString());
      }
      Collections.sort(actualRows);
      assertEquals(sortedExpected, actualRows);
    }
  }

  private static void assertStringSetEqual(
      final Set<String> expectedResult, final Set<String> actualResult) {
    if (expectedResult.equals(actualResult)) {
      return;
    }

    final List<String> missingRows = new ArrayList<>(expectedResult);
    missingRows.removeAll(actualResult);
    Collections.sort(missingRows);

    final List<String> unexpectedRows = new ArrayList<>(actualResult);
    unexpectedRows.removeAll(expectedResult);
    Collections.sort(unexpectedRows);

    final StringBuilder diff =
        new StringBuilder("Result set mismatch: expected ")
            .append(expectedResult.size())
            .append(" rows but got ")
            .append(actualResult.size())
            .append(" rows.");
    appendResultSetDiff(diff, "Missing rows", missingRows);
    appendResultSetDiff(diff, "Unexpected rows", unexpectedRows);
    fail(diff.toString());
  }

  private static void appendResultSetDiff(
      final StringBuilder diff, final String title, final List<String> rows) {
    diff.append(System.lineSeparator()).append(title).append(" (").append(rows.size()).append("):");
    if (rows.isEmpty()) {
      diff.append(" <none>");
      return;
    }

    final int displayedRowCount = Math.min(rows.size(), MAX_RESULT_SET_DIFF_ROWS);
    for (int i = 0; i < displayedRowCount; i++) {
      diff.append(System.lineSeparator()).append("  ").append(rows.get(i));
    }
    if (rows.size() > displayedRowCount) {
      diff.append(System.lineSeparator())
          .append("  ... and ")
          .append(rows.size() - displayedRowCount)
          .append(" more");
    }
  }

  public static void assertSingleResultSetEqual(
      ResultSet actualResultSet, Map<String, String> expectedHeaderWithResult) {
    try {
      ResultSetMetaData resultSetMetaData = actualResultSet.getMetaData();
      assertTrue(actualResultSet.next());
      Map<String, String> actualHeaderWithResult = new HashMap<>();
      for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
        actualHeaderWithResult.put(
            resultSetMetaData.getColumnName(i), actualResultSet.getString(i));
      }
      String expected = new TreeMap<>(expectedHeaderWithResult).toString();
      String actual = new TreeMap<>(actualHeaderWithResult).toString();
      LOGGER.info("[AssertSingleResultSetEqual] expected {}, actual {}", expected, actual);
      assertEquals(expected, actual);
      assertFalse(actualResultSet.next());
    } catch (Exception e) {
      e.printStackTrace();
      Assert.fail(String.valueOf(e));
    }
  }

  public static void assertResultSetEqual(
      ResultSet actualResultSet,
      String expectedHeader,
      String[] expectedRetArray,
      DateFormat df,
      TimeUnit currPrecision) {
    try {
      ResultSetMetaData resultSetMetaData = actualResultSet.getMetaData();
      StringBuilder header = new StringBuilder();
      for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
        header.append(resultSetMetaData.getColumnName(i)).append(",");
      }
      assertEquals(expectedHeader, header.toString());

      int cnt = 0;
      while (actualResultSet.next()) {
        StringBuilder builder = new StringBuilder();
        if (df != null) {
          builder
              .append(
                  df.format(
                      TimeUnit.MILLISECONDS.convert(
                          Long.parseLong(actualResultSet.getString(1)), currPrecision)))
              .append(",");
        } else {
          builder.append(actualResultSet.getString(1)).append(",");
        }
        for (int i = 2; i <= resultSetMetaData.getColumnCount(); i++) {
          builder.append(actualResultSet.getString(i)).append(",");
        }
        assertEquals(expectedRetArray[cnt], builder.toString());
        cnt++;
      }
      assertEquals(expectedRetArray.length, cnt);
    } catch (Exception e) {
      e.printStackTrace();
      Assert.fail(String.valueOf(e));
    }
  }

  public static void executeNonQuery(String sql) {
    executeNonQuery(sql, SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD);
  }

  public static void executeNonQuery(String sql, String userName, String password) {
    try (Connection connection = EnvFactory.getEnv().getConnection(userName, password);
        Statement statement = connection.createStatement()) {
      executeNonQueryAndWait(EnvFactory.getEnv(), statement, sql, TREE_SQL_DIALECT);
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void executeTableNonQuery(String sql, String userName, String password) {
    try (Connection connection =
            EnvFactory.getEnv().getConnection(userName, password, TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute(sql);
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static List<String> showDatabasesWithRetry(final Statement statement) throws SQLException {
    return withDatabaseQueryTimeout(
        statement,
        () -> {
          final List<String> databases = new ArrayList<>();
          await()
              .pollInSameThread()
              .pollDelay(0L, TimeUnit.MILLISECONDS)
              .pollInterval(100L, TimeUnit.MILLISECONDS)
              .atMost(DATABASE_RETRY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
              .ignoreExceptionsMatching(TestUtils::isRetryableDatabaseReadFailure)
              .until(
                  () -> {
                    databases.clear();
                    databases.addAll(readDatabases(statement));
                    return true;
                  });
          return databases;
        });
  }

  public static List<String> showUserDatabasesWithRetry(
      final Statement statement, final boolean tableModel) throws SQLException {
    final List<String> databases = new ArrayList<>();
    for (final String database : showDatabasesWithRetry(statement)) {
      if (!isSystemDatabase(database, tableModel)) {
        databases.add(database);
      }
    }
    return databases;
  }

  private static boolean isSystemDatabase(final String database, final boolean tableModel) {
    return database == null
        || (tableModel && "information_schema".equalsIgnoreCase(database))
        || InternalDatabaseUtils.isInternalDatabase(database);
  }

  /**
   * Clears a dedicated test cluster after its pipes are dropped. A receiver may still be loading a
   * TsFile and recreate a database, even after a successful deletion. Recheck the whole user
   * catalog and require it to stay empty across consecutive polls.
   */
  public static void cleanUserDatabases(final Statement statement, final boolean tableModel)
      throws SQLException {
    withDatabaseQueryTimeout(
        statement,
        () -> {
          await("empty " + (tableModel ? "table" : "tree") + " user database catalog")
              .pollInSameThread()
              .pollDelay(0L, TimeUnit.MILLISECONDS)
              .pollInterval(DATA_ASSERTION_POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
              .during(DATA_ASSERTION_POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
              .atMost(DATABASE_RETRY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
              .ignoreExceptionsMatching(TestUtils::isRetryableDatabaseReadFailure)
              .until(
                  () -> {
                    final List<String> databases = readDatabases(statement);
                    databases.removeIf(database -> isSystemDatabase(database, tableModel));
                    for (final String database : databases) {
                      deleteUserDatabase(statement, database, tableModel);
                    }
                    return databases;
                  },
                  List::isEmpty);
          return null;
        });
  }

  /**
   * Waits until asynchronous database deletion has removed every user database Region. SHOW
   * DATABASES can become empty before the ConfigNode finishes deleting the corresponding Regions.
   */
  public static void waitForUserDatabaseRegionsAbsent(
      final Statement statement, final boolean tableModel) throws SQLException {
    withDatabaseQueryTimeout(
        statement,
        () -> {
          await("remove " + (tableModel ? "table" : "tree") + " user database regions")
              .pollInSameThread()
              .pollDelay(0L, TimeUnit.MILLISECONDS)
              .pollInterval(DATA_ASSERTION_POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
              .atMost(DATABASE_RETRY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
              .ignoreExceptionsMatching(TestUtils::isRetryableDatabaseReadFailure)
              .until(() -> !hasUserDatabaseRegions(statement, tableModel));
          return null;
        });
  }

  private static boolean hasUserDatabaseRegions(final Statement statement, final boolean tableModel)
      throws SQLException {
    try (final ResultSet regions = statement.executeQuery("show regions")) {
      while (regions.next()) {
        if (!isSystemDatabase(regions.getString(ColumnHeaderConstant.DATABASE), tableModel)) {
          return true;
        }
      }
      return false;
    }
  }

  /** Waits until a restarted DataNode accepts a query and reports all of its Regions as Running. */
  public static void awaitDataNodeQueryable(final BaseEnv env, final DataNodeWrapper dataNode) {
    await("DataNode " + dataNode.getIpAndPortString() + " queryable")
        .pollInSameThread()
        .pollDelay(0L, TimeUnit.MILLISECONDS)
        .pollInterval(500L, TimeUnit.MILLISECONDS)
        .atMost(2, TimeUnit.MINUTES)
        .until(
            () -> {
              if (!dataNode.isAlive()) {
                return false;
              }
              try (final Connection connection = env.getConnection(dataNode);
                  final Statement statement = connection.createStatement();
                  final ResultSet regions = statement.executeQuery("show regions")) {
                while (regions.next()) {
                  if (dataNode.getIp().equals(regions.getString(ColumnHeaderConstant.RPC_ADDRESS))
                      && dataNode.getPort() == regions.getInt(ColumnHeaderConstant.RPC_PORT)
                      && !RegionStatus.Running.getStatus()
                          .equals(regions.getString(ColumnHeaderConstant.STATUS))) {
                    return false;
                  }
                }
                return true;
              } catch (final Exception ignored) {
                return false;
              }
            });
  }

  private static void deleteUserDatabase(
      final Statement statement, final String database, final boolean tableModel) {
    try {
      statement.execute(
          tableModel
              ? "DROP DATABASE IF EXISTS \"" + database.replace("\"", "\"\"") + "\""
              : "DELETE DATABASE " + quoteTreeDatabasePath(database));
    } catch (final SQLException e) {
      // Retry overlaps on the next catalog poll, within the same cleanup deadline.
      if (e.getErrorCode() == TSStatusCode.OVERLAP_WITH_EXISTING_TASK.getStatusCode()
          || (!tableModel && e.getErrorCode() == TSStatusCode.PATH_NOT_EXIST.getStatusCode())) {
        return;
      }
      // Only SHOW DATABASES can retry arbitrary SQL failures.
      throw new AssertionError("Failed to delete database " + database, e);
    }
  }

  public static void waitForDatabasesAbsent(
      final Statement statement, final Collection<String> databases) throws SQLException {
    if (databases.isEmpty()) {
      return;
    }
    withDatabaseQueryTimeout(
        statement,
        () -> {
          await()
              .pollInSameThread()
              .pollDelay(0L, TimeUnit.MILLISECONDS)
              .pollInterval(100L, TimeUnit.MILLISECONDS)
              .atMost(DATABASE_RETRY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
              .ignoreExceptionsMatching(TestUtils::isRetryableDatabaseReadFailure)
              .until(() -> Collections.disjoint(readDatabases(statement), databases));
          return null;
        });
  }

  private static boolean isRetryableDatabaseReadFailure(final Throwable failure) {
    // The query is fixed; cluster fan-out wraps transient per-node failures as SQLException.
    return failure instanceof SQLException
        || failure instanceof InconsistentDataException
        || failure instanceof ParallelRequestTimeoutException;
  }

  private static <T> T withDatabaseQueryTimeout(
      final Statement statement, final SqlSupplier<T> operation) throws SQLException {
    final int originalQueryTimeout = statement.getQueryTimeout();
    final int boundedQueryTimeout =
        originalQueryTimeout > 0
            ? Math.min(originalQueryTimeout, DATABASE_RETRY_TIMEOUT_SECONDS)
            : DATABASE_RETRY_TIMEOUT_SECONDS;
    Throwable operationFailure = null;
    try {
      statement.setQueryTimeout(boundedQueryTimeout);
      return operation.get();
    } catch (final SQLException | RuntimeException | Error e) {
      operationFailure = e;
      throw e;
    } finally {
      try {
        statement.setQueryTimeout(originalQueryTimeout);
      } catch (final SQLException e) {
        if (operationFailure == null) {
          throw e;
        }
        operationFailure.addSuppressed(e);
      }
    }
  }

  @FunctionalInterface
  private interface SqlSupplier<T> {
    T get() throws SQLException;
  }

  private static List<String> readDatabases(final Statement statement) throws SQLException {
    final List<String> databases = new ArrayList<>();
    try (final ResultSet result = statement.executeQuery("show databases")) {
      while (result.next()) {
        databases.add(result.getString(1));
      }
    }
    return databases;
  }

  public static void deleteDatabaseWithRetry(final Statement statement, final String database)
      throws SQLException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    final String databasePath = quoteTreeDatabasePath(database);
    while (true) {
      try {
        statement.execute("DELETE DATABASE " + databasePath);
        return;
      } catch (final SQLException e) {
        if (e.getErrorCode() == TSStatusCode.PATH_NOT_EXIST.getStatusCode()) {
          return;
        }
        if (e.getErrorCode() != TSStatusCode.OVERLAP_WITH_EXISTING_TASK.getStatusCode()
            || System.nanoTime() >= deadline) {
          throw e;
        }
      }
      try {
        Thread.sleep(100);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new SQLException(e);
      }
    }
  }

  static String quoteTreeDatabasePath(final String database) throws SQLException {
    final List<String> nodes = new ArrayList<>();
    int nodeStart = 0;
    boolean quoted = false;
    for (int i = 0; i < database.length(); i++) {
      final char current = database.charAt(i);
      if (current == '`') {
        if (quoted && i + 1 < database.length() && database.charAt(i + 1) == '`') {
          i++;
        } else {
          quoted = !quoted;
        }
      } else if (current == '.' && !quoted) {
        nodes.add(database.substring(nodeStart, i));
        nodeStart = i + 1;
      }
    }
    if (quoted) {
      throw new SQLException("Invalid tree database path: " + database);
    }
    nodes.add(database.substring(nodeStart));

    final StringBuilder quotedPath = new StringBuilder();
    for (int i = 0; i < nodes.size(); i++) {
      if (i > 0) {
        quotedPath.append('.');
      }
      final String node = nodes.get(i);
      if (node.isEmpty()) {
        throw new SQLException("Invalid tree database path: " + database);
      }
      if ("*".equals(node) || "**".equals(node)) {
        quotedPath.append(node);
        continue;
      }
      final boolean quotedNode = node.length() >= 2 && node.startsWith("`") && node.endsWith("`");
      if ((node.startsWith("`") || node.endsWith("`")) && !quotedNode) {
        throw new SQLException("Invalid tree database path: " + database);
      }
      final String unquotedNode =
          quotedNode ? node.substring(1, node.length() - 1).replace("``", "`") : node;
      if (unquotedNode.isEmpty() || (!quotedNode && unquotedNode.indexOf('`') >= 0)) {
        throw new SQLException("Invalid tree database path: " + database);
      }
      if (i == 0 && "root".equalsIgnoreCase(unquotedNode)) {
        quotedPath.append("root");
      } else {
        boolean canUseUnquotedNode = !quotedNode;
        if (canUseUnquotedNode) {
          try {
            PathUtils.checkAndReturnSingleMeasurement(unquotedNode);
          } catch (final IllegalPathException e) {
            canUseUnquotedNode = false;
          }
        }
        if (canUseUnquotedNode) {
          quotedPath.append(unquotedNode);
        } else {
          quotedPath.append('`').append(unquotedNode.replace("`", "``")).append('`');
        }
      }
    }
    return quotedPath.toString();
  }

  public static void dropDatabaseWithRetry(final Statement statement, final String database)
      throws SQLException {
    // Asynchronous DROP TABLE may still be running when a test starts database cleanup.
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    while (true) {
      try {
        statement.execute("DROP DATABASE IF EXISTS " + database);
        return;
      } catch (final SQLException e) {
        if (e.getErrorCode() != TSStatusCode.OVERLAP_WITH_EXISTING_TASK.getStatusCode()
            || System.nanoTime() >= deadline) {
          throw e;
        }
      }
      try {
        Thread.sleep(100);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new SQLException(e);
      }
    }
  }

  public static void executeNonQueryWithRetry(final BaseEnv env, final String sql) {
    executeNonQueryWithRetry(env, sql, SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD);
  }

  public static void executeNonQueryWithRetry(
      final BaseEnv env, final String sql, final String userName, final String password) {
    executeNonQueryWithRetry(env, sql, userName, password, null, TREE_SQL_DIALECT);
  }

  public static void executeNonQueryWithRetry(
      final BaseEnv env,
      final String sql,
      final String userName,
      final String password,
      final String database,
      final String sqlDialect) {
    executeNonQueriesWithRetry(
        env, Collections.singletonList(sql), userName, password, database, sqlDialect);
  }

  public static void executeNonQueriesWithRetry(
      final BaseEnv env, final List<String> sqlList, final String userName, final String password) {
    executeNonQueriesWithRetry(env, sqlList, userName, password, "", TREE_SQL_DIALECT);
  }

  public static void executeNonQueriesWithRetry(
      final BaseEnv env,
      final List<String> sqlList,
      final String userName,
      final String password,
      final String database,
      final String sqlDialect) {
    int lastIndex = 0;
    for (int retryCountLeft = 10; retryCountLeft >= 0; retryCountLeft--) {
      try (final Connection connection =
              env.getConnection(
                  userName,
                  password,
                  BaseEnv.TABLE_SQL_DIALECT.equals(sqlDialect)
                      ? BaseEnv.TABLE_SQL_DIALECT
                      : TREE_SQL_DIALECT);
          final Statement statement = connection.createStatement()) {
        if (BaseEnv.TABLE_SQL_DIALECT.equals(sqlDialect) && database != null) {
          statement.execute("use " + database);
        }
        for (int i = lastIndex; i < sqlList.size(); ++i) {
          lastIndex = i;
          executeNonQueryAndWait(env, statement, sqlList.get(i), sqlDialect);
        }
        return;
      } catch (final SQLException e) {
        if (retryCountLeft > 0) {
          try {
            Thread.sleep(10000);
          } catch (InterruptedException ignored) {
          }
        } else {
          e.printStackTrace();
          fail(e.getMessage());
        }
      }
    }
  }

  public static void executeNonQuery(final BaseEnv env, final String sql) {
    executeNonQuery(env, sql, SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD, null);
  }

  public static void executeNonQuery(
      final BaseEnv env, final String sql, final Connection defaultConnection) {
    executeNonQuery(
        env, sql, SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD, defaultConnection);
  }

  public static void executeNonQuery(
      final String dataBaseName, final String sqlDialect, final BaseEnv env, final String sql) {
    executeNonQuery(
        env,
        sql,
        SessionConfig.DEFAULT_USER,
        SessionConfig.DEFAULT_PASSWORD,
        dataBaseName,
        sqlDialect,
        null);
  }

  public static void executeNonQuery(
      String dataBaseName,
      String sqlDialect,
      BaseEnv env,
      String sql,
      Connection defaultConnection) {
    executeNonQuery(
        env,
        sql,
        SessionConfig.DEFAULT_USER,
        SessionConfig.DEFAULT_PASSWORD,
        dataBaseName,
        sqlDialect,
        defaultConnection);
  }

  public static void executeNonQuery(
      BaseEnv env, String sql, String userName, String password, Connection defaultConnection) {
    executeNonQueries(env, Collections.singletonList(sql), userName, password, defaultConnection);
  }

  public static void executeNonQuery(
      BaseEnv env,
      String sql,
      String userName,
      String password,
      String dataBaseName,
      String sqlDialect,
      Connection defaultConnection) {
    executeNonQueries(
        env,
        Collections.singletonList(sql),
        userName,
        password,
        dataBaseName,
        sqlDialect,
        defaultConnection);
  }

  public static void executeNonQueries(BaseEnv env, List<String> sqlList) {
    executeNonQueries(
        env,
        sqlList,
        SessionConfig.DEFAULT_USER,
        SessionConfig.DEFAULT_PASSWORD,
        null,
        TREE_SQL_DIALECT,
        null);
  }

  public static void executeNonQueries(BaseEnv env, List<String> sqlList, String sqlDialect) {
    executeNonQueries(
        env,
        sqlList,
        SessionConfig.DEFAULT_USER,
        SessionConfig.DEFAULT_PASSWORD,
        null,
        sqlDialect,
        null);
  }

  public static void executeNonQueries(
      String dataBase,
      String sqlDialect,
      BaseEnv env,
      List<String> sqlList,
      Connection defaultConnection) {
    executeNonQueries(
        env,
        sqlList,
        SessionConfig.DEFAULT_USER,
        SessionConfig.DEFAULT_PASSWORD,
        dataBase,
        sqlDialect,
        defaultConnection);
  }

  // This method will not throw failure given that a failure is encountered.
  // Instead, it returns a flag to indicate the result of the execution.
  public static void executeNonQueries(
      BaseEnv env,
      List<String> sqlList,
      String userName,
      String password,
      Connection defaultConnection) {
    executeNonQueries(env, sqlList, userName, password, null, TREE_SQL_DIALECT, defaultConnection);
  }

  public static void executeNonQueries(
      BaseEnv env,
      List<String> sqlList,
      String userName,
      String password,
      String dataBase,
      String sqlDialect,
      Connection defaultConnection) {
    int lastIndex = 0;
    Connection localConnection = null;
    Connection connectionToUse = defaultConnection;
    Statement statement = null;
    try {
      // create a new connection if default is not provided or the previous is broken
      if (connectionToUse == null) {
        localConnection =
            env.getConnection(
                userName,
                password,
                BaseEnv.TABLE_SQL_DIALECT.equals(sqlDialect)
                    ? BaseEnv.TABLE_SQL_DIALECT
                    : TREE_SQL_DIALECT);
        connectionToUse = localConnection;
      }
      statement = connectionToUse.createStatement();
      if (BaseEnv.TABLE_SQL_DIALECT.equals(sqlDialect) && dataBase != null) {
        statement.execute("use " + dataBase);
      }
      for (int i = lastIndex; i < sqlList.size(); ++i) {
        executeNonQueryAndWait(env, statement, sqlList.get(i), sqlDialect);
      }
    } catch (SQLException e) {
      throw new RuntimeException(e);
    } finally {
      closeNonQueryResources(statement, localConnection);
    }
  }

  public static boolean tryExecuteNonQuery(BaseEnv env, String sql) {
    return tryExecuteNonQuery(env, sql, null);
  }

  public static boolean tryExecuteNonQuery(BaseEnv env, String sql, Connection defaultConnection) {
    return tryExecuteNonQuery(
        env, sql, SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD, defaultConnection);
  }

  public static boolean tryExecuteNonQuery(
      BaseEnv env, String sql, String userName, String password, Connection defaultConnection) {
    return tryExecuteNonQueriesWithRetry(
        env, Collections.singletonList(sql), userName, password, defaultConnection);
  }

  public static boolean tryExecuteNonQueriesWithRetry(BaseEnv env, List<String> sqlList) {
    return tryExecuteNonQueriesWithRetry(
        env, sqlList, SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD, null);
  }

  public static boolean tryExecuteNonQueriesWithRetry(
      BaseEnv env,
      List<String> sqlList,
      String userName,
      String password,
      Connection defaultConnection) {
    return tryExecuteNonQueriesWithRetry(
        env, sqlList, userName, password, null, TREE_SQL_DIALECT, defaultConnection);
  }

  public static boolean tryExecuteNonQueriesWithRetry(
      BaseEnv env,
      List<String> sqlList,
      String userName,
      String password,
      String dataBase,
      String sqlDialect,
      Connection defaultConnection) {
    int lastIndex = 0;
    Connection localConnection = null;
    Connection connectionToUse = defaultConnection;
    Statement statement = null;
    for (int retryCountLeft = 10; retryCountLeft >= 0; retryCountLeft--) {
      try {
        // create a new connection if default is not provided or the previous is broken
        if (connectionToUse == null) {
          localConnection =
              env.getConnection(
                  userName,
                  password,
                  BaseEnv.TABLE_SQL_DIALECT.equals(sqlDialect)
                      ? BaseEnv.TABLE_SQL_DIALECT
                      : TREE_SQL_DIALECT);
          connectionToUse = localConnection;
        }
        if (statement == null) {
          statement = connectionToUse.createStatement();
        }
        if (BaseEnv.TABLE_SQL_DIALECT.equals(sqlDialect) && dataBase != null) {
          statement.execute("use " + dataBase);
        }
        for (int i = lastIndex; i < sqlList.size(); ++i) {
          lastIndex = i;
          executeNonQueryAndWait(env, statement, sqlList.get(i), sqlDialect);
        }
        return true;
      } catch (SQLException e) {
        closeNonQueryResources(statement, localConnection);
        statement = null;
        localConnection = null;
        connectionToUse = null;

        if (retryCountLeft > 0) {
          try {
            Thread.sleep(10000);
          } catch (InterruptedException ignored) {
          }
        } else {
          e.printStackTrace();
          return false;
        }
      } finally {
        closeNonQueryResources(statement, localConnection);
      }
    }
    return false;
  }

  private static void closeNonQueryResources(Statement statement, Connection localConnection) {
    if (statement != null) {
      try {
        statement.close();
      } catch (Exception ignored) {
        // ignore
      }
    }
    // Caller-provided connections are never passed as localConnection.
    if (localConnection != null) {
      try {
        localConnection.close();
      } catch (SQLException ignored) {
        // ignore
      }
    }
  }

  public static void executeNonQueryOnSpecifiedDataNodeWithRetry(
      BaseEnv env, DataNodeWrapper wrapper, String sql) {
    for (int retryCountLeft = 10; retryCountLeft >= 0; retryCountLeft--) {
      try (Connection connection = env.getWriteOnlyConnectionWithSpecifiedDataNode(wrapper);
          Statement statement = connection.createStatement()) {
        statement.execute(sql);
        break;
      } catch (SQLException e) {
        if (retryCountLeft > 0) {
          try {
            Thread.sleep(10000);
          } catch (InterruptedException ignored) {
          }
        } else {
          e.printStackTrace();
          fail(e.getMessage());
        }
      }
    }
  }

  // This method will not throw failure given that a failure is encountered.
  // Instead, it returns a flag to indicate the result of the execution.
  public static boolean tryExecuteNonQueryOnSpecifiedDataNodeWithRetry(
      BaseEnv env, DataNodeWrapper wrapper, String sql) {
    return tryExecuteNonQueriesOnSpecifiedDataNodeWithRetry(
        env, wrapper, Collections.singletonList(sql));
  }

  public static boolean tryExecuteNonQueriesOnSpecifiedDataNodeWithRetry(
      BaseEnv env, DataNodeWrapper wrapper, List<String> sqlList) {
    int lastIndex = 0;
    for (int retryCountLeft = 10; retryCountLeft >= 0; retryCountLeft--) {
      try (Connection connection = env.getWriteOnlyConnectionWithSpecifiedDataNode(wrapper);
          Statement statement = connection.createStatement()) {
        for (int i = lastIndex; i < sqlList.size(); ++i) {
          statement.execute(sqlList.get(i));
          lastIndex = i;
        }
        return true;
      } catch (SQLException e) {
        if (retryCountLeft > 0) {
          try {
            Thread.sleep(10000);
          } catch (InterruptedException ignored) {
          }
        } else {
          e.printStackTrace();
          return false;
        }
      }
    }
    return false;
  }

  public static boolean tryExecuteNonQueriesOnSpecifiedDataNodeWithRetry(
      BaseEnv env,
      DataNodeWrapper wrapper,
      List<String> sqlList,
      String dataBase,
      String sqlDialect) {
    int lastIndex = 0;
    for (int retryCountLeft = 10; retryCountLeft >= 0; retryCountLeft--) {
      try (Connection connection =
              env.getWriteOnlyConnectionWithSpecifiedDataNode(wrapper, sqlDialect);
          Statement statement = connection.createStatement()) {

        if (BaseEnv.TABLE_SQL_DIALECT.equals(sqlDialect) && dataBase != null) {
          statement.execute("use " + dataBase);
        }

        for (int i = lastIndex; i < sqlList.size(); ++i) {
          statement.execute(sqlList.get(i));
          lastIndex = i;
        }
        return true;
      } catch (SQLException e) {
        if (retryCountLeft > 0) {
          try {
            Thread.sleep(10000);
          } catch (InterruptedException ignored) {
          }
        } else {
          e.printStackTrace();
          return false;
        }
      }
    }
    return false;
  }

  public static void executeQuery(String sql) {
    executeQuery(sql, SessionConfig.DEFAULT_USER, SessionConfig.DEFAULT_PASSWORD);
  }

  public static void executeQuery(String sql, String userName, String password) {
    try (Connection connection = EnvFactory.getEnv().getConnection(userName, password);
        Statement statement = connection.createStatement()) {
      statement.executeQuery(sql);
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void executeTableQuery(String sql, String userName, String password) {
    try (Connection connection =
            EnvFactory.getEnv().getConnection(userName, password, TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.executeQuery(sql);
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void executeQueryWithRetry(
      final BaseEnv env, final String sql, final String userName, final String password) {
    executeQueryWithRetry(env, sql, userName, password, null, TREE_SQL_DIALECT);
  }

  public static void executeQueryWithRetry(
      final BaseEnv env,
      final String sql,
      final String userName,
      final String password,
      final String database,
      final String sqlDialect) {
    executeQueriesWithRetry(
        env, Collections.singletonList(sql), userName, password, database, sqlDialect);
  }

  public static void executeQueriesWithRetry(
      final BaseEnv env,
      final List<String> sqlList,
      final String userName,
      final String password,
      final String database,
      final String sqlDialect) {
    int lastIndex = 0;
    for (int retryCountLeft = 10; retryCountLeft >= 0; retryCountLeft--) {
      try (final Connection connection =
              env.getConnection(
                  userName,
                  password,
                  BaseEnv.TABLE_SQL_DIALECT.equals(sqlDialect)
                      ? BaseEnv.TABLE_SQL_DIALECT
                      : TREE_SQL_DIALECT);
          final Statement statement = connection.createStatement()) {
        if (BaseEnv.TABLE_SQL_DIALECT.equals(sqlDialect) && database != null) {
          statement.execute("use " + database);
        }
        for (int i = lastIndex; i < sqlList.size(); ++i) {
          lastIndex = i;
          statement.executeQuery(sqlList.get(i));
        }
        return;
      } catch (final SQLException e) {
        if (retryCountLeft > 0) {
          try {
            Thread.sleep(10000);
          } catch (InterruptedException ignored) {
          }
        } else {
          e.printStackTrace();
          fail(e.getMessage());
        }
      }
    }
  }

  public static ResultSet executeQueryWithRetry(Statement statement, String sql) {
    for (int retryCountLeft = 10; retryCountLeft >= 0; retryCountLeft--) {
      try {
        return statement.executeQuery(sql);
      } catch (SQLException e) {
        if (retryCountLeft > 0) {
          try {
            Thread.sleep(10000);
          } catch (InterruptedException ignored) {
          }
        } else {
          e.printStackTrace();
          fail(e.getMessage());
        }
      }
    }
    return null;
  }

  public static void assertResultSetEqual(
      SessionDataSet actualResultSet,
      List<String> expectedColumnNames,
      String[] expectedRetArray,
      boolean ignoreTimeStamp) {
    try {
      List<String> actualColumnNames = actualResultSet.getColumnNames();
      if (ignoreTimeStamp) {
        assertEquals(expectedColumnNames, actualColumnNames);
      } else {
        assertEquals(TIMESTAMP_STR, actualColumnNames.get(0));
        assertEquals(expectedColumnNames, actualColumnNames.subList(1, actualColumnNames.size()));
      }

      int count = 0;
      while (actualResultSet.hasNext()) {
        RowRecord rowRecord = actualResultSet.next();
        assertEquals(expectedRetArray[count++], rowRecord.toString().replace('\t', ','));
      }
      assertEquals(expectedRetArray.length, count);
    } catch (IoTDBConnectionException | StatementExecutionException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void assertResultSetEqual(
      SessionDataSet actualResultSet,
      List<String> expectedColumnNames,
      Set<String> expectedRetSet,
      boolean ignoreTimeStamp) {
    final Set<String> copiedSet = new HashSet<>(expectedRetSet);
    try {
      List<String> actualColumnNames = actualResultSet.getColumnNames();
      if (ignoreTimeStamp) {
        assertEquals(expectedColumnNames, actualColumnNames);
      } else {
        assertEquals(TIMESTAMP_STR, actualColumnNames.get(0));
        assertEquals(expectedColumnNames, actualColumnNames.subList(1, actualColumnNames.size()));
      }

      while (actualResultSet.hasNext()) {
        RowRecord rowRecord = actualResultSet.next();
        assertTrue(copiedSet.remove(rowRecord.toString().replace('\t', ',')));
      }
      assertEquals(0, copiedSet.size());
    } catch (IoTDBConnectionException | StatementExecutionException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void createUser(String userName, String password) {
    createUser(EnvFactory.getEnv(), userName, password);
  }

  public static void createUser(BaseEnv env, String userName, String password) {
    try (Connection connection = env.getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(String.format("create user %s '%s'", userName, password));
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void grantUserSystemPrivileges(String userName, PrivilegeType privilegeType) {
    grantUserSystemPrivileges(EnvFactory.getEnv(), userName, privilegeType);
  }

  public static void grantUserSystemPrivileges(
      BaseEnv env, String userName, PrivilegeType privilegeType) {
    try (Connection connection = env.getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(String.format("grant %s on root.** to user %s", privilegeType, userName));
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void grantUserSeriesPrivilege(
      String userName, PrivilegeType privilegeType, String path) {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(String.format("grant %s on %s to user %s", privilegeType, path, userName));
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void revokeUserSeriesPrivilege(
      String userName, PrivilegeType privilegeType, String path) {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(
          String.format("revoke %s on %s from user %s", privilegeType, path, userName));
    } catch (SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  public static void restartCluster(BaseEnv env) {
    restartCluster(env, (phase, duration) -> {});
  }

  public static void restartCluster(BaseEnv env, final BiConsumer<String, Duration> phaseProbe) {
    final long restartStartedNanos = System.nanoTime();
    long phaseStartedNanos = restartStartedNanos;
    // Node wrappers wait up to 30 seconds per process. Stop and start nodes in each phase together
    // so a cluster restart is bounded by the slowest node instead of the sum of all node waits.
    runConcurrently(env.getDataNodeWrapperList().stream().map(node -> (Runnable) node::stop));
    phaseStartedNanos = logRestartPhase("stop DataNodes", phaseStartedNanos, phaseProbe);
    runConcurrently(env.getConfigNodeWrapperList().stream().map(node -> (Runnable) node::stop));
    phaseStartedNanos = logRestartPhase("stop ConfigNodes", phaseStartedNanos, phaseProbe);
    runConcurrently(env.getConfigNodeWrapperList().stream().map(node -> (Runnable) node::start));
    phaseStartedNanos = logRestartPhase("start ConfigNodes", phaseStartedNanos, phaseProbe);
    runConcurrently(env.getDataNodeWrapperList().stream().map(node -> (Runnable) node::start));
    phaseStartedNanos = logRestartPhase("start DataNodes", phaseStartedNanos, phaseProbe);
    ((AbstractEnv) env).checkClusterStatusWithoutUnknown();
    awaitAllRegionsRunning(env);
    logRestartPhase("await cluster readiness", phaseStartedNanos, phaseProbe);
    logRestartPhase("total", restartStartedNanos, phaseProbe);
  }

  /**
   * Waits until every Region listed by SHOW REGIONS is Running. Right after a restart the
   * RegionGroups stay Disabled until their Regions report Running, and writes issued in that window
   * are rejected with NO_AVAILABLE_REGION_GROUP.
   */
  public static void awaitAllRegionsRunning(final BaseEnv env) {
    await()
        .pollInSameThread()
        .pollDelay(0L, TimeUnit.MILLISECONDS)
        .pollInterval(100L, TimeUnit.MILLISECONDS)
        .atMost(2, TimeUnit.MINUTES)
        .ignoreExceptions()
        .untilAsserted(
            () -> {
              // SHOW REGIONS only lists the Databases of the dialect of the connection.
              assertAllRegionsRunning(env, false);
              assertAllRegionsRunning(env, true);
            });
  }

  /**
   * Waits until every Region of a database is Running when the database exists. Some IoTDB editions
   * do not create the audit database even when audit logging is enabled.
   */
  public static void awaitDatabaseRegionsRunningIfExists(
      final BaseEnv env, final String database, final boolean tableModel) throws SQLException {
    final String showDatabasesQuery = tableModel ? "show databases" : "show databases " + database;
    boolean databaseExists = false;
    try (final Connection connection = tableModel ? env.getTableConnection() : env.getConnection();
        final Statement statement = connection.createStatement();
        final ResultSet databases = statement.executeQuery(showDatabasesQuery)) {
      while (databases.next()) {
        if (database.equalsIgnoreCase(databases.getString(ColumnHeaderConstant.DATABASE))) {
          databaseExists = true;
          break;
        }
      }
    }

    if (!databaseExists) {
      return;
    }
    awaitDatabaseRegionsRunning(env, database, tableModel);
  }

  /** Waits until a database has at least one Region and every one of its Regions is Running. */
  private static void awaitDatabaseRegionsRunning(
      final BaseEnv env, final String database, final boolean tableModel) {
    await("regions of database " + database + " running")
        .pollInSameThread()
        .pollDelay(0L, TimeUnit.MILLISECONDS)
        .pollInterval(100L, TimeUnit.MILLISECONDS)
        .atMost(2, TimeUnit.MINUTES)
        .ignoreExceptions()
        .untilAsserted(
            () -> {
              boolean databaseRegionFound = false;
              try (final Connection connection =
                      tableModel ? env.getTableConnection() : env.getConnection();
                  final Statement statement = connection.createStatement();
                  final ResultSet regions = statement.executeQuery("show regions")) {
                while (regions.next()) {
                  if (database.equalsIgnoreCase(regions.getString(ColumnHeaderConstant.DATABASE))) {
                    databaseRegionFound = true;
                    Assert.assertEquals(
                        "Region "
                            + regions.getInt(ColumnHeaderConstant.REGION_ID)
                            + " of database "
                            + database
                            + " is not ready",
                        RegionStatus.Running.getStatus(),
                        regions.getString(ColumnHeaderConstant.STATUS));
                  }
                }
              }
              Assert.assertTrue("No regions found for database " + database, databaseRegionFound);
            });
  }

  private static void assertAllRegionsRunning(final BaseEnv env, final boolean tableModel)
      throws SQLException {
    try (final Connection connection = tableModel ? env.getTableConnection() : env.getConnection();
        final Statement statement = connection.createStatement();
        final ResultSet regions = statement.executeQuery("show regions")) {
      while (regions.next()) {
        Assert.assertEquals(
            "Region "
                + regions.getInt(ColumnHeaderConstant.REGION_ID)
                + " of database "
                + regions.getString(ColumnHeaderConstant.DATABASE)
                + " is not ready",
            RegionStatus.Running.getStatus(),
            regions.getString(ColumnHeaderConstant.STATUS));
      }
    }
  }

  private static long logRestartPhase(
      final String phase,
      final long phaseStartedNanos,
      final BiConsumer<String, Duration> phaseProbe) {
    final long phaseEndedNanos = System.nanoTime();
    phaseProbe.accept(phase, Duration.ofNanos(phaseEndedNanos - phaseStartedNanos));
    return phaseEndedNanos;
  }

  private static void runConcurrently(final Stream<Runnable> actions) {
    CompletableFuture.allOf(
            actions.map(CompletableFuture::runAsync).toArray(CompletableFuture[]::new))
        .join();
  }

  public static void assertDataEventuallyOnEnv(
      BaseEnv env, String sql, String expectedHeader, Set<String> expectedResSet) {
    assertDataEventuallyOnEnv(env, sql, expectedHeader, expectedResSet, 600);
  }

  public static void assertDataEventuallyOnEnv(
      final BaseEnv env,
      final String sql,
      final String expectedHeader,
      final Set<String> expectedResSet,
      final Consumer<String> handleFailure) {
    assertDataEventuallyOnEnv(env, sql, expectedHeader, expectedResSet, 600, handleFailure);
  }

  public static void assertDataEventuallyOnEnv(
      BaseEnv env,
      String sql,
      String expectedHeader,
      Set<String> expectedResSet,
      long timeoutSeconds) {
    final long startTime = System.currentTimeMillis();
    final boolean[] flushed = {false};
    try (Connection connection = env.getConnection();
        Statement statement = connection.createStatement()) {
      // Keep retrying if there are execution failures
      await()
          .pollInSameThread()
          .pollDelay(0L, TimeUnit.SECONDS)
          .pollInterval(DATA_ASSERTION_POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
          .atMost(timeoutSeconds, TimeUnit.SECONDS)
          .untilAsserted(
              () -> {
                try {
                  // For IoTV2 batch mode, the pipe receiver may need to flush because the replica
                  // sync requires tsFile to process. We flush in the middle of assertion because we
                  // don't know when the data reaches the receiver in general cases
                  if (!flushed[0]
                      && isHalfTimeoutElapsed(
                          System.currentTimeMillis() - startTime, timeoutSeconds)) {
                    flushed[0] = true;
                    statement.execute("flush");
                  }
                  TestUtils.assertResultSetEqual(
                      executeQueryWithRetry(statement, sql), expectedHeader, expectedResSet);
                } catch (Exception e) {
                  Assert.fail();
                }
              });
    } catch (Exception e) {
      e.printStackTrace();
      fail();
    }
  }

  public static void assertDataEventuallyOnEnv(
      BaseEnv env,
      DataNodeWrapper dataNodeWrapper,
      String sql,
      String expectedHeader,
      Set<String> expectedResSet,
      long timeoutSeconds) {
    try (Connection connection =
            env.getConnection(
                dataNodeWrapper,
                SessionConfig.DEFAULT_USER,
                SessionConfig.DEFAULT_PASSWORD,
                TREE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      // Keep retrying if there are execution failures
      await()
          .pollInSameThread()
          .pollDelay(0L, TimeUnit.SECONDS)
          .pollInterval(DATA_ASSERTION_POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
          .atMost(timeoutSeconds, TimeUnit.SECONDS)
          .untilAsserted(
              () -> {
                try {
                  TestUtils.assertResultSetEqual(
                      executeQueryWithRetry(statement, sql), expectedHeader, expectedResSet);
                } catch (Exception e) {
                  Assert.fail();
                }
              });
    } catch (Exception e) {
      e.printStackTrace();
      fail();
    }
  }

  public static void assertDataSizeEventuallyOnEnv(
      final BaseEnv env, final String sql, final int size, final String databaseName) {
    assertDataSizeEventuallyOnEnv(env, sql, size, 600, databaseName);
  }

  public static void assertDataSizeEventuallyOnEnv(
      final BaseEnv env,
      final String sql,
      final int size,
      final long timeoutSeconds,
      final String dataBaseName) {
    final long startTime = System.currentTimeMillis();
    final boolean[] flushed = {false};
    try (final Connection connection = env.getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      // Keep retrying if there are execution failures
      await()
          .pollInSameThread()
          .pollDelay(0L, TimeUnit.SECONDS)
          .pollInterval(DATA_ASSERTION_POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
          .atMost(timeoutSeconds, TimeUnit.SECONDS)
          .untilAsserted(
              () -> {
                try {
                  if (dataBaseName != null) {
                    statement.execute("use " + dataBaseName);
                  }
                  // For IoTV2 batch mode, the pipe receiver may need to flush because the replica
                  // sync requires tsFile to process. We flush in the middle of assertion because we
                  // don't know when the data reaches the receiver in general cases
                  if (!flushed[0]
                      && isHalfTimeoutElapsed(
                          System.currentTimeMillis() - startTime, timeoutSeconds)) {
                    flushed[0] = true;
                    statement.execute("flush");
                  }
                  if (sql != null && !sql.isEmpty()) {
                    TestUtils.assertResultSetSize(executeQueryWithRetry(statement, sql), size);
                  }
                } catch (final Exception e) {
                  Assert.fail(e.getMessage());
                }
              });
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }

  public static void assertDataEventuallyOnEnv(
      final BaseEnv env,
      final String sql,
      final String expectedHeader,
      final Set<String> expectedResSet,
      final long timeoutSeconds,
      final Consumer<String> handleFailure) {
    final long startTime = System.currentTimeMillis();
    final boolean[] flushed = {false};
    try (Connection connection = env.getConnection();
        Statement statement = connection.createStatement()) {
      // Keep retrying if there are execution failures
      await()
          .pollInSameThread()
          .pollDelay(0L, TimeUnit.SECONDS)
          .pollInterval(DATA_ASSERTION_POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
          .atMost(timeoutSeconds, TimeUnit.SECONDS)
          .untilAsserted(
              () -> {
                try {
                  // For IoTV2 batch mode, the pipe receiver may need to flush because the replica
                  // sync requires tsFile to process. We flush in the middle of assertion because we
                  // don't know when the data reaches the receiver in general cases
                  if (!flushed[0]
                      && isHalfTimeoutElapsed(
                          System.currentTimeMillis() - startTime, timeoutSeconds)) {
                    flushed[0] = true;
                    statement.execute("flush");
                  }
                  TestUtils.assertResultSetEqual(
                      executeQueryWithRetry(statement, sql), expectedHeader, expectedResSet);
                } catch (Exception e) {
                  if (handleFailure != null) {
                    handleFailure.accept(e.getMessage());
                  }
                  Assert.fail();
                } catch (Error e) {
                  if (handleFailure != null) {
                    handleFailure.accept(e.getMessage());
                  }
                  throw e;
                }
              });
    } catch (Exception e) {
      e.printStackTrace();
      fail();
    }
  }

  public static void assertDataEventuallyOnEnv(
      final BaseEnv env,
      final String sql,
      final String expectedHeader,
      final Set<String> expectedResSet,
      final String dataBaseName) {
    assertDataEventuallyOnEnv(env, sql, expectedHeader, expectedResSet, 600, dataBaseName, null);
  }

  public static void assertDataEventuallyOnEnv(
      final BaseEnv env,
      final String sql,
      final String expectedHeader,
      final Set<String> expectedResSet,
      final String dataBaseName,
      final Consumer<String> handleFailure) {
    assertDataEventuallyOnEnv(
        env, sql, expectedHeader, expectedResSet, 600, dataBaseName, handleFailure);
  }

  public static void assertDataEventuallyOnEnv(
      final BaseEnv env,
      final DataNodeWrapper dataNodeWrapper,
      final String sql,
      final String expectedHeader,
      final Set<String> expectedResSet,
      final String dataBaseName) {
    assertDataEventuallyOnEnv(
        env, dataNodeWrapper, sql, expectedHeader, expectedResSet, 600, dataBaseName, null);
  }

  public static void assertDataEventuallyOnEnv(
      final BaseEnv env,
      final String sql,
      final String expectedHeader,
      final Set<String> expectedResSet,
      final long timeoutSeconds,
      final String databaseName,
      final Consumer<String> handleFailure) {
    final long startTime = System.currentTimeMillis();
    final boolean[] flushed = {false};
    try (Connection connection = env.getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      // Keep retrying if there are execution failures
      await()
          .pollInSameThread()
          .pollDelay(0L, TimeUnit.SECONDS)
          .pollInterval(DATA_ASSERTION_POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
          .atMost(timeoutSeconds, TimeUnit.SECONDS)
          .untilAsserted(
              () -> {
                try {
                  if (databaseName != null) {
                    statement.execute("use " + databaseName);
                  }
                  // For IoTV2 batch mode, the pipe receiver may need to flush because the replica
                  // sync requires tsFile to process. We flush in the middle of assertion because we
                  // don't know when the data reaches the receiver in general cases
                  if (!flushed[0]
                      && isHalfTimeoutElapsed(
                          System.currentTimeMillis() - startTime, timeoutSeconds)) {
                    flushed[0] = true;
                    statement.execute("flush");
                  }
                  if (sql != null && !sql.isEmpty()) {
                    TestUtils.assertResultSetEqual(
                        executeQueryWithRetry(statement, sql), expectedHeader, expectedResSet);
                  }
                } catch (Exception e) {
                  if (handleFailure != null) {
                    handleFailure.accept(e.getMessage());
                  }
                  Assert.fail();
                } catch (Error e) {
                  if (handleFailure != null) {
                    handleFailure.accept(e.getMessage());
                  }
                  throw e;
                }
              });
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }

  /** Asserts that a query keeps failing with an SQLException throughout the observation period. */
  public static void assertAlwaysFail(final BaseEnv env, final String sql) {
    assertAlwaysFail(env, sql, 10);
  }

  public static void assertAlwaysFail(
      final BaseEnv env, final String sql, final long consistentSeconds) {
    try (final Connection connection = env.getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      assertAlways(consistentSeconds, () -> assertQueryFails(statement, sql));
    } catch (final Exception e) {
      fail(e.getMessage());
    }
  }

  public static void assertDataEventuallyOnEnv(
      final BaseEnv env,
      final DataNodeWrapper dataNodeWrapper,
      final String sql,
      final String expectedHeader,
      final Set<String> expectedResSet,
      final long timeoutSeconds,
      final String databaseName,
      final Consumer<String> handleFailure) {
    try (Connection connection =
            env.getConnection(
                dataNodeWrapper,
                SessionConfig.DEFAULT_USER,
                SessionConfig.DEFAULT_PASSWORD,
                BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      // Keep retrying if there are execution failures
      await()
          .pollInSameThread()
          .pollDelay(0L, TimeUnit.SECONDS)
          .pollInterval(DATA_ASSERTION_POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
          .atMost(timeoutSeconds, TimeUnit.SECONDS)
          .untilAsserted(
              () -> {
                try {
                  if (databaseName != null) {
                    statement.execute("use " + databaseName);
                  }
                  if (sql != null && !sql.isEmpty()) {
                    TestUtils.assertResultSetEqual(
                        executeQueryWithRetry(statement, sql), expectedHeader, expectedResSet);
                  }
                } catch (Exception e) {
                  if (handleFailure != null) {
                    handleFailure.accept(e.getMessage());
                  }
                  Assert.fail();
                } catch (Error e) {
                  if (handleFailure != null) {
                    handleFailure.accept(e.getMessage());
                  }
                  throw e;
                }
              });
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }

  public static void assertDataEventuallyOnEnv(
      BaseEnv env, String sql, Map<String, String> expectedHeaderWithResult) {
    assertDataEventuallyOnEnv(env, sql, expectedHeaderWithResult, 600);
  }

  public static void assertDataEventuallyOnEnv(
      BaseEnv env, String sql, Map<String, String> expectedHeaderWithResult, long timeoutSeconds) {
    final long startTime = System.currentTimeMillis();
    final boolean[] flushed = {false};
    try (Connection connection = env.getConnection();
        Statement statement = connection.createStatement()) {
      // Keep retrying if there are execution failures
      await()
          .pollInSameThread()
          .pollDelay(0L, TimeUnit.SECONDS)
          .pollInterval(DATA_ASSERTION_POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
          .atMost(timeoutSeconds, TimeUnit.SECONDS)
          .untilAsserted(
              () -> {
                try {
                  // For IoTV2 batch mode, the pipe receiver may need to flush because the replica
                  // sync requires tsFile to process. We flush in the middle of assertion because we
                  // don't know when the data reaches the receiver in general cases
                  if (!flushed[0]
                      && isHalfTimeoutElapsed(
                          System.currentTimeMillis() - startTime, timeoutSeconds)) {
                    flushed[0] = true;
                    statement.execute("flush");
                  }
                  TestUtils.assertSingleResultSetEqual(
                      executeQueryWithRetry(statement, sql), expectedHeaderWithResult);
                } catch (Exception e) {
                  Assert.fail();
                }
              });
    } catch (Exception e) {
      e.printStackTrace();
      fail();
    }
  }

  public static void assertDataAlwaysOnEnv(
      final BaseEnv env,
      final String sql,
      final String expectedHeader,
      final Set<String> expectedResSet) {
    assertDataAlwaysOnEnv(env, sql, expectedHeader, expectedResSet, 10, (String) null);
  }

  public static void assertDataAlwaysOnEnv(
      final BaseEnv env,
      final String sql,
      final String expectedHeader,
      final Set<String> expectedResSet,
      final String database) {
    assertDataAlwaysOnEnv(env, sql, expectedHeader, expectedResSet, 10, database);
  }

  public static void assertDataAlwaysOnEnv(
      BaseEnv env,
      String sql,
      String expectedHeader,
      Set<String> expectedResSet,
      Consumer<String> handleFailure) {
    assertDataAlwaysOnEnv(env, sql, expectedHeader, expectedResSet, 10, handleFailure);
  }

  public static void assertDataAlwaysOnEnv(
      BaseEnv env,
      String sql,
      String expectedHeader,
      Set<String> expectedResSet,
      long consistentSeconds,
      final String database) {
    final long startTime = System.currentTimeMillis();
    final boolean[] flushed = {false};
    try (Connection connection =
            env.getConnection(
                Objects.isNull(database) ? TREE_SQL_DIALECT : BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      assertAlways(
          consistentSeconds,
          () -> {
            try {
              if (Objects.nonNull(database)) {
                statement.execute("use " + database);
              }
              // For IoTV2 batch mode, the pipe receiver may need to flush because the replica
              // sync requires tsFile to process. We flush in the middle of assertion because we
              // don't know when the data reaches the receiver in general cases
              if (!flushed[0]
                  && isHalfTimeoutElapsed(
                      System.currentTimeMillis() - startTime, consistentSeconds)) {
                flushed[0] = true;
                statement.execute("flush");
              }
              TestUtils.assertResultSetEqual(
                  executeQueryWithRetry(statement, sql), expectedHeader, expectedResSet);
            } catch (Exception e) {
              Assert.fail();
            }
          });
    } catch (Exception e) {
      e.printStackTrace();
      fail();
    }
  }

  public static void assertDataAlwaysOnEnv(
      BaseEnv env,
      String sql,
      String expectedHeader,
      Set<String> expectedResSet,
      long consistentSeconds,
      Consumer<String> handleFailure) {
    final long startTime = System.currentTimeMillis();
    final boolean[] flushed = {false};
    try (Connection connection = env.getConnection();
        Statement statement = connection.createStatement()) {
      assertAlways(
          consistentSeconds,
          () -> {
            try {
              // For IoTV2 batch mode, the pipe receiver may need to flush because the replica
              // sync requires tsFile to process. We flush in the middle of assertion because we
              // don't know when the data reaches the receiver in general cases
              if (!flushed[0]
                  && isHalfTimeoutElapsed(
                      System.currentTimeMillis() - startTime, consistentSeconds)) {
                flushed[0] = true;
                statement.execute("flush");
              }
              TestUtils.assertResultSetEqual(
                  executeQueryWithRetry(statement, sql), expectedHeader, expectedResSet);
            } catch (Exception e) {
              if (handleFailure != null) {
                handleFailure.accept(e.getMessage());
              }
              Assert.fail();
            } catch (Error e) {
              if (handleFailure != null) {
                handleFailure.accept(e.getMessage());
              }
              throw e;
            }
          });
    } catch (Exception e) {
      e.printStackTrace();
      fail();
    }
  }

  public static void assertDataAlwaysOnEnv(
      BaseEnv env,
      String sql,
      String expectedHeader,
      Set<String> expectedResSet,
      long consistentSeconds,
      String database,
      Consumer<String> handleFailure) {
    final long startTime = System.currentTimeMillis();
    final boolean[] flushed = {false};
    try (Connection connection =
            env.getConnection(database == null ? TREE_SQL_DIALECT : BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      assertAlways(
          consistentSeconds,
          () -> {
            try {
              if (database != null) {
                statement.execute("use " + database);
              }
              // For IoTV2 batch mode, the pipe receiver may need to flush because the replica
              // sync requires tsFile to process. We flush in the middle of assertion because we
              // don't know when the data reaches the receiver in general cases
              if (!flushed[0]
                  && isHalfTimeoutElapsed(
                      System.currentTimeMillis() - startTime, consistentSeconds)) {
                flushed[0] = true;
                statement.execute("flush");
              }
              TestUtils.assertResultSetEqual(
                  executeQueryWithRetry(statement, sql), expectedHeader, expectedResSet);
            } catch (Exception e) {
              if (handleFailure != null) {
                handleFailure.accept(e.getMessage());
              }
              Assert.fail();
            } catch (Error e) {
              if (handleFailure != null) {
                handleFailure.accept(e.getMessage());
              }
              throw e;
            }
          });
    } catch (Exception e) {
      e.printStackTrace();
      fail();
    }
  }

  /** Observe for a bounded period, including time spent executing and checking each query. */
  private static void assertAlways(final long consistentSeconds, final Runnable assertion)
      throws InterruptedException {
    final long start = System.nanoTime();
    final long duration = TimeUnit.SECONDS.toNanos(consistentSeconds);
    while (true) {
      assertion.run();
      final long remaining = duration - (System.nanoTime() - start);
      if (remaining <= 0) {
        return;
      }
      TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.SECONDS.toNanos(1)));
    }
  }

  public static void restartDataNodes() {
    EnvFactory.getEnv().shutdownAllDataNodes();
    EnvFactory.getEnv().startAllDataNodes();
    long waitStartMS = System.currentTimeMillis();
    long maxWaitMS = 60_000L;
    long retryIntervalMS = 1000;
    while (true) {
      try (Connection connection = EnvFactory.getEnv().getConnection()) {
        break;
      } catch (Exception e) {
        try {
          Thread.sleep(retryIntervalMS);
        } catch (InterruptedException ex) {
          break;
        }
      }
      long waited = System.currentTimeMillis() - waitStartMS;
      if (waited > maxWaitMS) {
        fail("Timeout while waiting for datanodes restart");
      }
    }
  }

  public static void stopForciblyAndRestartDataNodes() {
    EnvFactory.getEnv().shutdownForciblyAllDataNodes();
    EnvFactory.getEnv().startAllDataNodes();
    long waitStartMS = System.currentTimeMillis();
    long maxWaitMS = 60_000L;
    long retryIntervalMS = 1000;
    while (true) {
      try (Connection connection = EnvFactory.getEnv().getConnection()) {
        break;
      } catch (Exception e) {
        try {
          Thread.sleep(retryIntervalMS);
        } catch (InterruptedException ex) {
          break;
        }
      }
      long waited = System.currentTimeMillis() - waitStartMS;
      if (waited > maxWaitMS) {
        fail("Timeout while waiting for datanodes restart");
      }
    }
  }
}
