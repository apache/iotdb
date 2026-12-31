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

import org.apache.iotdb.db.queryengine.plan.parser.StatementGenerator;
import org.apache.iotdb.db.queryengine.plan.statement.metadata.DeleteDatabaseStatement;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.itbase.exception.ParallelRequestTimeoutException;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class, TableClusterIT.class})
public class IoTDBTestUtilsIT {

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().initClusterEnvironment();
  }

  @AfterClass
  public static void tearDown() {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testAssertAlwaysFail() {
    assertObservationPeriod(
        () ->
            TestUtils.assertAlwaysFail(
                EnvFactory.getEnv(), "select * from missing_database.missing_table", 1));
    assertThrows(
        AssertionError.class,
        () -> TestUtils.assertAlwaysFail(EnvFactory.getEnv(), "show databases", 1));
  }

  @Test
  public void testHalfTimeoutElapsedUsesSeconds() {
    assertFalse(TestUtils.isHalfTimeoutElapsed(299_999, 600));
    assertTrue(TestUtils.isHalfTimeoutElapsed(300_001, 600));
  }

  @Test
  public void testQuoteTreeDatabasePath() throws SQLException {
    assertEquals("root.select", TestUtils.quoteTreeDatabasePath("root.select"));
    assertEquals("root.`a.b`", TestUtils.quoteTreeDatabasePath("root.`a.b`"));
    assertEquals("root.`a``b`", TestUtils.quoteTreeDatabasePath("root.`a``b`"));
    assertEquals("root.`111`", TestUtils.quoteTreeDatabasePath("root.111"));
    assertEquals("root.test.**", TestUtils.quoteTreeDatabasePath("root.test.**"));
    assertTrue(
        StatementGenerator.createStatement(
                "DELETE DATABASE " + TestUtils.quoteTreeDatabasePath("root.select"),
                TestUtils.DEFAULT_ZONE_ID)
            instanceof DeleteDatabaseStatement);
  }

  @Test
  public void testShowDatabasesWithRetryRetriesSqlException() throws SQLException {
    final AtomicInteger queryCount = new AtomicInteger();
    final AtomicInteger queryTimeout = new AtomicInteger(120);
    final AtomicInteger lastQueryTimeout = new AtomicInteger();
    final Statement statement =
        statementWithTransientDatabaseReadFailure(
            new SQLException("Transient fan-out failure"),
            queryCount,
            queryTimeout,
            lastQueryTimeout);

    assertTrue(TestUtils.showDatabasesWithRetry(statement).isEmpty());

    assertEquals(2, queryCount.get());
    assertEquals(120, lastQueryTimeout.get());
    assertEquals(120, queryTimeout.get());
  }

  @Test
  public void testCleanUserDatabasesAfterLateRecreation() throws SQLException {
    for (final boolean tableModel : new boolean[] {false, true}) {
      final String database = tableModel ? "reset_db" : "root.reset_db";
      final String dialect = tableModel ? BaseEnv.TABLE_SQL_DIALECT : BaseEnv.TREE_SQL_DIALECT;
      try (final Connection connection = EnvFactory.getEnv().getConnection(dialect);
          final Statement statement = connection.createStatement()) {
        final String create =
            "CREATE DATABASE " + (tableModel ? database.toUpperCase(Locale.ROOT) : database);
        statement.execute(create);
        if (tableModel) {
          statement.execute(
              "CREATE TABLE " + database + ".readings (device STRING TAG, value INT64 FIELD)");
          statement.execute("INSERT INTO " + database + ".readings VALUES (1, 'device1', 1)");
        } else {
          statement.execute(
              "CREATE TIMESERIES " + database + ".d1.s1 WITH DATATYPE=INT64, ENCODING=PLAIN");
        }
        TestUtils.awaitDatabaseRegionsRunningIfExists(EnvFactory.getEnv(), database, tableModel);
        final AtomicBoolean observedEmpty = new AtomicBoolean();
        final AtomicBoolean recreated = new AtomicBoolean();
        final Statement racingStatement =
            (Statement)
                Proxy.newProxyInstance(
                    Statement.class.getClassLoader(),
                    new Class<?>[] {Statement.class},
                    (proxy, method, args) -> {
                      // Simulate an in-flight load after the first empty catalog observation.
                      if ("executeQuery".equals(method.getName())
                          && !recreated.get()
                          && !TestUtils.showDatabasesWithRetry(statement).contains(database)
                          && observedEmpty.getAndSet(true)) {
                        statement.execute(create);
                        recreated.set(true);
                      }
                      try {
                        return method.invoke(statement, args);
                      } catch (InvocationTargetException e) {
                        throw e.getCause();
                      }
                    });

        TestUtils.cleanUserDatabases(racingStatement, tableModel);
        TestUtils.waitForUserDatabaseRegionsAbsent(statement, tableModel);

        assertTrue("Cleanup returned before the late load", recreated.get());
        assertFalse(TestUtils.showDatabasesWithRetry(statement).contains(database));
      }
    }
  }

  @Test
  public void testWaitForDatabasesAbsentRetriesParallelRequestTimeout() throws SQLException {
    final AtomicInteger queryCount = new AtomicInteger();
    final AtomicInteger queryTimeout = new AtomicInteger(120);
    final AtomicInteger lastQueryTimeout = new AtomicInteger();
    final Statement statement =
        statementWithTransientDatabaseReadFailure(
            new ParallelRequestTimeoutException("Transient fan-out timeout", null),
            queryCount,
            queryTimeout,
            lastQueryTimeout);

    TestUtils.waitForDatabasesAbsent(statement, Collections.singletonList("root.test"));

    assertEquals(2, queryCount.get());
    assertEquals(120, lastQueryTimeout.get());
    assertEquals(120, queryTimeout.get());
  }

  private Statement statementWithTransientDatabaseReadFailure(
      final Exception failure,
      final AtomicInteger queryCount,
      final AtomicInteger queryTimeout,
      final AtomicInteger lastQueryTimeout) {
    final ResultSet emptyResultSet =
        (ResultSet)
            Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[] {ResultSet.class},
                (proxy, method, args) -> {
                  if ("next".equals(method.getName())) {
                    return false;
                  }
                  if ("close".equals(method.getName())) {
                    return null;
                  }
                  throw new UnsupportedOperationException(method.getName());
                });
    return (Statement)
        Proxy.newProxyInstance(
            Statement.class.getClassLoader(),
            new Class<?>[] {Statement.class},
            (proxy, method, args) -> {
              switch (method.getName()) {
                case "getQueryTimeout":
                  return queryTimeout.get();
                case "setQueryTimeout":
                  queryTimeout.set((Integer) args[0]);
                  return null;
                case "executeQuery":
                  lastQueryTimeout.set(queryTimeout.get());
                  if (queryCount.getAndIncrement() == 0) {
                    throw failure;
                  }
                  return emptyResultSet;
                default:
                  throw new UnsupportedOperationException(method.getName());
              }
            });
  }

  @Test
  public void testAssertDataAlwaysFailsOnMismatch() {
    final BaseEnv env = EnvFactory.getEnv();
    final AtomicInteger failures = new AtomicInteger();
    final Consumer<String> handleFailure = message -> failures.incrementAndGet();
    assertThrows(
        AssertionError.class,
        () ->
            TestUtils.assertDataAlwaysOnEnv(
                env, "count databases", "unexpected,", Collections.emptySet(), 1, (String) null));
    assertThrows(
        AssertionError.class,
        () ->
            TestUtils.assertDataAlwaysOnEnv(
                env, "count databases", "unexpected,", Collections.emptySet(), 1, handleFailure));
    assertThrows(
        AssertionError.class,
        () ->
            TestUtils.assertDataAlwaysOnEnv(
                env,
                "show databases",
                "unexpected,",
                Collections.emptySet(),
                1,
                "information_schema",
                handleFailure));
    assertEquals(2, failures.get());
  }

  @Test
  public void testAssertDataAlwaysObservationPeriod() {
    final BaseEnv env = EnvFactory.getEnv();
    final Consumer<String> handleFailure = message -> fail(message);
    assertObservationPeriod(
        () ->
            TestUtils.assertDataAlwaysOnEnv(
                env, "count databases", "count,", Collections.singleton("0,"), 1, (String) null));
    assertObservationPeriod(
        () ->
            TestUtils.assertDataAlwaysOnEnv(
                env, "count databases", "count,", Collections.singleton("0,"), 1, handleFailure));
    assertObservationPeriod(
        () ->
            TestUtils.assertDataAlwaysOnEnv(
                env,
                "count databases",
                "count,",
                Collections.singleton("1,"),
                1,
                "information_schema",
                handleFailure));
  }

  @Test
  public void testAssertDataAlwaysIncludesQueryTime() {
    final AtomicInteger queries = new AtomicInteger();
    final BaseEnv slowEnv = delayQueries(BaseEnv.class, EnvFactory.getEnv(), queries);
    assertObservationPeriod(
        () ->
            TestUtils.assertDataAlwaysOnEnv(
                slowEnv,
                "count databases",
                "count,",
                Collections.singleton("0,"),
                1,
                (String) null));
    // A successful query taking longer than the observation period must not cause a timeout.
    assertEquals(1, queries.get());
  }

  private <T> T delayQueries(final Class<T> type, final T delegate, final AtomicInteger queries) {
    return type.cast(
        Proxy.newProxyInstance(
            type.getClassLoader(),
            new Class<?>[] {type},
            (proxy, method, args) -> {
              if ("executeQuery".equals(method.getName())) {
                queries.incrementAndGet();
                TimeUnit.SECONDS.sleep(7);
              }
              final Object result;
              try {
                result = method.invoke(delegate, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
              if (result instanceof Connection) {
                return delayQueries(Connection.class, (Connection) result, queries);
              }
              if (result instanceof Statement) {
                return delayQueries(Statement.class, (Statement) result, queries);
              }
              return result;
            }));
  }

  @Test
  public void testNonQueryResourceCleanupOnSuccess() {
    for (boolean retry : new boolean[] {false, true}) {
      for (boolean borrowedConnection : new boolean[] {false, true}) {
        final NonQueryResources resources = new NonQueryResources(null);
        executeNonQuery(resources, retry, borrowedConnection);
        assertResourcesClosed(resources, borrowedConnection);
      }
    }
  }

  @Test
  public void testNonQueryResourceCleanupOnRuntimeFailure() {
    for (boolean retry : new boolean[] {false, true}) {
      for (boolean borrowedConnection : new boolean[] {false, true}) {
        final IllegalStateException failure =
            new IllegalStateException("Expected execution failure");
        final NonQueryResources resources = new NonQueryResources(failure);
        assertSame(
            failure,
            assertThrows(
                IllegalStateException.class,
                () -> executeNonQuery(resources, retry, borrowedConnection)));
        assertResourcesClosed(resources, borrowedConnection);
      }
    }
  }

  @Test
  public void testNonQueryResourceCleanupOnSqlFailure() {
    for (boolean borrowedConnection : new boolean[] {false, true}) {
      final SQLException failure = new SQLException("Expected execution failure");
      final NonQueryResources resources = new NonQueryResources(failure);
      assertSame(
          failure,
          assertThrows(
                  RuntimeException.class,
                  () -> executeNonQuery(resources, false, borrowedConnection))
              .getCause());
      assertResourcesClosed(resources, borrowedConnection);
    }
  }

  private void executeNonQuery(
      NonQueryResources resources, boolean retry, boolean borrowedConnection) {
    final Connection connection = borrowedConnection ? resources.connection : null;
    if (retry) {
      assertTrue(
          TestUtils.tryExecuteNonQueriesWithRetry(
              resources.env,
              Collections.singletonList("flush"),
              SessionConfig.DEFAULT_USER,
              SessionConfig.DEFAULT_PASSWORD,
              connection));
    } else {
      TestUtils.executeNonQuery(resources.env, "flush", connection);
    }
  }

  private void assertResourcesClosed(NonQueryResources resources, boolean borrowedConnection) {
    assertEquals(1, resources.statementsClosed);
    assertEquals(borrowedConnection ? 0 : 1, resources.connectionsOpened);
    assertEquals(borrowedConnection ? 0 : 1, resources.connectionsClosed);
  }

  private static class NonQueryResources {
    private final Connection connection;
    private final BaseEnv env;
    private int connectionsOpened;
    private int connectionsClosed;
    private int statementsClosed;

    private NonQueryResources(Exception executionFailure) {
      final Statement statement =
          (Statement)
              Proxy.newProxyInstance(
                  Statement.class.getClassLoader(),
                  new Class<?>[] {Statement.class},
                  (proxy, method, args) -> {
                    switch (method.getName()) {
                      case "execute":
                        if (executionFailure != null) {
                          throw executionFailure;
                        }
                        return false;
                      case "close":
                        statementsClosed++;
                        return null;
                      default:
                        throw new UnsupportedOperationException(method.getName());
                    }
                  });
      connection =
          (Connection)
              Proxy.newProxyInstance(
                  Connection.class.getClassLoader(),
                  new Class<?>[] {Connection.class},
                  (proxy, method, args) -> {
                    switch (method.getName()) {
                      case "createStatement":
                        return statement;
                      case "close":
                        connectionsClosed++;
                        return null;
                      default:
                        throw new UnsupportedOperationException(method.getName());
                    }
                  });
      env =
          (BaseEnv)
              Proxy.newProxyInstance(
                  BaseEnv.class.getClassLoader(),
                  new Class<?>[] {BaseEnv.class},
                  (proxy, method, args) -> {
                    if ("getConnection".equals(method.getName())) {
                      connectionsOpened++;
                      return connection;
                    }
                    throw new UnsupportedOperationException(method.getName());
                  });
    }
  }

  private void assertObservationPeriod(final Runnable assertion) {
    final long start = System.nanoTime();
    assertion.run();
    assertTrue(
        "The assertion must observe queries for the requested period",
        System.nanoTime() - start >= TimeUnit.SECONDS.toNanos(1));
  }
}
