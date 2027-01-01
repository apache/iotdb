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

import org.apache.iotdb.commons.schema.table.InformationSchema;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnSchema;
import org.apache.iotdb.db.it.utils.TestUtils;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.jdbc.IoTDBSQLException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.apache.iotdb.commons.schema.column.ColumnHeaderConstant.showDBColumnHeaders;
import static org.apache.iotdb.commons.schema.column.ColumnHeaderConstant.showDBDetailsColumnHeaders;
import static org.apache.iotdb.db.it.trigger.IoTDBTriggerManagementIT.TRIGGER_FILE_TIMES_COUNTER;
import static org.apache.iotdb.db.it.trigger.IoTDBTriggerManagementIT.TRIGGER_JAR_PREFIX;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class, TableClusterIT.class})
public class IoTDBDatabaseIT {

  // All scenarios use the same node configuration; reset their catalogs between methods.
  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setEnforceStrongPassword(false)
        .setPipeMemoryManagementEnabled(false)
        .setIsPipeEnableMemoryCheck(false)
        .setPipeAutoSplitFullEnabled(false);
    // enable subscription
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setPipeMemoryManagementEnabled(false)
        .setIsPipeEnableMemoryCheck(false)
        .setPipeAutoSplitFullEnabled(false);
    EnvFactory.getEnv().initClusterEnvironment();
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @After
  public void resetCatalog() throws SQLException {
    // These scenarios assert complete catalogs, requiring an empty namespace between methods.
    try (final Connection connection = EnvFactory.getEnv().getTableConnection();
        final Statement statement = connection.createStatement();
        final Connection treeConnection = EnvFactory.getEnv().getConnection();
        final Statement treeStatement = treeConnection.createStatement()) {
      // Drop pipes first so write-back sinks cannot recreate tables during database cleanup.
      // Double-living creates separate tree/table pipes with the same name; drop both copies.
      for (final Statement pipeStatement : new Statement[] {statement, treeStatement}) {
        final List<String> names = new ArrayList<>();
        try (final ResultSet resultSet = pipeStatement.executeQuery("SHOW PIPES")) {
          while (resultSet.next()) {
            names.add(resultSet.getString(1));
          }
        }
        for (final String name : names) {
          pipeStatement.execute("DROP PIPE " + name);
        }
      }

      final List<String> databases = new ArrayList<>();
      try (final ResultSet resultSet = statement.executeQuery("SHOW DATABASES")) {
        while (resultSet.next()) {
          final String database = resultSet.getString(1);
          if (!"information_schema".equals(database)) {
            databases.add(database);
          }
        }
      }
      for (final String database : databases) {
        // Database-name tests include backticks and numeric identifiers; always quote names.
        statement.execute("DROP DATABASE \"" + database.replace("\"", "\"\"") + "\"");
      }

      // Dropping the test user also removes grants before the next permission scenario reuses it.
      boolean testUserExists = false;
      try (final ResultSet resultSet = statement.executeQuery("LIST USER")) {
        while (resultSet.next()) {
          if ("test".equals(resultSet.getString("User"))) {
            testUserExists = true;
            break;
          }
        }
      }
      if (testUserExists) {
        statement.execute("DROP USER test");
      }
      // The mixed-model scenario also creates a tree database with the same unqualified name.
      final boolean databaseExists;
      try (final ResultSet resultSet = treeStatement.executeQuery("SHOW DATABASES root.test")) {
        databaseExists = resultSet.next();
      }
      if (databaseExists) {
        treeStatement.execute("DELETE DATABASE root.test");
      }
    }
  }

  @Test
  public void testDatabaseScanOffset() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement statement = connection.createStatement()) {
      String scan = "select * from information_schema.databases";
      try (ResultSet rows = statement.executeQuery(scan)) {
        assertTrue("The catalog includes information_schema", rows.next());
      }
      try (ResultSet rows = statement.executeQuery(scan + " offset 1000")) {
        assertFalse("The offset should exhaust this catalog", rows.next());
      }
    }
  }

  /**
   * Create, alter, list, count and drop databases, checking default/custom properties, duplicate
   * and missing names, invalid identifiers, and the 64-character name boundary.
   */
  @Test
  public void testManageDatabase() {
    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {

      // create
      statement.execute("create database test with (ttl='INF')");

      // create duplicated database without IF NOT EXISTS
      try {
        statement.execute("create database test");
        fail("create database test shouldn't succeed because test already exists");
      } catch (final SQLException e) {
        assertEquals("501: Database test already exists", e.getMessage());
      }

      // create duplicated database with IF NOT EXISTS
      statement.execute("create database IF NOT EXISTS test");

      // alter non-exist
      try {
        statement.execute("alter database test1 set properties ttl='INF'");
        fail("alter database test1 shouldn't succeed because test does not exist");
      } catch (final SQLException e) {
        assertEquals("500: Database test1 doesn't exist", e.getMessage());
      }

      statement.execute("alter database if exists test1 set properties ttl='INF'");
      statement.execute("alter database test set properties ttl=default");
      statement.execute("alter database test set properties need_last_cache=false");

      String[] databaseNames = new String[] {"test"};
      String[] TTLs = new String[] {"INF"};
      int[] schemaReplicaFactors = new int[] {1};
      int[] dataReplicaFactors = new int[] {1};
      int[] timePartitionInterval = new int[] {604800000};

      // show
      try (final ResultSet resultSet = statement.executeQuery("SHOW DATABASES")) {
        int cnt = 0;
        final ResultSetMetaData metaData = resultSet.getMetaData();
        assertEquals(showDBColumnHeaders.size(), metaData.getColumnCount());
        for (int i = 0; i < showDBColumnHeaders.size(); i++) {
          assertEquals(showDBColumnHeaders.get(i).getColumnName(), metaData.getColumnName(i + 1));
        }
        while (resultSet.next()) {
          if (resultSet.getString(1).equals("information_schema")) {
            continue;
          }
          assertEquals(databaseNames[cnt], resultSet.getString(1));
          assertEquals(TTLs[cnt], resultSet.getString(2));
          assertEquals(schemaReplicaFactors[cnt], resultSet.getInt(3));
          assertEquals(dataReplicaFactors[cnt], resultSet.getInt(4));
          assertEquals(timePartitionInterval[cnt], resultSet.getLong(5));
          cnt++;
        }
        assertEquals(databaseNames.length, cnt);
      }

      TestUtils.assertResultSetEqual(
          statement.executeQuery("count databases"), "count,", Collections.singleton("2,"));

      final int[] schemaRegionGroupNum = new int[] {0};
      final int[] dataRegionGroupNum = new int[] {0};
      final int[] defaultSchemaRegionGroupNum = new int[] {1};
      final int[] defaultDataRegionGroupNum = new int[] {2};
      // show
      try (final ResultSet resultSet = statement.executeQuery("SHOW DATABASES DETAILS")) {
        int cnt = 0;
        final ResultSetMetaData metaData = resultSet.getMetaData();
        assertEquals(showDBDetailsColumnHeaders.size(), metaData.getColumnCount());
        for (int i = 0; i < showDBDetailsColumnHeaders.size(); i++) {
          assertEquals(
              showDBDetailsColumnHeaders.get(i).getColumnName(), metaData.getColumnName(i + 1));
        }
        while (resultSet.next()) {
          if (resultSet.getString(1).equals("information_schema")) {
            continue;
          }
          assertEquals(databaseNames[cnt], resultSet.getString(1));
          assertEquals(TTLs[cnt], resultSet.getString(2));
          assertEquals(schemaReplicaFactors[cnt], resultSet.getInt(3));
          assertEquals(dataReplicaFactors[cnt], resultSet.getInt(4));
          assertEquals(timePartitionInterval[cnt], resultSet.getLong(5));
          assertEquals(schemaRegionGroupNum[cnt], resultSet.getInt(6));
          assertTrue(resultSet.getInt(7) >= defaultSchemaRegionGroupNum[cnt]);
          assertEquals(dataRegionGroupNum[cnt], resultSet.getInt(8));
          assertTrue(resultSet.getInt(9) >= defaultDataRegionGroupNum[cnt]);
          assertFalse(resultSet.getBoolean(10));
          cnt++;
        }
        assertEquals(databaseNames.length, cnt);
      }

      // use
      statement.execute("use test");

      // use nonexistent database
      try {
        statement.execute("use test1");
        fail("use test1 shouldn't succeed because test1 doesn't exist");
      } catch (final SQLException e) {
        assertEquals("500: Unknown database test1", e.getMessage());
      }

      // drop
      statement.execute("drop database test");
      try (final ResultSet resultSet = statement.executeQuery("SHOW DATABASES")) {
        // Information_schema
        assertTrue(resultSet.next());
        assertFalse(resultSet.next());
      }

      // drop nonexistent database without IF EXISTS
      try {
        statement.execute("drop database test");
        fail("drop database test shouldn't succeed because test doesn't exist");
      } catch (final SQLException e) {
        assertEquals("500: Database test doesn't exist", e.getMessage());
      }

      // drop nonexistent database with IF EXISTS
      statement.execute("drop database IF EXISTS test");

      // Test create database with properties
      statement.execute("create database test_prop with (ttl=300, time_partition_interval=100000)");
      databaseNames = new String[] {"test_prop"};
      TTLs = new String[] {"300"};
      timePartitionInterval = new int[] {100000};

      // show
      try (final ResultSet resultSet = statement.executeQuery("SHOW DATABASES")) {
        int cnt = 0;
        final ResultSetMetaData metaData = resultSet.getMetaData();
        assertEquals(showDBColumnHeaders.size(), metaData.getColumnCount());
        for (int i = 0; i < showDBColumnHeaders.size(); i++) {
          assertEquals(showDBColumnHeaders.get(i).getColumnName(), metaData.getColumnName(i + 1));
        }
        while (resultSet.next()) {
          if (resultSet.getString(1).equals("information_schema")) {
            continue;
          }
          assertEquals(databaseNames[cnt], resultSet.getString(1));
          assertEquals(TTLs[cnt], resultSet.getString(2));
          assertEquals(schemaReplicaFactors[cnt], resultSet.getInt(3));
          assertEquals(dataReplicaFactors[cnt], resultSet.getInt(4));
          assertEquals(timePartitionInterval[cnt], resultSet.getLong(5));
          cnt++;
        }
        assertEquals(databaseNames.length, cnt);
      }

      try {
        statement.execute("create database test_prop_2 with (non_exist_prop=DEFAULT)");
        fail(
            "create database test_prop_2 shouldn't succeed because the property key does not exist.");
      } catch (final SQLException e) {
        assertTrue(
            e.getMessage(),
            e.getMessage().contains("Unsupported database property key: non_exist_prop"));
      }

      // create with strange name
      try {
        statement.execute("create database 1test");
        fail(
            "create database 1test shouldn't succeed because 1test is not a legal identifier; identifiers must not start with a digit; surround the identifier with double quotes");
      } catch (final SQLException e) {
        assertTrue(e.getMessage(), e.getMessage().contains("mismatched input '1'"));
      }

      statement.execute("create database \"1test\"");
      statement.execute("use \"1test\"");
      statement.execute("drop database \"1test\"");

      try {
        statement.execute("create database 1");
        fail("create database 1 shouldn't succeed because 1 is not a legal identifier");
      } catch (final SQLException e) {
        assertTrue(e.getMessage(), e.getMessage().contains("mismatched input '1'"));
      }

      statement.execute("create database \"1\"");
      statement.execute("use \"1\"");
      statement.execute("drop database \"1\"");

      try {
        statement.execute("create database a.b");
        fail("create database a.b shouldn't succeed because a.b is not a legal identifier");
      } catch (final SQLException e) {
        assertTrue(e.getMessage(), e.getMessage().contains("mismatched input '.'"));
      }

      // Test length limitation
      statement.execute(
          "create database thisDatabaseLengthIsPreciselySixtyFourThusItCanBeNormallyCreated");

      try {
        statement.execute(
            "create database thisDatabaseLengthHasExceededSixtyFourThusItCantBeNormallyCreated");
        fail(
            "create database thisDatabaseLengthHasExceededSixtyFourThusItCantBeNormallyCreated shouldn't succeed because it's length has exceeded 64");
      } catch (final SQLException e) {
        assertTrue(
            e.getMessage(),
            e.getMessage().contains("the length of database name shall not exceed 64"));
      }

    } catch (final SQLException e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  /**
   * Create a database with explicit TTL and partition interval, then verify SHOW CREATE retains
   * these values and includes the resolved region-group limits.
   */
  @Test
  public void testShowCreateDatabase() throws SQLException {
    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      statement.execute(
          "create database test_show_create_db with (ttl=300, max_schema_region_group_num=DEFAULT, max_data_region_group_num=DEFAULT, time_partition_interval=100000)");

      try (final ResultSet resultSet =
          statement.executeQuery("show create database test_show_create_db")) {
        assertTrue(resultSet.next());
        assertEquals("test_show_create_db", resultSet.getString("Database"));
        final String createDatabaseSQL = resultSet.getString("Create Database");
        assertTrue(
            createDatabaseSQL,
            createDatabaseSQL.startsWith("CREATE DATABASE \"test_show_create_db\" WITH ("));
        assertTrue(createDatabaseSQL, createDatabaseSQL.contains("ttl=300"));
        assertTrue(createDatabaseSQL, createDatabaseSQL.contains("time_partition_interval=100000"));
        assertTrue(createDatabaseSQL, createDatabaseSQL.contains("max_schema_region_group_num="));
        assertTrue(createDatabaseSQL, createDatabaseSQL.contains("max_data_region_group_num="));
        assertFalse(resultSet.next());
      }
    }
  }

  /**
   * Create databases with disabled and default last caches, alter/reset the property, and verify
   * both metadata views agree while a non-boolean property is rejected.
   */
  @Test
  public void testNeedLastCacheDatabaseProperty() throws SQLException {
    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      statement.execute("create database need_cache_false with (need_last_cache=false)");
      statement.execute("create database need_cache_default");

      assertDatabaseNeedLastCache(statement, "need_cache_false", false);
      assertDatabaseNeedLastCache(statement, "need_cache_default", true);

      statement.execute("alter database need_cache_false set properties need_last_cache=true");
      assertDatabaseNeedLastCache(statement, "need_cache_false", true);

      statement.execute("alter database need_cache_false set properties need_last_cache=false");
      assertDatabaseNeedLastCache(statement, "need_cache_false", false);

      statement.execute("alter database need_cache_false set properties need_last_cache=default");
      assertDatabaseNeedLastCache(statement, "need_cache_false", true);

      try {
        statement.execute("create database need_cache_invalid with (need_last_cache=1)");
        fail("non-boolean need_last_cache should be rejected");
      } catch (final SQLException e) {
        assertEquals(
            "701: need_last_cache value must be a BooleanLiteral, but now is LongLiteral, value: 1",
            e.getMessage());
      }
    }
  }

  /**
   * Create a pipe using the do-nothing sink and verify SHOW CREATE returns the pipe name and the
   * exact sink configuration needed to recreate it.
   */
  @Test
  public void testShowCreatePipe() throws SQLException {
    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      statement.execute("create pipe test_show_create_pipe ('sink'='do-nothing-sink')");

      TestUtils.assertResultSetEqual(
          statement.executeQuery("show create pipe test_show_create_pipe"),
          "Pipe,Create Pipe,",
          Collections.singleton(
              "test_show_create_pipe,CREATE PIPE \"test_show_create_pipe\" WITH SINK ('sink'='do-nothing-sink'),"));
    }
  }

  @Test
  public void testShowCreateTrigger() throws SQLException {
    // The installed JAR URI is local to the DataNode that handles the query.
    final BaseEnv env = EnvFactory.getEnv();
    try (Connection treeConnection = env.getConnection(env.getDataNodeWrapper(0));
        Statement tree = treeConnection.createStatement();
        Connection tableConnection =
            env.getConnection(
                env.getDataNodeWrapper(0),
                SessionConfig.DEFAULT_USER,
                SessionConfig.DEFAULT_PASSWORD,
                BaseEnv.TABLE_SQL_DIALECT);
        Statement table = tableConnection.createStatement()) {
      tree.execute(
          String.format(
              "CREATE STATELESS TRIGGER ShowTrigger BEFORE INSERT ON root.showTrigger.d.s AS '%s' USING URI '%s'"
                  + " WITH (name='table-show', UserName='sample-user')",
              TRIGGER_FILE_TIMES_COUNTER, TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar"));
      final String sql = "SHOW CREATE TRIGGER ShowTrigger";
      try (ResultSet expected = tree.executeQuery(sql);
          ResultSet actual = table.executeQuery(sql)) {
        assertTrue(expected.next());
        assertTrue(actual.next());
        assertEquals("ShowTrigger", actual.getString("TriggerName"));
        final String ddl = actual.getString("Create Trigger");
        assertEquals(expected.getString(2), ddl);
        assertTrue(ddl, ddl.contains("`UserName`='******'"));
        assertFalse(actual.next());
      } finally {
        tree.execute("DROP TRIGGER ShowTrigger");
      }
      assertShowCreateFails(table, sql, TSStatusCode.EXECUTE_STATEMENT_ERROR);
    }
  }

  @Test
  public void testShowCreateContinuousQuery() throws SQLException {
    final String ddl =
        "CREATE CQ `Show-CQ` BEGIN SELECT count(s) INTO root.showCq.d(total) "
            + "FROM root.showCq.d GROUP BY(10m) END";
    try (Connection treeConnection = EnvFactory.getEnv().getConnection();
        Statement tree = treeConnection.createStatement();
        Connection tableConnection = EnvFactory.getEnv().getTableConnection();
        Statement table = tableConnection.createStatement()) {
      tree.execute(ddl);
      try {
        for (String sql :
            new String[] {
              "SHOW CREATE CQ \"Show-CQ\"", "SHOW CREATE CONTINUOUS QUERY \"Show-CQ\""
            }) {
          try (ResultSet result = table.executeQuery(sql)) {
            assertTrue(result.next());
            assertEquals("Show-CQ", result.getString("CQId"));
            assertEquals(ddl, result.getString("Create Continuous Query"));
            assertFalse(result.next());
          }
        }
      } finally {
        tree.execute("DROP CQ `Show-CQ`");
      }
      assertShowCreateFails(table, "SHOW CREATE CQ \"Show-CQ\"", TSStatusCode.NO_SUCH_CQ);
    }
  }

  @Test
  public void testShowCreateTreeMetadataPrivileges() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getTableConnection();
        Statement admin = connection.createStatement()) {
      admin.execute("CREATE USER metadata_reader 'IoTDB!Test2024'");
      try (Connection reader =
              EnvFactory.getEnv()
                  .getConnection("metadata_reader", "IoTDB!Test2024", BaseEnv.TABLE_SQL_DIALECT);
          Statement statement = reader.createStatement()) {
        assertShowCreateFails(
            statement, "SHOW CREATE TRIGGER missing_trigger", TSStatusCode.NO_PERMISSION);
        assertShowCreateFails(statement, "SHOW CREATE CQ missing_cq", TSStatusCode.NO_PERMISSION);
      } finally {
        admin.execute("DROP USER metadata_reader");
      }
    }
  }

  private static void assertShowCreateFails(Statement statement, String sql, TSStatusCode code) {
    final SQLException error = assertThrows(SQLException.class, () -> statement.executeQuery(sql));
    assertTrue(error.getMessage(), error.getMessage().startsWith(code.getStatusCode() + ":"));
  }

  /**
   * Request CREATE statements for information_schema and __audit, verifying both system databases
   * reject SHOW CREATE with the expected diagnostic rather than exposing a creation statement.
   */
  @Test
  public void testShowCreateInformationSchemaDatabase() throws SQLException {
    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      assertShowCreateSystemDatabaseFails(statement, "information_schema");
      assertShowCreateSystemDatabaseFails(statement, "__audit");
    }
  }

  private static void assertDatabaseNeedLastCache(
      final Statement statement, final String database, final boolean expected)
      throws SQLException {
    try (final ResultSet resultSet = statement.executeQuery("SHOW DATABASES DETAILS")) {
      boolean found = false;
      while (resultSet.next()) {
        if (!database.equals(resultSet.getString("Database"))) {
          continue;
        }
        found = true;
        assertEquals(expected, resultSet.getBoolean("NeedLastCache"));
      }
      assertTrue(found);
    }

    TestUtils.assertResultSetEqual(
        statement.executeQuery(
            "select database, need_last_cache from information_schema.databases where database = '"
                + database
                + "'"),
        "database,need_last_cache,",
        Collections.singleton(database + "," + expected + ","));
  }

  private static void assertShowCreateSystemDatabaseFails(
      final Statement statement, final String database) throws SQLException {
    try {
      statement.executeQuery("show create database " + database);
      fail("show create database " + database + " shouldn't succeed");
    } catch (final SQLException e) {
      assertEquals("701: The system database does not support show create.", e.getMessage());
    }
  }

  /**
   * Reject illegal database-name characters, then create a backtick-containing name and verify
   * quoted table creation, insertion, queries, device metadata, and attribute updates succeed.
   */
  @Test
  public void testDatabaseWithSpecificCharacters() throws SQLException {
    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      try {
        statement.execute("create database \"````x.\"");
        fail("create database ````x. shouldn't succeed because it contains '.'");
      } catch (final SQLException e) {
        assertEquals(
            "509: ````x. is not a legal path, because the database name can only contain english or chinese characters, numbers, backticks and underscores.",
            e.getMessage());
      }

      try {
        statement.execute("create database \"#\"");
        fail("create database # shouldn't succeed because it contains illegal character '#'");
      } catch (final SQLException e) {
        assertEquals(
            "509: # is not a legal path, because the database name can only contain english or chinese characters, numbers, backticks and underscores.",
            e.getMessage());
      }

      statement.execute("create database \"````x\"");

      try (final ResultSet resultSet = statement.executeQuery("SHOW DATABASES")) {
        assertTrue(resultSet.next());
        assertEquals("````x", resultSet.getString(1));
        assertTrue(resultSet.next());
        assertEquals("information_schema", resultSet.getString(1));
        assertFalse(resultSet.next());
      }

      statement.execute("use \"````x\"");

      statement.execute("create table table0 (a tag, b attribute, c int32)");

      statement.execute("desc table0");
      statement.execute("desc \"````x\".table0");

      statement.execute("show tables");
      statement.execute("show tables from \"````x\"");

      statement.execute("insert into table0 (time, a, b, c) values(0, '1', '2', 3)");
      statement.execute("insert into \"````x\".table0 (time, a, b, c) values(1, '1', '2', 3)");

      TestUtils.assertResultSetEqual(
          statement.executeQuery("select a, b, c from \"````x\".table0 where time = 0"),
          "a,b,c,",
          Collections.singleton("1,2,3,"));

      TestUtils.assertResultSetEqual(
          statement.executeQuery("show devices from table0"),
          "a,b,",
          Collections.singleton("1,2,"));

      statement.execute("update \"````x\".table0 set b = '4'");

      TestUtils.assertResultSetEqual(
          statement.executeQuery("show devices from table0"),
          "a,b,",
          Collections.singleton("1,4,"));
    }
  }

  /**
   * Check read-only system metadata and ordinary-user visibility, then verify administrator
   * metadata for tables, views, pipes, functions, configuration, and the running cluster.
   */
  @Test
  public void testInformationSchema() throws SQLException {
    // Use a normal user to test visibility
    try (final Connection adminCon = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement adminStmt = adminCon.createStatement()) {
      adminStmt.execute("create user test 'IoTDB!Test2024'");
      adminStmt.execute("create pipe test ('sink'='do-nothing-sink')");
    }

    try (final Connection connection =
            EnvFactory.getEnv().getConnection("test", "IoTDB!Test2024", BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      // Test unsupported write plans
      final Set<String> writeSQLs =
          new HashSet<>(
              Arrays.asList(
                  "create database information_schema",
                  "drop database information_schema",
                  // table in information_schema do not have the time column, add time column just
                  // for simulate the base table
                  "create table information_schema.tableA (time timestamp time)",
                  "alter table information_schema.tableA add column a id",
                  "alter table information_schema.tableA set properties ttl=default",
                  // given that create table in information_schema is not allowed, skip insert
                  // "insert into information_schema.tables (database) values('db')",
                  "update information_schema.tables set status='RUNNING'"));

      for (final String writeSQL : writeSQLs) {
        try {
          statement.execute(writeSQL);
          fail("information_schema does not support write");
        } catch (final SQLException e) {
          assertEquals(
              "701: The database 'information_schema' can only be queried", e.getMessage());
        }
      }

      statement.execute("use information_schema");

      TestUtils.assertResultSetEqual(
          statement.executeQuery("show databases"),
          "Database,TTL(ms),SchemaReplicationFactor,DataReplicationFactor,TimePartitionInterval,",
          Collections.singleton("information_schema,INF,null,null,null,"));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("show tables"),
          "TableName,TTL(ms),",
          Arrays.asList(
              "columns,INF,",
              "config_nodes,INF,",
              "configurations,INF,",
              "connections,INF,",
              "current_queries,INF,",
              "data_nodes,INF,",
              "databases,INF,",
              "drop_table_column_procedures,INF,",
              "drop_table_procedures,INF,",
              "functions,INF,",
              "keywords,INF,",
              "nodes,INF,",
              "pipe_memory,INF,",
              "pipe_plugins,INF,",
              "pipes,INF,",
              "queries,INF,",
              "queries_costs_histogram,INF,",
              "receivers,INF,",
              "regions,INF,",
              "services,INF,",
              "subscriptions,INF,",
              "table_disk_usage,INF,",
              "tables,INF,",
              "topics,INF,",
              "views,INF,"));

      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc databases"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "database,STRING,TAG,",
                  "ttl(ms),STRING,ATTRIBUTE,",
                  "schema_replication_factor,INT32,ATTRIBUTE,",
                  "data_replication_factor,INT32,ATTRIBUTE,",
                  "time_partition_interval,INT64,ATTRIBUTE,",
                  "schema_region_group_num,INT32,ATTRIBUTE,",
                  "max_schema_region_group_num,INT32,ATTRIBUTE,",
                  "data_region_group_num,INT32,ATTRIBUTE,",
                  "max_data_region_group_num,INT32,ATTRIBUTE,",
                  "need_last_cache,BOOLEAN,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc tables"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "database,STRING,TAG,",
                  "table_name,STRING,TAG,",
                  "ttl(ms),STRING,ATTRIBUTE,",
                  "status,STRING,ATTRIBUTE,",
                  "comment,STRING,ATTRIBUTE,",
                  "table_type,STRING,ATTRIBUTE,",
                  "need_last_cache,BOOLEAN,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc columns"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "database,STRING,TAG,",
                  "table_name,STRING,TAG,",
                  "column_name,STRING,TAG,",
                  "datatype,STRING,ATTRIBUTE,",
                  "category,STRING,ATTRIBUTE,",
                  "status,STRING,ATTRIBUTE,",
                  "comment,STRING,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc queries"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "query_id,STRING,TAG,",
                  "start_time,TIMESTAMP,ATTRIBUTE,",
                  "datanode_id,INT32,ATTRIBUTE,",
                  "elapsed_time,FLOAT,ATTRIBUTE,",
                  "statement,STRING,ATTRIBUTE,",
                  "user,STRING,ATTRIBUTE,",
                  "wait_time_in_server,FLOAT,ATTRIBUTE,",
                  "client_ip,STRING,ATTRIBUTE,",
                  "timeout,INT64,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc pipes"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "id,STRING,TAG,",
                  "creation_time,TIMESTAMP,ATTRIBUTE,",
                  "state,STRING,ATTRIBUTE,",
                  "pipe_source,STRING,ATTRIBUTE,",
                  "pipe_processor,STRING,ATTRIBUTE,",
                  "pipe_sink,STRING,ATTRIBUTE,",
                  "exception_message,STRING,ATTRIBUTE,",
                  "remaining_event_count,INT64,ATTRIBUTE,",
                  "estimated_remaining_seconds,DOUBLE,ATTRIBUTE,",
                  "is_degraded,BOOLEAN,ATTRIBUTE,",
                  "recent_failures,STRING,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc pipe_memory"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "block_id,INT64,TAG,",
                  "name,STRING,TAG,",
                  "category,STRING,TAG,",
                  "pipe_name,STRING,ATTRIBUTE,",
                  "pipe_model,STRING,ATTRIBUTE,",
                  "memory_usage_in_bytes,INT64,ATTRIBUTE,",
                  "peak_memory_size_in_bytes,INT64,ATTRIBUTE,",
                  "max_memory_size_in_bytes,INT64,ATTRIBUTE,",
                  "allocation_time,TIMESTAMP,ATTRIBUTE,",
                  "assigner,STRING,ATTRIBUTE,",
                  "parent_block_id,INT64,ATTRIBUTE,",
                  "hierarchy_level,INT32,ATTRIBUTE,",
                  "accounted_memory_usage_in_bytes,INT64,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc receivers"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "receiver_node_type,STRING,TAG,",
                  "receiver_node_id,INT32,TAG,",
                  "protocol,STRING,TAG,",
                  "sender_address,STRING,TAG,",
                  "sender_ports,STRING,ATTRIBUTE,",
                  "connection_count,INT32,ATTRIBUTE,",
                  "pipe_count,INT32,ATTRIBUTE,",
                  "pipe_ids,STRING,ATTRIBUTE,",
                  "user_name,STRING,TAG,",
                  "sender_cluster_id,STRING,TAG,",
                  "last_handshake_time,TIMESTAMP,ATTRIBUTE,",
                  "last_transfer_time,TIMESTAMP,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc pipe_plugins"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "plugin_name,STRING,TAG,",
                  "plugin_type,STRING,ATTRIBUTE,",
                  "class_name,STRING,ATTRIBUTE,",
                  "plugin_jar,STRING,ATTRIBUTE,",
                  "exception_message,STRING,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc topics"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList("topic_name,STRING,TAG,", "topic_configs,STRING,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc subscriptions"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "topic_name,STRING,TAG,",
                  "consumer_group_name,STRING,TAG,",
                  "subscribed_consumers,STRING,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc services"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "service_name,STRING,TAG,",
                  "datanode_id,INT32,ATTRIBUTE,",
                  "state,STRING,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc views"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "database,STRING,TAG,",
                  "table_name,STRING,TAG,",
                  "view_definition,STRING,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc functions"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "function_table,STRING,TAG,",
                  "function_type,STRING,ATTRIBUTE,",
                  "class_name(udf),STRING,ATTRIBUTE,",
                  "state,STRING,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc configurations"),
          "ColumnName,DataType,Category,",
          new HashSet<>(Arrays.asList("variable,STRING,TAG,", "value,STRING,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc keywords"),
          "ColumnName,DataType,Category,",
          new HashSet<>(Arrays.asList("word,STRING,TAG,", "reserved,INT32,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc nodes"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "node_id,INT32,TAG,",
                  "node_type,STRING,ATTRIBUTE,",
                  "status,STRING,ATTRIBUTE,",
                  "status_reason,STRING,ATTRIBUTE,",
                  "internal_address,STRING,ATTRIBUTE,",
                  "internal_port,INT32,ATTRIBUTE,",
                  "version,STRING,ATTRIBUTE,",
                  "build_info,STRING,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc config_nodes"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "node_id,INT32,TAG,",
                  "config_consensus_port,INT32,ATTRIBUTE,",
                  "role,STRING,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc data_nodes"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "node_id,INT32,TAG,",
                  "data_region_num,INT32,ATTRIBUTE,",
                  "schema_region_num,INT32,ATTRIBUTE,",
                  "rpc_address,STRING,ATTRIBUTE,",
                  "rpc_port,INT32,ATTRIBUTE,",
                  "mpp_port,INT32,ATTRIBUTE,",
                  "data_consensus_port,INT32,ATTRIBUTE,",
                  "schema_consensus_port,INT32,ATTRIBUTE,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("desc table_disk_usage"),
          "ColumnName,DataType,Category,",
          new HashSet<>(
              Arrays.asList(
                  "database,STRING,FIELD,",
                  "table_name,STRING,FIELD,",
                  "table_type,STRING,FIELD,",
                  "datanode_id,INT32,FIELD,",
                  "region_id,INT32,FIELD,",
                  "time_partition,INT64,FIELD,",
                  "size_in_bytes,INT64,FIELD,")));

      // Only root user is allowed
      Assert.assertThrows(SQLException.class, () -> statement.execute("select * from regions"));
      Assert.assertThrows(SQLException.class, () -> statement.execute("select * from topics"));
      Assert.assertThrows(
          SQLException.class, () -> statement.execute("select * from subscriptions"));
      Assert.assertThrows(
          SQLException.class, () -> statement.execute("select * from configurations"));
      Assert.assertThrows(SQLException.class, () -> statement.execute("select * from nodes"));
      Assert.assertThrows(
          SQLException.class, () -> statement.execute("select * from config_nodes"));
      Assert.assertThrows(SQLException.class, () -> statement.execute("select * from data_nodes"));
      Assert.assertThrows(
          SQLException.class, () -> statement.executeQuery("select * from pipe_plugins"));
      Assert.assertThrows(
          SQLException.class, () -> statement.executeQuery("select * from pipe_memory"));
      Assert.assertThrows(SQLException.class, () -> statement.executeQuery("SHOW PIPE MEMORY"));
      Assert.assertThrows(
          SQLException.class, () -> statement.executeQuery("select * from table_disk_usage"));

      // Filter out not self-created pipes
      TestUtils.assertResultSetEqual(
          statement.executeQuery("select * from pipes"),
          "id,creation_time,state,pipe_source,pipe_processor,pipe_sink,exception_message,remaining_event_count,estimated_remaining_seconds,is_degraded,recent_failures,",
          Collections.emptySet());

      // No auth needed

      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "select distinct(function_type) from information_schema.functions"),
          "function_type,",
          new HashSet<>(
              Arrays.asList(
                  "built-in scalar function,",
                  "built-in aggregate function,",
                  "built-in table function,")));

      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "select * from information_schema.keywords where reserved > 0 limit 1"),
          "word,reserved,",
          Collections.singleton("ACCOUNT,1,"));
    }

    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement();
        final Statement diagnosticStatement = TestUtils.createSingleNodeStatement(connection)) {
      // Test table query
      statement.execute("use information_schema");

      try (final ResultSet resultSet = diagnosticStatement.executeQuery("SHOW PIPE MEMORY")) {
        final ResultSetMetaData metaData = resultSet.getMetaData();
        assertEquals(13, metaData.getColumnCount());
        assertEquals("block_id", metaData.getColumnName(1));
        assertEquals("name", metaData.getColumnName(2));
        assertEquals("category", metaData.getColumnName(3));
        assertEquals("pipe_name", metaData.getColumnName(4));
        assertEquals("pipe_model", metaData.getColumnName(5));
        assertEquals("memory_usage_in_bytes", metaData.getColumnName(6));
        assertEquals("peak_memory_size_in_bytes", metaData.getColumnName(7));
        assertEquals("max_memory_size_in_bytes", metaData.getColumnName(8));
        assertEquals("allocation_time", metaData.getColumnName(9));
        assertEquals("assigner", metaData.getColumnName(10));
        assertEquals("parent_block_id", metaData.getColumnName(11));
        assertEquals("hierarchy_level", metaData.getColumnName(12));
        assertEquals("accounted_memory_usage_in_bytes", metaData.getColumnName(13));
        boolean hasFloatingMemory = false;
        while (resultSet.next()) {
          if ("FloatingMemory".equals(resultSet.getString(2))) {
            assertTrue(resultSet.getLong("memory_usage_in_bytes") >= 0);
            assertNull(resultSet.getObject("pipe_name"));
            assertNull(resultSet.getObject("pipe_model"));
            hasFloatingMemory = true;
          }
        }
        assertTrue(hasFloatingMemory);
      }
      try (final ResultSet resultSet =
          diagnosticStatement.executeQuery("select * from information_schema.pipe_memory")) {
        boolean hasFloatingMemory = false;
        while (resultSet.next()) {
          if ("FloatingMemory".equals(resultSet.getString(2))) {
            assertTrue(resultSet.getLong("memory_usage_in_bytes") >= 0);
            assertNull(resultSet.getObject("pipe_name"));
            assertNull(resultSet.getObject("pipe_model"));
            hasFloatingMemory = true;
          }
        }
        assertTrue(hasFloatingMemory);
      }

      statement.execute("create database test");
      statement.execute(
          "create table test.test (a tag, b attribute, c int32 comment 'turbine') comment 'test'");
      statement.execute(
          "CREATE VIEW test.view_table (tag1 STRING TAG,tag2 STRING TAG,s11 INT32 FIELD,s3 INT32 FIELD FROM s2) RESTRICT WITH (ttl=100) AS root.\"a\".**");

      try (final ResultSet resultSet = statement.executeQuery("select * from databases")) {
        final ResultSetMetaData metaData = resultSet.getMetaData();
        final List<TsTableColumnSchema> expectedColumnSchemas =
            InformationSchema.getSchemaTables().get(InformationSchema.DATABASES).getColumnList();
        assertEquals(expectedColumnSchemas.size(), metaData.getColumnCount());
        for (int i = 0; i < expectedColumnSchemas.size(); i++) {
          assertEquals(expectedColumnSchemas.get(i).getColumnName(), metaData.getColumnName(i + 1));
        }

        int cnt = 0;
        while (resultSet.next()) {
          if ("information_schema".equals(resultSet.getString(1))) {
            for (int columnIndex = 3; columnIndex <= 9; columnIndex++) {
              assertNull(resultSet.getObject(columnIndex));
            }
            assertFalse(resultSet.getBoolean(10));
          } else {
            assertEquals("test", resultSet.getString(1));
            assertEquals("INF", resultSet.getString(2));
            assertEquals(1, resultSet.getInt(3));
            assertEquals(1, resultSet.getInt(4));
            assertEquals(604800000, resultSet.getLong(5));
            assertEquals(0, resultSet.getInt(6));
            assertTrue(resultSet.getInt(7) >= 1);
            assertEquals(0, resultSet.getInt(8));
            assertTrue(resultSet.getInt(9) >= 2);
            assertTrue(resultSet.getBoolean(10));
          }
          cnt++;
        }
        assertEquals(2, cnt);
      }
      TestUtils.assertResultSetEqual(
          statement.executeQuery("show devices from tables where status = 'USING'"),
          "database,table_name,ttl(ms),status,comment,table_type,need_last_cache,",
          new HashSet<>(
              Arrays.asList(
                  "information_schema,databases,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,tables,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,drop_table_column_procedures,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,drop_table_procedures,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,columns,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,queries,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,regions,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,pipe_memory,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,topics,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,pipe_plugins,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,pipes,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,receivers,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,services,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,subscriptions,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,views,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,functions,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,configurations,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,keywords,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,nodes,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,table_disk_usage,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,config_nodes,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,data_nodes,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,connections,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,current_queries,INF,USING,null,SYSTEM VIEW,false,",
                  "information_schema,queries_costs_histogram,INF,USING,null,SYSTEM VIEW,false,",
                  "test,test,INF,USING,test,BASE TABLE,true,",
                  "test,view_table,100,USING,null,VIEW FROM TREE,true,")));
      // Include all system tables and the table and view created in the test database.
      TestUtils.assertResultSetEqual(
          statement.executeQuery("count devices from tables where status = 'USING'"),
          "count(devices),",
          Collections.singleton((InformationSchema.getSchemaTables().size() + 2) + ","));
      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "select * from columns where table_name = 'queries' or database = 'test'"),
          "database,table_name,column_name,datatype,category,status,comment,",
          new HashSet<>(
              Arrays.asList(
                  "information_schema,queries,query_id,STRING,TAG,USING,null,",
                  "information_schema,queries,start_time,TIMESTAMP,ATTRIBUTE,USING,null,",
                  "information_schema,queries,datanode_id,INT32,ATTRIBUTE,USING,null,",
                  "information_schema,queries,elapsed_time,FLOAT,ATTRIBUTE,USING,null,",
                  "information_schema,queries,statement,STRING,ATTRIBUTE,USING,null,",
                  "information_schema,queries,user,STRING,ATTRIBUTE,USING,null,",
                  "information_schema,queries,wait_time_in_server,FLOAT,ATTRIBUTE,USING,null,",
                  "information_schema,queries,client_ip,STRING,ATTRIBUTE,USING,null,",
                  "information_schema,queries,timeout,INT64,ATTRIBUTE,USING,null,",
                  "test,test,time,TIMESTAMP,TIME,USING,null,",
                  "test,test,a,STRING,TAG,USING,null,",
                  "test,test,b,STRING,ATTRIBUTE,USING,null,",
                  "test,test,c,INT32,FIELD,USING,turbine,",
                  "test,view_table,time,TIMESTAMP,TIME,USING,null,",
                  "test,view_table,tag1,STRING,TAG,USING,null,",
                  "test,view_table,tag2,STRING,TAG,USING,null,",
                  "test,view_table,s11,INT32,FIELD,USING,null,",
                  "test,view_table,s3,INT32,FIELD,USING,null,")));

      statement.execute(
          "create pipe a2b with source('double-living'='true') with sink ('sink'='write-back-sink')");
      TestUtils.assertResultSetEqual(
          statement.executeQuery("select id from pipes where creation_time > 0"),
          "id,",
          new HashSet<>(Arrays.asList("a2b,", "test,")));
      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "select * from pipe_plugins where plugin_name = 'IOTDB-THRIFT-SINK'"),
          "plugin_name,plugin_type,class_name,plugin_jar,exception_message,",
          Collections.singleton(
              "IOTDB-THRIFT-SINK,Builtin,org.apache.iotdb.commons.pipe.agent.plugin.builtin.sink.iotdb.thrift.IoTDBThriftSink,null,null,"));

      TestUtils.assertResultSetEqual(
          statement.executeQuery("select * from views"),
          "database,table_name,view_definition,",
          Collections.singleton(
              "test,view_table,CREATE VIEW \"view_table\" (\"time\" TIMESTAMP TIME,\"tag1\" STRING TAG,\"tag2\" STRING TAG,\"s11\" INT32 FIELD,\"s3\" INT32 FIELD FROM \"s2\") RESTRICT WITH (ttl=100) AS root.\"a\".**,"));

      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "select distinct(function_type) from information_schema.functions"),
          "function_type,",
          new HashSet<>(
              Arrays.asList(
                  "built-in scalar function,",
                  "built-in aggregate function,",
                  "built-in table function,")));

      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "select value from information_schema.configurations where variable = 'TimestampPrecision'"),
          "value,",
          Collections.singleton("ms,"));

      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "select * from information_schema.keywords where reserved > 0 limit 1"),
          "word,reserved,",
          Collections.singleton("ACCOUNT,1,"));

      TestUtils.assertResultSetEqual(
          statement.executeQuery("select distinct(status) from information_schema.nodes"),
          "status,",
          Collections.singleton("Running,"));

      TestUtils.assertResultSetEqual(
          statement.executeQuery("select count(*) from information_schema.config_nodes"),
          "_col0,",
          Collections.singleton(EnvFactory.getEnv().getConfigNodeWrapperList().size() + ","));

      Set<String> resultSet = new HashSet<>();
      resultSet.add("0,");
      for (int i = 1; i < EnvFactory.getEnv().getDataNodeWrapperList().size(); i++) {
        resultSet.add("0,");
      }
      TestUtils.assertResultSetEqual(
          statement.executeQuery("select data_region_num from information_schema.data_nodes"),
          "data_region_num,",
          resultSet);
    }
  }

  /**
   * Create tree and table databases named test, exercise independent data and cache properties,
   * then verify dropping the table database preserves the tree database and model-specific counts.
   */
  @Test
  public void testMixedDatabase() throws SQLException {
    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      statement.execute("create database test");
      statement.execute("use test");
      statement.execute("create table table1(id1 tag, s1 string)");
      statement.execute("insert into table1 values(0, 'd1', null), (1,'d1', 1)");
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute("create database root.test");
      statement.execute("alter database root.test WITH NEED_LAST_CACHE=false");
      try (final ResultSet resultSet = statement.executeQuery("SHOW DATABASES DETAILS root.test")) {
        assertTrue(resultSet.next());
        assertEquals("root.test", resultSet.getString("Database"));
        assertFalse(resultSet.getBoolean("NeedLastCache"));
        assertFalse(resultSet.next());
      }
      Assert.assertThrows(
          IoTDBSQLException.class,
          () ->
              statement.execute(
                  "alter database root.test WITH MAX_SCHEMA_REGION_GROUP_NUM=2, MAX_DATA_REGION_GROUP_NUM=3"));
      statement.execute("insert into root.test.d1 (s1) values(1)");
      statement.execute("drop database root.test");
    }

    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      statement.execute("use test");
      // Avoid clearing table cache
      statement.execute("select * from table1");

      try (final ResultSet resultSet = statement.executeQuery("SHOW DATABASES DETAILS")) {
        assertTrue(resultSet.next());
        assertEquals("information_schema", resultSet.getString(1));
        assertTrue(resultSet.next());
        assertEquals("test", resultSet.getString(1));
        assertFalse(resultSet.next());
      }

      // Test adjustMaxRegionGroupNum
      statement.execute(
          "create table table2(region_id STRING TAG, plant_id STRING TAG, color STRING ATTRIBUTE, temperature FLOAT FIELD, speed DOUBLE FIELD)");
      statement.execute(
          "insert into table2(region_id, plant_id, color, temperature, speed) values(1, 1, 1, 1, 1)");

      statement.execute("create database test1");
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute("create database root.test");
    }

    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      TestUtils.assertResultSetEqual(
          statement.executeQuery("count databases"), "count,", Collections.singleton("3,"));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("select count(*) from information_schema.databases"),
          "_col0,",
          Collections.singleton("3,"));
      statement.execute("drop database test");
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {
      // One for AUDIT database
      TestUtils.assertResultSetSize(statement.executeQuery("show databases"), 1);
    }
  }

  /**
   * Create table database {@code root} alongside tree databases {@code root.db} and {@code
   * root.other}, then verify tree writes persist to the tree databases so normal queries and last
   * queries stay consistent and region lookups do not fall back to the table {@code root} database.
   */
  @Test
  public void testMixedRootDatabase() throws SQLException {
    final BaseEnv env = EnvFactory.getEnv();
    try (final Connection nodeTreeConnection = env.getConnection(env.getDataNodeWrapper(0));
        final Statement nodeTree = nodeTreeConnection.createStatement();
        final Connection nodeTableConnection =
            env.getConnection(
                env.getDataNodeWrapper(0),
                SessionConfig.DEFAULT_USER,
                SessionConfig.DEFAULT_PASSWORD,
                BaseEnv.TABLE_SQL_DIALECT);
        final Statement nodeTable = nodeTableConnection.createStatement();
        final Connection treeConnection = env.getConnection();
        final Statement tree = treeConnection.createStatement();
        final Connection tableConnection = env.getTableConnection();
        final Statement table = tableConnection.createStatement()) {
      try {
        nodeTree.execute("create database root.db");
        nodeTree.execute("create database root.other");
        nodeTree.execute("create timeseries root.db.d1.s1 INT32");
        nodeTree.execute("insert into root.db.d1(time, s1) values(1, 1)");

        // Invalidate partition caches so DataNode 0 caches table database "root" before tree DBs.
        nodeTable.execute("create database root");
        nodeTable.execute("create database temp_invalidate");
        nodeTable.execute("drop database temp_invalidate");
        nodeTable.execute("use root");
        nodeTable.execute("create table table1(id1 tag, s1 int32)");
        nodeTable.execute("insert into table1(time, id1, s1) values(1, 't1', 100)");

        // Write on the same DataNode whose PartitionCache now holds table database "root".
        nodeTree.execute("insert into root.db.d1(time, s1) values(2, 2)");
        nodeTree.execute("create timeseries root.other.d1.s1 INT32");
        nodeTree.execute("insert into root.other.d1(time, s1) values(1, 10)");
        nodeTree.execute("flush");

        TestUtils.assertResultSetEqual(
            tree.executeQuery("select s1 from root.db.d1"),
            "Time,root.db.d1.s1,",
            Arrays.asList("1,1,", "2,2,"));
        TestUtils.assertResultSetEqual(
            tree.executeQuery("select last s1 from root.db.d1"),
            "Time,Timeseries,Value,DataType,",
            Collections.singleton("2,root.db.d1.s1,2,INT32,"));

        TestUtils.assertResultSetEqual(
            tree.executeQuery("select s1 from root.other.d1"),
            "Time,root.other.d1.s1,",
            Collections.singleton("1,10,"));
        TestUtils.assertResultSetEqual(
            tree.executeQuery("select last s1 from root.other.d1"),
            "Time,Timeseries,Value,DataType,",
            Collections.singleton("1,root.other.d1.s1,10,INT32,"));

        TestUtils.assertResultSetEqual(
            table.executeQuery("select id1, s1 from root.table1 where time = 1"),
            "id1,s1,",
            Collections.singleton("t1,100,"));

        try (final ResultSet resultSet =
            tree.executeQuery("show data regionid where device=root.nonexistent.d1")) {
          assertFalse(resultSet.next());
        }
        try (final ResultSet resultSet =
            tree.executeQuery("show data regionid where device=root.db.d1")) {
          assertTrue(resultSet.next());
        }

        // Dropping table database "root" must leave tree database "root.db" data intact.
        table.execute("drop database root");
        TestUtils.assertResultSetEqual(
            tree.executeQuery("select s1 from root.db.d1"),
            "Time,root.db.d1.s1,",
            Arrays.asList("1,1,", "2,2,"));
      } finally {
        for (final String treeDb : Arrays.asList("root.db", "root.other")) {
          final boolean exists;
          try (final ResultSet resultSet = tree.executeQuery("SHOW DATABASES " + treeDb)) {
            exists = resultSet.next();
          }
          if (exists) {
            tree.execute("DELETE DATABASE " + treeDb);
          }
        }
      }
    }
  }

  /**
   * Create two table databases and verify both COUNT DATABASES and information_schema include
   * exactly these databases plus the built-in information_schema database in their totals.
   */
  @Test
  public void testCountDatabases() throws SQLException {
    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      statement.execute("create database db1");
      statement.execute("create database db2");

      TestUtils.assertResultSetEqual(
          statement.executeQuery("count databases"), "count,", Collections.singleton("3,"));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("select count(*) from information_schema.databases"),
          "_col0,",
          Collections.singleton("3,"));
    }
  }

  /**
   * Under the default AUTO region policy, reject explicit maximum data-region counts in both CREATE
   * and ALTER DATABASE while accepting database creation without that property.
   */
  @Test
  public void testMaxRegionGroupNumRejectedInAutoPolicy() throws SQLException {
    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      try {
        statement.execute("create database test_max with(max_data_region_group_num=4)");
        fail("max_data_region_group_num should be rejected under AUTO policy");
      } catch (final SQLException e) {
        assertTrue(
            e.getMessage()
                .contains(
                    "max_data_region_group_num can only be set when data_region_group_extension_policy is CUSTOM"));
      }

      statement.execute("create database test_max");
      try {
        statement.execute("alter database test_max set properties max_data_region_group_num=4");
        fail("max_data_region_group_num should be rejected under AUTO policy");
      } catch (final SQLException e) {
        assertTrue(
            e.getMessage()
                .contains(
                    "max_data_region_group_num can only be set when data_region_group_extension_policy is CUSTOM"));
      }
    }
  }

  /**
   * Start a new user without database access, grant SELECT, then grant DROP and verify metadata
   * visibility and rejected ALTER/DROP operations follow the permissions at each step.
   */
  @Test
  public void testDBAuth() throws SQLException {
    try (final Connection adminCon = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement adminStmt = adminCon.createStatement()) {
      adminStmt.execute("create user test 'IoTDB!Test2024'");
      adminStmt.execute("create database db");
      adminStmt.execute(
          "create pipe a2b with source('double-living'='true') with sink ('sink'='write-back-sink')");
    }

    try (final Connection userCon =
            EnvFactory.getEnv().getConnection("test", "IoTDB!Test2024", BaseEnv.TABLE_SQL_DIALECT);
        final Statement userStmt = userCon.createStatement()) {
      TestUtils.assertResultSetEqual(
          userStmt.executeQuery("count databases"), "count,", Collections.singleton("1,"));
      TestUtils.assertResultSetEqual(
          userStmt.executeQuery("show databases"),
          "Database,TTL(ms),SchemaReplicationFactor,DataReplicationFactor,TimePartitionInterval,",
          Collections.singleton("information_schema,INF,null,null,null,"));
      TestUtils.assertResultSetEqual(
          userStmt.executeQuery("select * from information_schema.databases"),
          "database,ttl(ms),schema_replication_factor,data_replication_factor,time_partition_interval,schema_region_group_num,max_schema_region_group_num,data_region_group_num,max_data_region_group_num,need_last_cache,",
          Collections.singleton(
              "information_schema,INF,null,null,null,null,null,null,null,false,"));
    }

    try (final Connection adminCon = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement adminStmt = adminCon.createStatement()) {
      adminStmt.execute("GRANT SELECT ON DATABASE DB to user test");

      // Information_schema does not support grant & revoke
      Assert.assertThrows(
          SQLException.class,
          () -> {
            adminStmt.execute("GRANT SELECT ON DATABASE information_schema to user test");
          });

      Assert.assertThrows(
          SQLException.class,
          () -> {
            adminStmt.execute("REVOKE SELECT ON information_schema.tables from user test");
          });
    }

    try (final Connection userCon =
            EnvFactory.getEnv().getConnection("test", "IoTDB!Test2024", BaseEnv.TABLE_SQL_DIALECT);
        final Statement userStmt = userCon.createStatement()) {
      TestUtils.assertResultSetEqual(
          userStmt.executeQuery("count databases"), "count,", Collections.singleton("2,"));
      try (final ResultSet resultSet = userStmt.executeQuery("SHOW DATABASES")) {
        final ResultSetMetaData metaData = resultSet.getMetaData();
        assertEquals(showDBColumnHeaders.size(), metaData.getColumnCount());
        for (int i = 0; i < showDBColumnHeaders.size(); i++) {
          assertEquals(showDBColumnHeaders.get(i).getColumnName(), metaData.getColumnName(i + 1));
        }
        Assert.assertTrue(resultSet.next());
        assertEquals("db", resultSet.getString(1));
        Assert.assertTrue(resultSet.next());
        assertEquals("information_schema", resultSet.getString(1));
        Assert.assertFalse(resultSet.next());
      }

      Assert.assertThrows(
          SQLException.class,
          () -> {
            userStmt.execute("alter database db set properties ttl=6600000");
          });

      Assert.assertThrows(
          SQLException.class,
          () -> {
            userStmt.execute("drop database db");
          });
    }

    try (final Connection adminCon = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement adminStmt = adminCon.createStatement()) {
      adminStmt.execute("GRANT DROP ON ANY to user test");
    }

    try (final Connection userCon =
            EnvFactory.getEnv().getConnection("test", "IoTDB!Test2024", BaseEnv.TABLE_SQL_DIALECT);
        final Statement userStmt = userCon.createStatement()) {
      userStmt.execute("drop database db");
    }
  }
}
