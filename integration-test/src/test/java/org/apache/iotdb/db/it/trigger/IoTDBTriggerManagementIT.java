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

package org.apache.iotdb.db.it.trigger;

import org.apache.iotdb.commons.schema.column.ColumnHeaderConstant;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.File;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class, ClusterIT.class})
public class IoTDBTriggerManagementIT {
  private static final String TRIGGER_COUNTER_PREFIX =
      System.getProperty("user.dir")
          + File.separator
          + "target"
          + File.separator
          + "test-classes"
          + File.separator;

  public static final String TRIGGER_JAR_PREFIX =
      new File(TRIGGER_COUNTER_PREFIX).toURI().toString();
  public static final String TRIGGER_FILE_TIMES_COUNTER =
      "org.apache.iotdb.db.trigger.example.TriggerFireTimesCounter";

  private static final String STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX =
      "statelessTriggerBeforeInsertionTriggerManagement_";

  private static final String STATELESS_TRIGGER_AFTER_INSERTION_PREFIX =
      "statelessTriggerAfterInsertionTriggerManagement_";

  private static final String STATEFUL_TRIGGER_BEFORE_INSERTION_PREFIX =
      "statefulTriggerBeforeInsertionTriggerManagement_";

  private static final String STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX =
      "statefulTriggerAfterInsertionTriggerManagement_";

  private static final String STATEFUL = "STATEFUL";

  private static final String STATELESS = "STATELESS";

  private static final String BEFORE_INSERT = "BEFORE_INSERT";

  private static final String AFTER_INSERT = "AFTER_INSERT";

  private static final String ACTIVE = "ACTIVE";

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().initClusterEnvironment();
    createTimeSeries();
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  private static void dropTriggerQuietly(Statement statement, String name) {
    try {
      statement.execute(String.format("drop trigger %s", name));
    } catch (SQLException ignored) {
      // trigger may not exist; ignore
    }
  }

  private static void createTimeSeries() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE root.test");
      statement.execute(
          "CREATE TIMESERIES root.test.stateless.a with datatype=INT32,encoding=PLAIN");
      statement.execute(
          "CREATE TIMESERIES root.test.stateless.b with datatype=INT32,encoding=PLAIN");
      statement.execute(
          "CREATE TIMESERIES root.test.stateless.c with datatype=INT32,encoding=PLAIN");
      statement.execute(
          "CREATE TIMESERIES root.test.stateful.a with datatype=INT32,encoding=PLAIN");
      statement.execute(
          "CREATE TIMESERIES root.test.stateful.b with datatype=INT32,encoding=PLAIN");
      statement.execute(
          "CREATE TIMESERIES root.test.stateful.c with datatype=INT32,encoding=PLAIN");
    } catch (SQLException throwable) {
      fail(throwable.getMessage());
    }
  }

  @Test
  public void testCreateTriggersNormally() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        Map<String, String[]> result =
            new HashMap<String, String[]>() {
              {
                put(
                    STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "a",
                    new String[] {
                      STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "a",
                      BEFORE_INSERT,
                      STATELESS,
                      ACTIVE,
                      "root.test.stateless.a",
                      TRIGGER_FILE_TIMES_COUNTER
                    });
                put(
                    STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all",
                    new String[] {
                      STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all",
                      BEFORE_INSERT,
                      STATELESS,
                      ACTIVE,
                      "root.test.stateless.*",
                      TRIGGER_FILE_TIMES_COUNTER
                    });
                put(
                    STATELESS_TRIGGER_AFTER_INSERTION_PREFIX + "a",
                    new String[] {
                      STATELESS_TRIGGER_AFTER_INSERTION_PREFIX + "a",
                      AFTER_INSERT,
                      STATELESS,
                      ACTIVE,
                      "root.test.stateless.a",
                      TRIGGER_FILE_TIMES_COUNTER
                    });
                put(
                    STATELESS_TRIGGER_AFTER_INSERTION_PREFIX + "all",
                    new String[] {
                      STATELESS_TRIGGER_AFTER_INSERTION_PREFIX + "all",
                      AFTER_INSERT,
                      STATELESS,
                      ACTIVE,
                      "root.test.stateless.*",
                      TRIGGER_FILE_TIMES_COUNTER
                    });
                put(
                    STATEFUL_TRIGGER_BEFORE_INSERTION_PREFIX + "a",
                    new String[] {
                      STATEFUL_TRIGGER_BEFORE_INSERTION_PREFIX + "a",
                      BEFORE_INSERT,
                      STATEFUL,
                      ACTIVE,
                      "root.test.stateful.a",
                      TRIGGER_FILE_TIMES_COUNTER
                    });
                put(
                    STATEFUL_TRIGGER_BEFORE_INSERTION_PREFIX + "all",
                    new String[] {
                      STATEFUL_TRIGGER_BEFORE_INSERTION_PREFIX + "all",
                      BEFORE_INSERT,
                      STATEFUL,
                      ACTIVE,
                      "root.test.stateful.*",
                      TRIGGER_FILE_TIMES_COUNTER
                    });
                put(
                    STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "a",
                    new String[] {
                      STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "a",
                      AFTER_INSERT,
                      STATEFUL,
                      ACTIVE,
                      "root.test.stateful.a",
                      TRIGGER_FILE_TIMES_COUNTER
                    });
                put(
                    STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "all",
                    new String[] {
                      STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "all",
                      AFTER_INSERT,
                      STATEFUL,
                      ACTIVE,
                      "root.test.stateful.*",
                      TRIGGER_FILE_TIMES_COUNTER
                    });
              }
            };

        // create stateless triggers before insertion
        statement.execute(
            String.format(
                "create stateless trigger %s before insert on root.test.stateless.a as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "a",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "a"));
        statement.execute(
            String.format(
                "create stateless trigger %s before insert on root.test.stateless.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));

        // create stateless triggers after insertion
        statement.execute(
            String.format(
                "create stateless trigger %s after insert on root.test.stateless.a as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATELESS_TRIGGER_AFTER_INSERTION_PREFIX + "a",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATELESS_TRIGGER_AFTER_INSERTION_PREFIX + "a"));
        statement.execute(
            String.format(
                "create stateless trigger %s after insert on root.test.stateless.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATELESS_TRIGGER_AFTER_INSERTION_PREFIX + "all",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATELESS_TRIGGER_AFTER_INSERTION_PREFIX + "all"));

        // create stateful triggers before insertion
        statement.execute(
            String.format(
                "create stateful trigger %s before insert on root.test.stateful.a as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATEFUL_TRIGGER_BEFORE_INSERTION_PREFIX + "a",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATEFUL_TRIGGER_BEFORE_INSERTION_PREFIX + "a"));
        statement.execute(
            String.format(
                "create stateful trigger %s before insert on root.test.stateful.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATEFUL_TRIGGER_BEFORE_INSERTION_PREFIX + "all",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATEFUL_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));

        // create stateful triggers after insertion
        statement.execute(
            String.format(
                "create stateful trigger %s after insert on root.test.stateful.a as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "a",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "a"));
        statement.execute(
            String.format(
                "create stateful trigger %s after insert on root.test.stateful.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "all",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "all"));
        ResultSet resultSet = statement.executeQuery("show triggers");
        int cnt = 0;
        while (resultSet.next()) {
          cnt++;
          String triggerName = resultSet.getString(ColumnHeaderConstant.TRIGGER_NAME);
          String[] triggerInformation = result.get(triggerName);
          assertEquals(triggerInformation[0], triggerName);
          assertEquals(triggerInformation[1], resultSet.getString(ColumnHeaderConstant.EVENT));
          assertEquals(triggerInformation[2], resultSet.getString(ColumnHeaderConstant.TYPE));
          assertEquals(triggerInformation[3], resultSet.getString(ColumnHeaderConstant.STATE));
          assertEquals(
              triggerInformation[4], resultSet.getString(ColumnHeaderConstant.PATH_PATTERN));
          assertEquals(triggerInformation[5], resultSet.getString(ColumnHeaderConstant.CLASS_NAME));
        }
        assertEquals(cnt, result.size());
      } finally {
        dropTriggerQuietly(statement, STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "a");
        dropTriggerQuietly(statement, STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all");
        dropTriggerQuietly(statement, STATELESS_TRIGGER_AFTER_INSERTION_PREFIX + "a");
        dropTriggerQuietly(statement, STATELESS_TRIGGER_AFTER_INSERTION_PREFIX + "all");
        dropTriggerQuietly(statement, STATEFUL_TRIGGER_BEFORE_INSERTION_PREFIX + "a");
        dropTriggerQuietly(statement, STATEFUL_TRIGGER_BEFORE_INSERTION_PREFIX + "all");
        dropTriggerQuietly(statement, STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "a");
        dropTriggerQuietly(statement, STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "all");
      }
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }

  @Test
  public void testCreateTriggersNormally2() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        Map<String, String[]> result =
            new HashMap<String, String[]>() {
              {
                put(
                    STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "a",
                    new String[] {
                      STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "a",
                      BEFORE_INSERT,
                      STATELESS,
                      ACTIVE,
                      "root.test.stateless.a",
                      TRIGGER_FILE_TIMES_COUNTER
                    });
              }
            };

        // create stateless triggers before insertion
        statement.execute(
            String.format(
                "create stateless trigger %s before insert on root.test.stateless.a as '%s' with (\"name\"=\"%s\")",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "a",
                TRIGGER_FILE_TIMES_COUNTER,
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "a"));

        ResultSet resultSet = statement.executeQuery("show triggers");
        int cnt = 0;
        while (resultSet.next()) {
          cnt++;
          String triggerName = resultSet.getString(ColumnHeaderConstant.TRIGGER_NAME);
          String[] triggerInformation = result.get(triggerName);
          assertEquals(triggerInformation[0], triggerName);
          assertEquals(triggerInformation[1], resultSet.getString(ColumnHeaderConstant.EVENT));
          assertEquals(triggerInformation[2], resultSet.getString(ColumnHeaderConstant.TYPE));
          assertEquals(triggerInformation[3], resultSet.getString(ColumnHeaderConstant.STATE));
          assertEquals(
              triggerInformation[4], resultSet.getString(ColumnHeaderConstant.PATH_PATTERN));
          assertEquals(triggerInformation[5], resultSet.getString(ColumnHeaderConstant.CLASS_NAME));
        }
        assertEquals(cnt, result.size());
      } finally {
        dropTriggerQuietly(statement, STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "a");
      }
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }

  @Test
  public void testCreateAndDropMultipleTimes() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            String.format(
                "create stateless trigger %s before insert on root.test.stateless.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));
        statement.execute(
            String.format(
                "create stateful trigger %s after insert on root.test.stateful.a as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "a",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "a"));

        // drop triggers
        statement.execute(
            String.format(
                "drop trigger if exists %s", STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));
        statement.execute(
            String.format("drop trigger %s", STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "a"));
        ResultSet resultSet = statement.executeQuery("show triggers");
        assertFalse(resultSet.next());

        statement.execute(
            String.format(
                "create stateless trigger %s before insert on root.test.stateless.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));
        statement.execute(
            String.format(
                "create stateful trigger %s after insert on root.test.stateful.a as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "a",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "a"));

        // drop triggers
        statement.execute(
            String.format("drop trigger %s", STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));
        statement.execute(
            String.format("drop trigger %s", STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "a"));
        resultSet = statement.executeQuery("show triggers");
        assertFalse(resultSet.next());

        statement.execute(
            String.format(
                "create stateless trigger %s before insert on root.test.stateless.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));
        statement.execute(
            String.format(
                "create stateful trigger %s after insert on root.test.stateful.a as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "a",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "a"));
        resultSet = statement.executeQuery("show triggers");
        int cnt = 0;
        while (resultSet.next()) {
          cnt++;
        }
        assertEquals(cnt, 2);
      } finally {
        dropTriggerQuietly(statement, STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all");
        dropTriggerQuietly(statement, STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "a");
      }
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }

  @Test
  public void testCreateTriggerWithSameName() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            String.format(
                "create stateless trigger %s before insert on root.test.stateless.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));

        try {
          statement.execute(
              String.format(
                  "create stateless trigger %s before insert on root.test.stateless.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                  STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all",
                  TRIGGER_FILE_TIMES_COUNTER,
                  TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                  STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));
        } catch (SQLException e) {
          assertTrue(
              e.getMessage().contains("same name") && e.getMessage().contains("has been created"));
        }
      } finally {
        dropTriggerQuietly(statement, STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all");
      }
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }

  @Test
  public void testTriggerNameCaseSensitivity() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            String.format(
                "create stateless trigger %s before insert on root.test.stateless.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                "test",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));

        statement.execute(
            String.format(
                "create stateless trigger %s before insert on root.test.stateless.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                "Test",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));

        statement.execute(
            String.format(
                "create stateless trigger %s before insert on root.test.stateless.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                "TEST",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));
      } finally {
        dropTriggerQuietly(statement, "test");
        dropTriggerQuietly(statement, "Test");
        dropTriggerQuietly(statement, "TEST");
      }
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }

  @Test
  public void testCreateTriggerWithInvalidURI() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            String.format(
                "create stateless trigger %s before insert on root.test.stateless.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all",
                TRIGGER_FILE_TIMES_COUNTER,
                "",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));
        fail();
      } catch (Exception e) {
        assertTrue(e.getMessage().contains("URI"));
      }

      try {
        statement.execute(
            String.format(
                "create stateless trigger %s before insert on root.test.stateless.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all",
                TRIGGER_FILE_TIMES_COUNTER,
                "file:///data/trigger/upload-test.jar",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));
        fail();
      } catch (Exception e) {
        assertTrue(e.getMessage().contains("URI"));
      }

      ResultSet resultSet = statement.executeQuery("show triggers");
      assertFalse(resultSet.next());
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }

  @Test
  public void testDropTriggersAfterCreationNormally() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        // create first
        statement.execute(
            String.format(
                "create stateless trigger %s before insert on root.test.stateless.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));
        statement.execute(
            String.format(
                "create stateless trigger %s after insert on root.test.stateless.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATELESS_TRIGGER_AFTER_INSERTION_PREFIX + "all",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATELESS_TRIGGER_AFTER_INSERTION_PREFIX + "all"));
        statement.execute(
            String.format(
                "create stateful trigger %s before insert on root.test.stateful.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATEFUL_TRIGGER_BEFORE_INSERTION_PREFIX + "all",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATEFUL_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));
        statement.execute(
            String.format(
                "create stateful trigger %s after insert on root.test.stateful.* as '%s' using URI '%s' with (\"name\"=\"%s\")",
                STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "all",
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar",
                STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "all"));

        // drop triggers
        statement.execute(
            String.format("drop trigger %s", STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));
        statement.execute(
            String.format("drop trigger %s", STATELESS_TRIGGER_AFTER_INSERTION_PREFIX + "all"));
        statement.execute(
            String.format("drop trigger %s", STATEFUL_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));
        statement.execute(
            String.format("drop trigger %s", STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "all"));

        ResultSet resultSet = statement.executeQuery("show triggers");
        assertFalse(resultSet.next());
      } finally {
        dropTriggerQuietly(statement, STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all");
        dropTriggerQuietly(statement, STATELESS_TRIGGER_AFTER_INSERTION_PREFIX + "all");
        dropTriggerQuietly(statement, STATEFUL_TRIGGER_BEFORE_INSERTION_PREFIX + "all");
        dropTriggerQuietly(statement, STATEFUL_TRIGGER_AFTER_INSERTION_PREFIX + "all");
      }
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }

  @Test
  public void testDropBeforeCreation() {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      // drop trigger before creation
      statement.execute(
          String.format("drop trigger %s", STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "all"));
    } catch (Exception e) {
      assertTrue(e.getMessage().contains("has not been created"));
    }
  }

  @Test
  public void testDropBeforeCreationIfExists() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(
          String.format(
              "drop trigger if exists %s",
              STATELESS_TRIGGER_BEFORE_INSERTION_PREFIX + "if_exists"));
    }
  }

  @Test
  public void testShowCreateTrigger() {
    final String triggerName = "showCreateTriggerManagement";
    try (Connection connection =
            EnvFactory.getEnv().getConnection(EnvFactory.getEnv().getDataNodeWrapper(0));
        Statement statement = connection.createStatement()) {
      try {
        statement.execute(
            String.format(
                "CREATE STATELESS TRIGGER %s BEFORE INSERT ON root.test.stateless.a AS '%s' USING URI '%s'"
                    + " WITH (name='show-create-counter', UserName='sample-user', encrypted_password='sample-encrypted-password')",
                triggerName,
                TRIGGER_FILE_TIMES_COUNTER,
                TRIGGER_JAR_PREFIX + "TriggerFireTimesCounter.jar"));

        try (ResultSet resultSet = statement.executeQuery("SHOW CREATE TRIGGER " + triggerName)) {
          assertTrue(resultSet.next());
          assertEquals(triggerName, resultSet.getString(1));
          final String createSQL = resultSet.getString(2);
          assertTrue(createSQL, createSQL.startsWith("CREATE STATELESS TRIGGER"));
          assertTrue(createSQL, createSQL.contains(TRIGGER_FILE_TIMES_COUNTER));
          assertTrue(createSQL, createSQL.contains("USING URI"));
          assertTrue(
              createSQL,
              createSQL.endsWith(
                  " WITH (`UserName`='******', `encrypted_password`='******', `name`='show-create-counter')"));
          assertFalse(resultSet.next());
        }
        final SQLException missing =
            assertThrows(
                SQLException.class,
                () -> statement.executeQuery("SHOW CREATE TRIGGER absent_show_create_trigger"));
        assertTrue(
            missing.getMessage(),
            missing
                .getMessage()
                .startsWith(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode() + ":"));
        assertTrue(
            missing.getMessage(),
            missing
                .getMessage()
                .contains("absent_show_create_trigger, the trigger does not exist"));
      } finally {
        dropTriggerQuietly(statement, triggerName);
      }
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }
}
