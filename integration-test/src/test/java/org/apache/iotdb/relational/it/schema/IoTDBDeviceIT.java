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

import org.apache.iotdb.db.it.utils.TestUtils;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class, TableClusterIT.class})
public class IoTDBDeviceIT {
  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().getConfig().getCommonConfig().setDefaultSchemaRegionGroupNumPerDatabase(2);
    EnvFactory.getEnv().initClusterEnvironment();
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testExactTagDisjunctionWithProjectedAttributes() throws SQLException {
    final String database = "projected_device_keys";
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("create database " + database);
      statement.execute("use " + database);
      statement.execute(
          "create table meters(tenant string tag, gateway string tag, meter string tag, label string attribute, owner string attribute, v int32 field)");
      statement.execute(
          "insert into meters(time,tenant,gateway,meter,label,owner,v) values "
              + "(1,'north','a','m1','A','one',1),(1,'north','b','m2',null,'two',2),"
              + "(1,'north','*','m3','C','three',3),(1,'north','d',null,'D','four',4),"
              + "(1,'north','a','other','extra','unused',5),(1,'south','a','m1','extra','unused',6)");
      statement.execute("clear attribute cache");
      String first = "(gateway='a' and meter='m1')";
      String second = "(gateway='b' and meter='m2')";
      String third = "(gateway='*' and meter='m3')";
      String fourth = "(gateway='d' and meter is null)";
      String fromNorth = " from meters where tenant='north' and ";
      String firstTwo = fromNorth + "(" + first + " or " + second + ")";
      String allFour =
          fromNorth + "(" + first + " or " + second + " or " + third + " or " + fourth + " or "
              + first + ")";
      for (String from : new String[] {firstTwo, allFour, allFour}) {
        try (ResultSet rows = statement.executeQuery("select v" + from)) {
          TestUtils.assertResultSetEqualUnordered(
              rows,
              "v,",
              from.equals(firstTwo) ? List.of("1,", "2,") : List.of("1,", "2,", "3,", "4,"));
        }
      }
      try (ResultSet rows = statement.executeQuery("select label,v" + allFour)) {
        TestUtils.assertResultSetEqualUnordered(
            rows, "label,v,", List.of("A,1,", "null,2,", "C,3,", "D,4,"));
      }
      try (ResultSet rows = statement.executeQuery("select owner,v" + allFour)) {
        TestUtils.assertResultSetEqualUnordered(
            rows, "owner,v,", List.of("one,1,", "two,2,", "three,3,", "four,4,"));
      }
      // No common prefix: batch point fetches must also preserve trailing NULLs and literal '*'.
      statement.execute("clear attribute cache");
      try (ResultSet rows =
          statement.executeQuery(
              "select v from meters where (tenant='north' and "
                  + fourth
                  + ") or (tenant='north' and "
                  + third
                  + ") or (tenant='south' and "
                  + first
                  + ")")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("3,", "4,", "6,"));
      }
    }
  }

  @Test
  public void testExactTagDisjunctionWithAttributeRanges() throws SQLException {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("create database device_attribute_ranges");
      statement.execute("use device_attribute_ranges");
      statement.execute(
          "create table meters(site string tag, meter string tag, label string attribute, v int32 field)");
      // U+1F600 sorts after U+FF21 in UTF-8 but before it in Java's UTF-16 string order.
      statement.execute(
          "insert into meters(time,site,meter,label,v) values "
              + "(1,'a','1','😀',1),(1,'b','2','B',2),(1,'c','3','Ａ',3),(1,'d','4',null,4)");
      statement.execute("clear attribute cache");
      String firstTwo = "(site='a' and meter='1') or (site='b' and meter='2')";
      String select = "select v from meters where (";
      try (ResultSet rows = statement.executeQuery(select + firstTwo + ") and label > 'Ａ'")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("1,"));
      }
      // Mix hits and misses, then evaluate the same bounds entirely from the cache.
      String all =
          select + firstTwo + " or (site='c' and meter='3') or (site='d' and meter='4')) and ";
      for (int i = 0; i < 2; i++) {
        try (ResultSet rows = statement.executeQuery(all + "label between 'Ａ' and '😀'")) {
          TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("1,", "3,"));
        }
      }
      try (ResultSet rows = statement.executeQuery(all + "'Ａ' > label")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("2,"));
      }
    }
  }

  @Test
  public void testTupleInDeviceLookup() throws SQLException {
    String database = "tuple_device_keys";
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("create database " + database);
      statement.execute("use " + database);
      statement.execute(
          "create table meters(tag1 string tag, tag2 string tag, tag3 string tag, tag4 string tag,"
              + " label string attribute, v int32 field)");
      statement.execute(
          "insert into meters(time,tag1,tag2,tag3,tag4,label,v) values "
              + "(1,'a','b','c','d','A',1),(2,'a','b','e','f',null,2),(3,'c','x','d','e','C',3),"
              + "(4,'a','b','c','f','extra',4),(5,'a','b','c',null,'missing',5),"
              + "(6,'a','b','*','d','star',6)");
      statement.execute("clear attribute cache");
      String select = "select v from meters where ";
      String tags = "(tag1,tag2,tag3,tag4)";
      String first = "('a','b','c','d')";
      String all = tags + " in (" + first + ",('a','b','e','f'),('c','x','d','e')," + first + ")";
      // Cold, partially warm and fully warm, including a repeated key and a cross-pair decoy.
      try (ResultSet rows = statement.executeQuery(select + tags + " in (" + first + ")")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("1,"));
      }
      for (int i = 0; i < 2; i++) {
        try (ResultSet rows = statement.executeQuery(select + all)) {
          TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("1,", "2,", "3,"));
        }
      }
      try (ResultSet rows =
          statement.executeQuery(
              "select label,v from meters t where "
                  + "(t.tag4,t.tag2,t.tag3,t.tag1) in (('d','b','c','a'),('f','b','e','a'),('d','b','*','a'))"
                  + " and time >= 2 and v < 7")) {
        TestUtils.assertResultSetEqualUnordered(rows, "label,v,", List.of("null,2,", "star,6,"));
      }
      statement.execute("clear attribute cache");
      // A cold fetch must filter its results before materializing them.
      try (ResultSet rows = statement.executeQuery(select + all + " and label='C'")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("3,"));
      }
      statement.execute("clear attribute cache");
      // Only the first key is cached. Both a matching and a non-matching device must be fetched.
      try (ResultSet rows = statement.executeQuery(select + tags + " in (" + first + ")")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("1,"));
      }
      for (int i = 0; i < 2; i++) {
        try (ResultSet rows = statement.executeQuery(select + all + " and label in ('A','C')")) {
          TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("1,", "3,"));
        }
      }
      try (ResultSet rows = statement.executeQuery(select + "label is null and " + all)) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("2,"));
      }
      try (ResultSet rows = statement.executeQuery(select + all + " and label='A'")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("1,"));
      }
      try (ResultSet rows =
          statement.executeQuery(select + all + " and tag1='a' and label is not null")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("1,"));
      }
      try (ResultSet rows = statement.executeQuery(select + all + " and lower(label)='c'")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("3,"));
      }
      try (ResultSet rows =
          statement.executeQuery(select + tags + " in (" + first + ",('a','b','c',null))")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("1,"));
      }
      try (ResultSet rows =
          statement.executeQuery(select + "(tag1,tag4) in (('a',null),('a','d'))")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("1,", "6,"));
      }
      try (ResultSet rows =
          statement.executeQuery(select + "(tag1,tag3) in (('a','c'),('c','d'))")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("1,", "3,", "4,", "5,"));
      }
      try (ResultSet rows =
          statement.executeQuery(select + "(tag1,label) in (('a','A'),('c','C'))")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("1,", "3,"));
      }
      try (ResultSet rows =
          statement.executeQuery(select + "(tag1,tag4) not in (('a','d'),('c',null))")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("2,", "4,"));
      }
      // A nested tuple must retain its boolean value, including UNKNOWN for a missing TAG.
      try (ResultSet rows = statement.executeQuery(select + "(" + all + ") = true")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("1,", "2,", "3,"));
      }
      try (ResultSet rows = statement.executeQuery(select + "(" + all + ") is null")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("5,"));
      }
      for (String predicate :
          List.of(
              all + " and columns('^v$') > 1",
              "case when v > 1 then " + all + " else false end",
              "if(v > 1, " + all + ", false)")) {
        try (ResultSet rows = statement.executeQuery(select + predicate)) {
          TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("2,", "3,"));
        }
      }
      try (ResultSet rows =
          statement.executeQuery(select + "columns('^tag[12]$') <> 'b' and " + all)) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("3,"));
      }
      try (ResultSet rows =
          statement.executeQuery(
              select
                  + "tag1='a' and tag2='b' and tag3='c' and tag4='d' and "
                  + tags
                  + " in ("
                  + first
                  + ",('a','b','e',null))")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("1,"));
      }
      String excluded =
          IntStream.range(0, 32)
              .mapToObj(i -> "('x" + i + "','y" + i + "')")
              .collect(Collectors.joining(","));
      String notIn = "(tag1,tag2) not in (" + excluded + ")";
      // Expanding these tuples into independent device patterns would generate 2^32 cases.
      for (String sql :
          List.of(
              select + notIn,
              select + notIn + " or false",
              "select v from (select * from meters) t where " + notIn)) {
        try (ResultSet rows = statement.executeQuery(sql)) {
          TestUtils.assertResultSetEqualUnordered(
              rows, "v,", List.of("1,", "2,", "3,", "4,", "5,", "6,"));
        }
      }
      try (ResultSet rows =
          statement.executeQuery(select + tags + " in (" + first + ") or tag1='c'")) {
        TestUtils.assertResultSetEqualUnordered(rows, "v,", List.of("1,", "3,"));
      }
    }
  }

  @Test
  public void testLiteralAsteriskInDeviceTag() throws SQLException {
    final String database = "literal_tag_test";
    final String selectRack = "select name, v from sensors where name = 'rack*'";
    final String showRack = "show devices from sensors where name = 'rack*'";
    final String deleteByName = "delete devices from sensors where name = ";
    // A delete that returns a result set must execute only once, even in a multi-node test.
    try (final Connection connection = EnvFactory.getEnv().getAvailableTableConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute("create database " + database);
      statement.execute("use " + database);
      statement.execute("create table sensors(name string tag, v int32 field)");
      statement.execute(
          "insert into sensors(time, name, v) values (1, 'rack*', 10), (1, 'rack1', 20),"
              + " (1, '*rack', 30), (1, 'xrack', 40), (1, 'demo.page.*', 50),"
              + " (1, 'demo.page.a', 60), (1, 'demoXpageYa', 70)");
      // Make the filtered SELECT the first lookup on non-writer DataNodes.
      TestUtils.tableResultSetEqualTestUnordered(
          selectRack, new String[] {"name", "v"}, new String[] {"rack*,10,"}, database);
      TestUtils.tableResultSetEqualTestUnordered(
          showRack, new String[] {"name"}, new String[] {"rack*,"}, database);

      assertDeletedDeviceCount(statement, deleteByName + "'rack*'", 1);
      TestUtils.tableResultSetEqualTestUnordered(
          selectRack, new String[] {"name", "v"}, new String[0], database);
      TestUtils.tableResultSetEqualTestUnordered(
          showRack, new String[] {"name"}, new String[0], database);
      assertDeletedDeviceCount(statement, deleteByName + "'rack*'", 0);
      assertDeletedDeviceCount(statement, deleteByName + "'*'", 0);
      assertDeletedDeviceCount(statement, deleteByName + "'**'", 0);
      assertDeletedDeviceCount(statement, deleteByName + "'*rack'", 1);
      assertDeletedDeviceCount(statement, deleteByName + "'demo.page.*'", 1);

      TestUtils.tableResultSetEqualTestUnordered(
          "show devices from sensors",
          new String[] {"name"},
          new String[] {"rack1,", "xrack,", "demo.page.a,", "demoXpageYa,"},
          database);
      TestUtils.tableResultSetEqualTestUnordered(
          "select name, v from sensors",
          new String[] {"name", "v"},
          new String[] {"rack1,20,", "xrack,40,", "demo.page.a,60,", "demoXpageYa,70,"},
          database);
    }
  }

  @Test
  public void testLiteralAsteriskInQuotedTableName() throws SQLException {
    final String database = "literal_table_test";
    try (final Connection connection = EnvFactory.getEnv().getAvailableTableConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute("create database " + database);
      statement.execute("use " + database);
      statement.execute("create table \"**\"(name string tag, zone string tag, v int32 field)");
      statement.execute(
          "insert into \"**\"(time, name, zone, v) values (1, 'rack*', 'z', 10), (1, 'pump', 'z', 20)");
      statement.execute("create table sensors(name string tag, zone string tag, v int32 field)");
      statement.execute(
          "insert into sensors(time, name, zone, v) values (1, 'rack*', 'other', 30)");

      TestUtils.tableResultSetEqualTestUnordered(
          "show devices from \"**\" where name = 'rack*'",
          new String[] {"name", "zone"},
          new String[] {"rack*,z,"},
          database);
      assertDeletedDeviceCount(statement, "delete devices from \"**\" where name = 'rack*'", 1);
      TestUtils.tableResultSetEqualTestUnordered(
          "show devices from \"**\"",
          new String[] {"name", "zone"},
          new String[] {"pump,z,"},
          database);
      TestUtils.tableResultSetEqualTestUnordered(
          "show devices from sensors",
          new String[] {"name", "zone"},
          new String[] {"rack*,other,"},
          database);
    }
  }

  @Test
  public void testDeleteCachedDeviceWithTrailingNullTag() throws SQLException {
    final String database = "cached_null_tag_test";
    try (final Connection connection = EnvFactory.getEnv().getAvailableTableConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute("create database " + database);
      statement.execute("use " + database);
      statement.execute("create table sensors(name string tag, zone string tag, v int32 field)");
      statement.execute(
          "insert into sensors(time, name, zone, v) values (1, '*', null, 10), (1, 'plain', 'north', 20)");

      // Populate the device cache on each read node with both fully specified device IDs.
      TestUtils.tableResultSetEqualTestUnordered(
          "select v from sensors where name = '*' and zone is null",
          new String[] {"v"},
          new String[] {"10,"},
          database);
      TestUtils.tableResultSetEqualTestUnordered(
          "select v from sensors where name = 'plain' and zone = 'north'",
          new String[] {"v"},
          new String[] {"20,"},
          database);
      assertDeletedDeviceCount(
          statement, "delete devices from sensors where name = '*' and zone is null", 1);
      TestUtils.tableResultSetEqualTestUnordered(
          "show devices from sensors",
          new String[] {"name", "zone"},
          new String[] {"plain,north,"},
          database);
    }
  }

  @Test
  public void testDeleteCachedDeviceWithAllNullTagsInQuotedTable() throws SQLException {
    final String database = "cached_all_null_tag_test";
    final String select = "select model, v from \"**\" where name is null";
    final String show = "show devices from \"**\" where name is null";
    try (final Connection connection = EnvFactory.getEnv().getAvailableTableConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute("create database " + database);
      statement.execute("use " + database);
      statement.execute(
          "create table \"**\"(name string tag, model string attribute, v int32 field)");
      statement.execute("insert into \"**\"(time, name, model, v) values (1, null, 'old', 10)");

      TestUtils.tableResultSetEqualTestUnordered(
          select, new String[] {"model", "v"}, new String[] {"old,10,"}, database);
      assertDeletedDeviceCount(statement, "delete devices from \"**\" where name is null", 1);
      TestUtils.tableResultSetEqualTestUnordered(
          show, new String[] {"name", "model"}, new String[0], database);

      statement.execute("insert into \"**\"(time, name, v) values (2, null, 20)");
      TestUtils.tableResultSetEqualTestUnordered(
          select, new String[] {"model", "v"}, new String[] {"null,20,"}, database);
    }
  }

  private static void assertDeletedDeviceCount(Statement statement, String sql, int expected)
      throws SQLException {
    try (ResultSet deleted = statement.executeQuery(sql)) {
      assertTrue(deleted.next());
      assertEquals(sql, String.valueOf(expected), deleted.getString("num_of_deleted_devices"));
      assertFalse(deleted.next());
    }
  }

  @Test
  public void testDevice() throws SQLException {
    try (final Connection connection =
            EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        final Statement statement = connection.createStatement()) {
      // Prepare data
      statement.execute("create database test");
      statement.execute("use test");
      statement.execute(
          "create table table1(region_id STRING TAG, plant_id STRING TAG, device_id STRING TAG, model STRING ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD)");
      statement.execute(
          "create table table0(region_id STRING TAG, plant_id STRING TAG, device_id STRING TAG, model STRING ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD)");
      statement.execute(
          "insert into table0(region_id, plant_id, device_id, model, temperature, humidity) values('1', '木兰', '3', 'A', 37.6, 111.1)");

      // Test plain show / count
      TestUtils.assertResultSetEqual(
          statement.executeQuery("show devices from table0"),
          "region_id,plant_id,device_id,model,",
          Collections.singleton("1,木兰,3,A,"));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("count devices from table0"),
          "count(devices),",
          Collections.singleton("1,"));
      TestUtils.assertResultSetEqual(
          statement.executeQuery("show devices from table1"),
          "region_id,plant_id,device_id,model,",
          Collections.emptySet());
      TestUtils.assertResultSetEqual(
          statement.executeQuery("count devices from table1"),
          "count(devices),",
          Collections.singleton("0,"));

      // Test show / count with where expression
      // Test AND
      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "show devices from table0 where region_id between '0' and '2' and model = 'A'"),
          "region_id,plant_id,device_id,model,",
          Collections.singleton("1,木兰,3,A,"));
      // Test OR
      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "count devices from table0 where region_id = '1' or plant_id like '%木兰'"),
          "count(devices),",
          Collections.singleton("1,"));
      // Test complicated query
      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "show devices from table0 where region_id < plant_id offset 0 limit 1"),
          "region_id,plant_id,device_id,model,",
          Collections.singleton("1,木兰,3,A,"));
      try {
        statement.executeQuery("show devices from table0 where region_id < plant_id limit 0");
        fail("Expected LIMIT 0 to be rejected");
      } catch (SQLException e) {
        assertTrue(
            e.getMessage(),
            e.getMessage().contains("LIMIT row count must be greater than 0 (actual value: 0)"));
      }
      TestUtils.assertResultSetEqual(
          statement.executeQuery("count devices from table0 where region_id < plant_id"),
          "count(devices),",
          Collections.singleton("1,"));
      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "count devices from table0 where substring(region_id, cast((cast(device_id as int32) - 2) as int32), 1) < plant_id"),
          "count(devices),",
          Collections.singleton("1,"));
      // Test get from cache
      statement.executeQuery(
          "select * from table0 where region_id = '1' and plant_id in ('木兰', '5') and device_id = '3'");
      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "show devices from table0 where region_id = '1' and plant_id in ('3', '木兰') and device_id = '3' offset 0 limit ALL"),
          "region_id,plant_id,device_id,model,",
          Collections.singleton("1,木兰,3,A,"));
      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "show devices from table0 where region_id = '1' and plant_id in ('木兰', '5') and device_id = '3' offset 100000000000 limit 100000000000"),
          "region_id,plant_id,device_id,model,",
          Collections.emptySet());
      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "count devices from table0 where region_id = '1' and plant_id in ('3', '木兰') and device_id = '3'"),
          "count(devices),",
          Collections.singleton("1,"));
      // Test filter
      TestUtils.assertResultSetEqual(
          statement.executeQuery("count devices from table0 where region_id >= '2'"),
          "count(devices),",
          Collections.singleton("0,"));
      // Test cache with complicated filter
      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "show devices from table0 where region_id = '1' and plant_id in ('木兰', '5') and device_id = '3' and device_id between region_id and plant_id"),
          "region_id,plant_id,device_id,model,",
          Collections.singleton("1,木兰,3,A,"));

      try {
        statement.executeQuery("show devices from table2");
        fail("Show devices shall fail for non-exist table");
      } catch (final Exception e) {
        assertEquals("550: Table 'test.table2' does not exist.", e.getMessage());
      }

      try {
        statement.executeQuery("count devices from table2");
        fail("Count devices shall fail for non-exist table");
      } catch (final Exception e) {
        assertEquals("550: Table 'test.table2' does not exist.", e.getMessage());
      }

      try {
        statement.executeQuery("count devices from table0 where a = 1");
        fail("Count devices shall fail for non-exist column");
      } catch (final Exception e) {
        assertEquals("701: Column 'a' is not an attribute or tag column", e.getMessage());
      }

      // Test fully qualified name
      statement.execute("create database test2");
      statement.execute("use test2");
      TestUtils.assertResultSetEqual(
          statement.executeQuery("count devices from test.table0"),
          "count(devices),",
          Collections.singleton("1,"));

      // Test update
      statement.execute("use test");
      try {
        statement.execute("update table2 set model = '1'");
        fail("Update shall fail for non-exist table");
      } catch (final Exception e) {
        assertEquals("550: Table 'test.table2' does not exist.", e.getMessage());
      }

      try {
        statement.execute("update table0 set device_id = '1'");
        fail("Update shall fail for tag");
      } catch (final Exception e) {
        assertEquals(
            "701: Cannot update TAG column 'device_id'. UPDATE can only specify ATTRIBUTE columns.",
            e.getMessage());
      }

      try {
        statement.execute("update table0 set time = 1");
        fail("Update shall fail for time column");
      } catch (final Exception e) {
        assertEquals(
            "701: Cannot update TIME column 'time'. UPDATE can only specify ATTRIBUTE columns.",
            e.getMessage());
      }

      try {
        statement.execute("update table0 set model = '1', model = '2'");
        fail("Update shall fail if an attribute occurs twice");
      } catch (final Exception e) {
        assertEquals("701: Update attribute shall specify a attribute only once.", e.getMessage());
      }

      try {
        statement.execute("update table0 set col = '1'");
        fail("Update shall fail for non-exist column");
      } catch (final Exception e) {
        assertEquals("616: Column 'col' cannot be resolved", e.getMessage());
      }

      try {
        statement.execute("update table0 set temperature = '1'");
        fail("Update shall fail for field column");
      } catch (final Exception e) {
        assertEquals(
            "701: Cannot update FIELD column 'temperature'. UPDATE can only specify ATTRIBUTE columns.",
            e.getMessage());
      }

      try {
        statement.execute(
            "update table0 set temperature = '1' " + "where region_id = '1' and region_id = '2'");
        fail("Update shall validate field column before finishing an empty update");
      } catch (final Exception e) {
        assertEquals(
            "701: Cannot update FIELD column 'temperature'. UPDATE can only specify ATTRIBUTE columns.",
            e.getMessage());
      }

      try {
        statement.execute("update table0 set model = cast(device_id as int32)");
        fail("Update shall fail when result type mismatch");
      } catch (final Exception e) {
        assertEquals("701: Update's attribute value must be STRING, TEXT or null.", e.getMessage());
      }

      try {
        statement.execute("show devices from table0 where humidity = 1");
        fail("Update shall fail for non-tag/attribute columns");
      } catch (final Exception e) {
        assertEquals("701: Column 'humidity' is not an attribute or tag column", e.getMessage());
      }

      try {
        statement.execute("count devices from table0 where humidity = 1");
        fail("Update shall fail for non-tag/attribute columns");
      } catch (final Exception e) {
        assertEquals("701: Column 'humidity' is not an attribute or tag column", e.getMessage());
      }

      try {
        statement.execute("update table0 set model = '1' where humidity = 1");
        fail("Update shall fail for non-tag/attribute columns");
      } catch (final Exception e) {
        assertEquals("701: Column 'humidity' is not an attribute or tag column", e.getMessage());
      }

      try {
        statement.execute("update table0 set model = humidity");
        fail("Update shall fail for non-tag/attribute columns");
      } catch (final Exception e) {
        assertEquals(
            "701: Cannot reference FIELD column 'humidity' in an UPDATE value. UPDATE values can only reference ATTRIBUTE or TAG columns.",
            e.getMessage());
      }

      try {
        statement.execute("update table0 set model = time");
        fail("Update shall fail for time column in value expression");
      } catch (final Exception e) {
        assertEquals(
            "701: Cannot reference TIME column 'time' in an UPDATE value. UPDATE values can only reference ATTRIBUTE or TAG columns.",
            e.getMessage());
      }

      // Test filter with no effect
      statement.execute("update table0 set model = null where model = 'A' and model = 'B'");

      // Test null
      statement.execute("update table0 set model = null where model <> substring(device_id, 1, 1)");
      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "show devices from table0 where substring(region_id, 1, 1) in ('1', '2') and 1 + 1 = 2"),
          "region_id,plant_id,device_id,model,",
          Collections.singleton("1,木兰,3,null,"));

      // Test common result column
      statement.execute(
          "update table0 set model = substring(device_id, 1, 1) where cast(region_id as int32) + cast(device_id as int32) = 4 and region_id = '1'");
      TestUtils.assertResultSetEqual(
          statement.executeQuery(
              "show devices from table0 where substring(region_id, 1, 1) in ('1', '2') and 1 + 1 = 2"),
          "region_id,plant_id,device_id,model,",
          Collections.singleton("1,木兰,3,3,"));

      // Test limit / offset from multi regions
      statement.execute(
          "insert into table0(region_id, plant_id, device_id, model, temperature, humidity) values('2', '5', '3', 'A', 37.6, 111.1)");
      TestUtils.assertResultSetSize(
          statement.executeQuery("show devices from table0 offset 1 limit 1"), 1);

      // Test delete devices with no effect
      statement.execute("delete devices from table0 where region_id = '1' and region_id = '2'");

      // Test delete devices
      statement.execute("delete devices from table0 where region_id = '1' and plant_id = '木兰'");
      TestUtils.assertResultSetSize(statement.executeQuery("show devices from table0"), 1);

      // Test successfully Invalidate cache
      statement.execute(
          "insert into table0(region_id, plant_id, device_id, model, temperature, humidity) values('1', '木兰', '3', 'A', 37.6, 111.1)");
      TestUtils.assertResultSetSize(statement.executeQuery("show devices from table0"), 2);

      // Test successfully delete data
      TestUtils.assertResultSetSize(
          statement.executeQuery("select * from table0 where region_id = '1'"), 1);

      try {
        statement.executeQuery("delete devices from table0 where time = 1");
        fail("Delete devices shall fail when specifies non tag column");
      } catch (final Exception e) {
        assertEquals("701: Column 'time' is not an attribute or tag column", e.getMessage());
      }
    }
  }
}
