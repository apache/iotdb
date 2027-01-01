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

import org.apache.iotdb.db.it.utils.DeletionTestUtils;
import org.apache.iotdb.db.it.utils.TestUtils;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.BatchData;
import org.apache.tsfile.read.reader.chunk.TableChunkReader;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class, TableClusterIT.class})
public class IoTDBVariantInsertValuesIT {
  private static final String DATABASE = "variant_values";

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setWalMode("SYNC")
        .setTimePartitionInterval(1000L);
    EnvFactory.getEnv().initClusterEnvironment();
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE " + DATABASE);
    }
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  record Point(String device, long time, TSDataType type, Object value) {}

  @Test
  public void testStoredValuesAndTableSchema() throws Exception {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE);
      statement.execute("CREATE TABLE readings (d STRING TAG, v VARIANT FIELD)");
      statement.execute(
          "INSERT INTO readings(time,d,v) VALUES "
              + "(1,'a',100),(2,'b',NULL),(3,'c','100'),(4,'b',36.5),"
              + "(5,'d',CAST(1.0 AS FLOAT)),(6,'b',37),(7,'e',NULL)");
      statement.execute(
          "INSERT INTO readings VALUES (8,'f',2147483648),(9,'g',true),"
              + "(10,'h',X'CAFE'),(11,'i','CAFE')");
      statement.execute("FLUSH");
    }
    assertEquals(
        Set.of(
            new Point("a", 1, TSDataType.INT32, 100),
            new Point("b", 2, TSDataType.DOUBLE, null),
            new Point("c", 3, TSDataType.STRING, new Binary("100", StandardCharsets.UTF_8)),
            new Point("b", 4, TSDataType.DOUBLE, 36.5d),
            new Point("d", 5, TSDataType.FLOAT, 1.0f),
            new Point("b", 6, TSDataType.DOUBLE, 37.0d),
            new Point("e", 7, null, null),
            new Point("f", 8, TSDataType.INT64, 2147483648L),
            new Point("g", 9, TSDataType.BOOLEAN, true),
            new Point("h", 10, TSDataType.BLOB, new Binary(new byte[] {(byte) 0xCA, (byte) 0xFE})),
            new Point("i", 11, TSDataType.STRING, new Binary("CAFE", StandardCharsets.UTF_8))),
        readPoints("readings", "v"));
  }

  @Test
  public void testVariantInsertValuesToTsFile() throws Exception {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE);
      statement.execute(
          "CREATE TABLE samples (d STRING TAG, site STRING ATTRIBUTE, v VARIANT FIELD, aux VARIANT FIELD)");
      // Use a fresh partition so the initial NULLs and later values share a MemTable.
      // The device exists before the second INSERT, but neither field has a type yet.
      statement.execute("INSERT INTO samples VALUES (3001,'a','old',NULL,NULL)");

      // Device a uses DOUBLE and INT64. Device b uses STRING and TIMESTAMP.
      // At t=3005 only v fails. At t=3006 both fields fail but site still updates.
      SQLException error =
          assertThrows(
              SQLException.class,
              () ->
                  statement.execute(
                      "INSERT INTO samples(time,v,d,aux,site) VALUES "
                          + "(3002,36.5,'a',COALESCE(CAST(1 AS INT32),2147483648),'north'),"
                          + "(3003,'ready','b',CAST(1000 AS TIMESTAMP),'south'),"
                          + "(3004,37,'a',2,NULL),"
                          + "(3005,'bad','a',CASE WHEN false THEN 2147483648 ELSE CAST(7 AS INT32) END,'east'),"
                          + "(3006,'bad','a','bad','west')"));
      assertTrue(
          error.getMessage(),
          error
              .getMessage()
              .startsWith(String.valueOf(TSStatusCode.METADATA_ERROR.getStatusCode())));
      assertTrue(error.getMessage(), error.getMessage().contains("a.v"));
      assertTrue(error.getMessage(), error.getMessage().contains("a.aux"));
      try (ResultSet devices = statement.executeQuery("SHOW DEVICES FROM samples")) {
        TestUtils.assertResultSetEqualUnordered(
            devices, "d,site,v,aux,", List.of("a,west,DOUBLE,INT64,", "b,south,STRING,TIMESTAMP,"));
      }
      statement.execute("FLUSH");
    }

    assertEquals(
        Set.of(
            new Point("a", 3001, TSDataType.DOUBLE, null),
            new Point("a", 3002, TSDataType.DOUBLE, 36.5d),
            new Point("b", 3003, TSDataType.STRING, new Binary("ready", StandardCharsets.UTF_8)),
            new Point("a", 3004, TSDataType.DOUBLE, 37.0d),
            new Point("a", 3005, TSDataType.DOUBLE, null),
            new Point("a", 3006, TSDataType.DOUBLE, null)),
        readPoints("samples", "v"));
    assertEquals(
        Set.of(
            new Point("a", 3001, TSDataType.INT64, null),
            new Point("a", 3002, TSDataType.INT64, 1L),
            new Point("b", 3003, TSDataType.TIMESTAMP, 1000L),
            new Point("a", 3004, TSDataType.INT64, 2L),
            new Point("a", 3005, TSDataType.INT64, 7L),
            new Point("a", 3006, TSDataType.INT64, null)),
        readPoints("samples", "aux"));
  }

  @Test
  public void testRecoverUnflushedVariantRows() throws Exception {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE);
      // Without a TAG or a bound FIELD, only the timestamp survives serialization.
      statement.execute("CREATE TABLE tagless (v VARIANT FIELD)");
      statement.execute("INSERT INTO tagless VALUES (4001, NULL)");
      statement.execute("FLUSH");
      statement.execute("INSERT INTO tagless VALUES (5001, NULL)");
      assertEquals(Set.of(new Point(null, 4001, null, null)), readPoints("tagless", "v"));

      statement.execute("CREATE TABLE recovered (d STRING TAG, v VARIANT FIELD)");
      // Keep the time-only MemTable in its own partition so recovery has no value series to flush.
      statement.execute("INSERT INTO recovered VALUES (1001,'a',NULL),(1002,'b',NULL)");
      statement.execute("INSERT INTO recovered VALUES (2001,'c',100),(2002,'d','ok')");
      assertTrue(readPoints("recovered", "v").isEmpty());
    }

    TestUtils.stopForciblyAndRestartDataNodes();
    TestUtils.awaitAllRegionsRunning(EnvFactory.getEnv());
    assertEquals(
        Set.of(new Point(null, 4001, null, null), new Point(null, 5001, null, null)),
        readPoints("tagless", "v"));
    assertEquals(
        Set.of(
            new Point("a", 1001, null, null),
            new Point("b", 1002, null, null),
            new Point("c", 2001, TSDataType.INT32, 100),
            new Point("d", 2002, TSDataType.STRING, new Binary("ok", StandardCharsets.UTF_8))),
        readPoints("recovered", "v"));
  }

  private static Set<Point> readPoints(String table, String column) throws IOException {
    return readPoints(table, column, TSDataType.VARIANT);
  }

  private static Set<Point> readPoints(String table, String column, TSDataType declaredType)
      throws IOException {
    return readPoints(DATABASE, table, column, declaredType);
  }

  static Set<Point> readPoints(
      String database, String table, String column, TSDataType declaredType) throws IOException {
    // Read physical chunks directly so the assertions do not depend on VARIANT query support.
    Set<Point> points = new HashSet<>();
    for (boolean sequence : new boolean[] {true, false}) {
      for (Path file : DeletionTestUtils.getClosedTsFiles(database, sequence)) {
        readPoints(file, table, column, declaredType, points);
      }
    }
    return points;
  }

  private static void readPoints(
      Path file, String table, String column, TSDataType declaredType, Set<Point> points)
      throws IOException {
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.toString())) {
      for (IDeviceID device : reader.getAllDevices()) {
        if (!device.getTableName().equals(table)) {
          continue;
        }
        assertEquals(
            declaredType, reader.getTableSchemaMap().get(table).findColumnSchema(column).getType());
        String tag = device.segmentNum() == 1 ? null : device.segment(1).toString();
        List<ChunkMetadata> times = reader.getChunkMetadataList(device, "", false);
        List<ChunkMetadata> values = reader.getChunkMetadataList(device, column, true);
        if (values.isEmpty()) {
          // An all-null device has only its time chunk.
          assertEquals(1, times.size());
          assertEquals(1, times.get(0).getStatistics().getCount());
          points.add(new Point(tag, times.get(0).getStartTime(), null, null));
          continue;
        }
        assertEquals(times.size(), values.size());
        for (int i = 0; i < times.size(); i++) {
          ChunkMetadata value = values.get(i);
          try (TableChunkReader chunks =
              new TableChunkReader(
                  reader.readMemChunk(times.get(i)), List.of(reader.readMemChunk(value)), null)) {
            while (chunks.hasNextSatisfiedPage()) {
              BatchData page = chunks.nextPageData();
              while (page.hasCurrent()) {
                TsPrimitiveType cell = page.getVector()[0];
                points.add(
                    new Point(
                        tag,
                        page.currentTime(),
                        value.getDataType(),
                        cell == null ? null : cell.getValue()));
                page.next();
              }
            }
          }
        }
      }
    }
  }

  @Test
  public void testIncompatibleValuesForSameDevice() throws Exception {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE);
      statement.execute(
          "CREATE TABLE conflicts (d STRING TAG, site STRING ATTRIBUTE, v VARIANT FIELD)");
      statement.execute("SET CONFIGURATION enable_partial_insert='false'");
      try {
        SQLException error =
            assertThrows(
                SQLException.class,
                () ->
                    statement.execute(
                        "INSERT INTO conflicts(time,d,v) VALUES (1,'a',100),(2,'b',1.5),(3,'a',1.5)"));
        assertTrue(
            error.getMessage(),
            error
                .getMessage()
                .startsWith(String.valueOf(TSStatusCode.DATA_TYPE_MISMATCH.getStatusCode())));
        try (ResultSet devices = statement.executeQuery("SHOW DEVICES FROM conflicts")) {
          TestUtils.assertResultSetEqualUnordered(
              devices, "d,site,v,", List.of("a,null,INT32,", "b,null,DOUBLE,"));
        }

        statement.execute("INSERT INTO conflicts VALUES (4,'a','before',NULL)");
        SQLException updateError =
            assertThrows(
                SQLException.class,
                () ->
                    statement.execute(
                        "INSERT INTO conflicts VALUES (5,'a','after',100),(6,'a','after','bad')"));
        assertTrue(
            updateError.getMessage(),
            updateError
                .getMessage()
                .startsWith(String.valueOf(TSStatusCode.DATA_TYPE_MISMATCH.getStatusCode())));
        try (ResultSet devices = statement.executeQuery("SHOW DEVICES FROM conflicts")) {
          TestUtils.assertResultSetEqualUnordered(
              devices, "d,site,v,", List.of("a,after,INT32,", "b,null,DOUBLE,"));
        }
      } finally {
        statement.execute("SET CONFIGURATION enable_partial_insert='true'");
      }
    }
  }

  @Test
  public void testPartialInsertSkipsOnlyConflictingValues() throws Exception {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE);
      statement.execute("CREATE TABLE mixed (d STRING TAG, v VARIANT FIELD, temp INT32 FIELD)");
      SQLException error =
          assertThrows(
              SQLException.class,
              () ->
                  statement.execute(
                      "INSERT INTO mixed(time,d,v,temp) VALUES "
                          + "(1,'a',100,20),(2,'a','bad',21),(3,'b','ok',22)"));
      assertTrue(
          error.getMessage(),
          error
              .getMessage()
              .startsWith(String.valueOf(TSStatusCode.METADATA_ERROR.getStatusCode())));
      assertTrue(error.getMessage(), error.getMessage().contains("a.v"));

      // Both a conflicting value and an explicit NULL retain their timestamps.
      statement.execute("CREATE TABLE single_field (d STRING TAG, v VARIANT FIELD)");
      SQLException rowError =
          assertThrows(
              SQLException.class,
              () ->
                  statement.execute(
                      "INSERT INTO single_field(time,d,v) VALUES (4,'c',5),(5,'c','bad'),(6,'c',NULL)"));
      assertTrue(rowError.getMessage(), rowError.getMessage().contains("c.v"));
      statement.execute("FLUSH");
    }
    assertEquals(
        Set.of(
            new Point("a", 1, TSDataType.INT32, 100),
            new Point("a", 2, TSDataType.INT32, null),
            new Point("b", 3, TSDataType.STRING, new Binary("ok", StandardCharsets.UTF_8))),
        readPoints("mixed", "v"));
    assertEquals(
        Set.of(
            new Point("a", 1, TSDataType.INT32, 20),
            new Point("a", 2, TSDataType.INT32, 21),
            new Point("b", 3, TSDataType.INT32, 22)),
        readPoints("mixed", "temp", TSDataType.INT32));
    assertEquals(
        Set.of(
            new Point("c", 4, TSDataType.INT32, 5),
            new Point("c", 5, TSDataType.INT32, null),
            new Point("c", 6, TSDataType.INT32, null)),
        readPoints("single_field", "v"));
  }
}
