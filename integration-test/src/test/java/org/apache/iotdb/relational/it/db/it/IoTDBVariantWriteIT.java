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

import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.relational.it.db.it.IoTDBVariantInsertValuesIT.Point;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.session.TableSessionBuilder;

import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.write.record.Tablet;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Statement;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.apache.iotdb.db.it.utils.TestUtils.tableResultSetEqualTest;
import static org.apache.iotdb.db.it.utils.TestUtils.tableResultSetEqualTestUnordered;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class, TableClusterIT.class})
public class IoTDBVariantWriteIT {
  private static final String DATABASE = "variant_write";

  @BeforeClass
  public static void setUp() throws Exception {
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

  @Test
  public void testSessionTablet() throws Exception {
    try (ITableSession session = EnvFactory.getEnv().getTableSessionConnectionWithDB(DATABASE)) {
      session.executeNonQueryStatement(
          "CREATE TABLE readings (device_id STRING TAG, v VARIANT FIELD)");
      Tablet tablet =
          new Tablet(
              "readings",
              List.of("device_id", "v"),
              List.of(TSDataType.STRING, TSDataType.VARIANT),
              List.of(ColumnCategory.TAG, ColumnCategory.FIELD));
      // Sorting must move types, values and nulls together. The first non-null value for a is
      // DOUBLE.
      tablet.addTimestamp(0, 4);
      tablet.addValue("device_id", 0, "a");
      tablet.addValue(0, "v", TSDataType.INT32, 100);
      tablet.addTimestamp(1, 1);
      tablet.addValue("device_id", 1, "a");
      tablet.addTimestamp(2, 3);
      tablet.addValue("device_id", 2, "b");
      tablet.addValue(2, "v", TSDataType.BOOLEAN, true);
      tablet.addTimestamp(3, 2);
      tablet.addValue("device_id", 3, "a");
      tablet.addValue(3, "v", TSDataType.DOUBLE, 1.5d);
      session.insert(tablet);
      session.executeNonQueryStatement("FLUSH");
    }
    assertEquals(
        Set.of(
            new Point("a", 1, TSDataType.DOUBLE, null),
            new Point("a", 2, TSDataType.DOUBLE, 1.5d),
            new Point("b", 3, TSDataType.BOOLEAN, true),
            new Point("a", 4, TSDataType.DOUBLE, 100d)),
        points("readings"));
  }

  @Test
  public void testCompressedTabletPartialInsert() throws Exception {
    Set<Point> expected = new HashSet<>();
    Set<Point> expectedTemps = new HashSet<>();
    String[] devices = {"a", "b", "c"};
    try (ITableSession session =
        new TableSessionBuilder()
            .nodeUrls(List.of(EnvFactory.getEnv().getDataNodeWrapper(0).getIpAndPortString()))
            .database(DATABASE)
            .enableCompression(true)
            .withCompressionType(CompressionType.SNAPPY)
            .tabletCompressionMinRowSize(1)
            .build()) {
      session.executeNonQueryStatement(
          "CREATE TABLE mixed (d STRING TAG, v VARIANT FIELD, temp INT32 FIELD)");
      Tablet tablet =
          new Tablet(
              "mixed",
              List.of("d", "v", "temp"),
              List.of(TSDataType.STRING, TSDataType.VARIANT, TSDataType.INT32),
              List.of(ColumnCategory.TAG, ColumnCategory.FIELD, ColumnCategory.FIELD));
      for (int i = 0; i < 12; i++) {
        String device = devices[i % devices.length];
        tablet.addTimestamp(i, i + 1);
        tablet.addValue("d", i, device);
        tablet.addValue("temp", i, i);
        expectedTemps.add(new Point(device, i + 1, TSDataType.INT32, i));
        // a.v fails twice with the same cause, c.v once. All b.v values are valid.
        if (i == 3 || i == 5 || i == 6) {
          tablet.addValue(i, "v", TSDataType.STRING, "bad");
          expected.add(new Point(device, i + 1, TSDataType.INT32, null));
        } else if (!device.equals("b")) {
          tablet.addValue(i, "v", TSDataType.INT32, i);
          expected.add(new Point(device, i + 1, TSDataType.INT32, i));
        } else {
          tablet.addValue(i, "v", TSDataType.STRING, "ok");
          expected.add(
              new Point(
                  device, i + 1, TSDataType.STRING, new Binary("ok", StandardCharsets.UTF_8)));
        }
      }
      StatementExecutionException failure =
          assertThrows(StatementExecutionException.class, () -> session.insert(tablet));
      assertEquals(TSStatusCode.METADATA_ERROR.getStatusCode(), failure.getStatusCode());
      String message = failure.getMessage();
      assertTrue(message, message.contains("mixed.a.v"));
      assertEquals(message, message.indexOf("mixed.a.v"), message.lastIndexOf("mixed.a.v"));
      assertTrue(message, message.contains("mixed.c.v"));
      session.executeNonQueryStatement("FLUSH");
    }
    assertEquals(expected, points("mixed"));
    assertEquals(
        expectedTemps,
        IoTDBVariantInsertValuesIT.readPoints(DATABASE, "mixed", "temp", TSDataType.INT32));
  }

  private static final String[] freshSqls =
      new String[] {
        "CREATE TABLE fresh(d STRING TAG, v VARIANT FIELD, x INT32 FIELD)",
        "INSERT INTO fresh(time,d,v,x) VALUES "
            + "(1,'a',7,7),(2,'a',42,42),(3,'b',2147483648,8),(4,'a',NULL,9),(5,'c',NULL,10),"
            + "(6,'e','hello',11),(7,'f',1.5,12)"
      };

  @Test
  public void testQueryVariantBeforeAndAfterFlush() throws Exception {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE);
      for (String sql : freshSqls) {
        statement.execute(sql);
      }
    }
    // MemTable read path
    assertFreshQueries();
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("USE " + DATABASE);
      statement.execute("FLUSH");
    }
    // flushed TsFile read path
    assertFreshQueries();
  }

  private static void assertFreshQueries() {
    tableResultSetEqualTestUnordered(
        "SELECT d,v,x FROM fresh",
        new String[] {"d", "v", "x"},
        new String[] {
          "a,7,7,",
          "a,42,42,",
          "a,null,9,",
          "b,2147483648,8,",
          "c,null,10,",
          "e,hello,11,",
          "f,1.5,12,"
        },
        DATABASE);
    tableResultSetEqualTest(
        "SELECT COUNT(v) AS cv, COUNT(x) AS cx FROM fresh",
        new String[] {"cv", "cx"},
        new String[] {"5,7,"},
        DATABASE);
    tableResultSetEqualTest(
        "SELECT SUM(v) AS sv FROM fresh WHERE d='a'",
        new String[] {"sv"},
        new String[] {"49.0,"},
        DATABASE);
    tableResultSetEqualTest(
        "SELECT MIN(v) AS mn, MAX(v) AS mx, AVG(v) AS av FROM fresh WHERE d='a'",
        new String[] {"mn", "mx", "av"},
        new String[] {"7,42,24.5,"},
        DATABASE);
  }

  private static Set<Point> points(String table) throws Exception {
    return IoTDBVariantInsertValuesIT.readPoints(DATABASE, table, "v", TSDataType.VARIANT);
  }
}
