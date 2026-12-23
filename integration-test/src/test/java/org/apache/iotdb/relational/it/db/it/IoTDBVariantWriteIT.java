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

import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.itbase.env.BaseEnv;

import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.write.record.Tablet;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;

@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class, TableClusterIT.class})
public class IoTDBVariantWriteIT {
  private static final String DATABASE = "variant_write";

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().initClusterEnvironment();
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testPerDeviceTypesAfterFlush() throws Exception {
    try (Connection connection = EnvFactory.getEnv().getConnection(BaseEnv.TABLE_SQL_DIALECT);
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE " + DATABASE);
      statement.execute("USE " + DATABASE);
      statement.execute("CREATE TABLE readings (device_id STRING TAG, v VARIANT FIELD)");
      statement.execute(
          "INSERT INTO readings(time, device_id, v) VALUES "
              + "(1, 'a', 100), (2, 'b', 1.0), (3, 'c', '100'), (4, 'd', CAST(1.0 AS FLOAT))");
      try (ITableSession session = EnvFactory.getEnv().getTableSessionConnectionWithDB(DATABASE)) {
        Tablet tablet =
            new Tablet(
                "readings",
                List.of("device_id", "v"),
                List.of(TSDataType.STRING, TSDataType.VARIANT),
                List.of(ColumnCategory.TAG, ColumnCategory.FIELD));
        // The client must reorder the types, values and null bitmap together.
        tablet.addTimestamp(0, 7);
        tablet.addValue("device_id", 0, "e");
        tablet.addValue(0, "v", TSDataType.INT64, 100L);
        tablet.addTimestamp(1, 5);
        tablet.addValue("device_id", 1, "e");
        tablet.addTimestamp(2, 6);
        tablet.addValue("device_id", 2, "f");
        tablet.addValue(2, "v", TSDataType.BOOLEAN, true);
        session.insert(tablet);
      }
      statement.execute("FLUSH");
    }

    // Inspect the stored types independently of query-time type coercion.
    Map<String, TSDataType> actual = new HashMap<>();
    for (DataNodeWrapper node : EnvFactory.getEnv().getDataNodeWrapperList()) {
      Path dir = Path.of(node.getDataPath(), IoTDBConstant.SEQUENCE_FOLDER_NAME, DATABASE);
      if (!Files.isDirectory(dir)) {
        continue;
      }
      try (Stream<Path> files = Files.walk(dir)) {
        for (Path file :
            files.filter(p -> p.toString().endsWith(TsFileConstant.TSFILE_SUFFIX)).toList()) {
          try (TsFileSequenceReader reader = new TsFileSequenceReader(file.toString())) {
            assertEquals(
                TSDataType.VARIANT,
                reader.getTableSchemaMap().get("readings").findColumnSchema("v").getType());
            reader
                .getAllTimeseriesMetadata(false)
                .forEach(
                    (device, series) ->
                        series.stream()
                            .filter(s -> "v".equals(s.getMeasurementId()))
                            .forEach(
                                s -> actual.put(device.segment(1).toString(), s.getTsDataType())));
          }
        }
      }
    }
    assertEquals(
        Map.of(
            "a",
            TSDataType.INT32,
            "b",
            TSDataType.DOUBLE,
            "c",
            TSDataType.STRING,
            "d",
            TSDataType.FLOAT,
            "e",
            TSDataType.INT64,
            "f",
            TSDataType.BOOLEAN),
        actual);
  }
}
