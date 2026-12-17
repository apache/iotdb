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

package org.apache.iotdb.db.it;

import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.db.it.utils.TestUtils;
import org.apache.iotdb.db.queryengine.common.header.ColumnHeaderConstant;
import org.apache.iotdb.db.storageengine.dataregion.modification.Deletion;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.it.utils.TsFileGenerator;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.jdbc.IoTDBSQLException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.commons.io.FileUtils;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.PlainDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.iotdb.db.it.utils.TestUtils.assertNonQueryTestFail;
import static org.apache.iotdb.db.it.utils.TestUtils.createUser;
import static org.apache.iotdb.db.it.utils.TestUtils.executeNonQuery;
import static org.apache.iotdb.db.it.utils.TestUtils.grantUserSeriesPrivilege;
import static org.apache.iotdb.db.it.utils.TestUtils.grantUserSystemPrivileges;
import static org.apache.iotdb.it.env.cluster.ClusterConstant.USER_DIR;

@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class, ClusterIT.class})
public class IoTDBLoadTsFileIT {
  private static final Logger LOGGER = LoggerFactory.getLogger(IoTDBLoadTsFileIT.class);
  private static final long PARTITION_INTERVAL = 10 * 1000L;
  private static final int connectionTimeoutInMS = (int) TimeUnit.SECONDS.toMillis(300);
  private static final long loadTsFileAnalyzeSchemaMemorySizeInBytes = 10 * 1024L;

  private File tmpDir;

  @Before
  public void setUp() throws Exception {
    tmpDir = new File(Files.createTempDirectory("load").toUri());
    EnvFactory.getEnv().getConfig().getCommonConfig().setTimePartitionInterval(PARTITION_INTERVAL);
    EnvFactory.getEnv().getConfig().getCommonConfig().setPipeMemoryManagementEnabled(false);
    EnvFactory.getEnv()
        .getConfig()
        .getCommonConfig()
        .setDatanodeMemoryProportion("100:1000:100:100:100:0");
    EnvFactory.getEnv()
        .getConfig()
        .getDataNodeConfig()
        .setConnectionTimeoutInMS(connectionTimeoutInMS)
        .setLoadTsFileAnalyzeSchemaMemorySizeInBytes(loadTsFileAnalyzeSchemaMemorySizeInBytes);

    EnvFactory.getEnv().initClusterEnvironment();
  }

  @After
  public void tearDown() throws Exception {
    deleteDatabase();
    EnvFactory.getEnv().cleanClusterEnvironment();

    if (!deleteDir()) {
      LOGGER.error("Can not delete tmp dir for loading tsfile.");
    }
  }

  private void registerSchema() throws SQLException {
    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      statement.execute("CREATE DATABASE " + SchemaConfig.DATABASE_0);
      statement.execute("CREATE DATABASE " + SchemaConfig.DATABASE_1);

      statement.execute(convert2SQL(SchemaConfig.DEVICE_0, SchemaConfig.MEASUREMENT_00));
      statement.execute(convert2SQL(SchemaConfig.DEVICE_0, SchemaConfig.MEASUREMENT_01));
      statement.execute(convert2SQL(SchemaConfig.DEVICE_0, SchemaConfig.MEASUREMENT_02));
      statement.execute(convert2SQL(SchemaConfig.DEVICE_0, SchemaConfig.MEASUREMENT_03));

      statement.execute(
          convert2AlignedSQL(
              SchemaConfig.DEVICE_1,
              Arrays.asList(
                  SchemaConfig.MEASUREMENT_10,
                  SchemaConfig.MEASUREMENT_11,
                  SchemaConfig.MEASUREMENT_12,
                  SchemaConfig.MEASUREMENT_13,
                  SchemaConfig.MEASUREMENT_14,
                  SchemaConfig.MEASUREMENT_15,
                  SchemaConfig.MEASUREMENT_16,
                  SchemaConfig.MEASUREMENT_17)));

      statement.execute(convert2SQL(SchemaConfig.DEVICE_2, SchemaConfig.MEASUREMENT_20));

      statement.execute(convert2SQL(SchemaConfig.DEVICE_3, SchemaConfig.MEASUREMENT_30));

      statement.execute(
          convert2AlignedSQL(
              SchemaConfig.DEVICE_4, Collections.singletonList(SchemaConfig.MEASUREMENT_40)));
    }
  }

  private String convert2SQL(final String device, final MeasurementSchema schema) {
    final String sql =
        String.format(
            "create timeseries %s %s",
            new Path(device, schema.getMeasurementId(), true).getFullPath(),
            schema.getType().name());
    LOGGER.info("schema execute: {}", sql);
    return sql;
  }

  private String convert2AlignedSQL(final String device, final List<MeasurementSchema> schemas) {
    String sql = String.format("create aligned timeseries %s(", device);
    for (int i = 0; i < schemas.size(); i++) {
      final MeasurementSchema schema = schemas.get(i);
      sql += (String.format("%s %s", schema.getMeasurementId(), schema.getType().name()));
      sql += (i == schemas.size() - 1 ? ")" : ",");
    }
    LOGGER.info("schema execute: {}.", sql);
    return sql;
  }

  private void deleteDatabase() throws SQLException {
    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      statement.execute(String.format("delete database %s", SchemaConfig.DATABASE_0));
      statement.execute(String.format("delete database %s", SchemaConfig.DATABASE_1));
    } catch (final IoTDBSQLException ignored) {
    }
  }

  private boolean deleteDir() {
    for (final File file : tmpDir.listFiles()) {
      if (!file.delete()) {
        return false;
      }
    }
    return tmpDir.delete();
  }

  @Test
  public void testQueryFallbackHonorsDisabledSchemaCreation() throws Exception {
    final String database = "root.load.fallback_disabled_schema";
    final File source = new File(tmpDir, "712-0-0-0.tsfile");
    final long[] times = {-10001, -10000, -1, 0, 9999, 10000};
    final List<MeasurementSchema> schemas =
        Arrays.asList(
            new MeasurementSchema("s", TSDataType.INT64),
            new MeasurementSchema("txt", TSDataType.TEXT));
    try (TsFileWriter writer = new TsFileWriter(source)) {
      for (int device = 0; device < 2; device++) {
        final String devicePath = database + ".d" + device;
        writer.registerAlignedTimeseries(new Path(devicePath), schemas);
        final Tablet tablet = new Tablet(devicePath, schemas, times.length);
        for (int row = 0; row < times.length; row++) {
          tablet.addTimestamp(row, times[row]);
          tablet.addValue("s", row, device * 100L + row);
          tablet.addValue("txt", row, row == 0 ? null : "d" + device + "_r" + row);
        }
        tablet.rowSize = times.length;
        writer.writeAligned(tablet);
      }
    }
    final TsFileResource resource = new TsFileResource(source);
    for (int device = 0; device < 2; device++) {
      final IDeviceID id = new PlainDeviceID(database + ".d" + device);
      resource.updateStartTime(id, times[0]);
      resource.updateEndTime(id, times[times.length - 1]);
    }
    resource.serialize();
    try (ModificationFile mods = resource.getModFile()) {
      for (int device = 0; device < 2; device++) {
        mods.write(
            new Deletion(
                new MeasurementPath(database + ".d" + device + ".s"),
                Long.MAX_VALUE,
                times[1],
                times[1]));
      }
    }
    try (TsFileSequenceReader reader = new TsFileSequenceReader(source.getAbsolutePath());
        RandomAccessFile bytes = new RandomAccessFile(source, "rw")) {
      final long chunk =
          reader
              .getChunkMetadataList(new Path(new PlainDeviceID(database + ".d1"), "s", false))
              .get(0)
              .getOffsetOfChunkHeader();
      reader.position(chunk);
      reader.readChunkHeader(reader.readMarker());
      // Preserve readable metadata, but make both the piece reader and scan parser reject this
      // chunk. Multiple time partitions prevent local loading from bypassing the piece reader.
      bytes.seek(reader.position() - 2);
      bytes.writeByte(0x7f);
    }
    final Map<File, byte[]> sourceFiles = new HashMap<>();
    for (String suffix :
        new String[] {"", TsFileResource.RESOURCE_SUFFIX, ModificationFile.FILE_SUFFIX}) {
      final File file = new File(source + suffix);
      sourceFiles.put(file, Files.readAllBytes(file.toPath()));
    }
    final DataNodeWrapper node = EnvFactory.getEnv().getDataNodeWrapperList().get(0);
    final File log = new File(node.getLogDirPath(), node.getId() + ".log");
    final long logOffset = Files.size(log.toPath());
    try (Connection connection = EnvFactory.getEnv().getConnectionWithSpecifiedDataNode(node);
        Statement statement = connection.createStatement()) {
      statement.execute("create database " + database);
      try {
        final SQLException failure =
            Assert.assertThrows(
                SQLException.class,
                () ->
                    statement.execute(
                        "load '"
                            + source.getAbsolutePath()
                            + "' with ('database-level'='2','verify'='false',"
                            + "'auto-create-schema'='false','tablet-conversion-threshold'='-1',"
                            + "'on-success'='delete')"));
        Assert.assertEquals(TSStatusCode.LOAD_FILE_ERROR.getStatusCode(), failure.getErrorCode());
        final String diagnostic = failure.getMessage();
        Assert.assertTrue(diagnostic, diagnostic.contains(source.getName()));
        Assert.assertTrue(diagnostic, diagnostic.contains("does not exist"));
        final String fallbackMessage =
            String.format(
                "Load: Scan parser detected a corrupted section in TsFile %s",
                source.getAbsolutePath());
        Awaitility.await()
            .atMost(30, TimeUnit.SECONDS)
            .untilAsserted(
                () -> {
                  try (RandomAccessFile recentLog = new RandomAccessFile(log, "r")) {
                    Assert.assertTrue(
                        "The node log must not be truncated", recentLog.length() >= logOffset);
                    recentLog.seek(logOffset);
                    final byte[] bytes = new byte[Math.toIntExact(recentLog.length() - logOffset)];
                    recentLog.readFully(bytes);
                    final String loadLog = new String(bytes, StandardCharsets.UTF_8);
                    Assert.assertTrue(
                        "This LOAD must reach Scan-to-Query fallback for its own source file",
                        loadLog.contains(fallbackMessage)
                            && loadLog.contains("Switch to query parsing for remaining devices."));
                  }
                });
        try (ResultSet schema = statement.executeQuery("show timeseries " + database + ".**")) {
          Assert.assertFalse("Schema must remain absent after query fallback", schema.next());
        }
        for (Map.Entry<File, byte[]> entry : sourceFiles.entrySet()) {
          Assert.assertArrayEquals(
              "Failed LOAD must preserve " + entry.getKey(),
              entry.getValue(),
              Files.readAllBytes(entry.getKey().toPath()));
        }
      } finally {
        statement.execute("delete database " + database);
      }
    }
  }

  @Test
  public void testLoad() throws Exception {
    registerSchema();

    final long writtenPoint1;
    // device 0, device 1, sg 0
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "1-0-0-0.tsfile"))) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_0,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_00,
              SchemaConfig.MEASUREMENT_01,
              SchemaConfig.MEASUREMENT_02,
              SchemaConfig.MEASUREMENT_03,
              SchemaConfig.MEASUREMENT_04,
              SchemaConfig.MEASUREMENT_05,
              SchemaConfig.MEASUREMENT_06,
              SchemaConfig.MEASUREMENT_07));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_1,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_10,
              SchemaConfig.MEASUREMENT_11,
              SchemaConfig.MEASUREMENT_12,
              SchemaConfig.MEASUREMENT_13,
              SchemaConfig.MEASUREMENT_14,
              SchemaConfig.MEASUREMENT_15,
              SchemaConfig.MEASUREMENT_16,
              SchemaConfig.MEASUREMENT_17));
      generator.generateData(SchemaConfig.DEVICE_0, 100000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_1, 100000, PARTITION_INTERVAL / 10_000, true);
      writtenPoint1 = generator.getTotalNumber();
    }

    final long writtenPoint2;
    // device 2, device 3, device4, sg 1
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "2-0-0-0.tsfile"))) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_2, Collections.singletonList(SchemaConfig.MEASUREMENT_20));
      generator.registerTimeseries(
          SchemaConfig.DEVICE_3, Collections.singletonList(SchemaConfig.MEASUREMENT_30));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_4, Collections.singletonList(SchemaConfig.MEASUREMENT_40));
      generator.generateData(SchemaConfig.DEVICE_2, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_3, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_4, 10000, PARTITION_INTERVAL / 10_000, true);
      for (int i = 0; i < 1000; i++) {
        generator.generateData(SchemaConfig.DEVICE_4, 1, PARTITION_INTERVAL - 10, true);
      }
      writtenPoint2 = generator.getTotalNumber();
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      statement.execute(String.format("load \"%s\" sglevel=2", tmpDir.getAbsolutePath()));

      try (final ResultSet resultSet =
          statement.executeQuery("select count(*) from root.** group by level=1,2")) {
        if (resultSet.next()) {
          long database1Count = resultSet.getLong("count(root.sg.test_0.*.*)");
          Assert.assertEquals(writtenPoint1, database1Count);
          long database2Count = resultSet.getLong("count(root.sg.test_1.*.*)");
          Assert.assertEquals(writtenPoint2, database2Count);
        } else {
          Assert.fail("This ResultSet is empty.");
        }
      }
    }

    // Try to delete after loading. Expect no deadlock
    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute(
          String.format(
              "delete timeseries %s.%s",
              SchemaConfig.DEVICE_0, SchemaConfig.MEASUREMENT_00.getMeasurementId()));
    }
  }

  @Test
  // Shall succeed with tablet conversion
  public void testLoadWithAlignmentMismatch() throws Exception {
    registerSchema();

    final long writtenPoint1;
    // device 0, sg 0
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "1-0-0-0.tsfile"))) {
      // Wrong, with 04-07 non-exist
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_0,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_00,
              SchemaConfig.MEASUREMENT_01,
              SchemaConfig.MEASUREMENT_02,
              SchemaConfig.MEASUREMENT_03,
              SchemaConfig.MEASUREMENT_04,
              SchemaConfig.MEASUREMENT_05,
              SchemaConfig.MEASUREMENT_06,
              SchemaConfig.MEASUREMENT_07));
      generator.generateData(SchemaConfig.DEVICE_0, 100000, PARTITION_INTERVAL / 10_000, true);
      writtenPoint1 = generator.getTotalNumber();
    }

    final long writtenPoint2;
    // device 2, device 3, device4, sg 1
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "2-0-0-0.tsfile"))) {
      // right
      generator.registerTimeseries(
          SchemaConfig.DEVICE_2, Collections.singletonList(SchemaConfig.MEASUREMENT_20));
      // right
      generator.registerTimeseries(
          SchemaConfig.DEVICE_3, Collections.singletonList(SchemaConfig.MEASUREMENT_30));
      // Wrong, with 06 non-exist
      generator.registerTimeseries(
          SchemaConfig.DEVICE_4,
          Arrays.asList(SchemaConfig.MEASUREMENT_40, SchemaConfig.MEASUREMENT_06));
      generator.generateData(SchemaConfig.DEVICE_2, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_3, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_4, 10000, PARTITION_INTERVAL / 10_000, false);
      for (int i = 0; i < 1000; i++) {
        generator.generateData(SchemaConfig.DEVICE_4, 1, PARTITION_INTERVAL - 10, false);
      }
      writtenPoint2 = generator.getTotalNumber();
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      try {
        statement.execute(
            String.format(
                "load \"%s\" with ('database-level'='2', 'convert-on-type-mismatch'='false')",
                tmpDir.getAbsolutePath() + File.separator + "1-0-0-0.tsfile"));
        Assert.fail();
      } catch (final Exception e) {
        Assert.assertTrue(
            e.getMessage()
                .contains(
                    "TimeSeries under this device is not aligned, please use createTimeSeries or change device. (Path: root.sg.test_0.d_0)."));
      }

      try {
        statement.execute(
            String.format(
                "load \"%s\" with ('database-level'='2', 'convert-on-type-mismatch'='false')",
                tmpDir.getAbsolutePath() + File.separator + "2-0-0-0.tsfile"));
        Assert.fail();
      } catch (final Exception e) {
        Assert.assertTrue(
            e.getMessage()
                .contains(
                    "TimeSeries under this device is aligned, please use createAlignedTimeSeries or change device. (Path: root.sg.test_1.a_4)."));
      }

      statement.execute(String.format("load \"%s\" sglevel=2", tmpDir.getAbsolutePath()));

      try (final ResultSet resultSet =
          statement.executeQuery("select count(*) from root.sg.** group by level=1,2")) {
        if (resultSet.next()) {
          long database1Count = resultSet.getLong("count(root.sg.test_0.*.*)");
          Assert.assertEquals(writtenPoint1, database1Count);
          long database2Count = resultSet.getLong("count(root.sg.test_1.*.*)");
          Assert.assertEquals(writtenPoint2, database2Count);
        } else {
          Assert.fail("This ResultSet is empty.");
        }
      }
    }

    // Try to delete after loading. Expect no deadlock
    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute(
          String.format(
              "delete timeseries %s.%s",
              SchemaConfig.DEVICE_0, SchemaConfig.MEASUREMENT_00.getMeasurementId()));
    }
  }

  @Test
  public void testLoadAcrossMultipleTimePartitions() throws Exception {
    registerSchema();

    final long writtenPoint1;
    // device 0, device 1, sg 0
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "1-0-0-0.tsfile"))) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_0,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_00,
              SchemaConfig.MEASUREMENT_01,
              SchemaConfig.MEASUREMENT_02,
              SchemaConfig.MEASUREMENT_03,
              SchemaConfig.MEASUREMENT_04,
              SchemaConfig.MEASUREMENT_05,
              SchemaConfig.MEASUREMENT_06,
              SchemaConfig.MEASUREMENT_07));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_1,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_10,
              SchemaConfig.MEASUREMENT_11,
              SchemaConfig.MEASUREMENT_12,
              SchemaConfig.MEASUREMENT_13,
              SchemaConfig.MEASUREMENT_14,
              SchemaConfig.MEASUREMENT_15,
              SchemaConfig.MEASUREMENT_16,
              SchemaConfig.MEASUREMENT_17));
      for (int i = 0; i < 1000; i++) {
        generator.generateData(SchemaConfig.DEVICE_0, 1, PARTITION_INTERVAL - 10, false);
      }
      for (int i = 0; i < 1000; i++) {
        generator.generateData(SchemaConfig.DEVICE_1, 1, PARTITION_INTERVAL - 10, true);
      }
      writtenPoint1 = generator.getTotalNumber();
    }

    final long writtenPoint2;
    // device 2, device 3, device4, sg 1
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "2-0-0-0.tsfile"))) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_2, Collections.singletonList(SchemaConfig.MEASUREMENT_20));
      generator.registerTimeseries(
          SchemaConfig.DEVICE_3, Collections.singletonList(SchemaConfig.MEASUREMENT_30));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_4, Collections.singletonList(SchemaConfig.MEASUREMENT_40));
      for (int i = 0; i < 1000; i++) {
        generator.generateData(SchemaConfig.DEVICE_2, 1, PARTITION_INTERVAL - 10, false);
      }
      for (int i = 0; i < 1000; i++) {
        generator.generateData(SchemaConfig.DEVICE_3, 1, PARTITION_INTERVAL - 10, false);
      }
      for (int i = 0; i < 1000; i++) {
        generator.generateData(SchemaConfig.DEVICE_4, 1, PARTITION_INTERVAL - 10, true);
      }
      writtenPoint2 = generator.getTotalNumber();
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      statement.execute(String.format("load \"%s\" sglevel=2", tmpDir.getAbsolutePath()));

      try (final ResultSet resultSet =
          statement.executeQuery("select count(*) from root.sg.** group by level=1,2")) {
        if (resultSet.next()) {
          long database1Count = resultSet.getLong("count(root.sg.test_0.*.*)");
          Assert.assertEquals(writtenPoint1, database1Count);
          long database2Count = resultSet.getLong("count(root.sg.test_1.*.*)");
          Assert.assertEquals(writtenPoint2, database2Count);
        } else {
          Assert.fail("This ResultSet is empty.");
        }
      }
    }
  }

  @Test
  public void testLoadWithExtendTemplate() throws Exception {
    final long writtenPoint1;
    // device 0, device 1, sg 0
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "1-0-0-0.tsfile"))) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_0,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_00,
              SchemaConfig.MEASUREMENT_01,
              SchemaConfig.MEASUREMENT_02,
              SchemaConfig.MEASUREMENT_03,
              SchemaConfig.MEASUREMENT_04,
              SchemaConfig.MEASUREMENT_05,
              SchemaConfig.MEASUREMENT_06,
              SchemaConfig.MEASUREMENT_07));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_1,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_10,
              SchemaConfig.MEASUREMENT_11,
              SchemaConfig.MEASUREMENT_12,
              SchemaConfig.MEASUREMENT_13,
              SchemaConfig.MEASUREMENT_14,
              SchemaConfig.MEASUREMENT_15,
              SchemaConfig.MEASUREMENT_16,
              SchemaConfig.MEASUREMENT_17));
      generator.generateData(SchemaConfig.DEVICE_0, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_1, 10000, PARTITION_INTERVAL / 10_000, true);
      writtenPoint1 = generator.getTotalNumber();
    }
    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      statement.execute("create database root.sg.test_0");
      statement.execute(
          "create device template t1 (lat FLOAT encoding=Gorilla, lon FLOAT encoding=Gorilla)");
      statement.execute(" set device template t1 to root.sg.test_0.d_0");

      statement.execute(String.format("load \"%s\" sglevel=2", tmpDir.getAbsolutePath()));

      try (final ResultSet resultSet =
          statement.executeQuery("select count(*) from root.** group by level=1,2")) {
        if (resultSet.next()) {
          final long database1Count = resultSet.getLong("count(root.sg.test_0.*.*)");
          Assert.assertEquals(writtenPoint1, database1Count);
        } else {
          Assert.fail("This ResultSet is empty.");
        }
      }

      final Set<String> nodes =
          new HashSet<>(
              Arrays.asList(
                  "lat",
                  "lon",
                  SchemaConfig.MEASUREMENT_00.getMeasurementId(),
                  SchemaConfig.MEASUREMENT_01.getMeasurementId(),
                  SchemaConfig.MEASUREMENT_02.getMeasurementId(),
                  SchemaConfig.MEASUREMENT_03.getMeasurementId(),
                  SchemaConfig.MEASUREMENT_04.getMeasurementId(),
                  SchemaConfig.MEASUREMENT_05.getMeasurementId(),
                  SchemaConfig.MEASUREMENT_06.getMeasurementId(),
                  SchemaConfig.MEASUREMENT_07.getMeasurementId()));
      try (final ResultSet resultSet = statement.executeQuery("show nodes in schema template t1")) {
        while (resultSet.next()) {
          String device = resultSet.getString(ColumnHeaderConstant.CHILD_NODES);
          Assert.assertTrue(nodes.remove(device));
        }
        Assert.assertTrue(nodes.isEmpty());
      } catch (final Exception e) {
        e.printStackTrace();
        Assert.fail("Parse result set error.");
      }
    }
  }

  @Test
  public void testLoadWithAutoRegister() throws Exception {
    final long writtenPoint1;
    // device 0, device 1, sg 0
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "1-0-0-0.tsfile"))) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_0,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_00,
              SchemaConfig.MEASUREMENT_01,
              SchemaConfig.MEASUREMENT_02,
              SchemaConfig.MEASUREMENT_03,
              SchemaConfig.MEASUREMENT_04,
              SchemaConfig.MEASUREMENT_05,
              SchemaConfig.MEASUREMENT_06,
              SchemaConfig.MEASUREMENT_07));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_1,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_10,
              SchemaConfig.MEASUREMENT_11,
              SchemaConfig.MEASUREMENT_12,
              SchemaConfig.MEASUREMENT_13,
              SchemaConfig.MEASUREMENT_14,
              SchemaConfig.MEASUREMENT_15,
              SchemaConfig.MEASUREMENT_16,
              SchemaConfig.MEASUREMENT_17));
      generator.generateData(SchemaConfig.DEVICE_0, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_1, 10000, PARTITION_INTERVAL / 10_000, true);
      writtenPoint1 = generator.getTotalNumber();
    }

    final long writtenPoint2;
    // device 2, device 3, device4, sg 1
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "2-0-0-0.tsfile"))) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_2, Collections.singletonList(SchemaConfig.MEASUREMENT_20));
      generator.registerTimeseries(
          SchemaConfig.DEVICE_3, Collections.singletonList(SchemaConfig.MEASUREMENT_30));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_4, Collections.singletonList(SchemaConfig.MEASUREMENT_40));
      generator.generateData(SchemaConfig.DEVICE_2, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_3, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_4, 10000, PARTITION_INTERVAL / 10_000, true);
      writtenPoint2 = generator.getTotalNumber();
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      statement.execute(String.format("load \"%s\" sglevel=2", tmpDir.getAbsolutePath()));

      try (final ResultSet resultSet =
          statement.executeQuery("select count(*) from root.** group by level=1,2")) {
        if (resultSet.next()) {
          final long database1Count = resultSet.getLong("count(root.sg.test_0.*.*)");
          Assert.assertEquals(writtenPoint1, database1Count);
          final long database2Count = resultSet.getLong("count(root.sg.test_1.*.*)");
          Assert.assertEquals(writtenPoint2, database2Count);
        } else {
          Assert.fail("This ResultSet is empty.");
        }
      }

      final Map<String, String> isAligned = new HashMap<>();
      isAligned.put(SchemaConfig.DEVICE_0, "false");
      isAligned.put(SchemaConfig.DEVICE_1, "true");
      isAligned.put(SchemaConfig.DEVICE_2, "false");
      isAligned.put(SchemaConfig.DEVICE_3, "false");
      isAligned.put(SchemaConfig.DEVICE_4, "true");
      try (final ResultSet resultSet = statement.executeQuery("show devices")) {
        int size = 0;
        while (resultSet.next()) {
          size += 1;
          String device = resultSet.getString(ColumnHeaderConstant.DEVICE);
          Assert.assertEquals(
              isAligned.get(device), resultSet.getString(ColumnHeaderConstant.IS_ALIGNED));
        }
        Assert.assertEquals(isAligned.size(), size);
      } catch (final Exception e) {
        e.printStackTrace();
        Assert.fail("Parse result set error.");
      }
    }
  }

  @Test
  public void testAuth() throws Exception {
    createUser("test", "test123");

    // device 0, device 1, sg 0
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "test1-0-0-0.tsfile"))) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_0,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_00,
              SchemaConfig.MEASUREMENT_01,
              SchemaConfig.MEASUREMENT_02,
              SchemaConfig.MEASUREMENT_03,
              SchemaConfig.MEASUREMENT_04,
              SchemaConfig.MEASUREMENT_05,
              SchemaConfig.MEASUREMENT_06,
              SchemaConfig.MEASUREMENT_07));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_1,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_10,
              SchemaConfig.MEASUREMENT_11,
              SchemaConfig.MEASUREMENT_12,
              SchemaConfig.MEASUREMENT_13,
              SchemaConfig.MEASUREMENT_14,
              SchemaConfig.MEASUREMENT_15,
              SchemaConfig.MEASUREMENT_16,
              SchemaConfig.MEASUREMENT_17));
      generator.generateData(SchemaConfig.DEVICE_0, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_1, 10000, PARTITION_INTERVAL / 10_000, true);
    }

    // device 2, device 3, device4, sg 1
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "test2-0-0-0.tsfile"))) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_2, Collections.singletonList(SchemaConfig.MEASUREMENT_20));
      generator.registerTimeseries(
          SchemaConfig.DEVICE_3, Collections.singletonList(SchemaConfig.MEASUREMENT_30));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_4, Collections.singletonList(SchemaConfig.MEASUREMENT_40));
      generator.generateData(SchemaConfig.DEVICE_2, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_3, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_4, 10000, PARTITION_INTERVAL / 10_000, true);
    }

    assertNonQueryTestFail(
        String.format("load \"%s\" sgLevel=2", tmpDir.getAbsolutePath()),
        "No permissions for this operation, please add privilege WRITE_DATA",
        "test",
        "test123");

    grantUserSeriesPrivilege("test", PrivilegeType.WRITE_DATA, "root.**");

    assertNonQueryTestFail(
        String.format("load \"%s\" sgLevel=2", tmpDir.getAbsolutePath()),
        "No permissions for this operation, please add privilege MANAGE_DATABASE",
        "test",
        "test123");

    grantUserSystemPrivileges("test", PrivilegeType.MANAGE_DATABASE);

    assertNonQueryTestFail(
        String.format("load \"%s\" sgLevel=2", tmpDir.getAbsolutePath()),
        "Auto create or verify schema error when executing statement LoadTsFileStatement",
        "test",
        "test123");

    grantUserSystemPrivileges("test", PrivilegeType.WRITE_SCHEMA);

    executeNonQuery(
        String.format("load \"%s\" sgLevel=2", tmpDir.getAbsolutePath()), "test", "test123");
  }

  @Test
  public void testLoadWithOnSuccess() throws Exception {
    final File file1 = new File(tmpDir, "1-0-0-0.tsfile");
    final File file2 = new File(tmpDir, "2-0-0-0.tsfile");
    long writtenPoint1 = 0;
    // device 0, device 1, sg 0
    try (final TsFileGenerator generator = new TsFileGenerator(file1)) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_0,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_00,
              SchemaConfig.MEASUREMENT_01,
              SchemaConfig.MEASUREMENT_02,
              SchemaConfig.MEASUREMENT_03,
              SchemaConfig.MEASUREMENT_04,
              SchemaConfig.MEASUREMENT_05,
              SchemaConfig.MEASUREMENT_06,
              SchemaConfig.MEASUREMENT_07));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_1,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_10,
              SchemaConfig.MEASUREMENT_11,
              SchemaConfig.MEASUREMENT_12,
              SchemaConfig.MEASUREMENT_13,
              SchemaConfig.MEASUREMENT_14,
              SchemaConfig.MEASUREMENT_15,
              SchemaConfig.MEASUREMENT_16,
              SchemaConfig.MEASUREMENT_17));
      generator.generateData(SchemaConfig.DEVICE_0, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_1, 10000, PARTITION_INTERVAL / 10_000, true);
      writtenPoint1 = generator.getTotalNumber();
    }

    final long writtenPoint2;
    // device 2, device 3, device4, sg 1
    try (final TsFileGenerator generator = new TsFileGenerator(file2)) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_2, Arrays.asList(SchemaConfig.MEASUREMENT_20));
      generator.registerTimeseries(
          SchemaConfig.DEVICE_3, Arrays.asList(SchemaConfig.MEASUREMENT_30));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_4, Arrays.asList(SchemaConfig.MEASUREMENT_40));
      generator.generateData(SchemaConfig.DEVICE_2, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_3, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_4, 10000, PARTITION_INTERVAL / 10_000, true);
      writtenPoint2 = generator.getTotalNumber();
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      statement.execute(
          String.format(
              "load \"%s\" with ('database-level'='2', 'on-success'='none')",
              file1.getAbsolutePath()));

      try (final ResultSet resultSet =
          statement.executeQuery("select count(*) from root.** group by level=1,2")) {
        if (resultSet.next()) {
          final long database1Count = resultSet.getLong("count(root.sg.test_0.*.*)");
          Assert.assertEquals(writtenPoint1, database1Count);
        } else {
          Assert.fail("This ResultSet is empty.");
        }
      }
      Assert.assertTrue(file1.exists());
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      statement.execute(
          String.format(
              "load \"%s\" with ('database-level'='2', 'on-success'='delete')",
              file2.getAbsolutePath()));

      try (final ResultSet resultSet =
          statement.executeQuery("select count(*) from root.** group by level=1,2")) {
        if (resultSet.next()) {
          long database1Count = resultSet.getLong("count(root.sg.test_0.*.*)");
          Assert.assertEquals(writtenPoint1, database1Count);
          long database2Count = resultSet.getLong("count(root.sg.test_1.*.*)");
          Assert.assertEquals(writtenPoint2, database2Count);
        } else {
          Assert.fail("This ResultSet is empty.");
        }
      }
      Assert.assertFalse(file2.exists());
    }
  }

  @Test
  public void testDirectoryQueryFallbackRetainsOnlyFailedSources() throws Exception {
    for (final boolean delete : new boolean[] {false, true}) {
      final File directory = new File(tmpDir, delete ? "batch-delete" : "batch-none");
      Assert.assertTrue(directory.mkdir());
      final String devicePrefix =
          SchemaConfig.DATABASE_0 + (delete ? ".batch_delete" : ".batch_none");
      final File normal = new File(directory, "401-0-0-0.tsfile");
      final File recoverable = new File(directory, "402-0-0-0.tsfile");
      final File failed = new File(directory, "403-0-0-0.tsfile");
      final File[] sources = {normal, recoverable, failed};
      try {
        long recoverableMarkerOffset = -1;
        long failedMarkerOffset = -1;
        for (int i = 0; i < sources.length; i++) {
          final long groupMarkerOffset =
              writeFallbackSource(sources[i], devicePrefix + ".d" + i, i == 1, i > 0);
          if (i == 1) {
            recoverableMarkerOffset = groupMarkerOffset;
          } else if (i == 2) {
            failedMarkerOffset = groupMarkerOffset;
          }
        }
        // All footer metadata stays valid, so LOAD must reach scheduling and query fallback.
        replaceByte(recoverable, recoverableMarkerOffset, 0x7f);
        final long compressionOffset = firstChunkCompressionOffset(failed);
        final int originalCompression = replaceByte(failed, compressionOffset, 0x7f);
        final int originalFailedMarker = replaceByte(failed, failedMarkerOffset, 0x7f);

        try (final Connection connection =
                EnvFactory.getEnv()
                    .getConnectionWithSpecifiedDataNode(EnvFactory.getEnv().getDataNodeWrapper(0));
            final Statement statement = connection.createStatement()) {
          final SQLException failure =
              Assert.assertThrows(
                  SQLException.class, () -> statement.execute(fallbackLoadSql(directory, delete)));
          assertFallbackLoadFailure(failure, failed);
          Assert.assertFalse(failure.getMessage(), failure.getMessage().contains(normal.getName()));
          Assert.assertFalse(
              failure.getMessage(), failure.getMessage().contains(recoverable.getName()));
          assertFallbackRows(statement, devicePrefix + ".d0");
          assertFallbackRows(statement, devicePrefix + ".d1", fallbackPartitionTimestamps());
          boolean foundConversionLog = false;
          for (final DataNodeWrapper dataNodeWrapper :
              EnvFactory.getEnv().getDataNodeWrapperList()) {
            if (dataNodeWrapper.logContains(
                "Load: Successfully converted TsFile "
                    + recoverable.getAbsolutePath()
                    + " into tablets and inserted.")) {
              foundConversionLog = true;
              break;
            }
          }
          Assert.assertTrue(foundConversionLog);
          assertFallbackSourceExists(normal, !delete);
          assertFallbackSourceExists(recoverable, !delete);
          assertFallbackSourceExists(failed, true);

          replaceByte(failed, compressionOffset, originalCompression);
          replaceByte(failed, failedMarkerOffset, originalFailedMarker);
          statement.execute(fallbackLoadSql(failed, delete));
          assertFallbackRows(statement, devicePrefix + ".d2", fallbackPartitionTimestamps());
          assertFallbackRows(statement, devicePrefix + ".d0");
          assertFallbackRows(statement, devicePrefix + ".d1", fallbackPartitionTimestamps());
          assertFallbackSourceExists(failed, !delete);
        }
      } finally {
        FileUtils.deleteDirectory(directory);
      }
    }
  }

  @Test
  public void testConcurrentQueryFallbackFailureRetainsSourceForRetry() throws Exception {
    final File good = new File(tmpDir, "301-0-0-0.tsfile");
    final File bad = new File(tmpDir, "302-0-0-0.tsfile");
    final String device = SchemaConfig.DATABASE_0 + ".concurrent";
    writeFallbackSource(good, device + ".good", false, false);
    writeFallbackSource(bad, device + ".bad", false, true);
    final long compressionOffset = firstChunkCompressionOffset(bad);
    final int originalCompression = replaceByte(bad, compressionOffset, 0x7f);
    final ExecutorService loaders = Executors.newFixedThreadPool(2);
    final CountDownLatch ready = new CountDownLatch(2);
    final CountDownLatch start = new CountDownLatch(1);
    try {
      final List<Future<?>> loads = new ArrayList<>();
      for (final File source : Arrays.asList(good, bad)) {
        loads.add(
            loaders.submit(
                () -> {
                  try (final Connection connection = EnvFactory.getEnv().getConnection();
                      final Statement statement = connection.createStatement()) {
                    ready.countDown();
                    Assert.assertTrue(start.await(30, TimeUnit.SECONDS));
                    if (source.equals(bad)) {
                      final SQLException failure =
                          Assert.assertThrows(
                              SQLException.class,
                              () -> statement.execute(fallbackLoadSql(source, true)));
                      assertFallbackLoadFailure(failure, bad);
                    } else {
                      statement.execute(fallbackLoadSql(source, true));
                    }
                  }
                  return null;
                }));
      }
      Assert.assertTrue(ready.await(30, TimeUnit.SECONDS));
      start.countDown();
      for (final Future<?> load : loads) {
        load.get(90, TimeUnit.SECONDS);
      }
      assertFallbackSourceExists(good, false);
      assertFallbackSourceExists(bad, true);
      try (final Connection connection = EnvFactory.getEnv().getConnection();
          final Statement statement = connection.createStatement()) {
        assertFallbackRows(statement, device + ".good");
        replaceByte(bad, compressionOffset, originalCompression);
        statement.execute(fallbackLoadSql(bad, true));
        assertFallbackRows(statement, device + ".bad", fallbackPartitionTimestamps());
        assertFallbackRows(statement, device + ".good");
      }
      assertFallbackSourceExists(bad, false);
    } finally {
      start.countDown();
      loaders.shutdownNow();
      Assert.assertTrue(loaders.awaitTermination(30, TimeUnit.SECONDS));
    }
  }

  private static String fallbackLoadSql(final File source, final boolean delete) {
    return String.format(
        "load '%s' with ('database-level'='2','on-success'='%s',"
            + "'tablet-conversion-threshold'='-1')",
        source.getAbsolutePath(), delete ? "delete" : "none");
  }

  private static void assertFallbackLoadFailure(final SQLException failure, final File source) {
    Assert.assertEquals(TSStatusCode.LOAD_FILE_ERROR.getStatusCode(), failure.getErrorCode());
    Assert.assertTrue(failure.getMessage(), failure.getMessage().contains(source.getName()));
  }

  private static long writeFallbackSource(
      final File file,
      final String device,
      final boolean includeAnchor,
      final boolean spanTimePartitions)
      throws Exception {
    final List<MeasurementSchema> schemas =
        Arrays.asList(
            new MeasurementSchema(
                "s1", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED),
            new MeasurementSchema(
                "s2", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED));
    final String anchor = SchemaConfig.DATABASE_0 + ".a_fallback_anchor";
    final long groupMarkerOffset;
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      if (includeAnchor) {
        // Preserve a valid first group for the encryption-header check, and keep physical device
        // order consistent with the metadata index so query fallback can resume after this group.
        writer.registerAlignedTimeseries(new Path(anchor), schemas);
        final Tablet anchorTablet = new Tablet(anchor, schemas);
        anchorTablet.addTimestamp(0, 0);
        anchorTablet.addValue("s1", 0, 0L);
        anchorTablet.addValue("s2", 0, 0L);
        anchorTablet.rowSize = 1;
        writer.writeAligned(anchorTablet);
        writer.flushAllChunkGroups();
      }
      groupMarkerOffset = writer.getIOWriter().getPos();
      writer.registerAlignedTimeseries(new Path(device), schemas);
      final Tablet tablet = new Tablet(device, schemas);
      for (int i = 0; i < 4; i++) {
        final long timestamp =
            spanTimePartitions && i >= 2
                ? CommonDescriptor.getInstance().getConfig().getTimePartitionInterval() + i - 1
                : i + 1;
        tablet.addTimestamp(i, timestamp);
        tablet.addValue("s1", i, (long) i);
        tablet.addValue("s2", i, (long) i * 10);
      }
      tablet.rowSize = 4;
      writer.writeAligned(tablet);
    }
    final TsFileResource resource = new TsFileResource(file);
    final IDeviceID deviceId = new PlainDeviceID(device);
    resource.updateStartTime(deviceId, 1);
    resource.updateEndTime(
        deviceId,
        spanTimePartitions
            ? CommonDescriptor.getInstance().getConfig().getTimePartitionInterval() + 2
            : 4);
    if (includeAnchor) {
      final IDeviceID anchorId = new PlainDeviceID(anchor);
      resource.updateStartTime(anchorId, 0);
      resource.updateEndTime(anchorId, 0);
    }
    resource.serialize();
    try (final ModificationFile mods = resource.getModFile()) {
      mods.write(new Deletion(new MeasurementPath(device + ".s1"), Long.MAX_VALUE, 2, 2));
    }
    return groupMarkerOffset;
  }

  private static long firstChunkCompressionOffset(final File file) throws Exception {
    try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath())) {
      reader.position(TSFileConfig.MAGIC_STRING.length() + 1L);
      reader.readMarker();
      reader.readChunkGroupHeader();
      reader.readChunkHeader(reader.readMarker());
      // The final two header bytes are compression and encoding; corrupt only compression.
      return reader.position() - 2;
    }
  }

  private static int replaceByte(final File file, final long offset, final int value)
      throws IOException {
    try (final RandomAccessFile bytes = new RandomAccessFile(file, "rw")) {
      bytes.seek(offset);
      final int original = bytes.readUnsignedByte();
      bytes.seek(offset);
      bytes.writeByte(value);
      return original;
    }
  }

  private static void assertFallbackSourceExists(final File file, final boolean expected) {
    Assert.assertEquals(file.toString(), expected, file.exists());
    Assert.assertEquals(
        file.toString(), expected, new File(file + TsFileResource.RESOURCE_SUFFIX).exists());
    Assert.assertEquals(
        file.toString(), expected, new File(file + ModificationFile.FILE_SUFFIX).exists());
  }

  private static void assertFallbackRows(final Statement statement, final String device)
      throws SQLException {
    assertFallbackRows(statement, device, new long[] {1, 2, 3, 4});
  }

  private static long[] fallbackPartitionTimestamps() {
    final long timePartitionInterval =
        CommonDescriptor.getInstance().getConfig().getTimePartitionInterval();
    return new long[] {1, 2, timePartitionInterval + 1, timePartitionInterval + 2};
  }

  private static void assertFallbackRows(
      final Statement statement, final String device, final long[] timestamps) throws SQLException {
    try (final ResultSet rows = statement.executeQuery("select s1,s2 from " + device)) {
      for (int i = 0; i < 4; i++) {
        Assert.assertTrue(device, rows.next());
        Assert.assertEquals(timestamps[i], rows.getLong(1));
        if (i == 1) {
          Assert.assertNull(rows.getObject(2));
        } else {
          Assert.assertEquals(i, rows.getLong(2));
        }
        Assert.assertEquals(i * 10, rows.getLong(3));
      }
      Assert.assertFalse(device, rows.next());
    }
  }

  @Test
  public void testLoadWithLastCache() throws Exception {
    registerSchema();

    final String device = SchemaConfig.DEVICE_0;
    final String measurement = SchemaConfig.MEASUREMENT_00.getMeasurementId();

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      statement.execute(
          String.format("insert into %s(timestamp, %s) values(100, 100)", device, measurement));

      try (final ResultSet resultSet =
          statement.executeQuery(String.format("select last %s from %s", measurement, device))) {
        if (resultSet.next()) {
          final String lastValue = resultSet.getString(ColumnHeaderConstant.VALUE);
          Assert.assertEquals("100", lastValue);
        } else {
          Assert.fail("This ResultSet is empty.");
        }
      }
    }

    final File file1 = new File(tmpDir, "1-0-0-0.tsfile");
    final File file2 = new File(tmpDir, "2-0-0-0.tsfile");
    // device 0, device 1, sg 0
    try (final TsFileGenerator generator = new TsFileGenerator(file1)) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_0,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_00,
              SchemaConfig.MEASUREMENT_01,
              SchemaConfig.MEASUREMENT_02,
              SchemaConfig.MEASUREMENT_03,
              SchemaConfig.MEASUREMENT_04,
              SchemaConfig.MEASUREMENT_05,
              SchemaConfig.MEASUREMENT_06,
              SchemaConfig.MEASUREMENT_07));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_1,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_10,
              SchemaConfig.MEASUREMENT_11,
              SchemaConfig.MEASUREMENT_12,
              SchemaConfig.MEASUREMENT_13,
              SchemaConfig.MEASUREMENT_14,
              SchemaConfig.MEASUREMENT_15,
              SchemaConfig.MEASUREMENT_16,
              SchemaConfig.MEASUREMENT_17));
      generator.generateData(SchemaConfig.DEVICE_0, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_1, 10000, PARTITION_INTERVAL / 10_000, true);
    }

    // device 2, device 3, device4, sg 1
    try (final TsFileGenerator generator = new TsFileGenerator(file2)) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_2, Collections.singletonList(SchemaConfig.MEASUREMENT_20));
      generator.registerTimeseries(
          SchemaConfig.DEVICE_3, Collections.singletonList(SchemaConfig.MEASUREMENT_30));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_4, Collections.singletonList(SchemaConfig.MEASUREMENT_40));
      generator.generateData(SchemaConfig.DEVICE_2, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_3, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_4, 10000, PARTITION_INTERVAL / 10_000, true);
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      statement.execute(String.format("load \"%s\" sglevel=2", tmpDir.getAbsolutePath()));

      try (final ResultSet resultSet =
          statement.executeQuery(String.format("select last %s from %s", measurement, device))) {
        if (resultSet.next()) {
          final String lastTime = resultSet.getString(ColumnHeaderConstant.TIME);
          Assert.assertEquals(String.valueOf(PARTITION_INTERVAL), lastTime);
        } else {
          Assert.fail("This ResultSet is empty.");
        }
      }
    }
  }

  @Test
  public void testLoadWithOnNonStandardTsFileName() throws Exception {
    final File file1 = new File(tmpDir, "1-0-0-0.tsfile");
    final File file2 = new File(tmpDir, "a-1.tsfile");
    final long writtenPoint1;
    // device 0, device 1, sg 0
    try (final TsFileGenerator generator = new TsFileGenerator(file1)) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_0,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_00,
              SchemaConfig.MEASUREMENT_01,
              SchemaConfig.MEASUREMENT_02,
              SchemaConfig.MEASUREMENT_03,
              SchemaConfig.MEASUREMENT_04,
              SchemaConfig.MEASUREMENT_05,
              SchemaConfig.MEASUREMENT_06,
              SchemaConfig.MEASUREMENT_07));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_1,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_10,
              SchemaConfig.MEASUREMENT_11,
              SchemaConfig.MEASUREMENT_12,
              SchemaConfig.MEASUREMENT_13,
              SchemaConfig.MEASUREMENT_14,
              SchemaConfig.MEASUREMENT_15,
              SchemaConfig.MEASUREMENT_16,
              SchemaConfig.MEASUREMENT_17));
      generator.generateData(SchemaConfig.DEVICE_0, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_1, 10000, PARTITION_INTERVAL / 10_000, true);
      writtenPoint1 = generator.getTotalNumber();
    }

    final long writtenPoint2;
    // device 2, device 3, device4, sg 1
    try (final TsFileGenerator generator = new TsFileGenerator(file2)) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_2, Collections.singletonList(SchemaConfig.MEASUREMENT_20));
      generator.registerTimeseries(
          SchemaConfig.DEVICE_3, Collections.singletonList(SchemaConfig.MEASUREMENT_30));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_4, Collections.singletonList(SchemaConfig.MEASUREMENT_40));
      generator.generateData(SchemaConfig.DEVICE_2, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_3, 10000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_4, 10000, PARTITION_INTERVAL / 10_000, true);
      writtenPoint2 = generator.getTotalNumber();
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      statement.execute(String.format("load \"%s\" sglevel=2", tmpDir.getAbsolutePath()));

      try (final ResultSet resultSet =
          statement.executeQuery("select count(*) from root.** group by level=1,2")) {
        if (resultSet.next()) {
          final long database1Count = resultSet.getLong("count(root.sg.test_0.*.*)");
          Assert.assertEquals(writtenPoint1, database1Count);
          final long database2Count = resultSet.getLong("count(root.sg.test_1.*.*)");
          Assert.assertEquals(writtenPoint2, database2Count);
        } else {
          Assert.fail("This ResultSet is empty.");
        }
      }
    }
  }

  @Test
  public void testLoadWithRelativePathName() throws Exception {
    DataNodeWrapper dataNodeWrapper = EnvFactory.getEnv().getDataNodeWrapper(0);

    registerSchema();

    final long writtenPoint1;
    // device 0, device 1, sg 0
    File relativePathFile = new File(System.getProperty(USER_DIR), "1-0-0-0.tsfile");
    try {
      try (final TsFileGenerator generator = new TsFileGenerator(relativePathFile)) {
        generator.registerTimeseries(
            SchemaConfig.DEVICE_0, Collections.singletonList(SchemaConfig.MEASUREMENT_00));
        generator.generateData(SchemaConfig.DEVICE_0, 1, PARTITION_INTERVAL / 10_000, false);
        writtenPoint1 = generator.getTotalNumber();
      }

      try (final Connection connection =
              EnvFactory.getEnv().getConnectionWithSpecifiedDataNode(dataNodeWrapper);
          final Statement statement = connection.createStatement()) {

        statement.execute(String.format("load \"%s\" sglevel=2", "1-0-0-0.tsfile"));

        try (final ResultSet resultSet =
            statement.executeQuery("select count(*) from root.sg.** group by level=1,2")) {
          if (resultSet.next()) {
            final long database1Count = resultSet.getLong("count(root.sg.test_0.*.*)");
            Assert.assertEquals(writtenPoint1, database1Count);
          } else {
            Assert.fail("This ResultSet is empty.");
          }
        }
      }

    } finally {
      if (relativePathFile.exists()) {
        relativePathFile.delete();
      }
    }
  }

  @Test
  public void testLoadWithMods() throws Exception {
    final long writtenPoint1;
    // device 0, device 1, sg 0
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "1-0-0-0.tsfile"))) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_0,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_00,
              SchemaConfig.MEASUREMENT_01,
              SchemaConfig.MEASUREMENT_02,
              SchemaConfig.MEASUREMENT_03,
              SchemaConfig.MEASUREMENT_04,
              SchemaConfig.MEASUREMENT_05,
              SchemaConfig.MEASUREMENT_06,
              SchemaConfig.MEASUREMENT_07));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_1,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_10,
              SchemaConfig.MEASUREMENT_11,
              SchemaConfig.MEASUREMENT_12,
              SchemaConfig.MEASUREMENT_13,
              SchemaConfig.MEASUREMENT_14,
              SchemaConfig.MEASUREMENT_15,
              SchemaConfig.MEASUREMENT_16,
              SchemaConfig.MEASUREMENT_17));
      generator.generateData(SchemaConfig.DEVICE_0, 100000, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_1, 100000, PARTITION_INTERVAL / 10_000, true);
      generator.generateDeletion(SchemaConfig.DEVICE_0, 10);
      writtenPoint1 = generator.getTotalNumber();
    }

    final long writtenPoint2;
    // device 2, device 3, device4, sg 1
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "2-0-0-0.tsfile"))) {
      generator.resetRandom(1000);
      generator.registerTimeseries(
          SchemaConfig.DEVICE_2, Collections.singletonList(SchemaConfig.MEASUREMENT_20));
      generator.registerTimeseries(
          SchemaConfig.DEVICE_3, Collections.singletonList(SchemaConfig.MEASUREMENT_30));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_4,
          new ArrayList<>(Arrays.asList(SchemaConfig.MEASUREMENT_30, SchemaConfig.MEASUREMENT_40)));
      generator.generateData(SchemaConfig.DEVICE_2, 100, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_3, 100, PARTITION_INTERVAL / 10_000, false);
      generator.generateDeletion(SchemaConfig.DEVICE_3);
      generator.generateData(SchemaConfig.DEVICE_4, 100, PARTITION_INTERVAL / 10_000, true);
      generator.generateDeletion(SchemaConfig.DEVICE_2, 2);
      generator.generateDeletion(SchemaConfig.DEVICE_4, 2);
      generator.generateData(SchemaConfig.DEVICE_2, 100, PARTITION_INTERVAL / 10_000, false);
      generator.generateData(SchemaConfig.DEVICE_4, 100, PARTITION_INTERVAL / 10_000, true);
      generator.generateDeletion(SchemaConfig.DEVICE_2, 2);
      generator.generateDeletion(SchemaConfig.DEVICE_4, 2);
      generator.generateDeletion(SchemaConfig.DEVICE_4, SchemaConfig.MEASUREMENT_30);
      writtenPoint2 = generator.getTotalNumber();
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      statement.execute(String.format("load \"%s\" sglevel=2", tmpDir.getAbsolutePath()));

      try (final ResultSet resultSet =
          statement.executeQuery("select count(*) from root.** group by level=1,2")) {
        if (resultSet.next()) {
          final long database1Count = resultSet.getLong("count(root.sg.test_0.*.*)");
          Assert.assertEquals(writtenPoint1, database1Count);
          final long database2Count = resultSet.getLong("count(root.sg.test_1.*.*)");
          Assert.assertEquals(writtenPoint2, database2Count);
        } else {
          Assert.fail("This ResultSet is empty.");
        }
      }

      TestUtils.assertSingleResultSetEqual(
          TestUtils.executeQueryWithRetry(statement, "count timeSeries"),
          Collections.singletonMap("count(timeseries)", "18"));
    }
  }

  @Test
  public void testLoadWithEmptyTsFile() throws Exception {
    try (final TsFileGenerator ignored = new TsFileGenerator(new File(tmpDir, "1-0-0-0.tsfile"))) {}

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        Statement statement = connection.createStatement()) {

      statement.execute(String.format("load \"%s\"", tmpDir.getAbsolutePath()));

      try (final ResultSet resultSet = statement.executeQuery("show timeseries")) {
        Assert.assertFalse(resultSet.next());
      }
    }
  }

  @Test
  public void testAsyncLoadKeepsSameNamedTsFilesWithModsIsolated() throws Exception {
    registerSchema();

    long expectedPointCount = 0;
    // Before each file group had its own transfer directory, these same-named TsFiles and mods
    // were renamed independently in one shared directory and could be paired with the wrong file.
    for (int i = 0; i < 2; i++) {
      final File sourceDir = new File(tmpDir, "source-" + i);
      Assert.assertTrue(sourceDir.mkdirs());
      try (final TsFileGenerator generator =
          new TsFileGenerator(new File(sourceDir, "1-0-0-0.tsfile"))) {
        generator.resetRandom(i);
        generator.registerTimeseries(
            SchemaConfig.DEVICE_0, Collections.singletonList(SchemaConfig.MEASUREMENT_00));
        generator.generateData(SchemaConfig.DEVICE_0, 20, 1, false, TimeUnit.SECONDS.toMillis(i));
        // Each group contributes 20 points and its own mods deletes exactly one. Losing either
        // TsFile-to-mods pairing therefore leaves 39 points instead of the expected 38.
        expectedPointCount += generator.getTotalNumber() - 1;
      }
      try (final ModificationFile modificationFile =
          new ModificationFile(
              new File(sourceDir, "1-0-0-0.tsfile" + ModificationFile.FILE_SUFFIX)
                  .getAbsolutePath())) {
        modificationFile.write(
            new Deletion(
                new MeasurementPath(
                    SchemaConfig.DEVICE_0 + "." + SchemaConfig.MEASUREMENT_00.getMeasurementId()),
                Long.MAX_VALUE,
                TimeUnit.SECONDS.toMillis(i) + 1,
                TimeUnit.SECONDS.toMillis(i) + 1));
      }
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute(
          String.format(
              "load \"%s\" with ('async'='true','database-level'='2','on-success'='delete')",
              tmpDir.getAbsolutePath()));
    }

    TestUtils.assertDataEventuallyOnEnv(
        EnvFactory.getEnv(),
        "select count("
            + SchemaConfig.MEASUREMENT_00.getMeasurementId()
            + ") from "
            + SchemaConfig.DEVICE_0,
        Collections.singletonMap(
            "count("
                + SchemaConfig.DEVICE_0
                + "."
                + SchemaConfig.MEASUREMENT_00.getMeasurementId()
                + ")",
            Long.toString(expectedPointCount)),
        30);
  }

  @Test
  public void testLoadTsFileWithWrongTimestampPrecision() throws Exception {
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "1-0-0-0.tsfile"))) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_0,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_00,
              SchemaConfig.MEASUREMENT_01,
              SchemaConfig.MEASUREMENT_02,
              SchemaConfig.MEASUREMENT_03,
              SchemaConfig.MEASUREMENT_04,
              SchemaConfig.MEASUREMENT_05,
              SchemaConfig.MEASUREMENT_06,
              SchemaConfig.MEASUREMENT_07));
      generator.registerAlignedTimeseries(
          SchemaConfig.DEVICE_1,
          Arrays.asList(
              SchemaConfig.MEASUREMENT_10,
              SchemaConfig.MEASUREMENT_11,
              SchemaConfig.MEASUREMENT_12,
              SchemaConfig.MEASUREMENT_13,
              SchemaConfig.MEASUREMENT_14,
              SchemaConfig.MEASUREMENT_15,
              SchemaConfig.MEASUREMENT_16,
              SchemaConfig.MEASUREMENT_17));
      // generate ns timestamp
      generator.generateData(
          SchemaConfig.DEVICE_0, 100000, PARTITION_INTERVAL / 10_000, false, 1694689856546000000L);
      generator.generateData(
          SchemaConfig.DEVICE_1, 100000, PARTITION_INTERVAL / 10_000, true, 1694689856546000000L);
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      statement.execute(String.format("load \"%s\"", tmpDir.getAbsolutePath()));
    } catch (final IoTDBSQLException e) {
      Assert.assertTrue(e.getMessage().contains("Current system timestamp precision is ms"));
    }
  }

  @Test
  public void testLoadLocally() throws Exception {
    registerSchema();

    final long writtenPoint1;
    // device 0, device 1, sg 0
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "1-0-0-0.tsfile"))) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_0, Collections.singletonList(SchemaConfig.MEASUREMENT_00));
      generator.generateData(SchemaConfig.DEVICE_0, 1, PARTITION_INTERVAL / 10_000, false);
      writtenPoint1 = generator.getTotalNumber();
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      statement.execute(String.format("load \"%s\" sglevel=2", tmpDir.getAbsolutePath()));

      try (final ResultSet resultSet =
          statement.executeQuery("select count(*) from root.** group by level=1,2")) {
        if (resultSet.next()) {
          final long database1Count = resultSet.getLong("count(root.sg.test_0.*.*)");
          Assert.assertEquals(writtenPoint1, database1Count);
        } else {
          Assert.fail("This ResultSet is empty.");
        }
      }
    }
  }

  @Test
  public void testAsyncLoadLocally() throws Exception {
    registerSchema();

    final long writtenPoint1;
    // device 0, device 1, sg 0
    try (final TsFileGenerator generator =
        new TsFileGenerator(new File(tmpDir, "1-0-0-0.tsfile"))) {
      generator.registerTimeseries(
          SchemaConfig.DEVICE_0, Collections.singletonList(SchemaConfig.MEASUREMENT_00));
      generator.generateData(SchemaConfig.DEVICE_0, 1, PARTITION_INTERVAL / 10_000, false);
      writtenPoint1 = generator.getTotalNumber();
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      statement.execute(
          String.format(
              "load \"%s\" with ('async'='true','database-level'='2')", tmpDir.getAbsolutePath()));

      for (int i = 0; i < 20; i++) {
        try (final ResultSet resultSet =
            statement.executeQuery("select count(*) from root.** group by level=1,2")) {
          if (resultSet.next()) {
            final long database1Count = resultSet.getLong("count(root.sg.test_0.*.*)");
            Assert.assertEquals(writtenPoint1, database1Count);
          } else {
            Assert.fail("This ResultSet is empty.");
          }
        } catch (final Throwable e) {
          if (i < 19) {
            Thread.sleep(1000);
          } else {
            throw e;
          }
        }
      }
    }
  }

  @Test
  public void testLoadWithAllConflictingAlignedDataTypes() throws Exception {
    final String database = "root.load.aligned_type_conflict";
    final String allConflictDevice = database + ".d_all_conflict";
    final String oneConflictDevice = database + ".d_one_conflict";
    final String nonAlignedDevice = database + ".na";
    final File source = new File(tmpDir, "aligned-type-conflict.tsfile");
    final List<TSDataType> conflictingTargetTypes =
        Arrays.asList(
            TSDataType.INT32,
            TSDataType.INT64,
            TSDataType.FLOAT,
            TSDataType.DOUBLE,
            TSDataType.BLOB,
            TSDataType.DATE,
            TSDataType.TIMESTAMP,
            TSDataType.INT32,
            TSDataType.INT64);
    final List<TSDataType> oneConflictTargetTypes =
        new ArrayList<>(Collections.nCopies(conflictingTargetTypes.size(), TSDataType.BOOLEAN));
    oneConflictTargetTypes.set(0, TSDataType.INT32);
    final List<String> measurements = new ArrayList<>();
    final List<MeasurementSchema> sourceSchemas = new ArrayList<>();
    final List<MeasurementSchema> allConflictSchemas = new ArrayList<>();
    final List<MeasurementSchema> oneConflictSchemas = new ArrayList<>();
    for (int measurementIndex = 0;
        measurementIndex < conflictingTargetTypes.size();
        measurementIndex++) {
      final String measurement = "s" + measurementIndex;
      measurements.add(measurement);
      sourceSchemas.add(new MeasurementSchema(measurement, TSDataType.BOOLEAN, TSEncoding.PLAIN));
      allConflictSchemas.add(
          new MeasurementSchema(measurement, conflictingTargetTypes.get(measurementIndex)));
      oneConflictSchemas.add(
          new MeasurementSchema(measurement, oneConflictTargetTypes.get(measurementIndex)));
    }

    boolean databaseCreated = false;
    try {
      try (final Connection connection = EnvFactory.getEnv().getConnection();
          final Statement statement = connection.createStatement()) {
        statement.execute("create database " + database);
        databaseCreated = true;
        statement.execute(convert2AlignedSQL(allConflictDevice, allConflictSchemas));
        statement.execute(convert2AlignedSQL(oneConflictDevice, oneConflictSchemas));
        for (final MeasurementSchema schema : allConflictSchemas) {
          statement.execute(convert2SQL(nonAlignedDevice, schema));
        }
      }

      try (final TsFileWriter writer = new TsFileWriter(source)) {
        writer.registerAlignedTimeseries(new Path(allConflictDevice), sourceSchemas);
        writer.registerAlignedTimeseries(new Path(oneConflictDevice), sourceSchemas);
        writer.registerTimeseries(new Path(nonAlignedDevice), sourceSchemas);
        for (final String device :
            Arrays.asList(allConflictDevice, oneConflictDevice, nonAlignedDevice)) {
          final Tablet tablet = new Tablet(device, sourceSchemas, 4);
          for (int rowIndex = 0; rowIndex < 4; rowIndex++) {
            tablet.addTimestamp(rowIndex, rowIndex + 1);
            for (int columnIndex = 0; columnIndex < sourceSchemas.size(); columnIndex++) {
              tablet.addValue(
                  sourceSchemas.get(columnIndex).getMeasurementId(), rowIndex, rowIndex % 3 != 1);
            }
          }
          tablet.rowSize = 4;
          if (device.equals(nonAlignedDevice)) {
            writer.write(tablet);
          } else {
            writer.writeAligned(tablet);
          }
        }
      }

      try (final Connection connection = EnvFactory.getEnv().getConnection();
          final Statement statement = connection.createStatement()) {
        statement.execute(
            String.format(
                "load \"%s\" with ('auto-create-schema'='false', 'convert-on-type-mismatch'='true')",
                source.getAbsolutePath()));
        for (final String device :
            Arrays.asList(allConflictDevice, oneConflictDevice, nonAlignedDevice)) {
          try (final ResultSet resultSet =
              statement.executeQuery(
                  "select "
                      + String.join(",", measurements)
                      + " from "
                      + device
                      + " order by time")) {
            for (int rowIndex = 0; rowIndex < 4; rowIndex++) {
              Assert.assertTrue("Missing row " + rowIndex + " for " + device, resultSet.next());
              Assert.assertEquals(rowIndex + 1, resultSet.getLong(1));
              for (int columnIndex = 0; columnIndex < measurements.size(); columnIndex++) {
                Assert.assertNotNull(
                    "Unexpected null for "
                        + device
                        + "."
                        + measurements.get(columnIndex)
                        + " at row "
                        + rowIndex,
                    resultSet.getString(columnIndex + 2));
              }
            }
            Assert.assertFalse(resultSet.next());
          }
        }
      }
    } finally {
      if (databaseCreated) {
        try (final Connection connection = EnvFactory.getEnv().getConnection();
            final Statement statement = connection.createStatement()) {
          statement.execute("delete database " + database);
        }
      }
    }
  }

  @Test
  @Ignore("Load with conversion is currently banned")
  public void testLoadWithConvertOnTypeMismatch() throws Exception {

    List<Pair<MeasurementSchema, MeasurementSchema>> measurementSchemas =
        generateMeasurementSchemasForDataTypeConvertion();

    final File file = new File(tmpDir, "1-0-0-0.tsfile");

    long writtenPoint = 0;
    List<MeasurementSchema> schemaList1 =
        measurementSchemas.stream().map(pair -> pair.left).collect(Collectors.toList());
    List<MeasurementSchema> schemaList2 =
        measurementSchemas.stream().map(pair -> pair.right).collect(Collectors.toList());

    try (final TsFileGenerator generator = new TsFileGenerator(file)) {
      generator.registerTimeseries(SchemaConfig.DEVICE_0, schemaList2);

      generator.generateData(SchemaConfig.DEVICE_0, 100, PARTITION_INTERVAL / 10_000, false);

      writtenPoint = generator.getTotalNumber();
    }

    try (final Connection connection = EnvFactory.getEnv().getConnection();
        final Statement statement = connection.createStatement()) {

      for (MeasurementSchema schema : schemaList1) {
        statement.execute(convert2SQL(SchemaConfig.DEVICE_0, schema));
      }

      statement.execute(String.format("load \"%s\" ", file.getAbsolutePath()));

      try (final ResultSet resultSet =
          statement.executeQuery("select count(*) from root.** group by level=1,2")) {
        if (resultSet.next()) {
          final long databaseCount = resultSet.getLong("count(root.sg.test_0.*.*)");
          Assert.assertEquals(writtenPoint, databaseCount);
        } else {
          Assert.fail("This ResultSet is empty.");
        }
      }
    }
  }

  private List<Pair<MeasurementSchema, MeasurementSchema>>
      generateMeasurementSchemasForDataTypeConvertion() {
    TSDataType[] dataTypes = {
      TSDataType.STRING,
      TSDataType.TEXT,
      TSDataType.BLOB,
      TSDataType.TIMESTAMP,
      TSDataType.BOOLEAN,
      TSDataType.DATE,
      TSDataType.DOUBLE,
      TSDataType.FLOAT,
      TSDataType.INT32,
      TSDataType.INT64
    };
    List<Pair<MeasurementSchema, MeasurementSchema>> pairs = new ArrayList<>();

    for (TSDataType type : dataTypes) {
      for (TSDataType dataType : dataTypes) {
        String id = String.format("%s2%s", type.name(), dataType.name());
        pairs.add(new Pair<>(new MeasurementSchema(id, type), new MeasurementSchema(id, dataType)));
      }
    }
    return pairs;
  }

  private static class SchemaConfig {
    private static final String DATABASE_0 = "root.sg.test_0";
    private static final String DATABASE_1 = "root.sg.test_1";

    // device 0, nonaligned, sg 0
    private static final String DEVICE_0 = "root.sg.test_0.d_0";
    private static final MeasurementSchema MEASUREMENT_00 =
        new MeasurementSchema("sensor_00", TSDataType.INT32, TSEncoding.RLE);
    private static final MeasurementSchema MEASUREMENT_01 =
        new MeasurementSchema("sensor_01", TSDataType.INT64, TSEncoding.RLE);
    private static final MeasurementSchema MEASUREMENT_02 =
        new MeasurementSchema("sensor_02", TSDataType.DOUBLE, TSEncoding.GORILLA);
    private static final MeasurementSchema MEASUREMENT_03 =
        new MeasurementSchema("sensor_03", TSDataType.TEXT, TSEncoding.PLAIN);
    private static final MeasurementSchema MEASUREMENT_04 =
        new MeasurementSchema("sensor_04", TSDataType.TIMESTAMP, TSEncoding.RLE);
    private static final MeasurementSchema MEASUREMENT_05 =
        new MeasurementSchema("sensor_05", TSDataType.DATE, TSEncoding.RLE);
    private static final MeasurementSchema MEASUREMENT_06 =
        new MeasurementSchema("sensor_06", TSDataType.BLOB, TSEncoding.PLAIN);
    private static final MeasurementSchema MEASUREMENT_07 =
        new MeasurementSchema("sensor_07", TSDataType.STRING, TSEncoding.PLAIN);

    // device 1, aligned, sg 0
    private static final String DEVICE_1 = "root.sg.test_0.a_1";
    private static final MeasurementSchema MEASUREMENT_10 =
        new MeasurementSchema("sensor_10", TSDataType.INT32, TSEncoding.RLE);
    private static final MeasurementSchema MEASUREMENT_11 =
        new MeasurementSchema("sensor_11", TSDataType.INT64, TSEncoding.RLE);
    private static final MeasurementSchema MEASUREMENT_12 =
        new MeasurementSchema("sensor_12", TSDataType.DOUBLE, TSEncoding.GORILLA);
    private static final MeasurementSchema MEASUREMENT_13 =
        new MeasurementSchema("sensor_13", TSDataType.TEXT, TSEncoding.PLAIN);
    private static final MeasurementSchema MEASUREMENT_14 =
        new MeasurementSchema("sensor_14", TSDataType.TIMESTAMP, TSEncoding.RLE);
    private static final MeasurementSchema MEASUREMENT_15 =
        new MeasurementSchema("sensor_15", TSDataType.DATE, TSEncoding.RLE);
    private static final MeasurementSchema MEASUREMENT_16 =
        new MeasurementSchema("sensor_16", TSDataType.BLOB, TSEncoding.PLAIN);
    private static final MeasurementSchema MEASUREMENT_17 =
        new MeasurementSchema("sensor_17", TSDataType.STRING, TSEncoding.PLAIN);

    // device 2, non aligned, sg 1
    private static final String DEVICE_2 = "root.sg.test_1.d_2";
    private static final MeasurementSchema MEASUREMENT_20 =
        new MeasurementSchema("sensor_20", TSDataType.INT32, TSEncoding.RLE);

    // device 3, non aligned, sg 1
    private static final String DEVICE_3 = "root.sg.test_1.d_3";
    private static final MeasurementSchema MEASUREMENT_30 =
        new MeasurementSchema("sensor_30", TSDataType.INT32, TSEncoding.RLE);

    // device 4, aligned, sg 1
    private static final String DEVICE_4 = "root.sg.test_1.a_4";
    private static final MeasurementSchema MEASUREMENT_40 =
        new MeasurementSchema("sensor_40", TSDataType.INT32, TSEncoding.RLE);
  }
}
