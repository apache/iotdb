/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.queryengine.plan.relational.function.tvf.read_tsfile;

import org.apache.iotdb.calc.execution.operator.Operator;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.common.SqlDialect;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.OutputNode;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.PlanFragmentId;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.driver.DataDriverContext;
import org.apache.iotdb.db.queryengine.execution.fragment.DataNodeQueryContext;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceStateMachine;
import org.apache.iotdb.db.queryengine.execution.operator.source.DataSourceOperator;
import org.apache.iotdb.db.queryengine.execution.warnings.WarningCollector;
import org.apache.iotdb.db.queryengine.plan.planner.DataNodeTableOperatorGenerator;
import org.apache.iotdb.db.queryengine.plan.planner.LocalExecutionPlanContext;
import org.apache.iotdb.db.queryengine.plan.planner.plan.LogicalQueryPlan;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.Analysis;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.TableMetadataImpl;
import org.apache.iotdb.db.queryengine.plan.relational.planner.PlanTester;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolAllocator;
import org.apache.iotdb.db.queryengine.plan.relational.planner.TableLogicalPlanner;
import org.apache.iotdb.db.queryengine.plan.relational.planner.distribute.TableDistributedPlanGenerator;
import org.apache.iotdb.db.queryengine.plan.relational.planner.distribute.TableDistributedPlanner;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.modification.TreeDeletionEntry;
import org.apache.iotdb.udf.api.exception.UDFArgumentNotValidException;
import org.apache.iotdb.udf.api.relational.table.argument.Argument;
import org.apache.iotdb.udf.api.relational.table.argument.ScalarArgument;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.TSRecord;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.DataOutputStream;
import java.io.File;
import java.nio.file.Files;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;

public class ReadTreeTsFileTableFunctionTest {
  private static final String DEVICE = "root.sg.D1";

  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  private final int previousDataNodeId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();

  @After
  public void restoreDataNodeId() {
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(previousDataNodeId);
  }

  @Test(timeout = 30000)
  public void testSparseScans() throws Exception {
    for (boolean aligned : new boolean[] {false, true}) {
      File file = new File(folder.getRoot(), "sparse-" + aligned + ".tsfile");
      MeasurementSchema first = new MeasurementSchema("S1", TSDataType.INT64);
      MeasurementSchema second = new MeasurementSchema("s2", TSDataType.DOUBLE);
      try (TsFileWriter writer = new TsFileWriter(file)) {
        if (aligned) {
          writer.registerAlignedTimeseries(DEVICE, List.of(first, second));
        } else {
          writer.registerTimeseries(DEVICE, first);
          writer.registerTimeseries(DEVICE, second);
        }
        writer.writeRecord(new TSRecord(DEVICE, 1).addPoint("S1", 10L));
        writer.writeRecord(new TSRecord(DEVICE, 2).addPoint("s2", 20.5));
        writer.writeRecord(new TSRecord(DEVICE, 3).addPoint("S1", 30L).addPoint("s2", 31.5));
        writer.writeRecord(new TSRecord(DEVICE, 4).addPoint("s2", 40.5));
        writer.writeRecord(new TSRecord(DEVICE, 5).addPoint("S1", 50L));
      }
      String source =
          "read_tree_tsfile(PATHS => '%s', DEVICE_PATH => '%s', MEASUREMENTS => 's2, S1')"
              .formatted(sqlPath(file), DEVICE);
      assertEquals(
          List.of(List.of(3L, 31.5, 30L), Arrays.asList(4L, 40.5, null)),
          query("SELECT * FROM " + source + " WHERE time >= 2 ORDER BY time LIMIT 2 OFFSET 1"));
      assertEquals(
          List.of(Arrays.asList(4L, null), List.of(3L, 30L)),
          query("SELECT time, s1 FROM " + source + " WHERE s2 > 30 ORDER BY time DESC"));
      // Projecting away s2 must not remove its timestamps from the row set.
      assertEquals(List.of(List.of(5L, 3L)), query("SELECT count(*), count(s1) FROM " + source));
      assertEquals(
          List.of(List.of(3L, 30L)),
          query(
              "SELECT * FROM read_tree_tsfile('%s', '%s', 'S1') WHERE time >= 2 AND S1 < 50"
                  .formatted(sqlPath(file), DEVICE)));
    }
  }

  @Test(timeout = 30000)
  public void testPairedScans() throws Exception {
    for (boolean aligned : new boolean[] {false, true}) {
      File file = new File(folder.getRoot(), "paired-" + aligned + ".tsfile");
      MeasurementSchema first = new MeasurementSchema("S1", TSDataType.INT64);
      MeasurementSchema second = new MeasurementSchema("s2", TSDataType.DOUBLE);
      try (TsFileWriter writer = new TsFileWriter(file)) {
        if (aligned) {
          writer.registerAlignedTimeseries(DEVICE, List.of(first, second));
        } else {
          writer.registerTimeseries(DEVICE, first);
          writer.registerTimeseries(DEVICE, second);
        }
        writer.writeRecord(new TSRecord(DEVICE, 1).addPoint("S1", 10L));
        writer.writeRecord(new TSRecord(DEVICE, 2).addPoint("s2", 20.5));
        writer.writeRecord(new TSRecord(DEVICE, 3).addPoint("S1", 30L).addPoint("s2", 31.5));
        writer.writeRecord(new TSRecord(DEVICE, 5).addPoint("S1", 50L));
      }
      String base =
          "read_tree_tsfile(PATHS => '%s', DEVICE_PATH => '%s'".formatted(sqlPath(file), DEVICE);
      String paired = base + ", MEASUREMENTS => 's2,S1', OUTPUT_FORMAT => 'paired')";
      ReadTreeTsFileTableFunction.Handle handle =
          analyze(file.getAbsolutePath(), DEVICE, "s2,S1", "PAIRED");
      assertEquals(List.of("s2_time", "s2", "s1_time", "s1"), handle.getOutputColumnNames());
      assertEquals(
          List.of(Type.TIMESTAMP, Type.DOUBLE, Type.TIMESTAMP, Type.INT64),
          handle.getOutputColumnTypes());
      assertEquals(
          List.of(
              List.of(2L, 20.5, 1L, 10L),
              List.of(3L, 31.5, 3L, 30L),
              Arrays.asList(null, null, 5L, 50L)),
          query("SELECT * FROM " + paired));
      // Omitting MEASUREMENTS uses the same sorted measurement order as the default format.
      assertEquals(
          List.of(
              List.of(1L, 10L, 2L, 20.5),
              List.of(3L, 30L, 3L, 31.5),
              Arrays.asList(5L, 50L, null, null)),
          query("SELECT * FROM " + base + ", OUTPUT_FORMAT => 'PAIRED')"));
      assertEquals(
          query("SELECT * FROM " + base + ")"),
          query("SELECT * FROM " + base + ", OUTPUT_FORMAT => 'WIDE')"));
      assertEquals(
          List.of(List.of(3L, 2L, 2L)),
          query("SELECT count(*), count(s2_time), count(s2) FROM " + paired));
      // Projecting just the shorter series must retain its padding. A time predicate
      // applied to one scan before pairing would shift the point at time 3 to row 1.
      assertEquals(
          List.of(Arrays.asList(null, null)),
          query("SELECT s2_time,s2 FROM " + paired + " WHERE s2_time IS NULL"));
      assertEquals(
          List.of(List.of(3L, 30L, 31.5)),
          query("SELECT s1_time,s1,s2 FROM " + paired + " WHERE s2_time > 2"));
      assertEquals(
          List.of(List.of(3L, 31.5)),
          query("SELECT s1_time,s2 FROM " + paired + " ORDER BY s1_time DESC LIMIT 1 OFFSET 1"));
      assertEquals(
          List.of(List.of(2L, 20.5), List.of(3L, 31.5)),
          query(
              "SELECT * FROM read_tree_tsfile('%s','%s','s2','PAIRED')"
                  .formatted(sqlPath(file), DEVICE)));
    }
  }

  @Test(timeout = 30000)
  public void testPairedAcrossBlocks() throws Exception {
    File file = new File(folder.getRoot(), "blocks.tsfile");
    int size = 4101;
    long base = 1L << 55;
    try (TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTimeseries(DEVICE, new MeasurementSchema("x", TSDataType.INT64));
      writer.registerTimeseries(DEVICE, new MeasurementSchema("flag", TSDataType.BOOLEAN));
      for (int i = 0; i < size; i++) {
        TSRecord row = new TSRecord(DEVICE, i).addPoint("x", base + i);
        if (i % 2 == 0) {
          row.addPoint("flag", i % 4 == 0);
        }
        writer.writeRecord(row);
        if (i == 1751) {
          writer.flush();
        }
      }
    }
    List<List<Object>> rows =
        query(
            "SELECT * FROM read_tree_tsfile('%s','%s','x,flag','PAIRED')"
                .formatted(sqlPath(file), DEVICE));
    assertEquals(size, rows.size());
    for (int i = 0; i < size; i++) {
      assertEquals(
          2 * i < size
              ? List.of((long) i, base + i, 2L * i, i % 2 == 0)
              : Arrays.asList((long) i, base + i, null, null),
          rows.get(i));
    }
  }

  @Test(timeout = 30000)
  public void testPairedFileMergeAndEmptySeries() throws Exception {
    File first = new File(folder.getRoot(), "a.tsfile");
    File second = new File(folder.getRoot(), "b.tsfile");
    writePoints(first, false, 1, 100, 3);
    writePoints(second, false, 2, 200, 3);
    writeSeries(new File(folder.getRoot(), "c.tsfile"), DEVICE, "s2", false);
    String paired =
        "read_tree_tsfile('%s','%s','s1,s2','PAIRED')".formatted(sqlPath(folder.getRoot()), DEVICE);
    assertEquals(
        List.of(
            List.of(1L, 101L, 1L, 1L),
            Arrays.asList(2L, 202L, null, null),
            Arrays.asList(3L, 203L, null, null),
            Arrays.asList(4L, 204L, null, null)),
        query("SELECT * FROM " + paired));
    deletePoint(first, 1);
    assertEquals(
        List.of(List.of(2L, 202L, 1L, 1L)), query("SELECT * FROM " + paired + " WHERE s2=1"));
    deletePoint(new File(folder.getRoot(), "c.tsfile"), "s2", 1);
    assertEquals(
        List.of(List.of(3L, 0L, 0L)),
        query("SELECT count(*),count(s2_time),count(s2) FROM " + paired));
    assertEquals(
        List.of(),
        query(
            "SELECT * FROM read_tree_tsfile('%s','%s','s2','PAIRED')"
                .formatted(sqlPath(folder.getRoot()), DEVICE)));
  }

  @Test
  public void testPairedValidation() throws Exception {
    File file = new File(folder.getRoot(), "conflict.tsfile");
    try (TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTimeseries(DEVICE, new MeasurementSchema("S", TSDataType.INT64));
      writer.registerTimeseries(DEVICE, new MeasurementSchema("s_TIME", TSDataType.INT64));
      writer.writeRecord(new TSRecord(DEVICE, 1).addPoint("S", 10L).addPoint("s_TIME", 20L));
    }
    String path = file.getAbsolutePath();
    assertEquals(
        List.of("time", "s", "s_time"), analyze(path, DEVICE, "S,s_TIME").getOutputColumnNames());
    for (String names : List.of("S,s_TIME", "s_TIME,S")) {
      UDFArgumentNotValidException conflict =
          assertThrows(
              UDFArgumentNotValidException.class, () -> analyze(path, DEVICE, names, "PAIRED"));
      assertEquals(
          String.format(
              DataNodeQueryMessages
                  .EXCEPTION_MEASUREMENT_ARG_CONFLICTS_WITH_ANOTHER_OUTPUT_COLUMN_084B3072,
              names.split(",")[1]),
          conflict.getMessage());
    }
    UDFArgumentNotValidException badFormat =
        assertThrows(
            UDFArgumentNotValidException.class, () -> analyze(path, DEVICE, "S", "unknown"));
    assertEquals(
        String.format(
            DataNodeQueryMessages.EXCEPTION_OUTPUT_FORMAT_MUST_BE_WIDE_OR_PAIRED_ARG_B136179A,
            "unknown"),
        badFormat.getMessage());
  }

  @Test(timeout = 30000)
  public void testDirectoryDiscoveryAndSchemaUnion() throws Exception {
    File first = new File(folder.getRoot(), "one.tsfile");
    File second = new File(folder.newFolder("nested"), "two.tsfile");
    writeSeries(first, DEVICE, "s2", false);
    writeSeries(second, DEVICE, "S1", false);
    writeSeries(new File(folder.getRoot(), "unrelated.tsfile"), DEVICE + "0", "s3", false);
    writeSeries(new File(folder.getRoot(), "wrong.suffix"), DEVICE, "s4", false);
    File invalid = folder.newFile("invalid.tsfile");
    Files.writeString(invalid.toPath(), "invalid file contents");
    ReadTreeTsFileTableFunction.Handle handle =
        analyze(folder.getRoot().getAbsolutePath(), DEVICE, "");
    assertEquals(List.of("time", "s1", "s2"), handle.getOutputColumnNames());
    assertEquals(List.of(Type.TIMESTAMP, Type.INT64, Type.INT64), handle.getOutputColumnTypes());
    assertEquals(Map.of("s1", "S1", "s2", "s2"), handle.getMeasurementNames());
    assertEquals(
        Set.of(first.getAbsolutePath(), second.getAbsolutePath()),
        Set.copyOf(handle.getTsFilePaths()));
    assertEquals(
        List.of(second.getAbsolutePath()),
        analyze(folder.getRoot().getAbsolutePath(), DEVICE, "S1").getTsFilePaths());
    assertInvalid(
        invalid.getAbsolutePath(),
        DEVICE,
        "",
        DataNodeQueryMessages.FILE_IS_NOT_A_VALID_TSFILE + invalid.getAbsolutePath());
    assertEquals(
        List.of(List.of(1L, 1L, 1L)),
        query(
            "SELECT * FROM read_tree_tsfile('%s,%s', '%s')"
                .formatted(sqlPath(first), sqlPath(second), DEVICE)));
  }

  @Test
  public void testExactDeviceAndMeasurementValidation() throws Exception {
    File file = new File(folder.getRoot(), "device.tsfile");
    writeSeries(file, DEVICE, "S1", false);
    String path = file.getAbsolutePath();
    for (String device : List.of("root", "sg.d1", "root.sg.*", "root..D1")) {
      assertInvalid(
          path,
          device,
          "",
          String.format(
              DataNodeQueryMessages
                  .EXCEPTION_DEVICE_PATH_MUST_BE_AN_EXACT_DEVICE_PATH_STARTING_WITH_ROOT_ARG_33C5FD2A,
              device));
    }
    for (String names : List.of("S1,S1", "S1,", "*", "s*", "d1.S1", "S1,`S1`", "`a,b", "`a`b`c`")) {
      assertInvalid(
          path,
          DEVICE,
          names,
          String.format(
              DataNodeQueryMessages
                  .EXCEPTION_MEASUREMENTS_MUST_CONTAIN_DISTINCT_MEASUREMENT_NAMES_WITHOUT_WILDCARDS_ARG_F8B3CD30,
              names));
    }
    assertInvalid(
        path,
        DEVICE,
        "S1,missing",
        String.format(
            DataNodeQueryMessages
                .EXCEPTION_MEASUREMENT_ARG_WAS_NOT_FOUND_FOR_DEVICE_ARG_IN_THE_SPECIFIED_TSFILES_AF954284,
            "missing",
            DEVICE));
    assertInvalid(
        path,
        "root.sg",
        "",
        String.format(
            DataNodeQueryMessages
                .EXCEPTION_NO_MATCHING_MEASUREMENTS_FOUND_FOR_DEVICE_ARG_IN_THE_SPECIFIED_TSFILES_5B66212E,
            "root.sg"));
  }

  @Test
  public void testCaseSensitiveNamesAndReservedTimeColumn() throws Exception {
    File file = new File(folder.getRoot(), "case.tsfile");
    try (TsFileWriter writer = new TsFileWriter(file)) {
      for (String name : List.of("S1", "s1", "Time")) {
        writer.registerTimeseries(DEVICE, new MeasurementSchema(name, TSDataType.INT64));
      }
      writer.writeRecord(
          new TSRecord(DEVICE, 1).addPoint("S1", 10L).addPoint("s1", 20L).addPoint("Time", 30L));
    }
    String path = file.getAbsolutePath();
    for (String name : List.of("s1", "Time")) {
      assertInvalid(
          path,
          DEVICE,
          "S1," + name,
          String.format(
              DataNodeQueryMessages
                  .EXCEPTION_MEASUREMENT_ARG_CONFLICTS_WITH_ANOTHER_OUTPUT_COLUMN_084B3072,
              name));
    }
    assertThrows(
        UDFArgumentNotValidException.class, () -> analyze(path, DEVICE, "S1,s1", "PAIRED"));
    assertEquals(Map.of("s1", "S1"), analyze(path, DEVICE, "S1").getMeasurementNames());
    assertEquals(Map.of("s1", "s1"), analyze(path, DEVICE, "s1").getMeasurementNames());
  }

  @Test
  public void testInconsistentAlignment() throws Exception {
    writeSeries(new File(folder.getRoot(), "aligned.tsfile"), DEVICE, "s1", true);
    writeSeries(new File(folder.getRoot(), "nonaligned.tsfile"), DEVICE, "s1", false);
    assertInvalid(
        folder.getRoot().getAbsolutePath(),
        DEVICE,
        "s1",
        String.format(
            DataNodeQueryMessages
                .EXCEPTION_DEVICE_ARG_HAS_INCONSISTENT_ALIGNMENT_ACROSS_TSFILES_03524F6A,
            DEVICE));
  }

  @Test
  public void testOnlySelectedTypesMustAgree() throws Exception {
    File first = new File(folder.getRoot(), "first.tsfile");
    File second = new File(folder.getRoot(), "second.tsfile");
    writeSeries(first, DEVICE, "s1", false);
    try (TsFileWriter writer = new TsFileWriter(second)) {
      writer.registerTimeseries(DEVICE, new MeasurementSchema("s1", TSDataType.DOUBLE));
      writer.registerTimeseries(DEVICE, new MeasurementSchema("s2", TSDataType.INT64));
      writer.writeRecord(new TSRecord(DEVICE, 2).addPoint("s1", 10.5).addPoint("s2", 11L));
    }
    assertInvalid(
        first.getAbsolutePath() + "," + second.getAbsolutePath(),
        DEVICE,
        "",
        String.format(
            DataNodeQueryMessages
                .EXCEPTION_TIMESERIES_ARG_ARG_HAS_CONFLICTING_DATA_TYPES_ACROSS_TSFILES_ARG_AND_ARG_43DC5AE0,
            DEVICE,
            "s1",
            TSDataType.INT64,
            TSDataType.DOUBLE));
    assertEquals(
        List.of(second.getAbsolutePath()),
        analyze(folder.getRoot().getAbsolutePath(), DEVICE, "s2").getTsFilePaths());
  }

  @Test
  public void testInvalidMagicAndVersion() throws Exception {
    File file = new File(folder.getRoot(), "invalid.tsfile");
    writeSeries(file, DEVICE, "s1", false);
    byte[] valid = Files.readAllBytes(file.toPath());
    for (int offset : new int[] {0, TSFileConfig.MAGIC_STRING.length(), valid.length - 1}) {
      byte[] invalid = valid.clone();
      invalid[offset] ^= 1;
      Files.write(file.toPath(), invalid);
      // Explicit paths fail on invalid files. Directory discovery skips them.
      assertInvalid(
          file.getAbsolutePath(),
          DEVICE,
          "",
          DataNodeQueryMessages.FILE_IS_NOT_A_VALID_TSFILE + file.getAbsolutePath());
      TsFileSchemaCollector collector = new TsFileSchemaCollector("metrics", null);
      UDFArgumentNotValidException failure =
          assertThrows(
              UDFArgumentNotValidException.class,
              () -> collector.collect(List.of(folder.getRoot().getAbsolutePath())));
      assertEquals(DataNodeQueryMessages.NO_VALID_TSFILES_FOUND, failure.getMessage());
    }
  }

  @Test
  public void testInvalidAndCorruptFiles() throws Exception {
    File missing = new File(folder.getRoot(), "missing.tsfile");
    assertInvalid(
        missing.getAbsolutePath(),
        DEVICE,
        "",
        DataNodeQueryMessages.TSFILE_PATH_DOES_NOT_EXIST + missing.getAbsolutePath());
    File empty = folder.newFile("empty.tsfile");
    assertInvalid(
        empty.getAbsolutePath(),
        DEVICE,
        "",
        DataNodeQueryMessages.FILE_IS_NOT_A_VALID_TSFILE + empty.getAbsolutePath());
    File corrupt = folder.newFile("corrupt.tsfile");
    // Valid magic and version, but no metadata between the header and footer.
    try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(corrupt.toPath()))) {
      out.writeBytes(TSFileConfig.MAGIC_STRING);
      out.writeByte(TSFileConfig.VERSION_NUMBER);
      out.writeInt(0);
      out.writeBytes(TSFileConfig.MAGIC_STRING);
    }
    UDFArgumentNotValidException failure =
        assertThrows(
            UDFArgumentNotValidException.class,
            () -> analyze(corrupt.getAbsolutePath(), DEVICE, ""));
    assertEquals(
        String.format(
            DataNodeQueryMessages
                .EXCEPTION_FAILED_TO_READ_TIMESERIES_METADATA_FROM_TSFILE_ARG_B07568F8,
            corrupt),
        failure.getMessage());
    assertNotNull(failure.getCause());
  }

  @Test
  public void testAlignedSchemaAcrossFiles() throws Exception {
    writeSeries(new File(folder.getRoot(), "one.tsfile"), DEVICE, "s1", true);
    writeSeries(new File(folder.getRoot(), "two.tsfile"), DEVICE, "s1", true);
    ReadTreeTsFileTableFunction.Handle handle =
        analyze(folder.getRoot().getAbsolutePath(), DEVICE, "");
    assertEquals(List.of("time", "s1"), handle.getOutputColumnNames());
    assertEquals(2, handle.getTsFilePaths().size());
  }

  @Test(timeout = 30000)
  public void testTableFileUsesSharedDiscovery() throws Exception {
    File file = new File(folder.getRoot(), "table.tsfile");
    List<String> names = List.of("device", "reading");
    List<TSDataType> types = List.of(TSDataType.STRING, TSDataType.INT64);
    List<ColumnCategory> categories = List.of(ColumnCategory.TAG, ColumnCategory.FIELD);
    try (TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTableSchema(new TableSchema("metrics", names, types, categories));
      Tablet tablet = new Tablet("metrics", names, types, categories);
      for (int i = 0; i < 3; i++) {
        tablet.addTimestamp(i, i + 1L);
        tablet.addValue(i, 0, "d1");
        tablet.addValue(i, 1, 40L + i);
      }
      writer.writeTable(tablet);
    }
    String source = "read_tsfile('%s', 'metrics')".formatted(sqlPath(folder.getRoot()));
    assertEquals(
        List.of(List.of(2L, 41L)),
        query("SELECT time, reading FROM " + source + " WHERE time > 1 AND reading < 42"));
  }

  @Test(timeout = 30000)
  public void testOverlappingValuesIndependentOfScanOrder() throws Exception {
    for (boolean aligned : new boolean[] {false, true}) {
      File directory = folder.newFolder();
      File first = new File(directory, "a.tsfile");
      File second = new File(directory, "b.tsfile");
      writePoints(first, aligned, 1, 100, 3);
      writePoints(second, aligned, 2, 200, 3);
      String sql = "SELECT * FROM read_tree_tsfile('%s', '%s') ORDER BY time ";
      for (String paths :
          List.of(
              sqlPath(first) + "," + sqlPath(second),
              sqlPath(second) + "," + sqlPath(first),
              sqlPath(directory))) {
        assertEquals(
            List.of(List.of(1L, 101L), List.of(2L, 202L), List.of(3L, 203L), List.of(4L, 204L)),
            query(sql.formatted(paths, DEVICE) + "ASC"));
        assertEquals(
            List.of(List.of(4L, 204L), List.of(3L, 203L), List.of(2L, 202L), List.of(1L, 101L)),
            query(sql.formatted(paths, DEVICE) + "DESC"));
      }
    }
  }

  @Test(timeout = 30000)
  public void testFileVersionThenTimestampTakePrecedenceOverPath() throws Exception {
    // The lexicographically last file has the smallest version. For version 2, 10 is newer than 2.
    writePoints(new File(folder.getRoot(), "99-1-0-0.tsfile"), false, 1, 100, 2);
    writePoints(new File(folder.getRoot(), "2-2-0-0.tsfile"), false, 1, 200, 2);
    writePoints(new File(folder.getRoot(), "10-2-0-0.tsfile"), false, 2, 300, 1);
    assertEquals(
        List.of(List.of(1L, 201L), List.of(2L, 302L)),
        query(
            "SELECT * FROM read_tree_tsfile('%s', '%s') ORDER BY time"
                .formatted(sqlPath(folder.getRoot()), DEVICE)));
  }

  @Test(timeout = 30000)
  public void testDistinctModificationsForOrdinaryFileNames() throws Exception {
    for (boolean aligned : new boolean[] {false, true}) {
      File directory = folder.newFolder();
      File first = new File(directory, "a.tsfile");
      File second = new File(directory, "b.tsfile");
      writePoints(first, aligned, 1, 100, 2);
      writePoints(second, aligned, 3, 200, 2);
      deletePoint(first, 1);
      deletePoint(second, 4);
      String sql = "SELECT * FROM read_tree_tsfile('%s', '%s') ORDER BY time";
      assertEquals(List.of(List.of(2L, 102L)), query(sql.formatted(sqlPath(first), DEVICE)));
      assertEquals(List.of(List.of(3L, 203L)), query(sql.formatted(sqlPath(second), DEVICE)));
      for (String paths :
          List.of(sqlPath(first) + "," + sqlPath(second), sqlPath(second) + "," + sqlPath(first))) {
        assertEquals(
            List.of(List.of(2L, 102L), List.of(3L, 203L)), query(sql.formatted(paths, DEVICE)));
      }
    }
  }

  @Test(timeout = 30000)
  public void testModificationsUseCompleteExternalFileName() throws Exception {
    File part = new File(folder.getRoot(), "device.part1.tsfile");
    File other = new File(folder.getRoot(), "device.tsfile");
    writePoints(part, false, 1, 100, 2);
    writePoints(other, false, 1, 200, 2);
    deletePoint(other, 2);
    String sql =
        "SELECT * FROM read_tree_tsfile('%s', '%s') ORDER BY time".formatted(sqlPath(part), DEVICE);
    assertEquals(List.of(List.of(1L, 101L), List.of(2L, 102L)), query(sql));
    deletePoint(part, 1);
    assertEquals(List.of(List.of(2L, 102L)), query(sql));
  }

  @Test(timeout = 30000)
  public void testExplicitQuotedTreeMeasurement() throws Exception {
    File file = new File(folder.getRoot(), "quoted.tsfile");
    List<String> names = List.of("`a*b`", "`s.1`", "`a,b`", "`x``,y`", "S1");
    try (TsFileWriter writer = new TsFileWriter(file)) {
      TSRecord row = new TSRecord(DEVICE, 1);
      for (int i = 0; i < names.size(); i++) {
        String name = names.get(i);
        writer.registerTimeseries(DEVICE, new MeasurementSchema(name, TSDataType.INT64));
        row.addPoint(name, 10L + i);
      }
      writer.writeRecord(row);
    }
    assertEquals(
        List.of(List.of(1L, 12L, 14L, 13L, 10L, 11L)),
        query(
            "SELECT * FROM read_tree_tsfile('%s', '%s', '`a,b`, S1, `x``,y`, `a*b`, `s.1`')"
                .formatted(sqlPath(file), DEVICE)));
  }

  private static void writePoints(File file, boolean aligned, long start, long base, int count)
      throws Exception {
    try (TsFileWriter writer = new TsFileWriter(file)) {
      MeasurementSchema schema = new MeasurementSchema("s1", TSDataType.INT64);
      if (aligned) {
        writer.registerAlignedTimeseries(DEVICE, List.of(schema));
      } else {
        writer.registerTimeseries(DEVICE, schema);
      }
      for (long time = start; time < start + count; time++) {
        writer.writeRecord(new TSRecord(DEVICE, time).addPoint("s1", base + time));
      }
    }
  }

  private static void deletePoint(File file, long time) throws Exception {
    deletePoint(file, "s1", time);
  }

  private static void deletePoint(File file, String measurement, long time) throws Exception {
    try (ModificationFile mods =
        new ModificationFile(ModificationFile.getExclusiveMods(file), false)) {
      mods.write(
          new TreeDeletionEntry(new MeasurementPath(DEVICE + "." + measurement), time, time));
    }
  }

  private static ReadTreeTsFileTableFunction.Handle analyze(
      String paths, String device, String names) {
    return analyze(paths, device, names, null);
  }

  private static ReadTreeTsFileTableFunction.Handle analyze(
      String paths, String device, String names, String format) {
    Map<String, Argument> arguments = new HashMap<>();
    arguments.put("PATHS", new ScalarArgument(Type.STRING, paths));
    arguments.put("DEVICE_PATH", new ScalarArgument(Type.STRING, device));
    arguments.put("MEASUREMENTS", new ScalarArgument(Type.STRING, names));
    if (format != null) {
      arguments.put("OUTPUT_FORMAT", new ScalarArgument(Type.STRING, format));
    }
    return (ReadTreeTsFileTableFunction.Handle)
        new ReadTreeTsFileTableFunction().analyze(arguments).getTableFunctionHandle();
  }

  private static void assertInvalid(String paths, String device, String names, String expected) {
    UDFArgumentNotValidException failure =
        assertThrows(UDFArgumentNotValidException.class, () -> analyze(paths, device, names));
    assertEquals(expected, failure.getMessage());
  }

  private static void writeSeries(File file, String device, String measurement, boolean aligned)
      throws Exception {
    try (TsFileWriter writer = new TsFileWriter(file)) {
      MeasurementSchema schema = new MeasurementSchema(measurement, TSDataType.INT64);
      if (aligned) {
        writer.registerAlignedTimeseries(device, List.of(schema));
      } else {
        writer.registerTimeseries(device, schema);
      }
      writer.writeRecord(new TSRecord(device, 1).addPoint(measurement, 1L));
    }
  }

  private static String sqlPath(File file) {
    return file.getAbsolutePath().replace("\\", "\\\\").replace("'", "''");
  }

  // Plan and run the local fragment against real files, without starting a cluster.
  private static List<List<Object>> query(String sql) throws Exception {
    // The coordinator needs a local DataNode ID when the planner initializes.
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(1);
    SessionInfo session = new SessionInfo(0, "test", ZoneOffset.UTC, "testdb", SqlDialect.TABLE);
    MPPQueryContext query =
        new MPPQueryContext(sql, new QueryId("read_tree_tsfile"), session, null, null);
    query.setTimeOut(Long.MAX_VALUE);
    TableMetadataImpl metadata = new TableMetadataImpl();
    FragmentInstanceId id =
        new FragmentInstanceId(new PlanFragmentId(query.getQueryId(), 0), "scan");
    FragmentInstanceContext fragment =
        FragmentInstanceContext.createFragmentInstanceContext(
            id,
            new FragmentInstanceStateMachine(id, Runnable::run),
            session,
            Long.MAX_VALUE,
            false,
            false);
    try {
      Analysis analysis = PlanTester.analyze(sql, metadata, query);
      SymbolAllocator symbols = new SymbolAllocator();
      LogicalQueryPlan logical =
          new TableLogicalPlanner(query, metadata, session, symbols, WarningCollector.NOOP)
              .plan(analysis);
      PlanNode root =
          new TableDistributedPlanner(analysis, symbols, logical, metadata, table -> List.of())
              .generateDistributedPlanWithOptimize(new TableDistributedPlanGenerator.PlanContext());
      LocalExecutionPlanContext local =
          new LocalExecutionPlanContext(
              query.getTypeProvider(), fragment, new DataNodeQueryContext());
      try (Operator operator = root.accept(new DataNodeTableOperatorGenerator(metadata), local)) {
        DataDriverContext driver = (DataDriverContext) local.getDriverContext();
        fragment.setQueryDataSourceType(driver.getQueryDataSourceType().orElseThrow());
        for (DataSourceOperator source : driver.getSourceOperators()) {
          source.initQueryDataSource(fragment.getSharedQueryDataSource().clone());
        }
        // OutputNode can reorder columns without a physical projection. Apply the same
        // column mapping as TableDistributedPlanner before handing results to the client.
        analysis.getRespDatasetHeader().setTableColumnToTsBlockIndexMap((OutputNode) root);
        return readRows(
            operator, analysis.getRespDatasetHeader().getColumnIndex2TsBlockColumnIndexList());
      }
    } finally {
      fragment.releaseResource();
      query.releaseExternalTsFileQueryResources();
      query.releaseAllMemoryReservedForFrontEnd();
    }
  }

  private static List<List<Object>> readRows(Operator operator, List<Integer> columnIndexes)
      throws Exception {
    List<List<Object>> rows = new ArrayList<>();
    while (!operator.isFinished()) {
      // Time joins use isBlocked() to mark which children are ready to advance.
      operator.isBlocked().get();
      if (!operator.hasNext()) {
        break;
      }
      TsBlock block = operator.next();
      if (block == null) {
        continue;
      }
      for (int i = 0; i < block.getPositionCount(); i++) {
        List<Object> row = new ArrayList<>();
        for (int index : columnIndexes) {
          Column column = block.getColumn(index);
          row.add(column.isNull(i) ? null : column.getObject(i));
        }
        rows.add(row);
      }
    }
    return rows;
  }
}
