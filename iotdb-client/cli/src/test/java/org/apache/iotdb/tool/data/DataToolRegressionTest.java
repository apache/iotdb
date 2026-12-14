/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.tool.data;

import org.apache.iotdb.cli.i18n.CliMessages;
import org.apache.iotdb.exception.ArgsErrorException;
import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.isession.pool.ITableSessionPool;
import org.apache.iotdb.isession.pool.SessionDataSetWrapper;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.session.Session;
import org.apache.iotdb.session.pool.SessionPool;
import org.apache.iotdb.tool.common.Constants;
import org.apache.iotdb.tool.common.ImportTsFileOperation;
import org.apache.iotdb.tool.common.OptionsUtil;
import org.apache.iotdb.tool.tsfile.ImportTsFileBase;
import org.apache.iotdb.tool.tsfile.ImportTsFileScanTool;

import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.write.record.Tablet;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentCaptor;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.io.StringReader;
import java.io.StringWriter;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.AdditionalMatchers.not;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DataToolRegressionTest extends AbstractDataTool {
  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  private final Map<Field, Object> originalFields = new HashMap<>();
  private Path directory;

  @Before
  public void setUp() throws Exception {
    for (Class<?> owner :
        Arrays.asList(
            AbstractDataTool.class,
            ImportDataTree.class,
            ImportDataTable.class,
            ImportDataScanTool.class,
            ImportTsFileBase.class,
            ImportTsFileScanTool.class)) {
      for (Field field : owner.getDeclaredFields()) {
        if (Modifier.isStatic(field.getModifiers()) && !Modifier.isFinal(field.getModifiers())) {
          field.setAccessible(true);
          originalFields.put(field, field.get(null));
        }
      }
    }
    directory = temporaryFolder.getRoot().toPath();
    fileType = "csv";
    timeColumn = "Time";
    timestampPrecision = "ms";
    database = "db";
    table = "t";
    aligned = false;
    batchPointSize = 100;
    threadNum = 1;
  }

  @After
  public void tearDown() throws Exception {
    for (Map.Entry<Field, Object> entry : originalFields.entrySet()) {
      entry.getKey().set(null, entry.getValue());
    }
  }

  @Test
  public void testMultiDeviceSqlPreservesColumnMappingAndSplitsFiles() throws Exception {
    Session session =
        mockTree(
            dataSet(
                List.of("Time", "root.a.d1.s1", "root.a.d2.s2", "root.a.d1.s3"),
                List.of("INT64", "INT32", "INT32", "INT32"),
                new Object[] {1L, 11, 22, 33},
                new Object[] {2L, null, 44, null}));
    exportTree(session, "select * from root.a.*", 0, "-ft", "sql", "-lpf", "1");
    // -lpf counts data rows, so the statements of one row share a file.
    assertEquals(
        "INSERT INTO root.a.d1(TIMESTAMP,s1,s3) VALUES (1,11,33);\n"
            + "INSERT INTO root.a.d2(TIMESTAMP,s2) VALUES (1,22);\n",
        read("dump0_0.sql"));
    assertEquals("INSERT INTO root.a.d2(TIMESTAMP,s2) VALUES (2,44);\n", read("dump0_1.sql"));
    assertFalse(Files.exists(directory.resolve("dump0_2.sql")));
  }

  @Test
  public void testCustomTableQueriesUseDistinctFilesAndActualTables() throws Exception {
    ITableSession session = mockTable("table_a", "table_b");
    describe(session, "table_a", "v", "INT32", "FIELD");
    describe(session, "table_b", "v", "INT32", "FIELD");
    String qualified = "SELECT * FROM \"db\".\"table_b\" WHERE tag = 'from table_a'";
    SessionDataSet first =
        dataSet(List.of("time", "v"), List.of("TIMESTAMP", "INT32"), new Object[] {1L, 11});
    when(session.executeQueryStatement(eq("select * from table_a"), anyLong())).thenReturn(first);
    SessionDataSet second =
        dataSet(List.of("time", "v"), List.of("TIMESTAMP", "INT32"), new Object[] {2L, 22});
    when(session.executeQueryStatement(eq(qualified), anyLong())).thenReturn(second);
    exportTable(session, "select * from table_a", 0, "-ft", "sql");
    exportTable(session, qualified, 1, "-ft", "sql");
    assertEquals("insert into \"table_a\"(\"time\",\"v\") values(1,11);\n", read("dump0_0.sql"));
    assertEquals("insert into \"table_b\"(\"time\",\"v\") values(2,22);\n", read("dump1_0.sql"));
  }

  @Test
  public void testCustomTableQueryOverridesTableFilter() throws Exception {
    ITableSession session = mockTable("table_a", "table_b");
    describe(session, "table_b", "v", "INT32", "FIELD");
    SessionDataSet result =
        dataSet(List.of("time", "v"), List.of("TIMESTAMP", "INT32"), new Object[] {1L, 11});
    when(session.executeQueryStatement(eq("select * from table_b"), anyLong())).thenReturn(result);

    exportTable(session, "select * from table_b", 0, "-ft", "sql", "-table", "table_a");
    assertEquals("insert into \"table_b\"(\"time\",\"v\") values(1,11);\n", read("dump0_0.sql"));
  }

  @Test
  public void testDefaultTableExportStillUsesTableFilter() throws Exception {
    ITableSession session = mockTable("table_a", "table_b");
    describe(session, "table_a", "v", "INT32", "FIELD");
    SessionDataSet result =
        dataSet(List.of("time", "v"), List.of("TIMESTAMP", "INT32"), new Object[] {1L, 11});
    when(session.executeQueryStatement(eq("SELECT * FROM \"table_a\""), anyLong()))
        .thenReturn(result);

    exportTable(session, null, 0, "-ft", "sql", "-table", "table_a");
    verify(session).executeQueryStatement(eq("SELECT * FROM \"table_a\""), anyLong());
    assertEquals("insert into \"table_a\"(\"time\",\"v\") values(1,11);\n", read("dump0_0.sql"));
    assertFalse(Files.exists(directory.resolve("dump1_0.sql")));
  }

  @Test
  public void testQuotedTableAndColumnNames() throws Exception {
    ITableSession session = mockTable("odd\"name");
    describe(session, "odd\"name", "select", "INT32", "FIELD");
    SessionDataSet result =
        dataSet(List.of("time", "select"), List.of("TIMESTAMP", "INT32"), new Object[] {1L, 11});
    when(session.executeQueryStatement(eq("select * from \"ODD\"\"NAME\""), anyLong()))
        .thenReturn(result);
    exportTable(session, "select * from \"ODD\"\"NAME\"", 0, "-ft", "sql");
    assertEquals(
        "insert into \"odd\"\"name\"(\"time\",\"select\") values(1,11);\n", read("dump0_0.sql"));
  }

  @Test
  public void testAmbiguousAndCrossDatabaseTableQueriesFailBeforeWriting() throws Exception {
    ITableSession session = mockTable("table_a", "table_b");
    String message =
        String.format(
            CliMessages
                .EXCEPTION_SQL_TSFILE_EXPORT_REQUIRES_A_QUERY_FROM_A_SINGLE_TABLE_IN_DATABASE_ARG_C9EB3768,
            "db");
    for (String query :
        List.of(
            "select * from table_a join table_b on table_a.time = table_b.time",
            "select * from other_db.table_b",
            "select * from",
            "select * from table_b #invalid_character",
            "explain select * from table_a",
            "with a as (select * from table_a) select * from a",
            "select * from table_a where v > (select 1)",
            "select * from table_a union all select * from table_a",
            // Column aliases rename the columns the rows are written to.
            "select * from table_a as a(time, w)",
            // All queries are checked before the first one runs.
            "select * from table_a; select * from table_a, table_b")) {
      ArgsErrorException e =
          assertThrows(
              query,
              ArgsErrorException.class,
              () -> exportTable(session, null, 0, "-ft", "sql", "-q", query));
      assertEquals(query, message, e.getMessage());
    }
    verify(session, never()).executeQueryStatement(not(eq("show tables")), anyLong());
    assertFalse(Files.exists(directory.resolve("dump0_0.sql")));
  }

  @Test
  public void testTableQueriesCannotWriteComputedValuesBack() throws Exception {
    ITableSession session = mockTable("t");
    describe(session, "t", "tag", "STRING", "TAG", "v", "INT32", "FIELD", "w", "INT32", "FIELD");
    for (String query :
        List.of(
            // Aliases, expressions and FILL can store values that the table does not hold.
            "select time, tag, v + 1 as v from t",
            "select time, tag, w as v, v as w from t",
            "select time as time, tag, v from t",
            "select time, tag, abs(v) from t",
            "select time, tag, v from t fill method previous")) {
      for (String format : List.of("sql", "tsfile")) {
        ArgsErrorException e =
            assertThrows(
                query,
                ArgsErrorException.class,
                () -> exportTable(session, query, 0, "-ft", format));
        assertEquals(
            query,
            CliMessages
                .EXCEPTION_SQL_TSFILE_EXPORT_CAN_ONLY_SELECT_OR_COLUMN_NAMES_WITHOUT_FILL_EC83126D,
            e.getMessage());
      }
    }
    verify(session, never()).executeQueryStatement(not(eq("show tables")), anyLong());
  }

  @Test
  public void testTableQuerySelectingColumnsIsExported() throws Exception {
    ITableSession session = mockTable("t");
    describe(session, "t", "tag", "STRING", "TAG", "v", "INT32", "FIELD", "w", "INT32", "FIELD");
    String query = "SELECT \"TIME\", Tag, v FROM t AS x WHERE x.w > 1 ORDER BY time LIMIT 5";
    SessionDataSet result =
        dataSet(
            List.of("time", "tag", "v"),
            List.of("TIMESTAMP", "STRING", "INT32"),
            new Object[] {2L, "d1", 5});
    when(session.executeQueryStatement(eq(query), anyLong())).thenReturn(result);
    exportTable(session, query, 0, "-ft", "sql");
    assertEquals(
        "insert into \"t\"(\"time\",\"tag\",\"v\") values(2,'d1',5);\n", read("dump0_0.sql"));
  }

  @Test
  public void testTableQueriesNeedAFieldColumnBeforeAnyQueryRuns() throws Exception {
    ITableSession session = mockTable("t");
    describe(session, "t", "tag", "STRING", "TAG", "v", "INT32", "FIELD");
    // IoTDB rejects an INSERT without a FIELD column, so this SQL could not be imported.
    ArgsErrorException e =
        assertThrows(
            ArgsErrorException.class,
            () ->
                exportTable(
                    session,
                    null,
                    0,
                    "-ft",
                    "sql",
                    "-q",
                    "select * from t; select time, tag from t"));
    assertEquals(
        String.format(
            CliMessages.EXCEPTION_SQL_TSFILE_OUTPUT_REQUIRES_A_FIELD_COLUMN_FROM_TABLE_ARG_1C08B044,
            "t"),
        e.getMessage());
    verify(session, never()).executeQueryStatement(startsWith("select"), anyLong());
    assertFalse(Files.exists(directory.resolve("dump0_0.sql")));
  }

  @Test
  public void testTableQueryColumnsAreCheckedAgainstTheTable() throws Exception {
    ITableSession session = mockTable("t");
    describe(session, "t", "tag", "STRING", "TAG", "v", "INT32", "FIELD");
    String message =
        CliMessages
            .EXCEPTION_SQL_TSFILE_OUTPUT_REQUIRES_THE_TIME_COLUMN_AND_COLUMNS_OF_TABLE_ARG_14B7FB67;
    String invalid = String.format(message, "t");
    for (String query :
        List.of("select tag, v from t", "select *, v from t", "select time, tag, missing from t")) {
      ArgsErrorException e =
          assertThrows(
              query, ArgsErrorException.class, () -> exportTable(session, query, 0, "-ft", "sql"));
      assertEquals(query, invalid, e.getMessage());
    }
    // Without its TAG columns, a TsFile would merge the rows of every device.
    ArgsErrorException e =
        assertThrows(
            ArgsErrorException.class,
            () -> exportTable(session, "select time, v from t", 0, "-ft", "tsfile"));
    assertEquals(
        String.format(
            CliMessages.EXCEPTION_TSFILE_OUTPUT_REQUIRES_EVERY_TAG_COLUMN_FROM_TABLE_ARG_901F420F,
            "t"),
        e.getMessage());
    verify(session, never()).executeQueryStatement(startsWith("select"), anyLong());
  }

  @Test
  public void testExportChecksTheColumnsTheQueryReturns() throws Exception {
    ITableSession session = mockTable("t");
    describe(session, "t", "tag", "STRING", "TAG", "v", "INT32", "FIELD");
    // The table can change between planning and the query, so the returned columns are checked.
    SessionDataSet result =
        dataSet(List.of("time", "tag"), List.of("TIMESTAMP", "STRING"), new Object[] {1L, "d1"});
    when(session.executeQueryStatement(eq("select * from t"), anyLong())).thenReturn(result);
    ArgsErrorException e =
        assertThrows(
            ArgsErrorException.class,
            () -> exportTable(session, "select * from t", 0, "-ft", "sql"));
    assertEquals(
        String.format(
            CliMessages.EXCEPTION_SQL_TSFILE_OUTPUT_REQUIRES_A_FIELD_COLUMN_FROM_TABLE_ARG_1C08B044,
            "t"),
        e.getMessage());
    assertFalse(Files.exists(directory.resolve("dump0_0.sql")));
  }

  @Test
  public void testTableSqlEscapesStringsAndPreservesNull() throws Exception {
    ITableSession session = mockTable("t");
    describe(session, "t", "tag", "STRING", "TAG", "value", "TEXT", "FIELD");
    SessionDataSet result =
        dataSet(
            List.of("time", "tag", "value"),
            List.of("TIMESTAMP", "STRING", "TEXT"),
            new Object[] {1L, "O'Brien\\path", null});
    when(session.executeQueryStatement(eq("select * from t"), anyLong())).thenReturn(result);
    exportTable(session, "select * from t", 0, "-ft", "sql");
    assertEquals(
        "insert into \"t\"(\"time\",\"tag\",\"value\") values(1,'O''Brien\\path',NULL);\n",
        read("dump0_0.sql"));
  }

  @Test
  public void testAlignedTreeSqlEscapesStringsAndPreservesNull() throws Exception {
    Session session =
        mockTree(
            dataSet(
                List.of("Time", "Device", "s1", "s2"),
                List.of("INT64", "TEXT", "TEXT", "STRING"),
                new Object[] {1L, "root.a.d1", "a'b\"\\c", null}));
    exportTree(session, "select * from root.a.* align by device", 0, "-ft", "sql");
    assertEquals(
        "INSERT INTO root.a.d1(TIMESTAMP,s1,s2) ALIGNED VALUES (1,'a''b\"\\c',NULL);\n",
        read("dump0_0.sql"));
  }

  @Test
  public void testTreeCsvTypeHeadersInEverySplitFile() throws Exception {
    Session typed =
        mockTree(
            dataSet(
                List.of("Time", "Device", "s1"),
                List.of("INT64", "TEXT", "DOUBLE"),
                new Object[] {1L, "root.a.d1", 1.5},
                new Object[] {2L, "root.a.d1", 2.5}));
    exportTree(
        typed,
        "select * from root.a.* align by device",
        0,
        "-ft",
        "csv",
        "-lpf",
        "1",
        "-dt",
        "true");
    assertEquals("Time,Device,s1(DOUBLE)", firstLine("dump0_0.csv"));
    assertEquals("Time,Device,s1(DOUBLE)", firstLine("dump0_1.csv"));
    Session plain =
        mockTree(
            dataSet(
                List.of("Time", "root.a.d1.s1"),
                List.of("INT64", "DOUBLE"),
                new Object[] {1L, 1.5}));
    exportTree(plain, "select * from root.a.d1", 1, "-ft", "csv");
    assertEquals("Time,root.a.d1.s1", firstLine("dump1_0.csv"));
  }

  @Test
  public void testTableCsvTypeHeadersAndMultipleQueryFiles() throws Exception {
    ITableSession session = mockTable("t");
    SessionDataSet first =
        dataSet(
            List.of("time", "device", "v"),
            List.of("TIMESTAMP", "STRING", "DOUBLE"),
            new Object[] {1L, "sensor", 1.5});
    when(session.executeQueryStatement(eq("select * from t"), anyLong())).thenReturn(first);
    SessionDataSet second =
        dataSet(List.of("time", "v"), List.of("TIMESTAMP", "DOUBLE"), new Object[] {2L, 2.5});
    when(session.executeQueryStatement(eq("select time,v from t"), anyLong())).thenReturn(second);
    exportTable(session, "select * from t", 0, "-ft", "csv", "-dt", "true");
    exportTable(session, "select time,v from t", 1, "-ft", "csv");
    assertEquals("time,device(STRING),v(DOUBLE)", firstLine("dump0_0.csv"));
    assertEquals("time,v", firstLine("dump1_0.csv"));
  }

  @Test
  public void testExportQueryFailureIsReported() throws Exception {
    Session session = mock(Session.class);
    when(session.executeQueryStatement(anyString(), anyLong()))
        .thenThrow(new IoTDBConnectionException("disconnect"));
    // ExportData.run reports the failure: FINISH is FAILED and the exit code is 1.
    IoTDBConnectionException e =
        assertThrows(
            IoTDBConnectionException.class,
            () -> exportTree(session, "select * from root.a.d1", 0, "-ft", "sql"));
    assertEquals("disconnect", e.getMessage());
  }

  @Test
  public void testOneDeviceRetriesRetainFailedBatch() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    set(ImportDataTree.class, "sessionPool", pool);
    List<Long> timestamps = new ArrayList<>(List.of(1L));
    List<List<TSDataType>> types = new ArrayList<>(List.of(List.of(TSDataType.INT32)));
    List<List<Object>> values = new ArrayList<>(List.of(List.of(11)));
    List<List<String>> measurements = new ArrayList<>(List.of(List.of("s1")));
    IoTDBConnectionException failure = new IoTDBConnectionException("disconnect");
    doThrow(failure)
        .when(pool)
        .insertRecordsOfOneDevice("root.a.d1", timestamps, measurements, types, values);
    try {
      invoke(
          ImportDataTree.class,
          "writeAndEmptyDataSet",
          null,
          new Class<?>[] {String.class, List.class, List.class, List.class, List.class, int.class},
          "root.a.d1",
          timestamps,
          types,
          values,
          measurements,
          3);
      fail("Expected exhausted retries to fail");
    } catch (IllegalStateException e) {
      assertSame(failure, e.getCause());
    }
    verify(pool, times(4))
        .insertRecordsOfOneDevice("root.a.d1", timestamps, measurements, types, values);
    assertEquals(List.of(1L), timestamps);
    assertEquals(List.of(List.of(11)), values);
    assertFalse(types.isEmpty());
    assertFalse(measurements.isEmpty());
  }

  @Test
  public void testOneDeviceSuccessfulRetryClearsBatchOnlyAfterInsert() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    set(ImportDataTree.class, "sessionPool", pool);
    List<Long> timestamps = new ArrayList<>(List.of(1L));
    List<List<TSDataType>> types = new ArrayList<>(List.of(List.of(TSDataType.INT32)));
    List<List<Object>> values = new ArrayList<>(List.of(List.of(11)));
    List<List<String>> measurements = new ArrayList<>(List.of(List.of("s1")));
    AtomicInteger attempts = new AtomicInteger();
    doAnswer(
            invocation -> {
              assertEquals(List.of(1L), timestamps);
              assertEquals(List.of(List.of(11)), values);
              if (attempts.incrementAndGet() < 3) {
                throw new IoTDBConnectionException("disconnect");
              }
              return null;
            })
        .when(pool)
        .insertRecordsOfOneDevice("root.a.d1", timestamps, measurements, types, values);
    invoke(
        ImportDataTree.class,
        "writeAndEmptyDataSet",
        null,
        new Class<?>[] {String.class, List.class, List.class, List.class, List.class, int.class},
        "root.a.d1",
        timestamps,
        types,
        values,
        measurements,
        3);
    assertEquals(3, attempts.get());
    assertTrue(timestamps.isEmpty());
    assertTrue(values.isEmpty());
    assertTrue(types.isEmpty());
    assertTrue(measurements.isEmpty());
  }

  @Test
  public void testAlignedMultiDeviceRetriesRetainFailedBatch() throws Exception {
    aligned = true;
    SessionPool pool = mock(SessionPool.class);
    set(ImportDataTree.class, "sessionPool", pool);
    List<String> devices = new ArrayList<>(List.of("root.a.d1"));
    List<Long> timestamps = new ArrayList<>(List.of(1L));
    List<List<TSDataType>> types = new ArrayList<>(List.of(List.of(TSDataType.INT32)));
    List<List<Object>> values = new ArrayList<>(List.of(List.of(11)));
    List<List<String>> measurements = new ArrayList<>(List.of(List.of("s1")));
    doThrow(new IoTDBConnectionException("disconnect"))
        .when(pool)
        .insertAlignedRecords(devices, timestamps, measurements, types, values);
    try {
      invoke(
          ImportDataTree.class,
          "writeAndEmptyDataSet",
          null,
          new Class<?>[] {List.class, List.class, List.class, List.class, List.class, int.class},
          devices,
          timestamps,
          types,
          values,
          measurements,
          3);
      fail("Expected exhausted retries to fail");
    } catch (IllegalStateException expected) {
      assertTrue(expected.getCause() instanceof IoTDBConnectionException);
    }
    verify(pool, times(4)).insertAlignedRecords(devices, timestamps, measurements, types, values);
    assertEquals(List.of("root.a.d1"), devices);
    assertEquals(List.of(1L), timestamps);
    assertEquals(List.of(List.of(11)), values);
  }

  @Test
  public void testTableRetriesRetainTabletAndCloseSessions() throws Exception {
    ITableSessionPool pool = mock(ITableSessionPool.class);
    ITableSession session = mock(ITableSession.class);
    when(pool.getSession()).thenReturn(session);
    set(ImportDataTable.class, "sessionPool", pool);
    Tablet tablet =
        new Tablet(
            "t", List.of("v"), List.of(TSDataType.DOUBLE), List.of(ColumnCategory.FIELD), 100);
    tablet.addTimestamp(0, 1L);
    tablet.addValue("v", 0, 1.5);
    doThrow(new IoTDBConnectionException("disconnect")).when(session).insert(tablet);
    try {
      invoke(
          ImportDataTable.class,
          "writeAndEmptyDataSet",
          null,
          new Class<?>[] {Tablet.class, int.class},
          tablet,
          3);
      fail("Expected exhausted retries to fail");
    } catch (IllegalStateException expected) {
      assertTrue(expected.getCause() instanceof IoTDBConnectionException);
    }
    assertEquals(1, tablet.getRowSize());
    verify(session, times(4)).insert(tablet);
    verify(session, times(4)).close();
  }

  @Test
  public void testWorkerFailurePreventsSuccessAndResetsForNextImport() throws Exception {
    Path csv = directory.resolve("input.csv");
    Files.writeString(csv, "Time,root.a.d1.s1(INT32)\n1,11\n");
    SessionPool pool = mock(SessionPool.class);
    set(ImportDataTree.class, "sessionPool", pool);
    doThrow(new IoTDBConnectionException("disconnect"))
        .when(pool)
        .insertRecords(any(), any(), any(), any(), any());
    loadFileFailedNum.add(7);
    loadFileSuccessfulNum.add(7);
    processingLoadFailedFileSuccessfulNum.add(7);
    processingLoadSuccessfulFileSuccessfulNum.add(7);
    ImportDataScanTool.putToQueue(csv.toString());
    assertFalse(AbstractImportData.init(new ImportDataTree()));
    assertEquals(1, loadFileFailedNum.sum());
    assertEquals(0, loadFileSuccessfulNum.sum());
    assertEquals(0, processingLoadFailedFileSuccessfulNum.sum());
    assertEquals(0, processingLoadSuccessfulFileSuccessfulNum.sum());
    doNothing().when(pool).insertRecords(any(), any(), any(), any(), any());
    ImportDataScanTool.putToQueue(csv.toString());
    assertTrue(AbstractImportData.init(new ImportDataTree()));
    assertEquals(0, loadFileFailedNum.sum());
    assertEquals(1, loadFileSuccessfulNum.sum());
  }

  @Test
  public void testTsFileImportCountsOnlyFilesFromTheCurrentRun() throws Exception {
    configureTsFileArchiving();
    Path good = Files.writeString(directory.resolve("good.tsfile"), "good");
    Path retry = Files.writeString(directory.resolve("retry.tsfile"), "retry");
    SessionPool pool = mock(SessionPool.class);
    set(ImportDataTree.class, "sessionPool", pool);
    doThrow(new StatementExecutionException("load failed"))
        .doNothing()
        .when(pool)
        .executeNonQueryStatement(contains(retry.toString()));
    ImportDataTree importer = new ImportDataTree();

    ImportTsFileScanTool.putToQueue(good.toString());
    ImportTsFileScanTool.putToQueue(retry.toString());
    assertFalse(AbstractImportData.init(importer));
    assertTsFileCounts(1, 1, 1, 1);
    assertEquals("good", Files.readString(Path.of(successDir, "good.tsfile")));
    assertEquals("retry", Files.readString(Path.of(failDir, "retry.tsfile")));

    ImportTsFileScanTool.putToQueue(retry.toString());
    assertTrue(AbstractImportData.init(importer));
    assertTsFileCounts(1, 0, 1, 0);
    assertEquals("retry", Files.readString(Path.of(successDir, "retry.tsfile")));
  }

  @Test
  public void testTsFileMemoryRetryCountsTheFileOnce() throws Exception {
    configureTsFileArchiving();
    Path source = Files.writeString(directory.resolve("retry.tsfile"), "retry");
    ITableSession session = mock(ITableSession.class);
    ITableSessionPool pool = mock(ITableSessionPool.class);
    when(pool.getSession()).thenReturn(session);
    set(ImportDataTable.class, "sessionPool", pool);
    doThrow(new StatementExecutionException("insufficient memory"))
        .doNothing()
        .when(session)
        .executeNonQueryStatement(anyString());

    ImportTsFileScanTool.putToQueue(source.toString());
    assertTrue(AbstractImportData.init(new ImportDataTable()));
    verify(session, times(2)).executeNonQueryStatement(contains(source.toString()));
    assertTsFileCounts(1, 0, 1, 0);
    assertEquals("retry", Files.readString(Path.of(successDir, "retry.tsfile")));
    assertFalse(Files.exists(Path.of(failDir, "retry.tsfile")));
  }

  @Test
  public void testTsFileArchiveConflictsKeepLoadAndProcessingCountsSeparate() throws Exception {
    configureTsFileArchiving();
    Path source = Files.writeString(directory.resolve("one.tsfile"), "source");
    Path successArchive = Files.writeString(Path.of(successDir, "one.tsfile"), "existing success");
    Path failArchive = Files.writeString(Path.of(failDir, "one.tsfile"), "existing failure");
    SessionPool pool = mock(SessionPool.class);
    set(ImportDataTree.class, "sessionPool", pool);
    doNothing()
        .doThrow(new StatementExecutionException("load failed"))
        .when(pool)
        .executeNonQueryStatement(anyString());
    ImportDataTree importer = new ImportDataTree();

    ImportTsFileScanTool.putToQueue(source.toString());
    assertFalse(AbstractImportData.init(importer));
    assertTsFileCounts(1, 0, 0, 0);
    assertEquals("existing success", Files.readString(successArchive));

    ImportTsFileScanTool.putToQueue(source.toString());
    assertFalse(AbstractImportData.init(importer));
    assertTsFileCounts(0, 1, 0, 0);
    assertEquals("existing failure", Files.readString(failArchive));
    assertEquals("source", Files.readString(source));
  }

  private void configureTsFileArchiving() throws IOException {
    fileType = Constants.TSFILE_SUFFIXS;
    ImportTsFileScanTool.setSourceFullPath(directory.toString());
    successDir = Files.createDirectory(directory.resolve("success")).toString();
    failDir = Files.createDirectory(directory.resolve("fail")).toString();
    successOperation = ImportTsFileOperation.CP;
    failOperation = ImportTsFileOperation.CP;
  }

  private static void assertTsFileCounts(
      long loaded, long failed, long processedAfterSuccess, long processedAfterFailure) {
    assertEquals(loaded, loadFileSuccessfulNum.sum());
    assertEquals(failed, loadFileFailedNum.sum());
    assertEquals(processedAfterSuccess, processingLoadSuccessfulFileSuccessfulNum.sum());
    assertEquals(processedAfterFailure, processingLoadFailedFileSuccessfulNum.sum());
  }

  @Test
  public void testFailedCsvBatchDoesNotSkipNextFile() throws Exception {
    Path bad = directory.resolve("a_bad.csv");
    Path good = directory.resolve("b_good.csv");
    Files.writeString(bad, "Time,root.a.d1.s1(INT32)\n1,11\n");
    Files.writeString(good, "Time,root.a.d2.s1(INT32)\n1,22\n");
    SessionPool pool = mock(SessionPool.class);
    set(ImportDataTree.class, "sessionPool", pool);
    AtomicInteger goodInserted = new AtomicInteger();
    doAnswer(
            invocation -> {
              if (((List<?>) invocation.getArgument(0)).contains("root.a.d1")) {
                throw new StatementExecutionException("type mismatch");
              }
              if (((List<?>) invocation.getArgument(0)).contains("root.a.d2")) {
                goodInserted.incrementAndGet();
              }
              return null;
            })
        .when(pool)
        .insertRecords(any(), any(), any(), any(), any());
    ImportDataScanTool.putToQueue(bad.toString());
    ImportDataScanTool.putToQueue(good.toString());

    assertFalse(AbstractImportData.init(new ImportDataTree()));

    assertEquals(1, goodInserted.get());
    assertNull(ImportDataScanTool.pollFromQueue());
  }

  @Test
  public void testRejectedCsvAndFailedSqlAffectImportExitStatus() throws Exception {
    Path badCsv = directory.resolve("bad_header.csv");
    Files.writeString(badCsv, "ts,root.a.d1.s1(INT32)\n1,11\n");
    ImportDataScanTool.putToQueue(badCsv.toString());
    assertFalse(AbstractImportData.init(new ImportDataTree()));

    Path badTableCsv = directory.resolve("bad_table_header.csv");
    Files.writeString(badTableCsv, "ts,v\n1,11\n");
    ImportDataScanTool.putToQueue(badTableCsv.toString());
    assertFalse(AbstractImportData.init(new ImportDataTable()));

    Path failedTreeSql = directory.resolve("failed_tree.sql");
    Files.writeString(failedTreeSql, "insert into root.a.d1(time,s1) values(1,11)\n");
    SessionPool treePool = mock(SessionPool.class);
    set(ImportDataTree.class, "sessionPool", treePool);
    doThrow(new StatementExecutionException("statement failed"))
        .when(treePool)
        .executeNonQueryStatement(anyString());
    ImportDataScanTool.putToQueue(failedTreeSql.toString());
    assertFalse(AbstractImportData.init(new ImportDataTree()));

    Path failedTableSql = directory.resolve("failed_table.sql");
    Files.writeString(failedTableSql, "insert into db.t(time,v) values(1,11)\n");
    ITableSessionPool tablePool = mock(ITableSessionPool.class);
    ITableSession tableSession = mock(ITableSession.class);
    when(tablePool.getSession()).thenReturn(tableSession);
    doThrow(new StatementExecutionException("statement failed"))
        .when(tableSession)
        .executeNonQueryStatement(anyString());
    set(ImportDataTable.class, "sessionPool", tablePool);
    ImportDataScanTool.putToQueue(failedTableSql.toString());
    assertFalse(AbstractImportData.init(new ImportDataTable()));
  }

  @Test
  public void testTableSqlChecksDatabaseOnlyInInsertTarget() throws Exception {
    database = "my\"db";
    String unqualified = "insert into \"t\"(\"time\",\"v\") values(1,'into\nother.t')";
    String qualified = "INSERT /* into other.t */ INTO \"MY\"\"DB\".\"t\"(time,v) values(2,'ok')";
    String wrongDb = "insert into /* target */ other.t(time,v) values(3,'into mydb.t')";
    Path source = directory.resolve("inserts.sql");
    Files.writeString(source, unqualified + ";\n" + qualified + ";\n" + wrongDb + ";\n");
    ITableSessionPool pool = mock(ITableSessionPool.class);
    ITableSession session = mock(ITableSession.class);
    when(pool.getSession()).thenReturn(session);
    set(ImportDataTable.class, "sessionPool", pool);
    ImportDataScanTool.putToQueue(source.toString());

    assertFalse(AbstractImportData.init(new ImportDataTable()));
    verify(session).executeNonQueryStatement(unqualified);
    verify(session).executeNonQueryStatement(qualified);
    verify(session, never()).executeNonQueryStatement(wrongDb);
    assertEquals(wrongDb + "\n", Files.readString(directory.resolve("inserts.sql.failed")));
  }

  @Test
  public void testTableSqlFailedFilePreservesUnsubmittedTail() throws Exception {
    String rejected = "insert into t(time,v) values(1,'caf\u00e9')";
    String accepted = "insert into t(time,v) values(2,'\uD83D\uDE80\r\nnext')";
    String malformed = "insert into t(time,v) values(3,'\u672a\u5b8c";
    String unsubmitted = "insert into t(time,v) values(4,44);";
    String tail = malformed + "\r\n" + unsubmitted;
    Path source = directory.resolve("partial.sql");
    Files.writeString(source, rejected + ";\r\n" + accepted + "\r\n" + tail);
    ITableSessionPool pool = mock(ITableSessionPool.class);
    ITableSession session = mock(ITableSession.class);
    when(pool.getSession()).thenReturn(session);
    doThrow(new StatementExecutionException("rejected"))
        .when(session)
        .executeNonQueryStatement(rejected);
    set(ImportDataTable.class, "sessionPool", pool);
    ImportDataScanTool.putToQueue(source.toString());

    assertFalse(AbstractImportData.init(new ImportDataTable()));
    verify(session).executeNonQueryStatement(rejected);
    verify(session).executeNonQueryStatement(accepted);
    verify(session, times(2)).executeNonQueryStatement(anyString());
    assertEquals(rejected + "\n" + tail, Files.readString(directory.resolve("partial.sql.failed")));
  }

  @Test
  public void testSqlRetryOffsetHandlesShortAndZeroSkips() throws IOException {
    String prefix = "SELECT 1;\r\n";
    String tail = "  /* unfinished";
    for (int maxSkip : List.of(2, 0)) {
      StringReader source =
          new StringReader(prefix + tail) {
            @Override
            public long skip(long count) throws IOException {
              return super.skip(Math.min(count, maxSkip));
            }
          };
      AbstractImportData.skipToRetryOffset(source, new File("input.sql"), prefix.length());
      StringWriter remaining = new StringWriter();
      source.transferTo(remaining);
      assertEquals(tail, remaining.toString());
    }
  }

  @Test
  public void testSqlRetryOffsetReportsActualEndOfFile() {
    File file = new File("input.sql");
    IOException error =
        assertThrows(
            IOException.class,
            () -> AbstractImportData.skipToRetryOffset(new StringReader("abc"), file, 5));
    assertEquals(
        String.format(
            CliMessages
                .EXCEPTION_CANNOT_RESUME_READING_ARG_AT_CHARACTER_ARG_REACHED_EOF_AT_CHARACTER_ARG_BF590775,
            file,
            5,
            3),
        error.getMessage());
  }

  @Test
  public void testTableSqlFirstParseFailureCreatesNestedRetryFile() throws Exception {
    Path root = Files.createDirectory(directory.resolve("source"));
    Path source = Files.createDirectory(root.resolve("nested")).resolve("incomplete.sql");
    Path failed = directory.resolve("failed");
    targetPath = root.toString();
    failedFileDirectory = failed.toString();
    String complete = "insert into t(time,v) values(1,1)";
    String tail = "  /* unfinished;\r\ninsert into t(time,v) values(2,2)";
    Files.writeString(source, complete + ";" + tail);
    ITableSessionPool pool = mock(ITableSessionPool.class);
    ITableSession session = mock(ITableSession.class);
    when(pool.getSession()).thenReturn(session);
    set(ImportDataTable.class, "sessionPool", pool);
    ImportDataScanTool.putToQueue(source.toString());

    assertFalse(AbstractImportData.init(new ImportDataTable()));
    assertEquals(1, loadFileFailedNum.sum());
    assertEquals(0, loadFileSuccessfulNum.sum());
    verify(session).executeNonQueryStatement(complete);
    verify(session, times(1)).executeNonQueryStatement(anyString());
    assertEquals(tail, Files.readString(failed.resolve("nested/incomplete.sql.failed")));
  }

  @Test
  public void testRejectedFilesAreCountedOnceInBothModels() throws Exception {
    Path empty = directory.resolve("empty.csv");
    Path header = directory.resolve("invalid.csv");
    Path extension = directory.resolve("input.other");
    Files.writeString(empty, "");
    Files.writeString(header, "ts,v\n1,11\n");
    Files.writeString(extension, "Time,v\n1,11\n");
    for (AbstractImportData importer : List.of(new ImportDataTree(), new ImportDataTable())) {
      for (Path source :
          List.of(
              empty,
              header,
              extension,
              directory.resolve("missing.csv"),
              directory.resolve("missing.sql"))) {
        ImportDataScanTool.putToQueue(source.toString());
        assertFalse(AbstractImportData.init(importer));
        assertEquals(1, loadFileFailedNum.sum());
        assertEquals(0, loadFileSuccessfulNum.sum());
      }
    }
  }

  @Test
  public void testSqlFailureDirectoryPreservesRelativePaths() throws Exception {
    Path source = Files.createDirectory(directory.resolve("source"));
    Path bad = Files.createDirectory(source.resolve("bad")).resolve("data.sql");
    Files.writeString(bad, "INVALID SQL\n");
    Path good = Files.createDirectory(source.resolve("good")).resolve("data.sql");
    Files.writeString(good, "FLUSH\n");

    targetPath = source.toString();
    ImportDataScanTool.setSourceFullPath(targetPath);
    for (AbstractImportData importer : mockSqlImporters()) {
      Path failed = temporaryFolder.newFolder().toPath();
      failedFileDirectory = failed.toString();
      ImportDataScanTool.traverseAndCollectFiles();

      assertFalse(AbstractImportData.init(importer));
      assertEquals(1, loadFileFailedNum.sum());
      assertEquals(1, loadFileSuccessfulNum.sum());
      assertEquals(
          List.of("INVALID SQL"), Files.readAllLines(failed.resolve("bad/data.sql.failed")));
      assertFalse(Files.exists(failed.resolve("good")));
    }
  }

  @Test
  public void testSqlFailureReportLocationsForQueuedFiles() throws Exception {
    Path unrelated = Files.createDirectory(directory.resolve("unrelated"));
    for (AbstractImportData importer : mockSqlImporters()) {
      Path source = temporaryFolder.newFolder().toPath().resolve("data.sql");
      List<String> statements = List.of("INVALID SQL");
      Files.write(source, statements);
      Path adjacentReport = source.resolveSibling("data.sql.failed");

      for (String root : Arrays.asList(source.toString(), null, unrelated.toString())) {
        targetPath = root;
        Path failed = temporaryFolder.newFolder().toPath();
        failedFileDirectory = failed.toString();
        ImportDataScanTool.putToQueue(source.toString());
        assertFalse(AbstractImportData.init(importer));
        assertEquals(1, loadFileFailedNum.sum());
        assertEquals(statements, Files.readAllLines(failed.resolve("data.sql.failed")));
        assertFalse(Files.exists(adjacentReport));
      }

      targetPath = source.getParent().toString();
      failedFileDirectory = null;
      ImportDataScanTool.putToQueue(source.toString());
      assertFalse(AbstractImportData.init(importer));
      assertEquals(1, loadFileFailedNum.sum());
      assertEquals(statements, Files.readAllLines(adjacentReport));
    }
  }

  private static List<AbstractImportData> mockSqlImporters() throws Exception {
    fileType = Constants.SQL_SUFFIXS;
    SessionPool treePool = mock(SessionPool.class);
    doThrow(new StatementExecutionException("statement failed"))
        .when(treePool)
        .executeNonQueryStatement("INVALID SQL");
    set(ImportDataTree.class, "sessionPool", treePool);
    ITableSessionPool tablePool = mock(ITableSessionPool.class);
    ITableSession session = mock(ITableSession.class);
    when(tablePool.getSession()).thenReturn(session);
    doThrow(new StatementExecutionException("statement failed"))
        .when(session)
        .executeNonQueryStatement("INVALID SQL");
    set(ImportDataTable.class, "sessionPool", tablePool);
    return List.of(new ImportDataTree(), new ImportDataTable());
  }

  @Test
  public void testFailedDeviceCsvDoesNotSkipNextFile() throws Exception {
    Path bad = directory.resolve("a_bad.csv");
    Path good = directory.resolve("b_good.csv");
    Files.writeString(bad, "Time,Device,s1(INT32)\n1,root.a.d1,11\n");
    Files.writeString(good, "Time,Device,s1(INT32)\n1,root.a.d2,22\n");
    SessionPool pool = mock(SessionPool.class);
    set(ImportDataTree.class, "sessionPool", pool);
    AtomicInteger goodInserted = new AtomicInteger();
    doAnswer(
            invocation -> {
              if ("root.a.d1".equals(invocation.getArgument(0))) {
                throw new StatementExecutionException("type mismatch");
              }
              goodInserted.incrementAndGet();
              return null;
            })
        .when(pool)
        .insertRecordsOfOneDevice(anyString(), any(), any(), any(), any());
    ImportDataScanTool.putToQueue(bad.toString());
    ImportDataScanTool.putToQueue(good.toString());
    assertFalse(AbstractImportData.init(new ImportDataTree()));
    assertEquals(1, goodInserted.get());
    assertNull(ImportDataScanTool.pollFromQueue());
  }

  @Test
  public void testFailedTableCsvDoesNotSkipNextFile() throws Exception {
    Path bad = directory.resolve("a_bad.csv");
    Path good = directory.resolve("b_good.csv");
    Files.writeString(bad, "Time,v(INT32)\n1,11\n");
    Files.writeString(good, "Time,v(INT32)\n2,22\n");
    set(ImportDataTable.class, "dataTypes", Map.of("v", TSDataType.INT32));
    set(ImportDataTable.class, "columnCategory", Map.of("v", ColumnCategory.FIELD));
    ITableSessionPool pool = mock(ITableSessionPool.class);
    ITableSession session = mock(ITableSession.class);
    when(pool.getSession()).thenReturn(session);
    set(ImportDataTable.class, "sessionPool", pool);
    AtomicInteger goodInserted = new AtomicInteger();
    doAnswer(
            invocation -> {
              Tablet tablet = invocation.getArgument(0);
              if (tablet.getTimestamps()[0] == 1L) {
                throw new StatementExecutionException("type mismatch");
              }
              goodInserted.incrementAndGet();
              return null;
            })
        .when(session)
        .insert(any(Tablet.class));
    ImportDataScanTool.putToQueue(bad.toString());
    ImportDataScanTool.putToQueue(good.toString());
    assertFalse(AbstractImportData.init(new ImportDataTable()));
    assertEquals(1, goodInserted.get());
    assertNull(ImportDataScanTool.pollFromQueue());
  }

  @Test
  public void testTableCsvFailedDirectoryPreservesRelativePaths() throws Exception {
    mockTimestampFieldImport();
    Path source = Files.createDirectory(directory.resolve("source"));
    Path failed = Files.createDirectory(directory.resolve("failed"));
    String header = "time,event_ts";
    for (String name : List.of("a", "b")) {
      Path file = Files.createDirectory(source.resolve(name)).resolve("data.csv");
      Files.write(file, List.of(header, "1,bad_" + name));
    }
    Files.write(source.resolve("top.csv"), List.of(header, "2,bad_top"));
    Path good = Files.createDirectory(source.resolve("good")).resolve("data.csv");
    Files.write(good, List.of(header, "3,123"));

    targetPath = source.toString();
    failedFileDirectory = failed.toString() + File.separator;
    threadNum = 2;
    ImportDataTable importer = spy(new ImportDataTable());
    doAnswer(
            invocation -> {
              ImportDataScanTool.setSourceFullPath(targetPath);
              ImportDataScanTool.traverseAndCollectFiles();
              return null;
            })
        .when(importer)
        .init();
    assertEquals(1, ImportData.importFromTargetPathAsync(importer));

    for (String name : List.of("a", "b")) {
      assertEquals(
          List.of(header, "1,bad_" + name),
          Files.readAllLines(failed.resolve(name).resolve("data.csv.failed_0")));
    }
    assertEquals(
        List.of(header, "2,bad_top"), Files.readAllLines(failed.resolve("top.csv.failed_0")));
    assertFalse(Files.exists(failed.resolve("good")));
  }

  @Test
  public void testTableCsvSingleSourceUsesFlatFailedFileName() throws Exception {
    mockTimestampFieldImport();
    Path csv = Files.createDirectory(directory.resolve("nested")).resolve("data.csv");
    Path failed = directory.resolve("failed");
    List<String> lines = List.of("time,event_ts", "1,bad");
    Files.write(csv, lines);

    assertEquals(1, importTableCsv(csv, "-fd", failed.toString()));
    assertEquals(lines, Files.readAllLines(failed.resolve("data.csv.failed_0")));
  }

  @Test
  public void testTableCsvTimestampFieldRoundTrip() throws Exception {
    long eventTime = 1796355197083L;
    ITableSession session = mockTimestampFieldImport();
    Path csv =
        exportTimestampField(session, eventTime + 1000, eventTime, ZoneOffset.ofHours(8), "ms");
    assertEquals(
        "2026-12-04T11:33:18.083+08:00,2026-12-04T11:33:17.083+08:00",
        Files.readAllLines(csv).get(1));
    Map<Long, Object> imported = captureTimestampField(session);
    Path numeric = directory.resolve("numeric.csv");
    Files.writeString(numeric, "time,event_ts\n2,1000\n");
    ImportDataScanTool.putToQueue(csv.toString());
    ImportDataScanTool.putToQueue(numeric.toString());
    assertTrue(AbstractImportData.init(new ImportDataTable()));
    assertEquals(Map.of(eventTime + 1000, eventTime, 2L, 1000L), imported);
    assertFalse(Files.exists(directory.resolve("dump_0.csv.failed_0")));
    assertFalse(Files.exists(directory.resolve("numeric.csv.failed_0")));
  }

  @Test
  public void testTableCsvMicrosecondTimestampFieldRoundTrip() throws Exception {
    assertTimestampRoundTrip(
        1796355197083123L, ZoneOffset.UTC, "us", "2026-12-04T03:33:17.083123Z");
  }

  @Test
  public void testTableCsvNanosecondTimestampFieldRoundTrip() throws Exception {
    assertTimestampRoundTrip(
        Long.MIN_VALUE + 1, ZoneOffset.UTC, "ns", "1677-09-21T00:12:43.145224193Z");
  }

  @Test
  public void testTableCsvNegativeOffsetTimestampRoundTrip() throws Exception {
    assertTimestampRoundTrip(
        1796355197083L, ZoneOffset.ofHours(-5), "ms", "2026-12-03T22:33:17.083-05:00");
  }

  private void assertTimestampRoundTrip(
      long timestamp, ZoneOffset zone, String precision, String expected) throws Exception {
    ITableSession session = mockTimestampFieldImport();
    Path csv = exportTimestampField(session, timestamp, timestamp, zone, precision);
    assertEquals(expected + "," + expected, Files.readAllLines(csv).get(1));
    Map<Long, Object> imported = captureTimestampField(session);
    assertEquals(0, importTableCsv(csv, "-tp", precision));
    assertEquals(Map.of(timestamp, timestamp), imported);
  }

  @Test
  public void testTableCsvTimestampFieldUsesConfiguredTimeZone() throws Exception {
    zoneId = ZoneOffset.UTC;
    Map<Long, Object> imported = captureTimestampField(mockTimestampFieldImport());
    Path csv = directory.resolve("local.csv");
    Files.writeString(csv, "time,event_ts\n1970-01-01T08:00:00,1970-01-01T08:00:00\n");
    assertEquals(0, importTableCsv(csv, "-tz", "+08:00"));
    assertEquals(Map.of(0L, 0L), imported);

    imported.clear();
    Files.writeString(
        csv,
        "time,event_ts\n1,2026-07-01T12:00:00\n2,2026-01-01T12:00:00\n3,1970-01-01T08:00:00+08:00\n");
    assertEquals(0, importTableCsv(csv, "-tz", "America/New_York"));
    assertEquals(
        Map.of(
            1L,
            Instant.parse("2026-07-01T16:00:00Z").toEpochMilli(),
            2L,
            Instant.parse("2026-01-01T17:00:00Z").toEpochMilli(),
            3L,
            0L),
        imported);
  }

  private Path exportTimestampField(
      ITableSession session, long rowTime, long eventTime, ZoneOffset offset, String precision)
      throws Exception {
    SessionDataSet result =
        dataSet(
            List.of("time", "event_ts"),
            List.of("TIMESTAMP", "TIMESTAMP"),
            new Object[] {rowTime, eventTime});
    String sql = "select * from t";
    when(session.executeQueryStatement(eq(sql), anyLong())).thenReturn(result);
    ExportConfig config =
        ExportConfig.parse(
            new String[] {
              "-t", directory.toString(), "-sql_dialect", "table", "-db", "db", "-ft", "csv"
            },
            ZonedDateTime.now());
    try (ExportProgressReporter progress = progress();
        ExportDataTable exporter = new ExportDataTable(config, progress, session)) {
      exporter.zoneId = offset;
      exporter.timestampPrecision = precision;
      exporter.export(new ExportTask(sql, directory.resolve("dump"), null, "t"));
    }
    return directory.resolve("dump_0.csv");
  }

  private Map<Long, Object> captureTimestampField(ITableSession session) throws Exception {
    Map<Long, Object> imported = new HashMap<>();
    doAnswer(
            invocation -> {
              Tablet tablet = invocation.getArgument(0);
              for (int row = 0; row < tablet.getRowSize(); row++) {
                imported.put(tablet.getTimestamp(row), tablet.getValue(row, 0));
              }
              return null;
            })
        .when(session)
        .insert(any(Tablet.class));
    return imported;
  }

  @Test
  public void testTableCsvInvalidTimestampFieldFailsFile() throws Exception {
    assertTimestampFieldFailsFile("invalid.csv", "invalid");
    assertTimestampFieldFailsFile("suffix.csv", "2026-12-04T03:33:17.083Zjunk");
    assertTimestampFieldFailsFile(
        "concatenated.csv", "2026-12-04T03:33:17.083Z2026-12-04T03:33:17.083Z");
  }

  private void assertTimestampFieldFailsFile(String name, String value) throws Exception {
    Map<Long, Object> imported = captureTimestampField(mockTimestampFieldImport());
    Path csv = directory.resolve(name);
    Files.writeString(csv, "time,event_ts\n1,1000\n2," + value + "\n");
    assertEquals(1, importTableCsv(csv));
    assertEquals(1000L, imported.get(1L));
    assertEquals(1, loadFileFailedNum.sum());
    assertEquals(0, loadFileSuccessfulNum.sum());
    assertEquals(
        List.of("time,event_ts", "2," + value),
        Files.readAllLines(directory.resolve(name + ".failed_0")));
  }

  @Test
  public void testTableCsvInvalidPrimaryTimestampPreservesOtherRows() throws Exception {
    ITableSession session = mockTimestampFieldImport();
    Map<Long, Object> imported = captureTimestampField(session);
    Path csv = directory.resolve("rows.csv");
    String invalidTimeRow = "2026-12-04T03:33:17.083Zjunk,5";
    Files.write(csv, List.of("time,event_ts", "1,4", "2,invalid", invalidTimeRow, "3,6"));

    assertEquals(1, importTableCsv(csv, "-batch", "3"));
    assertEquals(Set.of(1L, 2L, 3L), imported.keySet());
    assertEquals(4L, imported.get(1L));
    assertNull(imported.get(2L));
    assertEquals(6L, imported.get(3L));
    verify(session).insert(any(Tablet.class));
    assertEquals(
        List.of("time,event_ts", "2,invalid", invalidTimeRow),
        Files.readAllLines(directory.resolve("rows.csv.failed_0")));
    assertEquals(1, loadFileFailedNum.sum());
    assertEquals(0, loadFileSuccessfulNum.sum());
  }

  @Test
  public void testTableCsvMissingTrailingFieldPreservesOtherRows() throws Exception {
    Map<Long, Object> imported = captureTimestampField(mockTimestampFieldImport());
    Path csv = directory.resolve("short.csv");
    Files.write(csv, List.of("time,event_ts", "1,4", "2,invalid", "3", "4,", "5,6"));

    assertEquals(1, importTableCsv(csv, "-batch", "3"));
    assertEquals(Set.of(1L, 2L, 4L, 5L), imported.keySet());
    assertEquals(4L, imported.get(1L));
    assertNull(imported.get(2L));
    assertNull(imported.get(4L));
    assertEquals(6L, imported.get(5L));
    assertEquals(
        List.of("time,event_ts", "2,invalid", "3"),
        Files.readAllLines(directory.resolve("short.csv.failed_0")));
  }

  @Test
  public void testTableCsvInvalidDateAndBlobPreserveValidFields() throws Exception {
    ITableSession session = mockTimestampFieldImport();
    Map<String, TSDataType> types = new LinkedHashMap<>();
    types.put("event_ts", TSDataType.TIMESTAMP);
    types.put("day", TSDataType.DATE);
    types.put("payload", TSDataType.BLOB);
    set(ImportDataTable.class, "dataTypes", types);
    set(
        ImportDataTable.class,
        "columnCategory",
        Map.of(
            "event_ts",
            ColumnCategory.FIELD,
            "day",
            ColumnCategory.FIELD,
            "payload",
            ColumnCategory.FIELD));
    Map<Long, List<Object>> imported = new HashMap<>();
    doAnswer(
            invocation -> {
              Tablet tablet = invocation.getArgument(0);
              for (int row = 0; row < tablet.getRowSize(); row++) {
                imported.put(
                    tablet.getTimestamp(row),
                    Arrays.asList(
                        tablet.getValue(row, 0), tablet.getValue(row, 1), tablet.getValue(row, 2)));
              }
              return null;
            })
        .when(session)
        .insert(any(Tablet.class));
    Path csv = directory.resolve("fields.csv");
    String header = "time,event_ts,day,payload";
    String badTimestamp = "1,invalid,2024-02-29,0x0a";
    String badDate = "2,102,2026-02-30,FE";
    String badBlob = "3,103,2024-02-29,0xABC";
    String both = "4,104,not-a-date,0xGG";
    Files.write(
        csv,
        List.of(
            header,
            badTimestamp,
            badDate,
            badBlob,
            both,
            "5,105,2024-02-29,0x",
            "6,106,2024-02-29,"));

    assertEquals(1, importTableCsv(csv, "-batch", "3"));
    LocalDate leapDay = LocalDate.of(2024, 2, 29);
    assertEquals(
        Map.of(
            1L, Arrays.asList(null, leapDay, new Binary(new byte[] {0x0a})),
            2L, Arrays.asList(102L, null, new Binary(new byte[] {(byte) 0xfe})),
            3L, Arrays.asList(103L, leapDay, null),
            4L, Arrays.asList(104L, null, null),
            5L, List.of(105L, leapDay, new Binary(new byte[0])),
            6L, Arrays.asList(106L, leapDay, null)),
        imported);
    assertEquals(
        List.of(header, badTimestamp, badDate, badBlob, both),
        Files.readAllLines(directory.resolve("fields.csv.failed_0")));
  }

  private int importTableCsv(Path csv, String... options) throws Exception {
    sqlDialectTree = false;
    host = "127.0.0.1";
    List<String> args =
        new ArrayList<>(List.of("-ft", "csv", "-s", csv.toString(), "-db", "db", "-table", "t"));
    args.addAll(Arrays.asList(options));
    CommandLine commandLine =
        new DefaultParser()
            .parse(OptionsUtil.createTableImportCsvOptions(), args.toArray(new String[0]));
    invoke(
        ImportData.class,
        "parseSpecialParams",
        null,
        new Class<?>[] {CommandLine.class},
        commandLine);
    ImportDataTable importer = spy(new ImportDataTable());
    doNothing().when(importer).init();
    ImportDataScanTool.putToQueue(csv.toString());
    return ImportData.importFromTargetPathAsync(importer);
  }

  private ITableSession mockTimestampFieldImport() throws Exception {
    set(ImportDataTable.class, "dataTypes", Map.of("event_ts", TSDataType.TIMESTAMP));
    set(ImportDataTable.class, "columnCategory", Map.of("event_ts", ColumnCategory.FIELD));
    ITableSession session = mock(ITableSession.class);
    ITableSessionPool pool = mock(ITableSessionPool.class);
    when(pool.getSession()).thenReturn(session);
    set(ImportDataTable.class, "sessionPool", pool);
    return session;
  }

  @Test
  public void testTypedTableCsvUsesOriginalHeaderSpelling() throws Exception {
    Map<String, TSDataType> types = new LinkedHashMap<>();
    types.put("id", TSDataType.STRING);
    types.put("v", TSDataType.DOUBLE);
    Map<String, ColumnCategory> categories = new LinkedHashMap<>();
    categories.put("id", ColumnCategory.TAG);
    categories.put("v", ColumnCategory.FIELD);
    set(ImportDataTable.class, "dataTypes", types);
    set(ImportDataTable.class, "columnCategory", categories);
    ITableSessionPool pool = mock(ITableSessionPool.class);
    ITableSession session = mock(ITableSession.class);
    when(pool.getSession()).thenReturn(session);
    set(ImportDataTable.class, "sessionPool", pool);
    Path csv = directory.resolve("typed.csv");
    Files.writeString(csv, "TIME,ID(STRING),v(double)\n1,sensor,1.5\n");
    try (CSVParser records = readCsvFile(csv.toString())) {
      new ImportDataTable()
          .writeData(
              records.getHeaderNames(),
              records.getRecords(),
              directory.resolve("typed.failed").toString());
    }
    verify(session).insert(any(Tablet.class));
    assertFalse(Files.exists(directory.resolve("typed.failed")));
  }

  @Test
  public void testTableCsvRoundTripPreservesWhitespaceAndParenthesesInColumnNames()
      throws Exception {
    assertTableCsvRoundTrip("value(double) with space");
  }

  @Test
  public void testTableCsvRoundTripPreservesTrailingParenthesesInColumnNames() throws Exception {
    for (String column : List.of("value(foo)", "value(double)", "value(foo)(double)")) {
      assertTableCsvRoundTrip(column);
    }
  }

  @Test
  public void testTableCsvPrefersCompleteColumnNameOverTypeSuffix() throws Exception {
    Map<String, TSDataType> types = new LinkedHashMap<>();
    types.put("value", TSDataType.DOUBLE);
    types.put("value(double)", TSDataType.DOUBLE);
    Map<String, ColumnCategory> categories = new LinkedHashMap<>();
    categories.put("value", ColumnCategory.FIELD);
    categories.put("value(double)", ColumnCategory.FIELD);
    set(ImportDataTable.class, "dataTypes", types);
    set(ImportDataTable.class, "columnCategory", categories);
    ITableSessionPool pool = mock(ITableSessionPool.class);
    ITableSession session = mock(ITableSession.class);
    when(pool.getSession()).thenReturn(session);
    set(ImportDataTable.class, "sessionPool", pool);
    doAnswer(
            invocation -> {
              Tablet tablet = invocation.getArgument(0);
              assertEquals(2, tablet.getSchemas().size());
              assertEquals("value(double)", tablet.getSchemas().get(1).getMeasurementName());
              assertEquals(1, tablet.getRowSize());
              assertEquals(1L, tablet.getTimestamps()[0]);
              assertEquals(1.5, ((double[]) tablet.getValues()[1])[0], 0);
              assertEquals(0, ((double[]) tablet.getValues()[0])[0], 0);
              return null;
            })
        .when(session)
        .insert(any(Tablet.class));
    Path csv = directory.resolve("parentheses.csv");
    Files.writeString(csv, "TIME,VALUE(DOUBLE)\n1,1.5\n");
    try (CSVParser records = readCsvFile(csv.toString())) {
      new ImportDataTable()
          .writeData(
              records.getHeaderNames(),
              records.getRecords(),
              directory.resolve("parentheses.failed").toString());
    }
    verify(session).insert(any(Tablet.class));
    assertFalse(Files.exists(directory.resolve("parentheses.failed")));
  }

  @Test
  public void testTypedTableCsvRejectsAmbiguousTwoColumnRoundTrip() throws Exception {
    assertTableCsvTwoColumnRoundTrip(true);
  }

  @Test
  public void testUntypedTableCsvPreservesTwoColumnRoundTrip() throws Exception {
    assertTableCsvTwoColumnRoundTrip(false);
  }

  private void assertTableCsvTwoColumnRoundTrip(boolean typed) throws Exception {
    Map<String, TSDataType> types = new LinkedHashMap<>();
    types.put("value", TSDataType.DOUBLE);
    types.put("value(double)", TSDataType.DOUBLE);
    Map<String, ColumnCategory> categories = new LinkedHashMap<>();
    categories.put("value", ColumnCategory.FIELD);
    categories.put("value(double)", ColumnCategory.FIELD);
    set(ImportDataTable.class, "dataTypes", types);
    set(ImportDataTable.class, "columnCategory", categories);
    ITableSessionPool pool = mock(ITableSessionPool.class);
    ITableSession session = mockTable("t");
    when(pool.getSession()).thenReturn(session);
    set(ImportDataTable.class, "sessionPool", pool);
    doAnswer(
            invocation -> {
              Tablet tablet = invocation.getArgument(0);
              assertEquals(2, tablet.getSchemas().size());
              assertEquals("value", tablet.getSchemas().get(0).getMeasurementName());
              assertEquals("value(double)", tablet.getSchemas().get(1).getMeasurementName());
              assertEquals(1, tablet.getRowSize());
              assertEquals(1L, tablet.getTimestamps()[0]);
              assertEquals(1.5, ((double[]) tablet.getValues()[0])[0], 0);
              assertEquals(2.5, ((double[]) tablet.getValues()[1])[0], 0);
              return null;
            })
        .when(session)
        .insert(any(Tablet.class));
    for (int i = 0; i < 2; i++) {
      List<String> columns =
          i == 0
              ? List.of("time", "value", "value(double)")
              : List.of("time", "value(double)", "value");
      Object[] row = i == 0 ? new Object[] {1L, 1.5, 2.5} : new Object[] {1L, 2.5, 1.5};
      SessionDataSet result = dataSet(columns, List.of("TIMESTAMP", "DOUBLE", "DOUBLE"), row);
      when(session.executeQueryStatement(anyString(), anyLong())).thenReturn(result);
      exportTable(session, "select * from t", i, "-ft", "csv", "-dt", String.valueOf(typed));
      ImportDataScanTool.putToQueue(directory.resolve("dump" + i + "_0.csv").toString());
      assertEquals(!typed, AbstractImportData.init(new ImportDataTable()));
      assertEquals(typed ? 1 : 0, loadFileFailedNum.sum());
      assertEquals(typed ? 0 : 1, loadFileSuccessfulNum.sum());
      assertNull(ImportDataScanTool.pollFromQueue());
    }
    verify(session, times(typed ? 0 : 2)).insert(any(Tablet.class));
  }

  private void assertTableCsvRoundTrip(String column) throws Exception {
    set(ImportDataTable.class, "dataTypes", Map.of(column, TSDataType.DOUBLE));
    set(ImportDataTable.class, "columnCategory", Map.of(column, ColumnCategory.FIELD));
    ITableSessionPool pool = mock(ITableSessionPool.class);
    ITableSession session = mockTable("t");
    when(pool.getSession()).thenReturn(session);
    set(ImportDataTable.class, "sessionPool", pool);
    doAnswer(
            invocation -> {
              Tablet tablet = invocation.getArgument(0);
              assertEquals(1, tablet.getSchemas().size());
              assertEquals(column, tablet.getSchemas().get(0).getMeasurementName());
              assertEquals(1, tablet.getRowSize());
              assertEquals(1L, tablet.getTimestamps()[0]);
              assertEquals(1.5, ((double[]) tablet.getValues()[0])[0], 0);
              return null;
            })
        .when(session)
        .insert(any(Tablet.class));
    for (boolean typed : List.of(false, true)) {
      SessionDataSet result =
          dataSet(List.of("time", column), List.of("TIMESTAMP", "DOUBLE"), new Object[] {1L, 1.5});
      when(session.executeQueryStatement(anyString(), anyLong())).thenReturn(result);
      int index = typed ? 1 : 0;
      exportTable(session, "select * from t", index, "-ft", "csv", "-dt", String.valueOf(typed));
      String csv = "dump" + index + "_0.csv";
      assertEquals("time," + column + (typed ? "(DOUBLE)" : ""), firstLine(csv));
      try (CSVParser records = readCsvFile(directory.resolve(csv).toString())) {
        new ImportDataTable()
            .writeData(
                records.getHeaderNames(),
                records.getRecords(),
                directory.resolve("roundtrip.failed").toString());
      }
    }
    verify(session, times(2)).insert(any(Tablet.class));
    assertFalse(Files.exists(directory.resolve("roundtrip.failed")));
  }

  @Test
  public void testCsvTextQuoteBoundaries() {
    for (TSDataType type : Arrays.asList(TSDataType.TEXT, TSDataType.STRING)) {
      assertEquals("\"", typeTrans("\"", type));
      assertEquals("", typeTrans("\"\"", type));
      assertEquals("\"", typeTrans("\"\"\"", type));
      assertEquals("apple", typeTrans("\"apple\"", type));
      assertEquals("\"apple", typeTrans("\"apple", type));
      assertEquals("apple\"", typeTrans("apple\"", type));
    }
  }

  @Test
  public void testReadCsvFilePreservesSingleDoubleQuote() throws IOException {
    Path csv = directory.resolve("quotes.csv");
    Files.writeString(csv, "Time,value\n2,\"\n3,`\"`\n");
    try (CSVParser parser = readCsvFile(csv.toString())) {
      List<CSVRecord> records = parser.getRecords();
      assertEquals(2, records.size());
      for (CSVRecord record : records) {
        for (TSDataType type : Arrays.asList(TSDataType.TEXT, TSDataType.STRING)) {
          assertEquals("\"", typeTrans(record.get("value"), type));
        }
      }
    }
  }

  @Test
  public void testTypeInferKeepsIntegersExact() {
    // FLOAT holds every integer with |v| <= 2^24, so only those get the FLOAT ("int") type.
    for (String value : new String[] {"0", "-0", "+5", "-5", "16777215", "16777216", "-16777216"}) {
      assertInferred(value, TSDataType.FLOAT, Float.parseFloat(value));
      assertStoredExactly(value, TSDataType.FLOAT);
    }
    // 16777218 and 33554432 are exact as FLOAT, but their neighbours in the same column are not.
    for (String value :
        new String[] {
          "16777217",
          "16777218",
          "-16777217",
          "33554431",
          "33554432",
          "33554433",
          "-33554433",
          "-100000001",
          "-123456789",
          "-3000000001",
          "1099511627776"
        }) {
      assertInferred(value, TSDataType.DOUBLE, Double.parseDouble(value));
      assertStoredExactly(value, TSDataType.DOUBLE);
    }
    // Wider than DOUBLE's significand, or than INT64, but inferred without failing.
    for (String value :
        new String[] {"9223372036854775807", "-9223372036854775808", "99999999999999999999"}) {
      assertInferred(value, TSDataType.DOUBLE, Double.parseDouble(value));
    }
  }

  @Test
  public void testTypeInferAcceptsEveryNumberThatIsNumberAccepts() {
    // Same type as decimals; "1.5f" and "1.5d" were already inferred as FLOAT.
    for (String value :
        new String[] {
          "1.5",
          ".5",
          "1.",
          "1.5f",
          "1.5d",
          "12f",
          "3d",
          "1e5",
          "1E10",
          "1.5e3",
          "0x1p3",
          "3.4e38",
          "Infinity",
          "-Infinity",
          "-NaN"
        }) {
      assertInferred(value, TSDataType.FLOAT, Float.parseFloat(value));
    }
    // Finite values that FLOAT would store as infinity or zero.
    for (String value : new String[] {"1e39", "-1.0e39", "1e-50"}) {
      assertInferred(value, TSDataType.DOUBLE, Double.parseDouble(value));
    }
    // Beyond DOUBLE as well, so DOUBLE would not keep more of them.
    assertInferred("1e309", TSDataType.FLOAT, Float.POSITIVE_INFINITY);
    assertInferred("1e-400", TSDataType.FLOAT, 0f);
    assertFalse(isNumber("NaN"));
    assertEquals(TSDataType.DOUBLE, typeInfer("NaN"));
    assertFalse(isNumber("abc"));
    assertEquals(TSDataType.STRING, typeInfer("abc"));
  }

  @Test
  public void testTypeInferWithInt32MappingTreatsBothSignsAlike() {
    TSDataType original = Constants.TYPE_INFER_KEY_DICT.get(Constants.DATATYPE_INT);
    Constants.TYPE_INFER_KEY_DICT.put(Constants.DATATYPE_INT, TSDataType.INT32);
    try {
      assertInferred("16777216", TSDataType.INT32, 16777216);
      assertInferred("-16777216", TSDataType.INT32, -16777216);
      assertInferred("20000000", TSDataType.INT32, 20000000);
      assertInferred("-20000000", TSDataType.INT32, -20000000);
      assertInferred("2147483647", TSDataType.INT32, Integer.MAX_VALUE);
      assertInferred("-2147483648", TSDataType.INT32, Integer.MIN_VALUE);
      assertInferred("2147483648", TSDataType.DOUBLE, 2147483648d);
      assertInferred("-2147483649", TSDataType.DOUBLE, -2147483649d);
      assertInferred("3000000001", TSDataType.DOUBLE, 3000000001d);
      assertInferred("-3000000001", TSDataType.DOUBLE, -3000000001d);
    } finally {
      Constants.TYPE_INFER_KEY_DICT.put(Constants.DATATYPE_INT, original);
    }
  }

  @Test
  public void testTypeInferRespectsNonFloatMappings() {
    TSDataType originalInt = Constants.TYPE_INFER_KEY_DICT.get(Constants.DATATYPE_INT);
    TSDataType originalFloat = Constants.TYPE_INFER_KEY_DICT.get(Constants.DATATYPE_FLOAT);
    try {
      Constants.TYPE_INFER_KEY_DICT.put(Constants.DATATYPE_INT, TSDataType.INT64);
      assertInferred("20000000", TSDataType.INT64, 20000000L);
      assertInferred("-20000000", TSDataType.INT64, -20000000L);
      assertInferred("-2000000000", TSDataType.INT64, -2000000000L);
      assertInferred("9223372036854775807", TSDataType.INT64, Long.MAX_VALUE);
      assertInferred("-9223372036854775808", TSDataType.INT64, Long.MIN_VALUE);
      assertInferred("99999999999999999999", TSDataType.DOUBLE, 1e20);

      Constants.TYPE_INFER_KEY_DICT.put(Constants.DATATYPE_INT, TSDataType.STRING);
      assertEquals(TSDataType.STRING, typeInfer("-20000000"));
      assertEquals(TSDataType.STRING, typeInfer("-2000000000"));

      Constants.TYPE_INFER_KEY_DICT.put(Constants.DATATYPE_FLOAT, TSDataType.TEXT);
      assertEquals(TSDataType.TEXT, typeInfer("1.0e39"));
      assertEquals(TSDataType.TEXT, typeInfer("1.0e-50"));
      assertEquals(TSDataType.TEXT, typeInfer("1.5"));
    } finally {
      Constants.TYPE_INFER_KEY_DICT.put(Constants.DATATYPE_INT, originalInt);
      Constants.TYPE_INFER_KEY_DICT.put(Constants.DATATYPE_FLOAT, originalFloat);
    }
  }

  @Test
  public void testTreeCsvImportInfersNumbersWithoutLosingRows() throws Exception {
    batchPointSize = 2;
    Path csv = directory.resolve("numbers.csv");
    Files.writeString(
        csv,
        "Time,root.a.d1.s1,root.a.d1.s2,root.a.d1.s3,root.a.d1.s4(INT64)\n"
            + "1,1e5,16777217,-123456789,16777217\n"
            + "2,7,5,Infinity,3\n"
            + "3,1.5,-16777217,8,-16777217\n");
    SessionPool pool = mock(SessionPool.class);
    SessionDataSetWrapper noSeries = mock(SessionDataSetWrapper.class);
    when(noSeries.getColumnNames()).thenReturn(List.of());
    when(pool.executeQueryStatement(anyString())).thenReturn(noSeries);
    set(ImportDataTree.class, "sessionPool", pool);
    Map<String, TSDataType> types = new HashMap<>();
    Map<String, Map<Long, Object>> values = new HashMap<>();
    AtomicInteger batches = new AtomicInteger();
    doAnswer(
            invocation -> {
              batches.incrementAndGet();
              List<Long> times = invocation.getArgument(1);
              List<List<String>> measurements = invocation.getArgument(2);
              List<List<TSDataType>> typesList = invocation.getArgument(3);
              List<List<Object>> valuesList = invocation.getArgument(4);
              for (int row = 0; row < times.size(); row++) {
                for (int i = 0; i < measurements.get(row).size(); i++) {
                  String measurement = measurements.get(row).get(i);
                  types.put(measurement, typesList.get(row).get(i));
                  values
                      .computeIfAbsent(measurement, k -> new LinkedHashMap<>())
                      .put(times.get(row), valuesList.get(row).get(i));
                }
              }
              return null;
            })
        .when(pool)
        .insertRecords(any(), any(), any(), any(), any());
    ImportDataScanTool.putToQueue(csv.toString());

    assertTrue(AbstractImportData.init(new ImportDataTree()));

    assertTrue(batches.get() > 1);
    assertEquals(
        Map.of(
            "s1", TSDataType.FLOAT,
            "s2", TSDataType.DOUBLE,
            "s3", TSDataType.DOUBLE,
            "s4", TSDataType.INT64),
        types);
    assertEquals(Map.of(1L, 100000f, 2L, 7f, 3L, 1.5f), values.get("s1"));
    assertEquals(Map.of(1L, 16777217d, 2L, 5d, 3L, -16777217d), values.get("s2"));
    assertEquals(Map.of(1L, -123456789d, 2L, Double.POSITIVE_INFINITY, 3L, 8d), values.get("s3"));
    assertEquals(Map.of(1L, 16777217L, 2L, 3L, 3L, -16777217L), values.get("s4"));
    assertFalse(Files.exists(directory.resolve("numbers.csv.failed_0")));
  }

  @Test
  public void testTableCsvKeepsRowsIntactWhenInferringFields() throws Exception {
    ITableSession session =
        importCsvWithDeviceAndTemperature(
            "time,status,device_id,Alarm_Active,temperature,note\n"
                + "1,,sensor1,true,17,\n"
                + "2,online,sensor2,false,23,warm\n");

    ArgumentCaptor<Tablet> inserts = ArgumentCaptor.forClass(Tablet.class);
    verify(session, times(2)).insert(inserts.capture());
    List<Tablet> tablets = inserts.getAllValues();
    for (int i = 0; i < tablets.size(); i++) {
      Tablet tablet = tablets.get(i);
      assertEquals(1, tablet.getRowSize());
      assertEquals(i + 1L, tablet.getTimestamp(0));
      assertEquals(tablet.getSchemas().size(), tablet.getColumnTypes().size());
    }
    assertEquals(
        Map.of(
            "device_id", List.of(TSDataType.STRING, ColumnCategory.TAG, "sensor1"),
            "temperature", List.of(TSDataType.INT32, ColumnCategory.FIELD, "17"),
            "alarm_active", List.of(TSDataType.BOOLEAN, ColumnCategory.FIELD, "true")),
        tableCsvColumns(tablets.get(0)));
    assertEquals(
        Map.of(
            "device_id", List.of(TSDataType.STRING, ColumnCategory.TAG, "sensor2"),
            "temperature", List.of(TSDataType.INT32, ColumnCategory.FIELD, "23"),
            "alarm_active", List.of(TSDataType.BOOLEAN, ColumnCategory.FIELD, "false"),
            "status", List.of(TSDataType.STRING, ColumnCategory.FIELD, "online"),
            "note", List.of(TSDataType.STRING, ColumnCategory.FIELD, "warm")),
        tableCsvColumns(tablets.get(1)));
  }

  @Test
  public void testTableCsvAddsExplicitlyTypedNewField() throws Exception {
    ITableSession session =
        importCsvWithDeviceAndTemperature(
            "time,device_id,temperature,Alarm_Code(INT32)\n1,sensor,17,7\n");

    ArgumentCaptor<Tablet> insert = ArgumentCaptor.forClass(Tablet.class);
    verify(session).insert(insert.capture());
    Tablet tablet = insert.getValue();
    assertEquals(1, tablet.getRowSize());
    assertEquals(1L, tablet.getTimestamp(0));
    assertEquals(tablet.getSchemas().size(), tablet.getColumnTypes().size());
    assertEquals(
        Map.of(
            "device_id", List.of(TSDataType.STRING, ColumnCategory.TAG, "sensor"),
            "temperature", List.of(TSDataType.INT32, ColumnCategory.FIELD, "17"),
            "alarm_code", List.of(TSDataType.INT32, ColumnCategory.FIELD, "7")),
        tableCsvColumns(tablet));
  }

  private ITableSession importCsvWithDeviceAndTemperature(String contents) throws Exception {
    Map<String, TSDataType> types = new LinkedHashMap<>();
    types.put("device_id", TSDataType.STRING);
    types.put("temperature", TSDataType.INT32);
    Map<String, ColumnCategory> categories = new LinkedHashMap<>();
    categories.put("temperature", ColumnCategory.FIELD);
    categories.put("device_id", ColumnCategory.TAG);
    set(ImportDataTable.class, "dataTypes", types);
    set(ImportDataTable.class, "columnCategory", categories);
    ITableSession session = mock(ITableSession.class);
    ITableSessionPool pool = mock(ITableSessionPool.class);
    when(pool.getSession()).thenReturn(session);
    set(ImportDataTable.class, "sessionPool", pool);
    Path csv = directory.resolve("inferred-field.csv");
    Files.writeString(csv, contents);
    assertEquals(0, importTableCsv(csv));
    return session;
  }

  private static Map<String, List<Object>> tableCsvColumns(Tablet tablet) {
    Map<String, List<Object>> columns = new HashMap<>();
    for (int column = 0; column < tablet.getSchemas().size(); column++) {
      columns.put(
          tablet.getSchemas().get(column).getMeasurementName(),
          List.of(
              tablet.getSchemas().get(column).getType(),
              tablet.getColumnTypes().get(column),
              String.valueOf(tablet.getValue(0, column))));
    }
    return columns;
  }

  @Test
  public void testTableCsvImportInfersNumbersWithoutLosingRows() throws Exception {
    batchPointSize = 2;
    Map<String, TSDataType> tableTypes = new LinkedHashMap<>();
    tableTypes.put("dev", TSDataType.STRING);
    tableTypes.put("s3", TSDataType.INT64);
    Map<String, ColumnCategory> categories = new LinkedHashMap<>();
    categories.put("dev", ColumnCategory.TAG);
    categories.put("s3", ColumnCategory.FIELD);
    set(ImportDataTable.class, "dataTypes", tableTypes);
    set(ImportDataTable.class, "columnCategory", categories);
    ITableSessionPool pool = mock(ITableSessionPool.class);
    ITableSession session = mock(ITableSession.class);
    when(pool.getSession()).thenReturn(session);
    set(ImportDataTable.class, "sessionPool", pool);
    Map<String, TSDataType> types = new HashMap<>();
    Map<String, Map<Long, Object>> values = new HashMap<>();
    AtomicInteger batches = new AtomicInteger();
    doAnswer(
            invocation -> {
              Tablet tablet = invocation.getArgument(0);
              if (tablet.getRowSize() > 0) {
                batches.incrementAndGet();
              }
              for (int column = 0; column < tablet.getSchemas().size(); column++) {
                String name = tablet.getSchemas().get(column).getMeasurementName();
                types.put(name, tablet.getSchemas().get(column).getType());
                for (int row = 0; row < tablet.getRowSize(); row++) {
                  if (!tablet.isNull(row, column)) {
                    values
                        .computeIfAbsent(name, k -> new LinkedHashMap<>())
                        .put(tablet.getTimestamp(row), tablet.getValue(row, column));
                  }
                }
              }
              return null;
            })
        .when(session)
        .insert(any(Tablet.class));
    Path csv = directory.resolve("numbers.csv");
    Files.writeString(
        csv,
        "time,dev,s1,s2,s3\n"
            + "1,a,1e5,-16777217,16777217\n"
            + "2,a,7,16777217,3\n"
            + "3,a,Infinity,4,-16777217\n"
            + "4,a,1.5,5,4\n");
    ImportDataScanTool.putToQueue(csv.toString());

    assertTrue(AbstractImportData.init(new ImportDataTable()));

    assertTrue(batches.get() > 1);
    assertEquals(TSDataType.FLOAT, types.get("s1"));
    assertEquals(TSDataType.DOUBLE, types.get("s2"));
    assertEquals(TSDataType.INT64, types.get("s3"));
    assertEquals(
        Map.of(1L, 100000f, 2L, 7f, 3L, Float.POSITIVE_INFINITY, 4L, 1.5f), values.get("s1"));
    assertEquals(Map.of(1L, -16777217d, 2L, 16777217d, 3L, 4d, 4L, 5d), values.get("s2"));
    assertEquals(Map.of(1L, 16777217L, 2L, 3L, 3L, -16777217L, 4L, 4L), values.get("s3"));
    assertFalse(Files.exists(directory.resolve("numbers.csv.failed_0")));
  }

  @Test
  public void testSuccessArchivalPreservesFilesAndSidecars() throws Exception {
    for (ImportTsFileOperation operation :
        List.of(
            ImportTsFileOperation.CP, ImportTsFileOperation.HARDLINK, ImportTsFileOperation.MV)) {
      Path input = Files.createDirectories(directory.resolve(operation.name()).resolve("input"));
      Path nested = Files.createDirectories(input.resolve("nested"));
      Path source = nested.resolve("one.tsfile");
      Path archive =
          Files.createDirectories(directory.resolve(operation.name()).resolve("success"));
      for (String suffix : List.of("", ".resource", ".mods")) {
        Files.writeString(Path.of(source + suffix), "content" + suffix);
      }
      successDir = archive.toString();
      successOperation = operation;
      ImportTsFileScanTool.setSourceFullPath(input.toString());
      new ImportDataTree().processingFile(source.toString(), true);
      assertTrue(Files.isDirectory(archive));
      for (String suffix : List.of("", ".resource", ".mods")) {
        assertEquals(
            "content" + suffix, Files.readString(archive.resolve("nested/one.tsfile" + suffix)));
        assertEquals(operation != ImportTsFileOperation.MV, Files.exists(Path.of(source + suffix)));
      }
      Path other = input.resolve("other.tsfile");
      Files.writeString(other, "other");
      new ImportDataTree().processingFile(other.toString(), true);
      assertEquals("other", Files.readString(archive.resolve("other.tsfile")));
      assertEquals("content", Files.readString(archive.resolve("nested/one.tsfile")));
    }
  }

  @Test
  public void testArchivalPreservesCollidingFlattenedNames() throws Exception {
    for (boolean isSuccess : List.of(false, true)) {
      for (ImportTsFileOperation operation :
          List.of(
              ImportTsFileOperation.CP, ImportTsFileOperation.HARDLINK, ImportTsFileOperation.MV)) {
        Path root = Files.createDirectories(directory.resolve(isSuccess + "-" + operation));
        Path input = Files.createDirectories(root.resolve("input"));
        Path archive = root.resolve("archive");
        Files.createDirectories(input.resolve("a"));
        successDir = failDir = archive.toString();
        successOperation = failOperation = operation;
        ImportTsFileScanTool.setSourceFullPath(input.toString());
        for (String name : List.of("a/b.tsfile", "a_b.tsfile")) {
          Path source = input.resolve(name);
          for (String suffix : List.of("", ".resource", ".mods")) {
            Files.writeString(Path.of(source + suffix), name + suffix);
          }
          new ImportDataTree().processingFile(source.toString(), isSuccess);
        }
        for (String name : List.of("a/b.tsfile", "a_b.tsfile")) {
          for (String suffix : List.of("", ".resource", ".mods")) {
            assertEquals(name + suffix, Files.readString(archive.resolve(name + suffix)));
            assertEquals(
                operation != ImportTsFileOperation.MV, Files.exists(input.resolve(name + suffix)));
          }
        }
      }
    }
  }

  @Test
  public void testExistingArchiveFilesAreNotOverwritten() throws Exception {
    for (ImportTsFileOperation operation :
        List.of(
            ImportTsFileOperation.CP, ImportTsFileOperation.HARDLINK, ImportTsFileOperation.MV)) {
      for (String conflict : List.of("", ".resource", ".mods")) {
        Path root = Files.createDirectories(directory.resolve(operation + "-" + conflict));
        Path input = Files.createDirectories(root.resolve("input"));
        Path archive = Files.createDirectories(root.resolve("archive"));
        Path source = input.resolve("one.tsfile");
        for (String suffix : List.of("", ".resource", ".mods")) {
          Files.writeString(Path.of(source + suffix), "source" + suffix);
        }
        Path occupied = archive.resolve("one.tsfile" + conflict);
        Files.writeString(occupied, "existing");
        successDir = archive.toString();
        successOperation = operation;
        ImportTsFileScanTool.setSourceFullPath(input.toString());
        try {
          new ImportDataTree().processingFile(source.toString(), true);
          fail("Expected existing archive file to be rejected");
        } catch (FileAlreadyExistsException expected) {
          assertEquals("existing", Files.readString(occupied));
          for (String suffix : List.of("", ".resource", ".mods")) {
            assertEquals("source" + suffix, Files.readString(Path.of(source + suffix)));
            if (!suffix.equals(conflict)) {
              assertFalse(Files.exists(archive.resolve("one.tsfile" + suffix)));
            }
          }
        }
      }
    }
  }

  @Test
  public void testArchivalErrorsArePropagated() throws Exception {
    Path source = directory.resolve("one.tsfile");
    Files.writeString(source, "source");
    Path archive = Files.createDirectories(directory.resolve("success"));
    Files.createDirectories(archive.resolve("one.tsfile"));
    Files.writeString(archive.resolve("one.tsfile/child"), "occupied");
    successDir = archive.toString();
    successOperation = ImportTsFileOperation.CP;
    ImportTsFileScanTool.setSourceFullPath(directory.toString());
    try {
      new ImportDataTree().processingFile(source.toString(), true);
      fail("Expected archival error to propagate");
    } catch (IOException expected) {
      assertEquals("source", Files.readString(source));
    }
  }

  @Test
  public void testImportTsFileArchivalPreservesRelativePathsAndSidecars() throws Exception {
    for (boolean isSuccess : List.of(false, true)) {
      for (ImportTsFileOperation operation :
          List.of(
              ImportTsFileOperation.CP, ImportTsFileOperation.HARDLINK, ImportTsFileOperation.MV)) {
        Path root = Files.createDirectories(directory.resolve("tsfile-" + isSuccess + operation));
        Path input = Files.createDirectories(root.resolve("input"));
        Files.createDirectories(input.resolve("a"));
        Path archive = Files.createDirectories(root.resolve("archive"));
        ImportTsFileBase.setSuccessAndFailDirAndOperation(
            archive.resolve("success").toString(),
            operation,
            archive.resolve("fail").toString(),
            operation);
        ImportTsFileScanTool.setSourceFullPath(input.toString());

        for (String name : List.of("a/b.tsfile", "a_b.tsfile")) {
          Path source = input.resolve(name);
          for (String suffix : List.of("", ".resource", ".mods")) {
            Files.writeString(Path.of(source + suffix), name + suffix);
          }
          ImportTsFileBase.processingFile(source.toString(), isSuccess);
        }

        Path destination = archive.resolve(isSuccess ? "success" : "fail");
        for (String name : List.of("a/b.tsfile", "a_b.tsfile")) {
          for (String suffix : List.of("", ".resource", ".mods")) {
            assertEquals(name + suffix, Files.readString(destination.resolve(name + suffix)));
            assertEquals(
                operation != ImportTsFileOperation.MV, Files.exists(input.resolve(name + suffix)));
          }
        }
      }
    }
  }

  @Test
  public void testImportTsFileArchiveConflictsKeepSourceFiles() throws Exception {
    for (boolean isSuccess : List.of(false, true)) {
      for (String conflict : List.of("", ".resource", ".mods")) {
        Path root = Files.createDirectories(directory.resolve("conflict-" + isSuccess + conflict));
        Path input = Files.createDirectories(root.resolve("input"));
        Path archive = Files.createDirectories(root.resolve("archive"));
        Path source = input.resolve("one.tsfile");
        for (String suffix : List.of("", ".resource", ".mods")) {
          Files.writeString(Path.of(source + suffix), "source" + suffix);
        }
        Path occupied = archive.resolve("one.tsfile" + conflict);
        Files.writeString(occupied, "existing");
        ImportTsFileScanTool.setSourceFullPath(input.toString());
        ImportTsFileBase.setSuccessAndFailDirAndOperation(
            archive.toString(),
            ImportTsFileOperation.MV,
            archive.toString(),
            ImportTsFileOperation.MV);
        try {
          ImportTsFileBase.processingFile(source.toString(), isSuccess);
          fail("Expected existing archive file to be rejected");
        } catch (FileAlreadyExistsException expected) {
          assertEquals("existing", Files.readString(occupied));
          for (String suffix : List.of("", ".resource", ".mods")) {
            assertEquals("source" + suffix, Files.readString(Path.of(source + suffix)));
            if (!suffix.equals(conflict)) {
              assertFalse(Files.exists(archive.resolve("one.tsfile" + suffix)));
            }
          }
        }
      }
    }
  }

  @Test
  public void testSingleFileRelativeSourceArchival() throws Exception {
    Path workingDirectory = Path.of("").toAbsolutePath();
    Path source = Files.createTempFile(workingDirectory, "one", ".tsfile");
    try {
      Files.writeString(source, "source");
      Path archive = Files.createDirectories(directory.resolve("success"));
      successDir = archive.toString();
      successOperation = ImportTsFileOperation.CP;
      ImportTsFileScanTool.setSourceFullPath(source.getFileName().toString());
      new ImportDataTree().processingFile(source.toString(), true);
      assertEquals("source", Files.readString(archive.resolve(source.getFileName())));
    } finally {
      Files.deleteIfExists(source);
    }
  }

  private String read(String name) throws IOException {
    return Files.readString(directory.resolve(name));
  }

  private String firstLine(String name) throws IOException {
    return Files.readAllLines(directory.resolve(name)).get(0);
  }

  private static void assertInferred(String value, TSDataType type, Object stored) {
    assertTrue(value, isNumber(value));
    assertEquals(value, type, typeInfer(value));
    assertEquals(value, stored, typeTrans(value, type));
  }

  private static void assertStoredExactly(String value, TSDataType type) {
    double stored = ((Number) typeTrans(value, type)).doubleValue();
    assertEquals(value, 0, new BigDecimal(value).compareTo(new BigDecimal(stored)));
  }

  private static void set(Class<?> owner, String name, Object value) throws Exception {
    Field field = owner.getDeclaredField(name);
    field.setAccessible(true);
    field.set(null, value);
  }

  private static Object invoke(
      Class<?> owner, String name, Object target, Class<?>[] parameterTypes, Object... arguments)
      throws Exception {
    Method method = owner.getDeclaredMethod(name, parameterTypes);
    method.setAccessible(true);
    try {
      return method.invoke(target, arguments);
    } catch (InvocationTargetException e) {
      throw (Exception) e.getCause();
    }
  }

  /** Exports one query to dump<index> files, as ExportData.run does for one -q statement. */
  private void exportTree(Session session, String sql, int index, String... options)
      throws Exception {
    ExportConfig config = exportConfig(false, options);
    try (ExportProgressReporter progress = progress();
        ExportDataTree exporter = new ExportDataTree(config, progress, session)) {
      exporter.export(
          new ExportTask(sql, config.targetDirectory.resolve(config.prefix + index), null, null));
    }
  }

  /**
   * Plans and exports like ExportData.run: the given query is written to dump<index> files, a null
   * query exports the -q option or, without one, the tables of the database.
   */
  private void exportTable(ITableSession session, String sql, int index, String... options)
      throws Exception {
    ExportConfig config = exportConfig(true, options);
    try (ExportProgressReporter progress = progress();
        ExportDataTable exporter = new ExportDataTable(config, progress, session)) {
      List<ExportTask> tasks;
      if (sql != null) {
        tasks =
            exporter.planQueries(
                List.of(
                    new ExportTask(
                        sql, config.targetDirectory.resolve(config.prefix + index), null, null)));
      } else if (config.query != null) {
        tasks = exporter.planQueries(ExportData.queryTasks(config, config.query));
      } else {
        tasks = exporter.planTables(exporter.timeRange());
      }
      for (ExportTask task : tasks) {
        exporter.export(task);
      }
    }
  }

  private ExportConfig exportConfig(boolean table, String... options) throws Exception {
    List<String> args = new ArrayList<>(List.of("-t", directory.toString(), "-tf", "timestamp"));
    if (table) {
      args.addAll(List.of("-sql_dialect", "table", "-db", "db"));
    }
    args.addAll(Arrays.asList(options));
    return ExportConfig.parse(args.toArray(new String[0]), ZonedDateTime.now());
  }

  private static ExportProgressReporter progress() {
    return new ExportProgressReporter(
        new StringWriter(),
        "tree",
        System.nanoTime(),
        new PrintStream(OutputStream.nullOutputStream()));
  }

  private static Session mockTree(SessionDataSet dataSet) throws Exception {
    Session session = mock(Session.class);
    when(session.executeQueryStatement(anyString(), anyLong())).thenReturn(dataSet);
    return session;
  }

  /** A table session whose SHOW TABLES lists the given tables. */
  private static ITableSession mockTable(String... names) throws Exception {
    ITableSession session = mock(ITableSession.class);
    String[][] rows = new String[names.length][];
    for (int i = 0; i < names.length; i++) {
      rows[i] = new String[] {names[i]};
    }
    when(session.executeQueryStatement(eq("show tables"), anyLong()))
        .thenAnswer(invocation -> rows(rows));
    return session;
  }

  /** Answers DESCRIBE for a table: its time column, then name, type and category per column. */
  private static void describe(ITableSession session, String table, String... columns)
      throws Exception {
    List<String[]> rows = new ArrayList<>();
    rows.add(new String[] {"time", "TIMESTAMP", "TIME"});
    for (int i = 0; i < columns.length; i += 3) {
      rows.add(Arrays.copyOfRange(columns, i, i + 3));
    }
    when(session.executeQueryStatement(
            eq("DESCRIBE \"" + table.replace("\"", "\"\"") + "\""), anyLong()))
        .thenAnswer(invocation -> rows(rows.toArray(new String[0][])));
  }

  /** A metadata result whose rows hold the given strings. */
  private static SessionDataSet rows(String[]... rows) throws Exception {
    SessionDataSet dataSet = mock(SessionDataSet.class);
    AtomicInteger row = new AtomicInteger();
    when(dataSet.hasNext()).thenAnswer(invocation -> row.get() < rows.length);
    when(dataSet.next())
        .thenAnswer(
            invocation -> {
              RowRecord record = new RowRecord(0);
              for (String value : rows[row.getAndIncrement()]) {
                record.addField(new Binary(value, StandardCharsets.UTF_8), TSDataType.TEXT);
              }
              return record;
            });
    return dataSet;
  }

  private static SessionDataSet dataSet(List<String> names, List<String> types, Object[]... rows)
      throws Exception {
    SessionDataSet dataSet = mock(SessionDataSet.class);
    SessionDataSet.DataIterator iterator = mock(SessionDataSet.DataIterator.class);
    AtomicInteger row = new AtomicInteger(-1);
    when(dataSet.getColumnNames()).thenAnswer(invocation -> new ArrayList<>(names));
    when(dataSet.getColumnTypes()).thenReturn(types);
    when(dataSet.iterator()).thenReturn(iterator);
    when(iterator.getColumnTypeList()).thenReturn(types);
    when(iterator.next()).thenAnswer(invocation -> row.incrementAndGet() < rows.length);
    when(iterator.getString(anyInt()))
        .thenAnswer(
            invocation -> {
              Object value = rows[row.get()][(Integer) invocation.getArgument(0) - 1];
              return value == null ? null : value.toString();
            });
    when(iterator.getLong(anyInt()))
        .thenAnswer(
            invocation ->
                ((Number) rows[row.get()][(Integer) invocation.getArgument(0) - 1]).longValue());
    when(iterator.isNull(anyInt()))
        .thenAnswer(invocation -> rows[row.get()][(Integer) invocation.getArgument(0) - 1] == null);
    return dataSet;
  }
}
