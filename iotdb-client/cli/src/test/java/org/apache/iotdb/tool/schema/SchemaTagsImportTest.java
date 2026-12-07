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

package org.apache.iotdb.tool.schema;

import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.session.pool.SessionPool;
import org.apache.iotdb.tool.common.Constants;
import org.apache.iotdb.tool.common.OptionsUtil;
import org.apache.iotdb.tool.data.ImportDataScanTool;

import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVPrinter;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.external.commons.collections4.CollectionUtils;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/** Checks that the import passes the parsed tags and attributes on to the client API. */
public class SchemaTagsImportTest {

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @After
  public void reset() {
    ImportSchemaTree.sessionPool = null;
    ImportSchemaTree.aligned = false;
    ImportSchemaTree.batchPointSize = Constants.BATCH_POINT_SIZE;
    ImportSchemaTree.failedFileDirectory = null;
    AbstractSchemaTool.connectionFailed = false;
  }

  /**
   * A legacy header missing a column used to pass the check and then read index -1 from the CSV
   * record, so the file failed with an index exception instead of the header message.
   */
  @Test
  public void legacyHeaderWithAMissingColumnIsRejected() {
    assertFalse(
        ImportSchemaTree.checkHeader(Arrays.asList("Timeseries", "Alias", "DataType", "Encoding")));
  }

  @Test
  public void legacyHeaderWithAnUnknownColumnIsRejected() {
    assertFalse(
        ImportSchemaTree.checkHeader(
            Arrays.asList(
                "Timeseries", "Alias", "DataType", "Encoding", "Compression", "Database")));
  }

  @Test
  public void legacyHeaderIsAcceptedInAnyColumnOrder() {
    List<String> reversed = new ArrayList<>(Constants.HEAD_COLUMNS);
    Collections.reverse(reversed);
    assertTrue(ImportSchemaTree.checkHeader(reversed));
  }

  @Test
  public void legacyFileWithAMissingColumnIsSkippedInsteadOfFailing() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    File csv = temporaryFolder.newFile("broken-header.csv");
    Files.write(
        csv.toPath(),
        ("Timeseries,Alias,DataType,Encoding\n" + "root.sg.d.s1,,INT64,TS_2DIFF\n")
            .getBytes(StandardCharsets.UTF_8));

    new ImportSchemaTree().importSchemaFromCsvFile(csv);

    verify(pool, never())
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
    assertFalse(AbstractSchemaTool.connectionFailed);
  }

  @Test
  public void alignedOptionIsAcceptedByTheImportSchemaCli() throws Exception {
    for (String option : Arrays.asList("-aligned", "--use_aligned")) {
      CommandLine commandLine =
          new DefaultParser()
              .parse(
                  OptionsUtil.createImportSchemaOptions(),
                  new String[] {"-s", "schema.csv", option, "true"});
      assertEquals("true", commandLine.getOptionValue(Constants.ALIGNED_ARGS));
    }
  }

  @Test
  public void legacyFileKeepsTheLegacyCreateCall() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;

    runImport(
        "Timeseries,Alias,DataType,Encoding,Compression\n"
            + "root.sg.d.s1,,INT64,TS_2DIFF,SNAPPY\n"
            + "root.sg.d.s2,aliasB,INT64,TS_2DIFF,SNAPPY\n");

    verify(pool)
        .createMultiTimeseries(
            Arrays.asList("root.sg.d.s1"),
            Arrays.asList(TSDataType.INT64),
            Arrays.asList(TSEncoding.TS_2DIFF),
            Arrays.asList(CompressionType.SNAPPY),
            null,
            null,
            null,
            null);
    verify(pool)
        .createMultiTimeseries(
            Arrays.asList("root.sg.d.s2"),
            Arrays.asList(TSDataType.INT64),
            Arrays.asList(TSEncoding.TS_2DIFF),
            Arrays.asList(CompressionType.SNAPPY),
            null,
            null,
            null,
            Arrays.asList("aliasB"));
  }

  @Test
  public void v2FilePassesTagsAndAttributesToCreateMultiTimeseries() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    Map<String, String> tags = new LinkedHashMap<>();
    tags.put("room", "101");
    tags.put("type", "sensor");
    Map<String, String> attributes = new LinkedHashMap<>();
    attributes.put("owner", "team a");

    runImport(
        Constants.HEAD_COLUMNS_V2.stream().collect(Collectors.joining(","))
            + "\nroot.sg.d.s1,,INT64,TS_2DIFF,SNAPPY,\""
            + AbstractSchemaTool.toJsonCell(tags).replace("\"", "\"\"")
            + "\",\""
            + AbstractSchemaTool.toJsonCell(attributes).replace("\"", "\"\"")
            + "\"\n"
            + "root.sg.d.s2,,INT64,TS_2DIFF,SNAPPY,,\n");

    verify(pool)
        .createMultiTimeseries(
            Arrays.asList("root.sg.d.s1", "root.sg.d.s2"),
            Arrays.asList(TSDataType.INT64, TSDataType.INT64),
            Arrays.asList(TSEncoding.TS_2DIFF, TSEncoding.TS_2DIFF),
            Arrays.asList(CompressionType.SNAPPY, CompressionType.SNAPPY),
            null,
            Arrays.asList(new LinkedHashMap<>(tags), null),
            Arrays.asList(new LinkedHashMap<>(attributes), null),
            null);
  }

  @Test
  public void v2AlignedFilePassesTagsAndAttributesToCreateAlignedTimeseries() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    ImportSchemaTree.aligned = true;
    Map<String, String> tags = new LinkedHashMap<>();
    tags.put("room", "101");
    Map<String, String> attributes = new LinkedHashMap<>();
    attributes.put("owner", "team a");
    // the aligned writer empties its lists in a finally block, so snapshot the arguments
    List<Object> alignedCall = new ArrayList<>();
    doAnswer(
            call -> {
              for (Object argument : call.getArguments()) {
                alignedCall.add(
                    argument instanceof List ? new ArrayList<>((List<?>) argument) : argument);
              }
              return null;
            })
        .when(pool)
        .createAlignedTimeseries(any(), any(), any(), any(), any(), any(), any(), any());

    runImport(
        Constants.HEAD_COLUMNS_V2.stream().collect(Collectors.joining(","))
            + "\nroot.sg.d.s1,,INT64,TS_2DIFF,SNAPPY,\""
            + AbstractSchemaTool.toJsonCell(tags).replace("\"", "\"\"")
            + "\",\""
            + AbstractSchemaTool.toJsonCell(attributes).replace("\"", "\"\"")
            + "\"\n");

    assertEquals(
        Arrays.asList(
            "root.sg.d",
            Arrays.asList("s1"),
            Arrays.asList(TSDataType.INT64),
            Arrays.asList(TSEncoding.TS_2DIFF),
            Arrays.asList(CompressionType.SNAPPY),
            Arrays.asList((String) null),
            Arrays.asList(new LinkedHashMap<>(tags)),
            Arrays.asList(new LinkedHashMap<>(attributes))),
        alignedCall);
    verify(pool, never())
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
  }

  @Test
  public void alignedRowsKeepAliasesAndMetadataPairedAcrossDevices() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    ImportSchemaTree.aligned = true;
    List<List<Object>> calls = new ArrayList<>();
    doAnswer(
            call -> {
              List<Object> snapshot = new ArrayList<>();
              for (Object argument : call.getArguments()) {
                snapshot.add(
                    argument instanceof List ? new ArrayList<>((List<?>) argument) : argument);
              }
              calls.add(snapshot);
              return null;
            })
        .when(pool)
        .createAlignedTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
    // A row without metadata omits both metadata parameters, so the shorter overload is used.
    doAnswer(
            call -> {
              List<Object> snapshot = new ArrayList<>();
              for (Object argument : call.getArguments()) {
                snapshot.add(
                    argument instanceof List ? new ArrayList<>((List<?>) argument) : argument);
              }
              calls.add(snapshot);
              return null;
            })
        .when(pool)
        .createAlignedTimeseries(any(), any(), any(), any(), any(), any());

    runImport(
        String.join(",", Constants.HEAD_COLUMNS_V2)
            + "\nroot.sg.d.s1,alias1,INT64,TS_2DIFF,SNAPPY,\"{\"\"k\"\":\"\"v1\"\"}\",\n"
            + "root.sg.d.s2,,TEXT,PLAIN,LZ4,,\"{\"\"k\"\":\"\"v2\"\"}\"\n"
            + "root.sg.other.`s.3`,alias3,BOOLEAN,PLAIN,GZIP,,\n");

    assertEquals(
        Arrays.asList(
            Arrays.asList(
                "root.sg.d",
                Collections.singletonList("s1"),
                Collections.singletonList(TSDataType.INT64),
                Collections.singletonList(TSEncoding.TS_2DIFF),
                Collections.singletonList(CompressionType.SNAPPY),
                Collections.singletonList("alias1"),
                Collections.singletonList(Collections.singletonMap("k", "v1")),
                Collections.singletonList(null)),
            Arrays.asList(
                "root.sg.d",
                Collections.singletonList("s2"),
                Collections.singletonList(TSDataType.TEXT),
                Collections.singletonList(TSEncoding.PLAIN),
                Collections.singletonList(CompressionType.LZ4),
                Collections.singletonList(null),
                Collections.singletonList(null),
                Collections.singletonList(Collections.singletonMap("k", "v2"))),
            Arrays.asList(
                "root.sg.other",
                Collections.singletonList("`s.3`"),
                Collections.singletonList(TSDataType.BOOLEAN),
                Collections.singletonList(TSEncoding.PLAIN),
                Collections.singletonList(CompressionType.GZIP),
                Collections.singletonList("alias3"))),
        calls);
    verify(pool, never())
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
  }

  @Test
  public void legacyAlignedImportKeepsTheLegacyApi() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    ImportSchemaTree.aligned = true;
    // Snapshot mutable arguments before the writer clears them.
    List<Object> callArguments = new ArrayList<>();
    doAnswer(
            call -> {
              for (Object argument : call.getArguments()) {
                callArguments.add(
                    argument instanceof List ? new ArrayList<>((List<?>) argument) : argument);
              }
              return null;
            })
        .when(pool)
        .createAlignedTimeseries(any(), any(), any(), any(), any(), any());

    runImport(
        "Timeseries,Alias,DataType,Encoding,Compression\n"
            + "root.sg.d.s1,alias1,INT64,TS_2DIFF,SNAPPY\n");

    assertEquals(
        Arrays.asList(
            "root.sg.d",
            Collections.singletonList("s1"),
            Collections.singletonList(TSDataType.INT64),
            Collections.singletonList(TSEncoding.TS_2DIFF),
            Collections.singletonList(CompressionType.SNAPPY),
            Collections.singletonList("alias1")),
        callArguments);
    verify(pool, never())
        .createAlignedTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
    verify(pool, never())
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
  }

  @Test
  public void invalidMetadataDoesNotPoisonTheBatchAndIsWrittenToFailedFile() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    File csv = temporaryFolder.newFile("invalid-metadata.csv");
    List<List<String>> invalidRecords = new ArrayList<>();
    try (CSVPrinter printer = CSVFormat.DEFAULT.print(csv.toPath(), StandardCharsets.UTF_8)) {
      printer.printRecord(Constants.HEAD_COLUMNS_V2);
      printer.printRecord("root.sg.d.valid1", "", "INT64", "TS_2DIFF", "SNAPPY", "", "");
      for (String invalidValue : Arrays.asList("null", "101", "true", "[]", "{}")) {
        for (int column = 5; column <= 6; column++) {
          List<String> row =
              new ArrayList<>(
                  Arrays.asList(
                      "root.sg.d.invalid" + invalidRecords.size(),
                      "",
                      "INT64",
                      "TS_2DIFF",
                      "SNAPPY",
                      "",
                      ""));
          row.set(column, "{\"room\":" + invalidValue + "}");
          invalidRecords.add(row);
          printer.printRecord(row);
        }
      }
      printer.printRecord("root.sg.d.valid2", "", "TEXT", "PLAIN", "LZ4", "", "");
    }
    runImportCsv(csv);

    verify(pool, times(1))
        .createMultiTimeseries(
            Arrays.asList("root.sg.d.valid1", "root.sg.d.valid2"),
            Arrays.asList(TSDataType.INT64, TSDataType.TEXT),
            Arrays.asList(TSEncoding.TS_2DIFF, TSEncoding.PLAIN),
            Arrays.asList(CompressionType.SNAPPY, CompressionType.LZ4),
            null,
            Arrays.asList(null, null),
            Arrays.asList(null, null),
            null);
    List<List<String>> failedRows = readRows(singleFailedFile(temporaryFolder.getRoot()));
    assertEquals(Constants.HEAD_COLUMNS_V2, failedRows.get(0));
    assertEquals(invalidRecords, failedRows.subList(1, failedRows.size()));
  }

  @Test
  public void v2HeaderWithoutAllColumnsCreatesNothing() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    assertFalse(
        ImportSchemaTree.checkHeader(
            Arrays.asList("Timeseries", "Alias", "DataType", "Encoding", "Compression", "Tags")));

    verify(pool, never())
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
  }

  @Test
  public void brokenJsonCellSkipsTheRecord() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;

    runImport(
        Constants.HEAD_COLUMNS_V2.stream().collect(Collectors.joining(","))
            + "\nroot.sg.d.s1,,INT64,TS_2DIFF,SNAPPY,\"{not json}\",\n");

    verify(pool, never())
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
  }

  /**
   * Guards the batch-flush boundary: every aliased list must be emptied together, otherwise the
   * next batch pairs the aliases still buffered with the wrong paths.
   */
  @Test
  public void batchedAliasedRecordsKeepAliasTagsAndPathsPaired() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    ImportSchemaTree.batchPointSize = 2;
    List<List<List<?>>> calls = new ArrayList<>();
    doAnswer(
            call -> {
              List<List<?>> snapshot = new ArrayList<>();
              for (int i = 0; i < call.getArguments().length; i++) {
                List<?> argument = call.getArgument(i);
                snapshot.add(argument == null ? null : new ArrayList<>(argument));
              }
              calls.add(snapshot);
              return null;
            })
        .when(pool)
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());

    File csv = temporaryFolder.newFile("batch.csv");
    AbstractSchemaTool.CSVPrinterWrapper printer =
        new AbstractSchemaTool.CSVPrinterWrapper(csv.getAbsolutePath());
    printer.printRecord(Constants.HEAD_COLUMNS_V2);
    for (int i = 1; i <= 5; i++) {
      printer.print("root.sg.d.s" + i);
      printer.print("alias" + i);
      printer.print("INT64");
      printer.print("TS_2DIFF");
      printer.print("SNAPPY");
      printer.print(AbstractSchemaTool.toJsonCell(Collections.singletonMap("k", "v" + i)));
      printer.print("");
      printer.println();
    }
    printer.close();
    runImportCsv(csv);

    // 3 flushes with batchPointSize 2: [s1,s2], [s3,s4], [s5]
    assertEquals(3, calls.size());
    List<String> sentPaths = new ArrayList<>();
    for (List<List<?>> call : calls) {
      List<?> paths = call.get(0);
      List<?> dataTypes = call.get(1);
      List<?> encodings = call.get(2);
      List<?> compressors = call.get(3);
      List<?> tags = call.get(5);
      List<?> attributes = call.get(6);
      List<?> measurementAlias = call.get(7);
      assertTrue(CollectionUtils.isNotEmpty(paths));
      // every list that is indexed by the path position must have the same length
      for (List<?> parallel :
          Arrays.asList(dataTypes, encodings, compressors, tags, attributes, measurementAlias)) {
        assertEquals("lists must stay positionally aligned", paths.size(), parallel.size());
      }
      for (int i = 0; i < paths.size(); i++) {
        String path = (String) paths.get(i);
        String seq = path.substring(path.length() - 1);
        sentPaths.add(path);
        // s<n> must travel with alias<n> and with the tag built from the same n
        assertEquals(path, "alias" + seq, measurementAlias.get(i));
        assertEquals("v" + seq, ((Map<?, ?>) tags.get(i)).get("k"));
      }
    }
    assertEquals(
        Arrays.asList(
            "root.sg.d.s1", "root.sg.d.s2", "root.sg.d.s3", "root.sg.d.s4", "root.sg.d.s5"),
        sentPaths);
  }

  @Test
  public void metadataCellsMustBeStrictJsonObjects() {
    assertThrows(
        IllegalArgumentException.class,
        () -> AbstractSchemaTool.parseJsonCell("[[\"room\",\"101\"]]"));
    assertThrows(
        IllegalArgumentException.class, () -> AbstractSchemaTool.parseJsonCell("{\"room\":yes}"));
    assertThrows(
        IllegalArgumentException.class, () -> AbstractSchemaTool.parseJsonCell("{\"room\":101}"));
    assertThrows(
        IllegalArgumentException.class,
        () -> AbstractSchemaTool.parseJsonCell("{\"room\":\"101\"} tail"));
    assertEquals(
        Collections.singletonMap("room", "101"),
        AbstractSchemaTool.parseJsonCell("{\"room\":\"101\"}"));
    assertNull(AbstractSchemaTool.parseJsonCell(""));
    assertNull(AbstractSchemaTool.parseJsonCell("null"));
  }

  @Test
  public void duplicateKeyInMetadataCellIsRejected() {
    IllegalArgumentException error =
        assertThrows(
            IllegalArgumentException.class,
            () -> AbstractSchemaTool.parseJsonCell("{\"a\":\"1\",\"a\":\"2\"}"));
    assertTrue(error.getMessage(), error.getMessage().contains("a"));
  }

  @Test
  public void paddedHeaderNamesAreStillImportedAsV2() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    Map<String, String> tags = new LinkedHashMap<>();
    tags.put("room", "101");

    runImport(
        " Tags , Attributes ,Timeseries,Alias,DataType,Encoding,Compression\n"
            + "\""
            + AbstractSchemaTool.toJsonCell(tags).replace("\"", "\"\"")
            + "\",,root.sg.d.s1,,INT64,TS_2DIFF,SNAPPY\n");

    verify(pool)
        .createMultiTimeseries(
            Arrays.asList("root.sg.d.s1"),
            Arrays.asList(TSDataType.INT64),
            Arrays.asList(TSEncoding.TS_2DIFF),
            Arrays.asList(CompressionType.SNAPPY),
            null,
            Arrays.asList(new LinkedHashMap<>(tags)),
            Arrays.asList((Map<String, String>) null),
            null);
  }

  @Test
  public void alignedRowsWithoutMetadataOmitTheMetadataParameters() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    ImportSchemaTree.aligned = true;
    List<List<Object>> calls = new ArrayList<>();
    doAnswer(
            call -> {
              List<Object> snapshot = new ArrayList<>();
              for (Object argument : call.getArguments()) {
                snapshot.add(
                    argument instanceof List ? new ArrayList<>((List<?>) argument) : argument);
              }
              calls.add(snapshot);
              return null;
            })
        .when(pool)
        .createAlignedTimeseries(any(), any(), any(), any(), any(), any());

    runImport(
        Constants.HEAD_COLUMNS_V2.stream().collect(Collectors.joining(","))
            + "\nroot.sg.d.s1,,INT64,TS_2DIFF,SNAPPY,,\n");

    assertEquals(1, calls.size());
    assertEquals("both metadata parameters must be omitted: " + calls, 6, calls.get(0).size());
    assertEquals(
        Arrays.asList(
            "root.sg.d",
            Collections.singletonList("s1"),
            Arrays.asList(TSDataType.INT64),
            Arrays.asList(TSEncoding.TS_2DIFF),
            Arrays.asList(CompressionType.SNAPPY),
            Arrays.asList((String) null)),
        calls.get(0));
  }

  @Test
  public void rejectedAliasedBatchIsRecordedWithItsAliasAndMetadata() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    ImportSchemaTree.batchPointSize = 2;
    doThrow(new StatementExecutionException("rejected"))
        .when(pool)
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());

    assertThrows(
        IllegalStateException.class,
        () ->
            runImport(
                Constants.HEAD_COLUMNS_V2.stream().collect(Collectors.joining(","))
                    + "\nroot.sg.d.s1,a1,INT64,TS_2DIFF,SNAPPY,,\n"
                    + "root.sg.d.s2,a2,INT64,TS_2DIFF,SNAPPY,,\n"));

    String failed = readFailedFile();
    assertTrue(failed, failed.contains("root.sg.d.s1"));
    assertTrue(failed, failed.contains("root.sg.d.s2"));
    assertTrue("the alias must be kept for a retry: " + failed, failed.contains("a1"));
    assertTrue("the alias must be kept for a retry: " + failed, failed.contains("a2"));
  }

  @Test
  public void exhaustedConnectionRetriesFailTheImportAndKeepTheRow() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    doThrow(new IoTDBConnectionException(new IllegalStateException("down")))
        .when(pool)
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());

    IllegalStateException error =
        assertThrows(
            IllegalStateException.class,
            () ->
                runImport(
                    Constants.HEAD_COLUMNS_V2.stream().collect(Collectors.joining(","))
                        + "\nroot.sg.d.s1,,INT64,TS_2DIFF,SNAPPY,,\n"));

    assertTrue(error.getMessage(), error.getMessage().contains("could not be re-established"));
    String failed = readFailedFile();
    assertTrue(failed, failed.contains("root.sg.d.s1"));
  }

  @Test
  public void exhaustedAlignedConnectionRetriesFailTheImportAndKeepTheRow() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    ImportSchemaTree.aligned = true;
    Map<String, String> tags = new LinkedHashMap<>();
    tags.put("room", "101");
    doThrow(new IoTDBConnectionException(new IllegalStateException("down")))
        .when(pool)
        .createAlignedTimeseries(any(), any(), any(), any(), any(), any(), any(), any());

    IllegalStateException error =
        assertThrows(
            IllegalStateException.class,
            () ->
                runImport(
                    Constants.HEAD_COLUMNS_V2.stream().collect(Collectors.joining(","))
                        + "\nroot.sg.d.s1,,INT64,TS_2DIFF,SNAPPY,\""
                        + AbstractSchemaTool.toJsonCell(tags).replace("\"", "\"\"")
                        + "\",\n"));

    assertTrue(error.getMessage(), error.getMessage().contains("could not be re-established"));
    String failed = readFailedFile();
    assertTrue(failed, failed.contains("root.sg.d.s1"));
  }

  /**
   * The exhausted retry must survive the per-file handler: {@code run()} swallows every exception,
   * so the flag is the only way the entry point learns that it has to exit non-zero.
   */
  @Test
  public void exhaustedConnectionRetriesMarkTheImportAsFailed() throws Exception {
    for (boolean useAligned : new boolean[] {false, true}) {
      AbstractSchemaTool.connectionFailed = false;
      ImportSchemaTree.aligned = useAligned;
      SessionPool pool = mock(SessionPool.class);
      ImportSchemaTree.sessionPool = pool;
      IoTDBConnectionException down =
          new IoTDBConnectionException(new IllegalStateException("down"));
      doThrow(down)
          .when(pool)
          .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
      doThrow(down)
          .when(pool)
          .createAlignedTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
      doThrow(down).when(pool).createAlignedTimeseries(any(), any(), any(), any(), any(), any());

      File directory = temporaryFolder.newFolder("exhausted_" + useAligned);
      File csv = new File(directory, "schema.csv");
      Files.write(
          csv.toPath(),
          (Constants.HEAD_COLUMNS_V2.stream().collect(Collectors.joining(","))
                  + "\nroot.sg.d.s1,,INT64,TS_2DIFF,SNAPPY,,\n")
              .getBytes(StandardCharsets.UTF_8));
      ImportSchemaTree.failedFileDirectory = directory.getAbsolutePath() + File.separator;

      new ImportSchemaTree().importSchemaFromCsvFile(csv);

      assertTrue("aligned=" + useAligned, AbstractSchemaTool.connectionFailed);
      File[] failedFiles = directory.listFiles((dir, name) -> name.startsWith("schema.failed_"));
      assertTrue("aligned=" + useAligned, failedFiles != null && failedFiles.length == 1);
      String failed =
          new String(Files.readAllBytes(failedFiles[0].toPath()), StandardCharsets.UTF_8);
      assertTrue(failed, failed.contains("root.sg.d.s1"));
    }
  }

  @Test
  public void successfulImportDoesNotMarkTheImportAsFailed() throws Exception {
    ImportSchemaTree.sessionPool = mock(SessionPool.class);
    File directory = temporaryFolder.newFolder("ok");
    File csv = new File(directory, "schema.csv");
    Files.write(
        csv.toPath(),
        (Constants.HEAD_COLUMNS_V2.stream().collect(Collectors.joining(","))
                + "\nroot.sg.d.s1,,INT64,TS_2DIFF,SNAPPY,,\n")
            .getBytes(StandardCharsets.UTF_8));
    ImportSchemaTree.failedFileDirectory = directory.getAbsolutePath() + File.separator;

    new ImportSchemaTree().importSchemaFromCsvFile(csv);

    assertFalse(AbstractSchemaTool.connectionFailed);
  }

  /**
   * A failed file keeps one column layout for every row: the rows rejected by the CSV validation
   * used to follow the source header while the rows rejected by the RPC were written in
   * Tags,Attributes order, so restoring the header of the failed file swapped the two columns.
   */
  @Test
  public void failedFileUsesOneColumnOrderForValidationAndRpcRejections() throws Exception {
    String sourceHeader = "Timeseries,Alias,DataType,Encoding,Compression,Attributes,Tags";
    // Spacing a re-serialization would drop, so the cells prove that the rejected text is kept.
    String invalidTagsCell = "{\"room\": \"101\"}";
    String invalidAttributesCell = "{\"owner\": \"team-a\"}";
    Map<String, String> rejectedTags = new LinkedHashMap<>();
    rejectedTags.put("room", "102");
    Map<String, String> rejectedAttributes = new LinkedHashMap<>();
    rejectedAttributes.put("owner", "team-b");
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    doThrow(new StatementExecutionException("rejected"))
        .when(pool)
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());

    assertThrows(
        IllegalStateException.class,
        () ->
            runImport(
                sourceHeader
                    + "\nroot.sg.d.invalid,,NOPE,TS_2DIFF,SNAPPY,\""
                    + invalidAttributesCell.replace("\"", "\"\"")
                    + "\",\""
                    + invalidTagsCell.replace("\"", "\"\"")
                    + "\"\nroot.sg.d.rejected,,INT64,TS_2DIFF,SNAPPY,\""
                    + AbstractSchemaTool.toJsonCell(rejectedAttributes).replace("\"", "\"\"")
                    + "\",\""
                    + AbstractSchemaTool.toJsonCell(rejectedTags).replace("\"", "\"\"")
                    + "\"\n"));

    File failedFile = singleFailedFile(temporaryFolder.getRoot());
    List<List<String>> rows = readRows(failedFile);
    assertEquals(
        "the first line of the failed file must be the header its rows follow",
        Arrays.asList(sourceHeader.split(",")),
        rows.get(0));
    assertEquals(3, rows.size());
    for (List<String> row : rows) {
      assertEquals(row.toString(), 7, row.size());
    }
    assertEquals("root.sg.d.invalid", rows.get(1).get(0));
    assertEquals(
        "a rejected JSON cell must be retried verbatim", invalidAttributesCell, rows.get(1).get(5));
    assertEquals(invalidTagsCell, rows.get(1).get(6));
    assertEquals("root.sg.d.rejected", rows.get(2).get(0));
    assertEquals(AbstractSchemaTool.toJsonCell(rejectedAttributes), rows.get(2).get(5));
    assertEquals(AbstractSchemaTool.toJsonCell(rejectedTags), rows.get(2).get(6));

    // The generated file must be importable under the name the tool gave it.
    File retryDirectory = temporaryFolder.newFolder("retry");
    SessionPool retryPool = mock(SessionPool.class);
    List<List<Object>> createdCalls = new ArrayList<>();
    doAnswer(
            call -> {
              List<Object> snapshot = new ArrayList<>();
              for (Object argument : call.getArguments()) {
                snapshot.add(
                    argument instanceof List ? new ArrayList<>((List<?>) argument) : argument);
              }
              createdCalls.add(snapshot);
              return null;
            })
        .when(retryPool)
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
    ImportSchemaTree.sessionPool = retryPool;
    ImportSchemaTree.failedFileDirectory = retryDirectory.getAbsolutePath() + File.separator;
    new ImportSchemaTree().importSchemaFromCsvFile(failedFile);

    assertEquals(1, createdCalls.size());
    assertEquals(
        "the owner attribute must come back as an attribute: " + createdCalls,
        Arrays.asList(rejectedAttributes),
        createdCalls.get(0).get(6));
    assertEquals(
        "the room tag must come back as a tag: " + createdCalls,
        Arrays.asList(rejectedTags),
        createdCalls.get(0).get(5));
  }

  /**
   * An exhausted retry must keep the whole row: the failed file used to hold the path only, so
   * importing it under the seven-column header failed with an index out of bounds.
   */
  @Test
  public void exhaustedAlignedConnectionRetriesKeepTheWholeRow() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    ImportSchemaTree.aligned = true;
    Map<String, String> tags = new LinkedHashMap<>();
    tags.put("room", "101");
    Map<String, String> attributes = new LinkedHashMap<>();
    attributes.put("owner", "team-a");
    doThrow(new IoTDBConnectionException(new IllegalStateException("down")))
        .when(pool)
        .createAlignedTimeseries(any(), any(), any(), any(), any(), any(), any(), any());

    assertThrows(
        IllegalStateException.class,
        () ->
            runImport(
                String.join(",", Constants.HEAD_COLUMNS_V2)
                    + "\nroot.sg.d.s1,alias1,INT64,TS_2DIFF,SNAPPY,\""
                    + AbstractSchemaTool.toJsonCell(tags).replace("\"", "\"\"")
                    + "\",\""
                    + AbstractSchemaTool.toJsonCell(attributes).replace("\"", "\"\"")
                    + "\"\n"));

    File failedFile = singleFailedFile(temporaryFolder.getRoot());
    List<List<String>> rows = readRows(failedFile);
    assertEquals(Constants.HEAD_COLUMNS_V2, rows.get(0));
    assertEquals(2, rows.size());
    assertEquals(
        Arrays.asList(
            "root.sg.d.s1",
            "alias1",
            "INT64",
            "TS_2DIFF",
            "SNAPPY",
            AbstractSchemaTool.toJsonCell(tags),
            AbstractSchemaTool.toJsonCell(attributes)),
        rows.get(1));

    // Re-importing the generated file must create the series with the whole row.
    SessionPool retryPool = mock(SessionPool.class);
    List<List<Object>> createdCalls = new ArrayList<>();
    doAnswer(
            call -> {
              List<Object> snapshot = new ArrayList<>();
              for (Object argument : call.getArguments()) {
                snapshot.add(
                    argument instanceof List ? new ArrayList<>((List<?>) argument) : argument);
              }
              createdCalls.add(snapshot);
              return null;
            })
        .when(retryPool)
        .createAlignedTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
    ImportSchemaTree.sessionPool = retryPool;
    ImportSchemaTree.failedFileDirectory =
        temporaryFolder.newFolder("retry").getAbsolutePath() + File.separator;
    new ImportSchemaTree().importSchemaFromCsvFile(failedFile);

    assertEquals(1, createdCalls.size());
    assertEquals("root.sg.d", createdCalls.get(0).get(0));
    assertEquals(Arrays.asList("s1"), createdCalls.get(0).get(1));
    assertEquals(Arrays.asList(TSDataType.INT64), createdCalls.get(0).get(2));
    assertEquals(Arrays.asList(TSEncoding.TS_2DIFF), createdCalls.get(0).get(3));
    assertEquals(Arrays.asList(CompressionType.SNAPPY), createdCalls.get(0).get(4));
    assertEquals(Arrays.asList("alias1"), createdCalls.get(0).get(5));
    assertEquals(Arrays.asList(tags), createdCalls.get(0).get(6));
    assertEquals(Arrays.asList(attributes), createdCalls.get(0).get(7));
  }

  /**
   * A create the server rejects must not terminate the JVM: the rejected row is kept for a retry,
   * the remaining records are still imported, and the entry point exits non-zero.
   */
  @Test
  public void serverRejectedAlignedRowIsRecordedAndTheRestIsStillImported() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    ImportSchemaTree.aligned = true;
    List<String> createdPaths = new ArrayList<>();
    doAnswer(
            call -> {
              List<?> aliases = call.getArgument(5);
              if (aliases != null && aliases.contains("bad.alias")) {
                throw new StatementExecutionException("alias bad.alias is invalid");
              }
              createdPaths.add(call.getArgument(0) + "." + ((List<?>) call.getArgument(1)).get(0));
              return null;
            })
        .when(pool)
        .createAlignedTimeseries(any(), any(), any(), any(), any(), any());
    File directory = temporaryFolder.newFolder("aligned-rejected");
    File csv = new File(directory, "schema.csv");
    Files.write(
        csv.toPath(),
        (String.join(",", Constants.HEAD_COLUMNS_V2)
                + "\nroot.sg.d.badmetadata,,NOPE,TS_2DIFF,SNAPPY,,"
                + "\nroot.sg.d.s1,,INT64,TS_2DIFF,SNAPPY,,"
                + "\nroot.sg.d.s2,bad.alias,INT64,TS_2DIFF,SNAPPY,,"
                + "\nroot.sg.d.s3,,INT64,TS_2DIFF,SNAPPY,,\n")
            .getBytes(StandardCharsets.UTF_8));
    ImportSchemaTree.failedFileDirectory = directory.getAbsolutePath() + File.separator;

    new ImportSchemaTree().importSchemaFromCsvFile(csv);

    assertTrue("the server rejection must fail the command", AbstractSchemaTool.connectionFailed);
    assertEquals(Arrays.asList("root.sg.d.s1", "root.sg.d.s3"), createdPaths);
    List<List<String>> rows = readRows(singleFailedFile(directory));
    assertEquals(Constants.HEAD_COLUMNS_V2, rows.get(0));
    assertEquals(3, rows.size());
    assertEquals("root.sg.d.badmetadata", rows.get(1).get(0));
    assertEquals("NOPE", rows.get(1).get(2));
    assertEquals("root.sg.d.s2", rows.get(2).get(0));
    assertEquals("bad.alias", rows.get(2).get(1));
  }

  /** A legacy file keeps failing into a five-column file, only its header line is new. */
  @Test
  public void legacyFileFailsIntoAFiveColumnFileWithItsOwnHeader() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;

    runImport(
        "Timeseries,Alias,DataType,Encoding,Compression\n"
            + "root.sg.d.s1,aliasA,NOPE,TS_2DIFF,SNAPPY\n");

    List<List<String>> rows = readRows(singleFailedFile(temporaryFolder.getRoot()));
    assertEquals(Constants.HEAD_COLUMNS, rows.get(0));
    assertEquals(2, rows.size());
    assertEquals(
        Arrays.asList("root.sg.d.s1", "aliasA", "NOPE", "TS_2DIFF", "SNAPPY"), rows.get(1));
    verify(pool, never())
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
  }

  /**
   * A failed file of a five-column source is read back with the legacy dialect, so it must be
   * written with it: RFC4180 quoting around a path that carries an escaped comma would shift the
   * cells that follow it when the file is imported again.
   */
  @Test
  public void legacyFailedFileKeepsItsEscapedCommaAndCanBeImportedAgain() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    doThrow(new IoTDBConnectionException(new IllegalStateException("down")))
        .when(pool)
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());

    assertThrows(
        IllegalStateException.class,
        () ->
            runImport(
                "Timeseries,Alias,DataType,Encoding,Compression\n"
                    + "root.sg.d.sensor\\,1,aliasA,INT64,TS_2DIFF,SNAPPY\n"));

    File failedFile = singleFailedFile(temporaryFolder.getRoot());
    assertTrue(
        "the failed file must be importable by name: " + failedFile,
        failedFile.getName().endsWith(".csv"));
    String content = new String(Files.readAllBytes(failedFile.toPath()), StandardCharsets.UTF_8);
    assertFalse("the legacy dialect does not quote: " + content, content.contains("\""));
    List<String> lines = Arrays.asList(content.split("\\n"));
    assertEquals("Timeseries,Alias,DataType,Encoding,Compression", lines.get(0));
    assertEquals(
        "the comma of the source must survive the retry: " + content,
        "`root.sg.d.sensor,1`,aliasA,INT64,TS_2DIFF,SNAPPY",
        lines.get(1));

    SessionPool retryPool = mock(SessionPool.class);
    List<List<Object>> createdCalls = new ArrayList<>();
    doAnswer(
            call -> {
              List<Object> snapshot = new ArrayList<>();
              for (Object argument : call.getArguments()) {
                snapshot.add(
                    argument instanceof List ? new ArrayList<>((List<?>) argument) : argument);
              }
              createdCalls.add(snapshot);
              return null;
            })
        .when(retryPool)
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
    ImportSchemaTree.sessionPool = retryPool;
    ImportSchemaTree.failedFileDirectory =
        temporaryFolder.newFolder("retry").getAbsolutePath() + File.separator;
    new ImportSchemaTree().importSchemaFromCsvFile(failedFile);

    assertEquals(1, createdCalls.size());
    assertEquals(Arrays.asList("root.sg.d.sensor,1"), createdCalls.get(0).get(0));
    assertEquals(Arrays.asList(TSDataType.INT64), createdCalls.get(0).get(1));
    assertEquals(Arrays.asList(TSEncoding.TS_2DIFF), createdCalls.get(0).get(2));
    assertEquals(Arrays.asList(CompressionType.SNAPPY), createdCalls.get(0).get(3));
    assertEquals(Arrays.asList("aliasA"), createdCalls.get(0).get(7));
  }

  /**
   * A legacy cell escapes a literal backtick, otherwise the reader would consume it as the quote
   * char of the CSV and hand a shorter alias to the server.
   */
  @Test
  public void legacyFailedFileKeepsTheBackticksOfADottedAlias() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    doThrow(new IoTDBConnectionException(new IllegalStateException("down")))
        .when(pool)
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());

    assertThrows(
        IllegalStateException.class,
        () ->
            runImport(
                "Timeseries,Alias,DataType,Encoding,Compression\n"
                    + "root.sg.d.s2,\\`alias.with.dot\\`,INT64,TS_2DIFF,SNAPPY\n"));

    File failedFile = singleFailedFile(temporaryFolder.getRoot());
    String content = new String(Files.readAllBytes(failedFile.toPath()), StandardCharsets.UTF_8);
    assertFalse("the legacy dialect quotes with a backtick: " + content, content.contains("\""));
    List<String> lines = Arrays.asList(content.split("\\n"));
    assertEquals("Timeseries,Alias,DataType,Encoding,Compression", lines.get(0));
    assertEquals(
        "the alias must keep its backticks: " + content,
        "root.sg.d.s2,`\\`alias.with.dot\\``,INT64,TS_2DIFF,SNAPPY",
        lines.get(1));

    SessionPool retryPool = mock(SessionPool.class);
    List<List<Object>> createdCalls = new ArrayList<>();
    doAnswer(
            call -> {
              List<Object> snapshot = new ArrayList<>();
              for (Object argument : call.getArguments()) {
                snapshot.add(
                    argument instanceof List ? new ArrayList<>((List<?>) argument) : argument);
              }
              createdCalls.add(snapshot);
              return null;
            })
        .when(retryPool)
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
    ImportSchemaTree.sessionPool = retryPool;
    ImportSchemaTree.failedFileDirectory =
        temporaryFolder.newFolder("retry").getAbsolutePath() + File.separator;
    new ImportSchemaTree().importSchemaFromCsvFile(failedFile);

    assertEquals(1, createdCalls.size());
    assertEquals(Arrays.asList("root.sg.d.s2"), createdCalls.get(0).get(0));
    assertEquals(
        "the alias must stay quoted, not be cut down to a dotted identifier",
        Arrays.asList("`alias.with.dot`"),
        createdCalls.get(0).get(7));
  }

  /** A retry chunk generated by an earlier run must never be replaced by a later import. */
  @Test
  public void generatedFailedFileNeverOverwritesAnExistingChunk() throws Exception {
    ImportSchemaTree.sessionPool = mock(SessionPool.class);
    String previous =
        "Timeseries,Alias,DataType,Encoding,Compression\n"
            + "root.sg.d.previous,aliasP,INT64,TS_2DIFF,SNAPPY\n";
    File existingChunk = temporaryFolder.newFile("schema.failed_0.csv");
    Files.write(existingChunk.toPath(), previous.getBytes(StandardCharsets.UTF_8));
    File csv = temporaryFolder.newFile("schema.csv");
    Files.write(
        csv.toPath(),
        ("Timeseries,Alias,DataType,Encoding,Compression\n"
                + "root.sg.d.rejected,aliasR,NOPE,TS_2DIFF,SNAPPY\n")
            .getBytes(StandardCharsets.UTF_8));

    runImportCsv(csv);

    assertEquals(
        "the chunk of a previous run must survive",
        previous,
        new String(Files.readAllBytes(existingChunk.toPath()), StandardCharsets.UTF_8));
    File nextChunk = new File(temporaryFolder.getRoot(), "schema.failed_1.csv");
    assertTrue("the rejected row must go to the next free chunk", nextChunk.isFile());
    List<List<String>> rows = readRows(nextChunk);
    assertEquals(2, rows.size());
    assertEquals("root.sg.d.rejected", rows.get(1).get(0));
    assertEquals("aliasR", rows.get(1).get(1));
  }

  /**
   * A directory scan must not import the chunks a previous run generated, while a failed file named
   * as the source is still imported, which is what makes a retry possible.
   */
  @Test
  public void directoryScanSkipsGeneratedChunksButAnExplicitFileIsStillImported() throws Exception {
    drainQueue();
    File directory = temporaryFolder.newFolder("scan");
    File source = new File(directory, "schema.csv");
    Files.write(
        source.toPath(),
        "Timeseries,Alias,DataType,Encoding,Compression\n".getBytes(StandardCharsets.UTF_8));
    File chunk = new File(directory, "schema.failed_0.csv");
    Files.write(
        chunk.toPath(),
        "Timeseries,Alias,DataType,Encoding,Compression\n".getBytes(StandardCharsets.UTF_8));

    ImportDataScanTool.setSourceFullPath(directory.getAbsolutePath());
    ImportSchemaTree.collectFilesToImport();
    assertEquals(
        "a directory scan must leave the generated chunks alone",
        Arrays.asList(source.getAbsolutePath()),
        drainQueue());

    ImportDataScanTool.setSourceFullPath(chunk.getAbsolutePath());
    ImportSchemaTree.collectFilesToImport();
    assertEquals(
        "a failed file named as the source must still be imported",
        Arrays.asList(chunk.getAbsolutePath()),
        drainQueue());
  }

  private static List<String> drainQueue() {
    List<String> paths = new ArrayList<>();
    String path;
    while ((path = ImportDataScanTool.pollFromQueue()) != null) {
      paths.add(path);
    }
    return paths;
  }

  /**
   * The chunk path must be reserved by creating the file, not by polling the file system: a poll
   * leaves a window in which two imports pick the same chunk and the second one truncates it.
   */
  @Test
  public void failedFileChunkPathIsReservedInsteadOfPolled() throws Exception {
    String base = temporaryFolder.getRoot().getAbsolutePath() + File.separator + "schema";
    AtomicInteger fileIndex = new AtomicInteger();

    Path first = ImportSchemaTree.reserveFailedFile(base, fileIndex);
    assertEquals(new File(base + ".failed_0.csv").toPath(), first);
    assertEquals("the reservation creates the chunk", 0L, Files.size(first));

    // The chunk exists before the second reservation is attempted, so the index has to advance.
    Path second = ImportSchemaTree.reserveFailedFile(base, fileIndex);
    assertEquals(new File(base + ".failed_1.csv").toPath(), second);
    assertTrue(Files.exists(first));

    // A chunk of an earlier run that this import did not create is skipped as well.
    Files.createFile(new File(base + ".failed_2.csv").toPath());
    Path third = ImportSchemaTree.reserveFailedFile(base, fileIndex);
    assertEquals(new File(base + ".failed_3.csv").toPath(), third);
  }

  /**
   * Two imports that share the failed-file directory write one rejected row each. The chunk paths
   * are reserved by creating them, so no row may be lost or truncated, however the workers
   * interleave.
   */
  @Test
  public void concurrentImportsNeverShareAFailedFileChunk() throws Exception {
    int writers = 4;
    for (int round = 0; round < 5; round++) {
      File failedDirectory = temporaryFolder.newFolder("concurrent-" + round);
      File sources = temporaryFolder.newFolder("sources-" + round);
      ImportSchemaTree.sessionPool = mock(SessionPool.class);
      ImportSchemaTree.failedFileDirectory = failedDirectory.getAbsolutePath() + File.separator;
      String sharedBase =
          ImportSchemaTree.failedFileBaseName(
              failedDirectory.getAbsolutePath() + File.separator + "schema.csv");
      List<File> csvFiles = new ArrayList<>();
      List<String> rejectedPaths = new ArrayList<>();
      for (int i = 0; i < writers; i++) {
        File csv = new File(sources, "source" + i + ".csv");
        String rejectedPath = "root.sg.d.r" + round + "_" + i;
        Files.write(
            csv.toPath(),
            ("Timeseries,Alias,DataType,Encoding,Compression\n"
                    + rejectedPath
                    + ",,NOPE,TS_2DIFF,SNAPPY\n")
                .getBytes(StandardCharsets.UTF_8));
        csvFiles.add(csv);
        rejectedPaths.add(rejectedPath);
      }

      CountDownLatch start = new CountDownLatch(1);
      List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
      List<Thread> threads = new ArrayList<>();
      for (File csv : csvFiles) {
        Thread thread =
            new Thread(
                () -> {
                  try {
                    start.await();
                    try (CSVParser parser = ImportSchemaTree.readCsvFile(csv.getAbsolutePath())) {
                      ImportSchemaTree.writeScheme(
                          csv.getName(), parser.getHeaderNames(), parser.stream(), sharedBase);
                    }
                  } catch (Throwable t) {
                    failures.add(t);
                  }
                });
        thread.start();
        threads.add(thread);
      }
      start.countDown();
      for (Thread thread : threads) {
        thread.join();
      }
      assertTrue("workers must not fail: " + failures, failures.isEmpty());

      File[] chunks = failedChunks(failedDirectory);
      assertEquals(
          "round " + round + " must keep one chunk per writer: " + Arrays.asList(chunks),
          writers,
          chunks.length);
      List<String> written = new ArrayList<>();
      for (File chunk : chunks) {
        List<List<String>> rows = readRows(chunk);
        assertEquals("every chunk holds its header and one row: " + chunk, 2, rows.size());
        assertEquals(Constants.HEAD_COLUMNS, rows.get(0));
        written.add(rows.get(1).get(0));
      }
      Collections.sort(written);
      List<String> expected = new ArrayList<>(rejectedPaths);
      Collections.sort(expected);
      assertEquals("no rejected row may be lost", expected, written);
    }
  }

  /**
   * The reported scenario: two source directories each holding a schema.csv with one rejected row,
   * one shared failed-file directory, imported by the workers the CLI starts.
   */
  @Test
  public void sourcesWithTheSameNameKeepTheirOwnChunkInASharedDirectory() throws Exception {
    drainQueue();
    File failedDirectory = temporaryFolder.newFolder("shared-failed");
    File parent = temporaryFolder.newFolder("shared-sources");
    List<String> rejectedPaths = new ArrayList<>();
    for (String subdirectory : Arrays.asList("a", "b")) {
      File directory = new File(parent, subdirectory);
      assertTrue(directory.mkdirs());
      String rejectedPath = "root.sg." + subdirectory + ".bad";
      rejectedPaths.add(rejectedPath);
      Files.write(
          new File(directory, "schema.csv").toPath(),
          ("Timeseries,Alias,DataType,Encoding,Compression\n"
                  + rejectedPath
                  + ",,NOPE,TS_2DIFF,SNAPPY\n")
              .getBytes(StandardCharsets.UTF_8));
    }
    ImportSchemaTree.sessionPool = mock(SessionPool.class);
    ImportSchemaTree.failedFileDirectory = failedDirectory.getAbsolutePath() + File.separator;
    ImportDataScanTool.setSourceFullPath(parent.getAbsolutePath());
    ImportSchemaTree.collectFilesToImport();

    CountDownLatch start = new CountDownLatch(1);
    List<Thread> workers = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      Thread worker =
          new Thread(
              () -> {
                try {
                  start.await();
                  new ImportSchemaTree().run();
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              });
      worker.start();
      workers.add(worker);
    }
    start.countDown();
    for (Thread worker : workers) {
      worker.join();
    }

    File[] chunks = failedChunks(failedDirectory);
    assertEquals(
        "each source must keep its own retry chunk: " + Arrays.asList(chunks), 2, chunks.length);
    List<String> written = new ArrayList<>();
    for (File chunk : chunks) {
      List<List<String>> rows = readRows(chunk);
      assertEquals(2, rows.size());
      written.add(rows.get(1).get(0));
    }
    Collections.sort(written);
    List<String> expected = new ArrayList<>(rejectedPaths);
    Collections.sort(expected);
    assertEquals(expected, written);
  }

  private static File[] failedChunks(File directory) {
    File[] chunks =
        directory.listFiles((dir, name) -> name.contains(".failed_") && name.endsWith(".csv"));
    assertTrue("failed chunks are expected in " + directory, chunks != null);
    return chunks;
  }

  /**
   * A batch the server rejects must fail the run like the aligned path does: the rows go into the
   * failed file, the remaining records of the file are still imported, and the exit status is an
   * error instead of a success.
   */
  @Test
  public void nonAlignedServerRejectionMarksTheImportAsFailedAndKeepsProcessing() throws Exception {
    SessionPool pool = mock(SessionPool.class);
    ImportSchemaTree.sessionPool = pool;
    ImportSchemaTree.batchPointSize = 1;
    List<String> createdPaths = new ArrayList<>();
    doAnswer(
            call -> {
              List<?> aliases = call.getArgument(7);
              if (aliases != null && aliases.contains("bad.alias")) {
                throw new StatementExecutionException("alias bad.alias is invalid");
              }
              for (Object path : (List<?>) call.getArgument(0)) {
                createdPaths.add(String.valueOf(path));
              }
              return null;
            })
        .when(pool)
        .createMultiTimeseries(any(), any(), any(), any(), any(), any(), any(), any());
    File directory = temporaryFolder.newFolder("non-aligned-rejected");
    File csv = new File(directory, "schema.csv");
    Files.write(
        csv.toPath(),
        (String.join(",", Constants.HEAD_COLUMNS_V2)
                + "\nroot.sg.d.s1,,INT64,TS_2DIFF,SNAPPY,,"
                + "\nroot.sg.d.bad,bad.alias,INT64,TS_2DIFF,SNAPPY,,"
                + "\nroot.sg.d.s2,,TEXT,PLAIN,LZ4,,\n")
            .getBytes(StandardCharsets.UTF_8));
    ImportSchemaTree.failedFileDirectory = directory.getAbsolutePath() + File.separator;

    new ImportSchemaTree().importSchemaFromCsvFile(csv);

    assertTrue("a server rejection must fail the command", AbstractSchemaTool.connectionFailed);
    assertEquals(
        "the records after the rejected batch are still created",
        Arrays.asList("root.sg.d.s1", "root.sg.d.s2"),
        createdPaths);
    List<List<String>> rows = readRows(singleFailedFile(directory));
    assertEquals(Constants.HEAD_COLUMNS_V2, rows.get(0));
    assertEquals(2, rows.size());
    assertEquals("root.sg.d.bad", rows.get(1).get(0));
    assertEquals("bad.alias", rows.get(1).get(1));
  }

  /** The single failed-record file the tool generated in the directory. */
  private File singleFailedFile(File directory) {
    File[] failedFiles =
        directory.listFiles((dir, name) -> name.contains(".failed_") && name.endsWith(".csv"));
    assertTrue(
        "exactly one failed-record file is expected in " + directory,
        failedFiles != null && failedFiles.length == 1);
    return failedFiles[0];
  }

  private static List<List<String>> readRows(File file) throws Exception {
    try (CSVParser parser = CSVParser.parse(file, StandardCharsets.UTF_8, CSVFormat.DEFAULT)) {
      return parser.getRecords().stream()
          .map(record -> record.stream().collect(Collectors.toList()))
          .collect(Collectors.toList());
    }
  }

  private String readFailedFile() throws Exception {
    return new String(
        Files.readAllBytes(singleFailedFile(temporaryFolder.getRoot()).toPath()),
        StandardCharsets.UTF_8);
  }

  private void runImport(String csvContent) throws Exception {
    File csv = temporaryFolder.newFile("schema_" + System.nanoTime() + ".csv");
    Files.write(csv.toPath(), csvContent.getBytes(StandardCharsets.UTF_8));
    runImportCsv(csv);
  }

  private void runImportCsv(File csv) throws Exception {
    String failedFileBase = ImportSchemaTree.failedFileBaseName(csv.getAbsolutePath());
    try (CSVParser parser = ImportSchemaTree.readCsvFile(csv.getAbsolutePath())) {
      List<String> headerNames = parser.getHeaderNames();
      assertTrue(ImportSchemaTree.checkHeader(headerNames));
      ImportSchemaTree.writeScheme(csv.getName(), headerNames, parser.stream(), failedFileBase);
    }
  }
}
