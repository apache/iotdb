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

import org.apache.iotdb.cli.i18n.CliMessages;
import org.apache.iotdb.cli.utils.IoTPrinter;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.session.Session;
import org.apache.iotdb.tool.common.Constants;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.Field;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.utils.Binary;
import org.junit.After;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Guards the lossless Tags / Attributes round trip of the tree model schema tools. */
public class SchemaTagsFidelityTest {

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @After
  public void resetExport() {
    ExportSchemaTree.session = null;
    ExportSchemaTree.ioTPrinter = new IoTPrinter(System.out);
    ExportSchemaTree.skippedRecordNum.reset();
    AbstractSchemaTool.targetDirectory = null;
    AbstractSchemaTool.targetFile = Constants.DUMP_FILE_NAME_DEFAULT;
  }

  @Test
  public void jsonCellSortsKeysAndKeepsPrintableCharactersReadable() {
    Map<String, String> tags = new LinkedHashMap<>();
    tags.put("type", "sensor");
    tags.put("room", "101");
    tags.put("a-b", "it's = <v> & w");

    assertEquals(
        "{\"a-b\":\"it's = <v> & w\",\"room\":\"101\",\"type\":\"sensor\"}",
        AbstractSchemaTool.toJsonCell(tags));
  }

  @Test
  public void jsonCellEscapesOnlyWhatJsonRequires() {
    Map<String, String> tags = new LinkedHashMap<>();
    tags.put("quote", "a\"b");
    tags.put("backslash", "a\\b");
    tags.put("tab", "a\tb");
    tags.put("newline", "a\nb");
    tags.put("comma", "a,b");
    tags.put("cjk", "中文😀");
    tags.put("backtick", "`x`");
    tags.put("null", "null");
    tags.put("empty", "");

    assertEquals(
        "{\"backslash\":\"a\\\\b\",\"backtick\":\"`x`\",\"cjk\":\"中文😀\",\"comma\":\"a,b\","
            + "\"empty\":\"\",\"newline\":\"a\\nb\",\"null\":\"null\",\"quote\":\"a\\\"b\","
            + "\"tab\":\"a\\tb\"}",
        AbstractSchemaTool.toJsonCell(tags));
  }

  @Test
  public void jsonCellOfMissingValuesIsAnEmptyCell() {
    assertEquals("", AbstractSchemaTool.toJsonCell(null));
    assertEquals("", AbstractSchemaTool.toJsonCell(new LinkedHashMap<>()));
  }

  @Test
  public void jsonCellRoundTripsEveryCharacter() {
    Map<String, String> tags = new LinkedHashMap<>();
    tags.put("quote", "a\"b");
    tags.put("backslash", "a\\b");
    tags.put("tab", "a\tb");
    tags.put("newline", "a\nb");
    tags.put("comma", "a,b");
    tags.put("cjk", "中文😀");
    tags.put("backtick", "`x`");
    tags.put("null", "null");
    tags.put("empty", "");
    tags.put("key with space", "[  C  ]");

    assertEquals(tags, AbstractSchemaTool.parseJsonCell(AbstractSchemaTool.toJsonCell(tags)));
  }

  @Test
  public void jsonCellOfNothingParsesToNoValue() {
    assertNull(AbstractSchemaTool.parseJsonCell(null));
    assertNull(AbstractSchemaTool.parseJsonCell(""));
    assertNull(AbstractSchemaTool.parseJsonCell("   "));
    assertNull(AbstractSchemaTool.parseJsonCell("null"));
    assertNull(AbstractSchemaTool.parseJsonCell("{}"));
  }

  @Test
  public void invalidJsonCellIsRejected() {
    for (String cell :
        Arrays.asList(
            "not json",
            "[1,2]",
            "\"abc\"",
            "{\"k\":\"v\"} trailing",
            "{\"room\":null}",
            "{\"room\":101}",
            "{\"room\":true}",
            "{\"room\":[]}",
            "{\"room\":{}}",
            "{\"room\":\"101\",\"room\":\"102\"}")) {
      try {
        AbstractSchemaTool.parseJsonCell(cell);
        throw new AssertionError("expected a parse failure for " + cell);
      } catch (RuntimeException expected) {
        // the export reports this and skips the record
      }
    }
  }

  /**
   * The metadata cells must be JSON: a raw control character or an invalid escape is outside of the
   * syntax even though the bundled reader accepted both before it was switched to
   * Strictness.STRICT.
   */
  @Test
  public void jsonSyntaxIsStrictlyEnforced() {
    assertThrows(
        "a raw tab inside a string is not JSON",
        IllegalArgumentException.class,
        () -> AbstractSchemaTool.parseJsonCell("{\"room\":\"a\tb\"}"));
    assertThrows(
        "the escape \\' is not JSON",
        IllegalArgumentException.class,
        () -> AbstractSchemaTool.parseJsonCell("{\"room\":\"it\\'s\"}"));
    assertEquals(
        Collections.singletonMap("room", "a\tb"),
        AbstractSchemaTool.parseJsonCell("{\"room\":\"a\\tb\"}"));
    assertEquals(
        Collections.singletonMap("room", "it's"),
        AbstractSchemaTool.parseJsonCell("{\"room\":\"it's\"}"));
  }

  @Test
  public void csvRoundTripKeepsEveryFieldByteIdentical() throws IOException {
    Map<String, String> tags = new LinkedHashMap<>();
    tags.put("quote", "a\"b");
    tags.put("backslash", "a\\b");
    tags.put("comma", "a,b");
    tags.put("tab", "a\tb");
    tags.put("newline", "a\nb");
    Map<String, String> attributes = new LinkedHashMap<>();
    attributes.put("owner", "team a");
    attributes.put("note", "q\"w\\e,r\ty\nz");

    List<String> row =
        Arrays.asList(
            "root.t.d1.s1",
            "aliasA",
            "INT64",
            "TS_2DIFF",
            "SNAPPY",
            AbstractSchemaTool.toJsonCell(tags),
            AbstractSchemaTool.toJsonCell(attributes));
    File csv = writeV2File("roundtrip.csv", row);

    CSVParser parser = ImportSchemaTree.readCsvFile(csv.getAbsolutePath());
    List<CSVRecord> records = parser.getRecords();
    assertEquals(1, records.size());
    CSVRecord record = records.get(0);
    for (int i = 0; i < row.size(); i++) {
      assertEquals(row.get(i), record.get(Constants.HEAD_COLUMNS_V2.get(i)));
    }
    assertEquals(tags, AbstractSchemaTool.parseJsonCell(record.get(Constants.HEADER_TAGS)));
    assertEquals(
        attributes, AbstractSchemaTool.parseJsonCell(record.get(Constants.HEADER_ATTRIBUTES)));
  }

  @Test
  public void emptyTagsAndAttributesAreWrittenAsEmptyCells() throws IOException {
    File csv =
        writeV2File(
            "empty.csv", Arrays.asList("root.t.d1.s1", "", "INT64", "TS_2DIFF", "SNAPPY", "", ""));

    assertEquals(
        "Timeseries,Alias,DataType,Encoding,Compression,Tags,Attributes\n"
            + "root.t.d1.s1,,INT64,TS_2DIFF,SNAPPY,,\n",
        new String(Files.readAllBytes(csv.toPath()), StandardCharsets.UTF_8));
    CSVRecord record = ImportSchemaTree.readCsvFile(csv.getAbsolutePath()).getRecords().get(0);
    assertNull(AbstractSchemaTool.parseJsonCell(record.get(Constants.HEADER_TAGS)));
    assertNull(AbstractSchemaTool.parseJsonCell(record.get(Constants.HEADER_ATTRIBUTES)));
  }

  @Test
  public void jsonCellsAreRfc4180Quoted() throws IOException {
    Map<String, String> tags = new LinkedHashMap<>();
    tags.put("room", "101");
    tags.put("type", "sensor");
    File csv =
        writeV2File(
            "quoted.csv",
            Arrays.asList(
                "root.t.d1.s1",
                "",
                "INT64",
                "TS_2DIFF",
                "SNAPPY",
                AbstractSchemaTool.toJsonCell(tags),
                ""));

    assertEquals(
        "Timeseries,Alias,DataType,Encoding,Compression,Tags,Attributes\n"
            + "root.t.d1.s1,,INT64,TS_2DIFF,SNAPPY,\"{\"\"room\"\":\"\"101\"\","
            + "\"\"type\"\":\"\"sensor\"\"}\",\n",
        new String(Files.readAllBytes(csv.toPath()), StandardCharsets.UTF_8));
  }

  @Test
  public void csvIsWrittenAsUtf8RegardlessOfThePlatformDefault() throws IOException {
    Map<String, String> tags = new LinkedHashMap<>();
    tags.put("cn", "中文😀");
    File csv =
        writeV2File(
            "utf8-written.csv",
            Arrays.asList(
                "root.t.d1.s1",
                "",
                "INT64",
                "TS_2DIFF",
                "SNAPPY",
                AbstractSchemaTool.toJsonCell(tags),
                ""));

    // RFC4180: the cell holds a JSON object, so it is quoted and its inner quotes are doubled.
    String expected =
        String.join(",", Constants.HEAD_COLUMNS_V2)
            + "\n"
            + "root.t.d1.s1,,INT64,TS_2DIFF,SNAPPY,\""
            + AbstractSchemaTool.toJsonCell(tags).replace("\"", "\"\"")
            + "\",\n";
    assertEquals(
        "the schema CSV must be written as UTF-8",
        expected,
        new String(Files.readAllBytes(csv.toPath()), StandardCharsets.UTF_8));
  }

  @Test
  public void csvIsParsedAsUtf8RegardlessOfThePlatformDefault() throws IOException {
    Map<String, String> tags = new LinkedHashMap<>();
    tags.put("cn", "中文😀");
    String content =
        String.join(",", Constants.HEAD_COLUMNS_V2)
            + "\n"
            + "root.t.d1.s1,,INT64,TS_2DIFF,SNAPPY,\""
            + AbstractSchemaTool.toJsonCell(tags).replace("\"", "\"\"")
            + "\",\n";
    // Written as UTF-8 bytes directly, so only the reader's charset can change the outcome.
    File csv = temporaryFolder.newFile("utf8-read.csv");
    Files.write(csv.toPath(), content.getBytes(StandardCharsets.UTF_8));

    assertEquals(
        Constants.HEAD_COLUMNS_V2, ImportSchemaTree.readHeaderNames(csv.getAbsolutePath()));
    CSVRecord record = ImportSchemaTree.readCsvFile(csv.getAbsolutePath()).getRecords().get(0);
    assertEquals(tags, AbstractSchemaTool.parseJsonCell(record.get(Constants.HEADER_TAGS)));
  }

  @Test
  public void legacyFiveColumnHeaderSelectsTheLegacyPath() {
    assertFalse(ImportSchemaTree.isV2Format(Constants.HEAD_COLUMNS));
    assertTrue(ImportSchemaTree.isV2Format(Constants.HEAD_COLUMNS_V2));
  }

  @Test
  public void quotedHeaderStillSelectsTheV2Path() throws IOException {
    File csv = temporaryFolder.newFile("quoted_header.csv");
    Files.write(
        csv.toPath(),
        ("\"Timeseries\",\"Alias\",\"DataType\",\"Encoding\",\"Compression\",\"Tags\","
                + "\"Attributes\"\nroot.t.d1.s1,,INT64,TS_2DIFF,SNAPPY,,\n")
            .getBytes(StandardCharsets.UTF_8));

    assertTrue(
        ImportSchemaTree.isV2Format(ImportSchemaTree.readHeaderNames(csv.getAbsolutePath())));
  }

  @Test
  public void v2HeaderDetectionAndParsingSkipEmptyLinesAndBom() throws IOException {
    for (String prefix : Arrays.asList("\n", "\r\n\r\n", "\uFEFF", "\uFEFF\r\n\r\n")) {
      for (boolean quotedHeader : Arrays.asList(false, true)) {
        File csv = temporaryFolder.newFile();
        String header =
            quotedHeader
                ? "\"" + String.join("\",\"", Constants.HEAD_COLUMNS_V2) + "\""
                : String.join(",", Constants.HEAD_COLUMNS_V2);
        Files.write(
            csv.toPath(),
            (prefix
                    + header
                    + "\r\nroot.sg.d.s1,,INT64,TS_2DIFF,SNAPPY,"
                    + "\"{\"\"room\"\":\"\"a,b\"\"}\",\r\n")
                .getBytes(StandardCharsets.UTF_8));

        assertEquals(
            Constants.HEAD_COLUMNS_V2, ImportSchemaTree.readHeaderNames(csv.getAbsolutePath()));
        try (CSVParser parser = ImportSchemaTree.readCsvFile(csv.getAbsolutePath())) {
          assertEquals(Constants.HEAD_COLUMNS_V2, parser.getHeaderNames());
          assertTrue(ImportSchemaTree.checkHeader(parser.getHeaderNames()));
          List<CSVRecord> records = parser.getRecords();
          assertEquals(1, records.size());
          assertEquals(7, records.get(0).size());
          assertEquals("{\"room\":\"a,b\"}", records.get(0).get(Constants.HEADER_TAGS));
        }
      }
    }
  }

  @Test
  public void legacyHeaderHandlingPreservesBackticksAndBackslashEscapes() throws IOException {
    File csv = temporaryFolder.newFile();
    Files.write(
        csv.toPath(),
        ("\uFEFF\n\nTimeseries,Alias,DataType,Encoding,Compression\n"
                + "`root.sg.d.s1`,a\\,b,INT64,TS_2DIFF,SNAPPY\n")
            .getBytes(StandardCharsets.UTF_8));

    assertEquals(Constants.HEAD_COLUMNS, ImportSchemaTree.readHeaderNames(csv.getAbsolutePath()));
    try (CSVParser parser = ImportSchemaTree.readCsvFile(csv.getAbsolutePath())) {
      assertEquals(Constants.HEAD_COLUMNS, parser.getHeaderNames());
      CSVRecord record = parser.getRecords().get(0);
      assertEquals(5, record.size());
      assertEquals("root.sg.d.s1", record.get(Constants.HEADER_TIMESERIES));
      assertEquals("a,b", record.get(Constants.HEADER_ALIAS));
    }
  }

  @Test
  public void legacyFileKeepsItsBackslashEscapes() throws IOException {
    File csv = temporaryFolder.newFile("legacy.csv");
    Files.write(
        csv.toPath(),
        ("Timeseries,Alias,DataType,Encoding,Compression\n"
                + "root.sg.d.s1,a\\,b,INT64,TS_2DIFF,SNAPPY\n")
            .getBytes(StandardCharsets.UTF_8));

    CSVRecord record = ImportSchemaTree.readCsvFile(csv.getAbsolutePath()).getRecords().get(0);
    assertEquals(5, record.size());
    assertEquals("a,b", record.get(Constants.HEADER_ALIAS));
  }

  @Test
  public void exportedRecordCarriesTagsAndAttributes() throws IOException {
    File csv = temporaryFolder.newFile("export.csv");
    AbstractSchemaTool.CSVPrinterWrapper printer =
        new AbstractSchemaTool.CSVPrinterWrapper(csv.getAbsolutePath());
    printer.printRecord(Constants.HEAD_COLUMNS_V2);

    List<String> headers =
        Arrays.asList(
            Constants.HEADER_TIMESERIES,
            Constants.HEADER_ALIAS,
            "Database",
            Constants.HEADER_DATATYPE,
            Constants.HEADER_ENCODING,
            Constants.HEADER_COMPRESSION,
            Constants.HEADER_TAGS,
            Constants.HEADER_ATTRIBUTES,
            Constants.HEADER_VIEW_TYPE);
    List<Field> fields =
        Arrays.asList(
            text("root.t.d1.s1"),
            emptyField(),
            text("root.t"),
            text("INT64"),
            text("TS_2DIFF"),
            text("SNAPPY"),
            text("{\"room\": \"101\", \"type\": \"sensor\"}"),
            emptyField(),
            text(Constants.BASE_VIEW_TYPE));
    assertTrue(ExportSchemaTree.printRecord(printer, headers, fields, "root.t.d1.s1"));
    printer.println();
    printer.close();

    CSVRecord record = ImportSchemaTree.readCsvFile(csv.getAbsolutePath()).getRecords().get(0);
    assertEquals("root.t.d1.s1", record.get(Constants.HEADER_TIMESERIES));
    assertEquals("", record.get(Constants.HEADER_ALIAS));
    assertEquals("INT64", record.get(Constants.HEADER_DATATYPE));
    assertEquals("TS_2DIFF", record.get(Constants.HEADER_ENCODING));
    assertEquals("SNAPPY", record.get(Constants.HEADER_COMPRESSION));
    assertEquals("{\"room\":\"101\",\"type\":\"sensor\"}", record.get(Constants.HEADER_TAGS));
    assertEquals("", record.get(Constants.HEADER_ATTRIBUTES));
  }

  @Test
  public void exportedRecordWithBrokenJsonIsSkipped() throws IOException {
    File csv = temporaryFolder.newFile("broken.csv");
    AbstractSchemaTool.CSVPrinterWrapper printer =
        new AbstractSchemaTool.CSVPrinterWrapper(csv.getAbsolutePath());
    List<String> headers =
        Arrays.asList(
            Constants.HEADER_TIMESERIES, Constants.HEADER_TAGS, Constants.HEADER_ATTRIBUTES);
    List<Field> fields = Arrays.asList(text("root.t.d1.s1"), text("not json"), emptyField());

    assertFalse(ExportSchemaTree.printRecord(printer, headers, fields, "root.t.d1.s1"));
    printer.close();
    assertEquals(0, csv.length());
  }

  /**
   * A record whose Tags or Attributes cell is not JSON cannot be exported. Losing it silently and
   * still printing the success summary would hide data loss, so the file is reported and the export
   * status becomes an error.
   */
  @Test
  public void recordWithUnparseableMetadataFailsTheExport() throws Exception {
    File directory = temporaryFolder.newFolder("export-broken");
    ByteArrayOutputStream output = new ByteArrayOutputStream();
    String file = directory.getAbsolutePath() + File.separator + "export0";
    try {
      ExportSchemaTree.ioTPrinter =
          new IoTPrinter(new PrintStream(output, true, StandardCharsets.UTF_8.name()));
      AbstractSchemaTool.targetDirectory = directory.getAbsolutePath() + File.separator;
      AbstractSchemaTool.targetFile = "export";
      showTimeseriesResult(
          showTimeseriesHeader(),
          showTimeseriesRow("root.t.d1.good", "{\"room\":\"101\"}", ""),
          showTimeseriesRow("root.t.d1.broken", "{not json}", ""),
          showTimeseriesRow("root.t.d1.after", "", "{\"owner\":\"team a\"}"));

      new ExportSchemaTree().exportSchemaToCsvFile("root.**", 0);

      List<List<String>> rows = readExportRows(new File(file + "_0.csv"));
      assertEquals("the header and the two records that could be exported", 3, rows.size());
      assertEquals("root.t.d1.good", rows.get(1).get(0));
      assertEquals(
          "the record after the skipped one is still exported",
          "root.t.d1.after",
          rows.get(2).get(0));
      String printed = output.toString(StandardCharsets.UTF_8.name());
      assertTrue(printed, printed.contains("root.t.d1.broken"));
      assertTrue(
          printed,
          printed.contains(
              String.format(
                  CliMessages
                      .MESSAGE_ARG_ARG_RECORDS_COULD_NOT_BE_EXPORTED_BECAUSE_THEIR_TAGS_OR_ATTRIBUTES_ARE_NOT_VALID_JSON_THE_EXPORT_IS_INCOMPLETE_4E2349AB,
                  file,
                  "1")));
      assertFalse(
          "a lossy export must not report success: " + printed,
          printed.contains(Constants.EXPORT_COMPLETELY));
      assertEquals(Constants.CODE_ERROR, ExportSchemaTree.exportStatus());
    } finally {
      ExportSchemaTree.ioTPrinter = new IoTPrinter(System.out);
    }
  }

  @Test
  public void exportWithoutASkippedRecordSucceeds() throws Exception {
    File directory = temporaryFolder.newFolder("export-complete");
    ByteArrayOutputStream output = new ByteArrayOutputStream();
    try {
      ExportSchemaTree.ioTPrinter =
          new IoTPrinter(new PrintStream(output, true, StandardCharsets.UTF_8.name()));
      AbstractSchemaTool.targetDirectory = directory.getAbsolutePath() + File.separator;
      AbstractSchemaTool.targetFile = "export";
      showTimeseriesResult(
          showTimeseriesHeader(),
          showTimeseriesRow("root.t.d1.s1", "{\"room\":\"101\"}", ""),
          showTimeseriesRow("root.t.d1.s2", "", "{\"owner\":\"team a\"}"));

      new ExportSchemaTree().exportSchemaToCsvFile("root.**", 0);

      List<List<String>> rows = readExportRows(new File(directory, "export0_0.csv"));
      assertEquals(3, rows.size());
      assertEquals("root.t.d1.s1", rows.get(1).get(0));
      assertEquals("root.t.d1.s2", rows.get(2).get(0));
      String printed = output.toString(StandardCharsets.UTF_8.name());
      assertFalse(
          "a complete export must not report an incomplete one: " + printed,
          printed.contains("records could not be exported"));
      assertTrue(printed, printed.contains(Constants.EXPORT_COMPLETELY));
      assertEquals(Constants.CODE_OK, ExportSchemaTree.exportStatus());
    } finally {
      ExportSchemaTree.ioTPrinter = new IoTPrinter(System.out);
    }
  }

  /** The columns a tree model {@code SHOW TIMESERIES} returns. */
  private static List<String> showTimeseriesHeader() {
    return Arrays.asList(
        Constants.HEADER_TIMESERIES,
        Constants.HEADER_ALIAS,
        "Database",
        Constants.HEADER_DATATYPE,
        Constants.HEADER_ENCODING,
        Constants.HEADER_COMPRESSION,
        Constants.HEADER_TAGS,
        Constants.HEADER_ATTRIBUTES,
        Constants.HEADER_VIEW_TYPE);
  }

  private static RowRecord showTimeseriesRow(String timeseries, String tags, String attributes) {
    List<Field> fields = new ArrayList<>();
    fields.add(text(timeseries));
    fields.add(emptyField());
    fields.add(text("root.t"));
    fields.add(text("INT64"));
    fields.add(text("TS_2DIFF"));
    fields.add(text("SNAPPY"));
    fields.add(tags.isEmpty() ? emptyField() : text(tags));
    fields.add(attributes.isEmpty() ? emptyField() : text(attributes));
    fields.add(text(Constants.BASE_VIEW_TYPE));
    return new RowRecord(0, fields);
  }

  /** Stubs one {@code SHOW TIMESERIES} response whose row iterator is walked once. */
  private static SessionDataSet showTimeseriesResult(List<String> headers, RowRecord... rows)
      throws Exception {
    Session session = mock(Session.class);
    SessionDataSet dataSet = mock(SessionDataSet.class);
    when(session.executeQueryStatement(anyString(), anyLong())).thenReturn(dataSet);
    when(dataSet.getColumnNames()).thenReturn(headers);
    Iterator<RowRecord> iterator = Arrays.asList(rows).iterator();
    when(dataSet.hasNext()).thenAnswer(call -> iterator.hasNext());
    when(dataSet.next()).thenAnswer(call -> iterator.next());
    ExportSchemaTree.session = session;
    return dataSet;
  }

  private static List<List<String>> readExportRows(File file) throws IOException {
    try (CSVParser parser = CSVParser.parse(file, StandardCharsets.UTF_8, CSVFormat.DEFAULT)) {
      return parser.getRecords().stream()
          .map(record -> record.stream().collect(Collectors.toList()))
          .collect(Collectors.toList());
    }
  }

  /**
   * Writes a v2 file with the writer of the schema tools so that the reader is exercised against
   * the bytes the export really produces.
   */
  private File writeV2File(String name, List<String> row) throws IOException {
    File csv = temporaryFolder.newFile(name);
    AbstractSchemaTool.CSVPrinterWrapper printer =
        new AbstractSchemaTool.CSVPrinterWrapper(csv.getAbsolutePath());
    printer.printRecord(Constants.HEAD_COLUMNS_V2);
    row.forEach(printer::print);
    printer.println();
    printer.close();
    return csv;
  }

  private static Field text(String value) {
    Field field = new Field(TSDataType.TEXT);
    field.setBinaryV(new Binary(value, StandardCharsets.UTF_8));
    return field;
  }

  /** The shape SHOW TIMESERIES uses for a cell without a value. */
  private static Field emptyField() {
    return new Field(null);
  }
}
