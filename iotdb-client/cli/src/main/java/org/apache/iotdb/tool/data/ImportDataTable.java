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

package org.apache.iotdb.tool.data;

import org.apache.iotdb.cli.i18n.CliMessages;
import org.apache.iotdb.cli.utils.IoTPrinter;
import org.apache.iotdb.db.relational.grammar.sql.RelationalSqlLexer;
import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.isession.pool.ITableSessionPool;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.rpc.UrlUtils;
import org.apache.iotdb.session.pool.TableSessionPoolBuilder;
import org.apache.iotdb.tool.common.Constants;
import org.apache.iotdb.tool.common.TableSqlStatementStream;
import org.apache.iotdb.tool.common.TableSqlStatementStream.IncompleteStatementException;
import org.apache.iotdb.tool.tsfile.ImportTsFileScanTool;

import org.antlr.v4.runtime.CommonTokenFactory;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.UnbufferedCharStream;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.external.commons.collections4.CollectionUtils;
import org.apache.tsfile.external.commons.collections4.MapUtils;
import org.apache.tsfile.external.commons.lang3.ObjectUtils;
import org.apache.tsfile.external.commons.lang3.StringUtils;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.DateTimeException;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class ImportDataTable extends AbstractImportData {

  private static final IoTPrinter ioTPrinter = new IoTPrinter(System.out);
  private static ITableSessionPool sessionPool;
  private static Map<String, TSDataType> dataTypes = new HashMap<>();
  private static Map<String, ColumnCategory> columnCategory = new HashMap<>();

  public void init() throws InterruptedException {
    TableSessionPoolBuilder tableSessionPoolBuilder =
        new TableSessionPoolBuilder()
            .nodeUrls(Collections.singletonList(UrlUtils.formatTEndPointIpv4AndIpv6Url(host, port)))
            .user(username)
            .password(password)
            .maxSize(threadNum + 1)
            .enableThriftCompression(false)
            .enableRedirection(false)
            .enableAutoFetch(false)
            .database(database);
    if (useSsl) {
      tableSessionPoolBuilder = configureSsl(tableSessionPoolBuilder);
    }
    sessionPool = tableSessionPoolBuilder.build();
    final File file = new File(targetPath);
    if (!file.isFile() && !file.isDirectory()) {
      ioTPrinter.println(
          String.format(
              CliMessages.MESSAGE_SOURCE_FILE_OR_DIRECTORY_ARG_DOES_NOT_EXIST_0299DF95,
              targetPath));
      System.exit(Constants.CODE_ERROR);
    }
    // checkDataBase
    if (!Constants.SQL_SUFFIXS.equals(fileType)) {
      SessionDataSet sessionDataSet = null;
      try (ITableSession session = sessionPool.getSession()) {
        List<String> databases = new ArrayList<>();
        sessionDataSet = session.executeQueryStatement("show databases");
        while (sessionDataSet.hasNext()) {
          RowRecord rowRecord = sessionDataSet.next();
          databases.add(rowRecord.getField(0).getStringValue());
        }
        if (!databases.contains(database)) {
          ioTPrinter.println(String.format(Constants.TARGET_DATABASE_NOT_EXIST_MSG, database));
          System.exit(1);
        }
        if (Constants.CSV_SUFFIXS.equals(fileType)) {
          if (StringUtils.isNotBlank(table)) {
            sessionDataSet = session.executeQueryStatement("show tables");
            List<String> tables = new ArrayList<>();
            while (sessionDataSet.hasNext()) {
              RowRecord rowRecord = sessionDataSet.next();
              tables.add(rowRecord.getField(0).getStringValue());
            }
            if (!tables.contains(table)) {
              ioTPrinter.println(String.format(Constants.TARGET_TABLE_NOT_EXIST_MSG, table));
              System.exit(1);
            }
            sessionDataSet = session.executeQueryStatement("describe " + table);
            while (sessionDataSet.hasNext()) {
              RowRecord rowRecord = sessionDataSet.next();
              final String columnName = rowRecord.getField(0).getStringValue();
              final String category = rowRecord.getField(2).getStringValue();
              if (!timeColumn.equalsIgnoreCase(category)) {
                dataTypes.put(columnName, getType(rowRecord.getField(1).getStringValue()));
                columnCategory.put(columnName, getColumnCategory(category));
              }
            }
          } else {
            ioTPrinter.println(
                CliMessages
                    .MESSAGE_INVALID_ARGS_REQUIRED_VALUES_FOR_OPTION_TABLE_NOT_PROVIDED_4BC3FCFA);
            System.exit(1);
          }
        }
      } catch (StatementExecutionException e) {
        ioTPrinter.println(Constants.IMPORT_INIT_MEET_ERROR_MSG + e.getMessage());
        System.exit(1);
      } catch (IoTDBConnectionException e) {
        throw new RuntimeException(e);
      } finally {
        if (ObjectUtils.isNotEmpty(sessionDataSet)) {
          try {
            sessionDataSet.close();
          } catch (Exception e) {
          }
        }
      }
    }
    if (Constants.TSFILE_SUFFIXS.equalsIgnoreCase(fileType)) {
      ImportTsFileScanTool.setSourceFullPath(targetPath);
      ImportTsFileScanTool.traverseAndCollectFiles();
      ImportTsFileScanTool.addNoResourceOrModsToQueue();
    } else {
      ImportDataScanTool.setSourceFullPath(targetPath);
      ImportDataScanTool.traverseAndCollectFiles();
    }
  }

  @Override
  protected Runnable getAsyncImportRunnable() {
    return new ImportDataTable(); // 返回子类1的Runnable对象
  }

  protected static void processSuccessFile() {
    loadFileSuccessfulNum.increment();
  }

  private static String extractDbFromSql(String sql) {
    RelationalSqlLexer lexer =
        new RelationalSqlLexer(new UnbufferedCharStream(new StringReader(sql)));
    lexer.setTokenFactory(new CommonTokenFactory(true));
    CommonTokenStream tokens = new CommonTokenStream(lexer);
    int start = tokens.LA(1) == RelationalSqlLexer.DEBUG ? 2 : 1;
    while (tokens.LA(start) == RelationalSqlLexer.PREPARE
        && tokens.LA(start + 2) == RelationalSqlLexer.FROM) {
      start += 3;
    }
    if (tokens.LA(start) == RelationalSqlLexer.EXECUTE
        && tokens.LA(start + 1) == RelationalSqlLexer.IMMEDIATE) {
      String innerSql = immediateSql(tokens, start + 2);
      return innerSql == null ? null : extractDbFromSql(innerSql);
    }
    if (tokens.LA(start) != RelationalSqlLexer.INSERT
        || tokens.LA(start + 1) != RelationalSqlLexer.INTO
        || !".".equals(tokens.LT(start + 3).getText())) {
      return null;
    }
    Token name = tokens.LT(start + 2);
    String text = name.getText();
    if (name.getType() == RelationalSqlLexer.QUOTED_IDENTIFIER) {
      return text.substring(1, text.length() - 1).replace("\"\"", "\"");
    }
    if (name.getType() == RelationalSqlLexer.BACKQUOTED_IDENTIFIER) {
      return text.substring(1, text.length() - 1).replace("``", "`");
    }
    return text;
  }

  private static String immediateSql(CommonTokenStream tokens, int index) {
    Token literal = tokens.LT(index);
    if (literal.getType() == RelationalSqlLexer.STRING) {
      return unquoteString(literal.getText());
    }
    if (literal.getType() != RelationalSqlLexer.UNICODE_STRING) {
      return null;
    }
    // The standalone CLI ships the SQL grammar but excludes the server's AST literal decoder.
    char escape = '\\';
    if (tokens.LA(index + 1) == RelationalSqlLexer.UESCAPE) {
      if (tokens.LA(index + 2) != RelationalSqlLexer.STRING) {
        return null;
      }
      String value = unquoteString(tokens.LT(index + 2).getText());
      if (value.length() != 1) {
        return null;
      }
      escape = value.charAt(0);
    }
    String raw = unquoteString(literal.getText().substring(2));
    StringBuilder result = new StringBuilder();
    int start = 0;
    for (int i = raw.indexOf(escape); i >= 0; i = raw.indexOf(escape, start)) {
      result.append(raw, start, i);
      if (++i == raw.length()) {
        return null;
      }
      if (raw.charAt(i) == escape) {
        result.append(escape);
        start = i + 1;
        continue;
      }
      boolean extended = raw.charAt(i) == '+';
      int digits = extended ? i + 1 : i;
      int count = extended ? 6 : 4;
      if (raw.length() - digits < count) {
        return null;
      }
      start = digits + count;
      try {
        int codePoint = Integer.parseUnsignedInt(raw, digits, start, 16);
        if (!Character.isValidCodePoint(codePoint)
            || (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE)) {
          return null;
        }
        result.appendCodePoint(codePoint);
      } catch (NumberFormatException e) {
        return null;
      }
    }
    return result.append(raw, start, raw.length()).toString();
  }

  private static String unquoteString(String token) {
    return token.substring(1, token.length() - 1).replace("''", "'");
  }

  @SuppressWarnings("java:S2259")
  protected void importFromSqlFile(File file) {
    ArrayList<List<Object>> failedRecords = new ArrayList<>();
    boolean fileFailed = false;
    long retryOffset = -1;
    String failedFilePath;
    if (failedFileDirectory == null) {
      failedFilePath = file.getAbsolutePath() + ".failed";
    } else {
      failedFilePath = failedFileDirectory + file.getName() + ".failed";
    }
    try (BufferedReader br = new BufferedReader(new FileReader(file.getAbsolutePath()))) {
      TableSqlStatementStream.forEachSqlStatement(
          br,
          true,
          sql -> {
            try (ITableSession session = sessionPool.getSession()) {
              sql = sql.trim();
              String dbName = database == null ? null : extractDbFromSql(sql);
              if (dbName != null && !dbName.equalsIgnoreCase(database)) {
                ioTPrinter.println(
                    String.format(
                        CliMessages
                            .LOG_THE_EXTRACTED_DATABASE_ARG_IN_SQL_STATEMENT_DOES_NOT_MATCH_THE_TARGET_DATABASE_ARG_2A442AEB,
                        dbName,
                        database));
                failedRecords.add(Collections.singletonList(sql));
                return;
              }
              session.executeNonQueryStatement(sql);
            } catch (IoTDBConnectionException | StatementExecutionException e) {
              ioTPrinter.println(e.getMessage());
              failedRecords.add(Collections.singletonList(sql));
            }
          });
    } catch (IOException e) {
      fileFailed = true;
      if (e instanceof IncompleteStatementException) {
        retryOffset = ((IncompleteStatementException) e).getRetryOffset();
      }
      ioTPrinter.println(
          String.format(
              CliMessages.EXCEPTION_SQL_FILE_READ_EXCEPTION_BECAUSE_ARG_1626B867,
              Objects.toString(e.getMessage())));
    }
    if (fileFailed || !failedRecords.isEmpty()) {
      markFileFailed();
    } else {
      processSuccessFile();
    }
    if (!failedRecords.isEmpty() || retryOffset >= 0) {
      try (FileWriter writer = new FileWriter(failedFilePath)) {
        for (List<Object> failedRecord : failedRecords) {
          writer.write(failedRecord.get(0).toString() + "\n");
        }
        if (retryOffset >= 0) {
          try (BufferedReader source = new BufferedReader(new FileReader(file))) {
            long skipped = source.skip(retryOffset);
            if (skipped != retryOffset) {
              throw new IOException(
                  String.format(
                      CliMessages
                          .EXCEPTION_CANNOT_RESUME_READING_ARG_AT_CHARACTER_ARG_REACHED_EOF_AT_CHARACTER_ARG_BF590775,
                      file,
                      retryOffset,
                      skipped));
            }
            source.transferTo(writer);
          }
        }
      } catch (IOException e) {
        markImportFailed();
        ioTPrinter.println(
            String.format(
                CliMessages.EXCEPTION_CANNOT_DUMP_FAIL_RESULT_BECAUSE_ARG_5C6E82E0,
                Objects.toString(e.getMessage())));
      }
    }
  }

  protected void importFromTsFile(File file) {
    final String sql = "load '" + file + "'";
    try (ITableSession session = sessionPool.getSession()) {
      session.executeNonQueryStatement(sql);
      processSuccessFile(file.getPath());
    } catch (final Exception e) {
      processFailFile(file.getPath(), e);
    }
  }

  protected void importFromCsvFile(File file) {
    if (file.getName().endsWith(Constants.CSV_SUFFIXS)
        || file.getName().endsWith(Constants.TXT_SUFFIXS)) {
      try (CSVParser csvRecords = readCsvFile(file.getAbsolutePath())) {
        List<String> headerNames = csvRecords.getHeaderNames();
        Stream<CSVRecord> records = csvRecords.stream();
        if (headerNames.isEmpty()) {
          markFileFailed();
          ioTPrinter.println(CliMessages.LOG_EMPTY_FILE_83778141);
          return;
        }
        if (!timeColumn.toLowerCase().equalsIgnoreCase(filterBomHeader(headerNames.get(0)))) {
          markFileFailed();
          ioTPrinter.println(CliMessages.LOG_THE_FIRST_FIELD_OF_HEADER_MUST_BE_TIME_2D6FAABE);
          return;
        }
        if (writeData(headerNames, records.collect(Collectors.toList()), failedCsvPath(file))) {
          processSuccessFile();
        }
      } catch (IOException e) {
        markFileFailed();
        ioTPrinter.println(
            String.format(
                CliMessages.LOG_CSV_FILE_READ_EXCEPTION_BECAUSE_ARG_5EE7AFBF,
                Objects.toString(e.getMessage())));
      }
    } else {
      markFileFailed();
      ioTPrinter.println(CliMessages.LOG_THE_FILE_NAME_MUST_END_WITH_CSV_OR_TXT_0C020AB3);
    }
  }

  private static String failedCsvPath(File file) {
    if (failedFileDirectory == null) {
      return file.getAbsolutePath() + ".failed";
    }
    Path source = file.toPath().toAbsolutePath().normalize();
    Path root = Path.of(targetPath).toAbsolutePath().normalize();
    Path relative = source.equals(root) ? source.getFileName() : root.relativize(source);
    return Path.of(failedFileDirectory).resolve(relative) + ".failed";
  }

  protected boolean writeData(
      List<String> headerNames, List<CSVRecord> records, String failedFilePath) {
    Map<String, TSDataType> headerTypeMap = new HashMap<>();
    Map<String, String> headerNameMap = new HashMap<>();
    if (!parseHeaders(headerNames, headerTypeMap, headerNameMap)) {
      markFileFailed();
      ioTPrinter.println(
          CliMessages.MESSAGE_MULTIPLE_CSV_HEADERS_RESOLVE_TO_THE_SAME_TARGET_COLUMN_99189563);
      return false;
    }
    queryType(headerTypeMap);
    List<List<Object>> failedRecords = new ArrayList<>();
    List<IMeasurementSchema> schemas = new ArrayList<>();
    headerNames.forEach(
        t -> {
          if (dataTypes.containsKey(t)) {
            schemas.add(new MeasurementSchema(t, dataTypes.get(t)));
          }
        });
    List<String> headNames = new LinkedList<>(dataTypes.keySet());
    List<TSDataType> columnTypes = new LinkedList<>(dataTypes.values());
    List<ColumnCategory> columnCategorys = new LinkedList<>(columnCategory.values());
    Tablet tablet = new Tablet(table, headNames, columnTypes, columnCategorys, batchPointSize);
    for (CSVRecord recordObj : records) {
      if (recordObj.size() < headerNames.size()) {
        ioTPrinter.println(
            String.format(
                CliMessages.LOG_CSV_RECORD_ARG_HAS_ARG_COLUMNS_EXPECTED_AT_LEAST_ARG_8678387E,
                recordObj.getRecordNumber(),
                recordObj.size(),
                headerNames.size()));
        failedRecords.add(recordObj.stream().collect(Collectors.toList()));
        continue;
      }
      String timeValue = recordObj.get(0);
      Long rowTimeStamp = parseTimestampField(timeValue);
      if (rowTimeStamp == null) {
        ioTPrinter.printf(
            CliMessages.LOG_LINE_ARG_COLUMN_ARG_ARG_CAN_T_CONVERT_TO_ARG_ARG_F85541A2,
            recordObj.getRecordNumber(),
            headerNames.get(0),
            timeValue,
            TSDataType.TIMESTAMP);
        failedRecords.add(recordObj.stream().collect(Collectors.toList()));
        continue;
      }
      boolean isFail = false;
      final int rowSize = tablet.getRowSize();
      for (String headerName : headerNameMap.keySet()) {
        String value = recordObj.get(headerNameMap.get(headerName));
        if (!"".equals(value)) {
          TSDataType type;
          if (timeColumn.equalsIgnoreCase(headerName)) {
            tablet.addTimestamp(rowSize, rowTimeStamp);
            continue;
          } else if (!headerTypeMap.containsKey(headerName)) {
            type = typeInfer(value);
            if (type != null) {
              headerTypeMap.put(headerName, type);
              int newIndex = headerNames.indexOf(headerName);
              if (newIndex >= columnTypes.size()) {
                headNames.add(headerName);
                columnTypes.add(type);
                columnCategorys.add(ColumnCategory.FIELD);
              } else {
                headNames.add(headerName);
                columnTypes.add(newIndex, type);
                columnCategorys.add(newIndex, ColumnCategory.FIELD);
              }
              writeAndEmptyDataSet(tablet, 3);
              tablet = new Tablet(table, headNames, columnTypes, columnCategorys, batchPointSize);
              tablet.addTimestamp(rowSize, rowTimeStamp);
            } else {
              ioTPrinter.printf(
                  CliMessages.LOG_LINE_ARG_COLUMN_ARG_ARG_UNKNOWN_TYPE_ARG_93D3B31D,
                  recordObj.getRecordNumber(),
                  headerName,
                  value);
              isFail = true;
            }
          }
          type = headerTypeMap.get(headerName);
          if (type != null) {
            Object valueTrans = parseField(value, type);
            if (valueTrans == null) {
              isFail = true;
              ioTPrinter.printf(
                  CliMessages.LOG_LINE_ARG_COLUMN_ARG_ARG_CAN_T_CONVERT_TO_ARG_ARG_F85541A2,
                  recordObj.getRecordNumber(),
                  headerName,
                  value,
                  type);
            } else {
              tablet.addValue(headerName, rowSize, valueTrans);
            }
          }
        }
      }
      if (tablet.getRowSize() >= batchPointSize) {
        writeAndEmptyDataSet(tablet, 3);
        tablet.reset();
      }
      if (isFail) {
        failedRecords.add(recordObj.stream().collect(Collectors.toList()));
      }
    }
    if (tablet.getRowSize() > 0) {
      writeAndEmptyDataSet(tablet, 3);
    }

    if (!failedRecords.isEmpty()) {
      markFileFailed();
      if (failedFileDirectory != null) {
        try {
          Files.createDirectories(Path.of(failedFilePath).toAbsolutePath().getParent());
        } catch (IOException e) {
          ioTPrinter.println(
              String.format(
                  CliMessages.EXCEPTION_CANNOT_DUMP_FAIL_RESULT_BECAUSE_ARG_5C6E82E0,
                  e.getMessage()));
          return false;
        }
      }
      writeFailedLinesFile(headerNames, failedFilePath, failedRecords);
      return false;
    }
    return true;
  }

  private static Object parseField(String value, TSDataType type) {
    if (type == TSDataType.TIMESTAMP) {
      return parseTimestampField(value);
    }
    // Each byte needs two hex digits, with or without the optional 0x prefix.
    if (type == TSDataType.BLOB && value.length() % 2 != 0) {
      return null;
    }
    try {
      return typeTrans(value, type);
    } catch (DateTimeParseException e) {
      return null;
    }
  }

  private static Long parseTimestampField(String value) {
    try {
      return parseTimestamp(value);
    } catch (DateTimeException | ArithmeticException e) {
      return null;
    }
  }

  private static void writeAndEmptyDataSet(Tablet tablet, int retryTime) {
    executeWithRetry(
        () -> {
          try (ITableSession session = sessionPool.getSession()) {
            session.insert(tablet);
          }
        },
        retryTime);
  }

  private boolean parseHeaders(
      List<String> headerNames,
      Map<String, TSDataType> headerTypeMap,
      Map<String, String> headerNameMap) {
    String regex = "\\(([^()]+)\\)$";
    Pattern pattern = Pattern.compile(regex);
    List<String> unmatchedHeaders = new ArrayList<>();
    for (String headerName : headerNames) {
      String normalizedHeaderName = headerName.toLowerCase(Locale.ROOT);
      // A complete table column name takes precedence over a possible type suffix.
      if (dataTypes.containsKey(normalizedHeaderName)) {
        if (headerNameMap.containsKey(normalizedHeaderName)) {
          return false;
        }
        headerNameMap.put(normalizedHeaderName, headerName);
        headerTypeMap.put(normalizedHeaderName, dataTypes.get(normalizedHeaderName));
      } else {
        unmatchedHeaders.add(headerName);
      }
    }
    for (String headerName : unmatchedHeaders) {
      String normalizedHeaderName = headerName.toLowerCase(Locale.ROOT);
      Matcher matcher = pattern.matcher(headerName);
      String type;
      String headerNameWithoutType;
      if (matcher.find()) {
        type = matcher.group(1);
        headerNameWithoutType = headerName.substring(0, matcher.start()).toLowerCase(Locale.ROOT);
        if (headerNameMap.containsKey(headerNameWithoutType)) {
          return false;
        }
        headerNameMap.put(headerNameWithoutType, headerName);
        headerTypeMap.put(headerNameWithoutType, getType(type.toUpperCase(Locale.ROOT)));
      } else {
        if (headerNameMap.containsKey(normalizedHeaderName)) {
          return false;
        }
        headerNameMap.put(normalizedHeaderName, headerName);
      }
    }
    return true;
  }

  private void queryType(Map<String, TSDataType> dataType) {
    if (MapUtils.isEmpty(dataType)) {
      dataType.putAll(dataTypes);
    } else {
      List<String> noMatch = new ArrayList<>();
      for (String headName : dataType.keySet()) {
        if (dataTypes.containsKey(headName)
            && !dataTypes.get(headName).equals(dataType.get(headName))) {
          noMatch.add(headName);
        }
      }
      if (CollectionUtils.isNotEmpty(noMatch)) {
        StringBuilder sb = new StringBuilder();
        for (String match : noMatch) {
          sb.append(match)
              .append(": rawType(")
              .append(dataType.get(match))
              .append("), targetType(")
              .append(dataTypes.get(match))
              .append(");");
        }
        ioTPrinter.println(
            String.format(
                CliMessages
                    .LOG_THESE_COLUMNS_DO_NOT_MATCH_THE_COLUMN_TYPES_IN_THE_TARGET_TABLE_ARG_FC76A705,
                Objects.toString(sb.toString())));
        System.exit(1);
      }
    }
  }
}
