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
import org.apache.iotdb.db.relational.grammar.sql.RelationalSqlLexer;
import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.isession.pool.ITableSessionPool;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.rpc.UrlUtils;
import org.apache.iotdb.session.pool.TableSessionPoolBuilder;
import org.apache.iotdb.tool.common.Constants;
import org.apache.iotdb.tool.data.ImportDataScanTool;

import org.antlr.v4.runtime.CommonTokenFactory;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.UnbufferedCharStream;
import org.apache.tsfile.external.commons.lang3.ObjectUtils;
import org.apache.tsfile.read.common.RowRecord;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;

public class ImportSchemaTable extends AbstractImportSchema {

  private static final IoTPrinter ioTPrinter = new IoTPrinter(System.out);
  private ITableSessionPool sessionPool;

  public ImportSchemaTable() {}

  ImportSchemaTable(ITableSessionPool sessionPool) {
    this.sessionPool = sessionPool;
  }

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
    } catch (StatementExecutionException e) {
      ioTPrinter.println(Constants.INSERT_CSV_MEET_ERROR_MSG + e.getMessage());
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
    ImportDataScanTool.setSourceFullPath(targetPath);
    ImportDataScanTool.traverseAndCollectFiles();
  }

  @Override
  protected void importSchemaFromSqlFile(File file) {
    List<String> failedRecords = new ArrayList<>();
    String failedFilePath;
    if (failedFileDirectory == null) {
      failedFilePath = file.getAbsolutePath() + ".failed";
    } else {
      failedFilePath = failedFileDirectory + file.getName() + ".failed";
    }
    boolean readFailed = false;
    try (BufferedReader br =
        new BufferedReader(new FileReader(file.getAbsolutePath(), StandardCharsets.UTF_8))) {
      forEachSqlStatement(
          br,
          sql -> {
            try (ITableSession session = sessionPool.getSession()) {
              session.executeNonQueryStatement(sql);
            } catch (IoTDBConnectionException | StatementExecutionException e) {
              failedRecords.add(sql);
            }
          });
    } catch (IOException e) {
      readFailed = true;
      ioTPrinter.println(
          String.format(
              CliMessages.EXCEPTION_SQL_FILE_READ_EXCEPTION_BECAUSE_ARG_1626B867,
              String.valueOf(e.getMessage())));
    }
    if (!readFailed && failedRecords.isEmpty()) {
      processSuccessFile();
      return;
    }
    importFailed = true;
    if (!failedRecords.isEmpty()) {
      ioTPrinter.println(
          String.format(CliMessages.MESSAGE_ARG_IMPORT_COMPLETELY_FAIL_9B6F42FD, file.getPath()));
      try (FileWriter writer = new FileWriter(failedFilePath, StandardCharsets.UTF_8)) {
        for (String failedRecord : failedRecords) {
          writer.write(failedRecord + ";\n");
        }
      } catch (IOException e) {
        ioTPrinter.println(
            String.format(
                CliMessages.EXCEPTION_CANNOT_DUMP_FAIL_RESULT_BECAUSE_ARG_5C6E82E0,
                String.valueOf(e.getMessage())));
      }
    }
  }

  static void forEachSqlStatement(Reader reader, Consumer<String> consumer) throws IOException {
    try {
      new SqlStatementStream(reader).forEachStatement(consumer);
    } catch (RuntimeException e) {
      // UnbufferedCharStream wraps IOExceptions from the reader.
      if (e.getCause() instanceof IOException) {
        throw (IOException) e.getCause();
      }
      throw e;
    }
  }

  static class SqlStatementStream extends UnbufferedCharStream {
    SqlStatementStream(Reader reader) {
      super(reader);
    }

    void forEachStatement(Consumer<String> consumer) throws IOException {
      RelationalSqlLexer lexer = new RelationalSqlLexer(this);
      // Copy token text before the streaming lexer releases its input buffer.
      lexer.setTokenFactory(new CommonTokenFactory(true));
      StringBuilder sql = new StringBuilder();
      boolean hasStatement = false;
      while (true) {
        Token token = lexer.nextToken();
        // A closed block comment is a single token. A slash followed by '*' means EOF
        // was reached without finding its closing delimiter.
        if (token.getType() == RelationalSqlLexer.SLASH && LA(1) == '*') {
          throw new IOException(
              String.format(
                  CliMessages.EXCEPTION_UNTERMINATED_BLOCK_COMMENT_STARTING_AT_LINE_ARG_E08CEA95,
                  token.getLine()));
        }
        if (token.getType() == RelationalSqlLexer.SEMICOLON || token.getType() == Token.EOF) {
          if (hasStatement) {
            consumer.accept(sql.toString());
          }
          if (token.getType() == Token.EOF) {
            return;
          }
          // nextToken() released its marks. Rebase ANTLR's int index but keep buffered lookahead.
          currentCharIndex = 0;
          sql.setLength(0);
          hasStatement = false;
        } else {
          String text = token.getText();
          // A matched string or identifier includes both quotes in a single token.
          if (token.getType() == RelationalSqlLexer.UNRECOGNIZED
              && ("'".equals(text) || "\"".equals(text) || "`".equals(text))) {
            throw new IOException(
                String.format(
                    CliMessages.EXCEPTION_UNTERMINATED_QUOTE_ARG_AT_LINE_ARG_D26DE017,
                    text,
                    token.getLine()));
          }
          sql.append(text);
          hasStatement |= token.getChannel() == Token.DEFAULT_CHANNEL;
        }
      }
    }
  }

  @Override
  protected void importSchemaFromCsvFile(File file) {
    throw new UnsupportedOperationException(CliMessages.NOT_SUPPORTED_YET);
  }
}
