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
import org.apache.iotdb.cli.type.ExitType;
import org.apache.iotdb.cli.utils.CliContext;
import org.apache.iotdb.cli.utils.IoTPrinter;
import org.apache.iotdb.cli.utils.JlineUtils;
import org.apache.iotdb.exception.ArgsErrorException;
import org.apache.iotdb.session.Session;
import org.apache.iotdb.session.pool.SessionPool;
import org.apache.iotdb.session.pool.TableSessionPoolBuilder;
import org.apache.iotdb.tool.common.Constants;

import org.apache.commons.cli.CommandLine;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVPrinter;
import org.apache.commons.csv.QuoteMode;
import org.apache.ratis.thirdparty.com.google.gson.Gson;
import org.apache.ratis.thirdparty.com.google.gson.GsonBuilder;
import org.apache.ratis.thirdparty.com.google.gson.Strictness;
import org.apache.ratis.thirdparty.com.google.gson.stream.JsonReader;
import org.apache.ratis.thirdparty.com.google.gson.stream.JsonToken;
import org.apache.tsfile.external.commons.lang3.StringUtils;
import org.jline.reader.LineReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.LongAdder;

public abstract class AbstractSchemaTool {

  protected static String host;
  protected static String port;
  protected static String table;
  protected static String database;
  protected static String username;
  protected static String password;
  protected static Boolean useSsl;
  protected static String trustStore;
  protected static String trustStorePwd;
  protected static String keyStore;
  protected static String keyStorePwd;
  protected static String sslProtocol;
  protected static Session session;
  protected static String queryPath;
  protected static int threadNum = 8;
  protected static String targetPath;
  protected static Boolean sqlDialectTree = true;
  protected static long timeout = 60000;
  protected static String targetDirectory;
  protected static Boolean aligned = false;
  protected static int linesPerFile = 10000;
  protected static String failedFileDirectory = null;
  protected static int batchPointSize = Constants.BATCH_POINT_SIZE;
  protected static int linesPerFailedFile = Constants.BATCH_POINT_SIZE;
  protected static String targetFile = Constants.DUMP_FILE_NAME_DEFAULT;
  protected static final LongAdder loadFileSuccessfulNum = new LongAdder();

  /** Set when an imported file ran out of connection retries, so the import exits non-zero. */
  protected static volatile boolean connectionFailed = false;

  private static final IoTPrinter ioTPrinter = new IoTPrinter(System.out);
  private static final Logger LOGGER = LoggerFactory.getLogger(AbstractSchemaTool.class);

  protected AbstractSchemaTool() {}

  protected static Session.Builder configureSsl(Session.Builder builder) {
    builder.useSSL(true).trustStore(trustStore).trustStorePwd(trustStorePwd);
    if (keyStore != null) {
      builder.keyStore(keyStore).keyStorePwd(keyStorePwd);
    }
    if (sslProtocol != null) {
      builder.sslProtocol(sslProtocol);
    }
    return builder;
  }

  protected static SessionPool.Builder configureSsl(SessionPool.Builder builder) {
    builder.useSSL(true).trustStore(trustStore).trustStorePwd(trustStorePwd);
    if (keyStore != null) {
      builder.keyStore(keyStore).keyStorePwd(keyStorePwd);
    }
    if (sslProtocol != null) {
      builder.sslProtocol(sslProtocol);
    }
    return builder;
  }

  protected static TableSessionPoolBuilder configureSsl(TableSessionPoolBuilder builder) {
    builder.useSSL(true).trustStore(trustStore).trustStorePwd(trustStorePwd);
    if (keyStore != null) {
      builder.keyStore(keyStore).keyStorePwd(keyStorePwd);
    }
    if (sslProtocol != null) {
      builder.sslProtocol(sslProtocol);
    }
    return builder;
  }

  protected static String checkRequiredArg(
      String arg, String name, CommandLine commandLine, String defaultValue)
      throws ArgsErrorException {
    String str = commandLine.getOptionValue(arg);
    if (str == null) {
      if (StringUtils.isNotBlank(defaultValue)) {
        return defaultValue;
      }
      String msg =
          String.format(
              CliMessages.MESSAGE_REQUIRED_VALUES_FOR_OPTION_ARG_NOT_PROVIDED_86467CA2, name);
      throw new ArgsErrorException(msg);
    }
    return str;
  }

  protected static void parseBasicParams(CommandLine commandLine)
      throws ArgsErrorException, IOException {
    host =
        checkRequiredArg(
            Constants.HOST_ARGS, Constants.HOST_NAME, commandLine, Constants.HOST_DEFAULT_VALUE);
    port =
        checkRequiredArg(
            Constants.PORT_ARGS, Constants.PORT_NAME, commandLine, Constants.PORT_DEFAULT_VALUE);
    username =
        checkRequiredArg(
            Constants.USERNAME_ARGS,
            Constants.USERNAME_NAME,
            commandLine,
            Constants.USERNAME_DEFAULT_VALUE);
    CliContext cliCtx = new CliContext(System.in, System.out, System.err, ExitType.SYSTEM_EXIT);
    LineReader lineReader = JlineUtils.getLineReader(cliCtx, username, host, port);
    cliCtx.setLineReader(lineReader);
    String useSslStr = commandLine.getOptionValue(Constants.USE_SSL_ARGS);
    useSsl = Boolean.parseBoolean(useSslStr);
    if (useSsl) {
      sslProtocol = commandLine.getOptionValue(Constants.SSL_PROTOCOL_ARGS);
      String givenTS = commandLine.getOptionValue(Constants.TRUST_STORE_ARGS);
      if (givenTS != null) {
        trustStore = givenTS;
      } else {
        trustStore =
            cliCtx
                .getLineReader()
                .readLine(CliMessages.MESSAGE_PLEASE_INPUT_YOUR_TRUST_STORE_387CF139, '\0');
      }
      String givenTPW = commandLine.getOptionValue(Constants.TRUST_STORE_PWD_ARGS);
      if (givenTPW != null) {
        trustStorePwd = givenTPW;
      } else {
        trustStorePwd =
            cliCtx
                .getLineReader()
                .readLine(CliMessages.MESSAGE_PLEASE_INPUT_YOUR_TRUST_STORE_PWD_F402D8D9, '\0');
      }
      keyStore = commandLine.getOptionValue(Constants.KEY_STORE_ARGS);
      keyStorePwd = commandLine.getOptionValue(Constants.KEY_STORE_PWD_ARGS);
      if (keyStore != null && keyStorePwd == null) {
        keyStorePwd =
            cliCtx
                .getLineReader()
                .readLine(CliMessages.MESSAGE_PLEASE_INPUT_YOUR_KEY_STORE_PWD_D18797A4, '\0');
      } else if (keyStore == null && keyStorePwd != null) {
        keyStore =
            cliCtx
                .getLineReader()
                .readLine(CliMessages.MESSAGE_PLEASE_INPUT_YOUR_KEY_STORE_F2FBBF40, '\0');
      }
    }
    boolean hasPw = commandLine.hasOption(Constants.PW_ARGS);
    if (hasPw) {
      String inputPassword = commandLine.getOptionValue(Constants.PW_ARGS);
      if (inputPassword != null) {
        password = inputPassword;
      } else {
        password =
            cliCtx
                .getLineReader()
                .readLine(CliMessages.MESSAGE_PLEASE_INPUT_YOUR_PASSWORD_72B23434, '\0');
      }
    } else {
      password = Constants.PW_DEFAULT_VALUE;
    }
  }

  /**
   * write data to CSV file.
   *
   * @param records the records of CSV file
   * @param filePath the directory to save the file
   */
  public static Boolean writeCsvFile(List<List<Object>> records, String filePath) {
    return writeCsvFile(records, filePath, false);
  }

  /**
   * write data to CSV file.
   *
   * @param records the records of CSV file
   * @param filePath the directory to save the file
   * @param legacy write with the escaped delimiter of the legacy schema files instead of RFC4180
   *     quoting, i.e. the layout {@link ImportSchemaTree#readCsvFile(String)} selects for a file
   *     whose header has no Tags or Attributes column
   */
  public static Boolean writeCsvFile(List<List<Object>> records, String filePath, boolean legacy) {
    try {
      final CSVPrinterWrapper csvPrinterWrapper =
          new CSVPrinterWrapper(
              filePath, legacy ? createLegacyCsvFormat() : createRfc4180CsvFormat());
      for (List<Object> CsvRecord : records) {
        csvPrinterWrapper.printRecordLn(CsvRecord);
      }
      csvPrinterWrapper.flush();
      csvPrinterWrapper.close();
      return true;
    } catch (IOException e) {
      ioTPrinter.printException(e);
      return false;
    }
  }

  /**
   * The RFC4180 CSV layout of the schema files, i.e. the delimiter is {@code ','}, the quote char
   * is {@code '"'} and no escape char is configured. A JSON object cell is therefore always quoted
   * and its inner quotes are doubled, which is exactly what RFC4180 asks for.
   */
  static CSVFormat.Builder createRfc4180CsvFormat() {
    return CSVFormat.Builder.create(CSVFormat.DEFAULT)
        .setQuote('"')
        .setQuoteMode(QuoteMode.MINIMAL)
        .setRecordSeparator('\n');
  }

  /**
   * The CSV layout the legacy schema files were read and written with, i.e. a backtick quotes a
   * cell and a backslash escapes it. {@link ImportSchemaTree#readCsvFile(String)} parses a file
   * whose header has no Tags or Attributes column with exactly those settings, so a failed file
   * written for such a file has to quote the same way: {@link QuoteMode#NONE} would leave a
   * backtick, a delimiter or a backslash unescaped and the reader would split or requote the cell.
   */
  static CSVFormat.Builder createLegacyCsvFormat() {
    return CSVFormat.Builder.create(CSVFormat.DEFAULT)
        .setQuote('`')
        .setQuoteMode(QuoteMode.MINIMAL)
        .setEscape('\\')
        .setRecordSeparator('\n');
  }

  private static final Gson JSON_GSON = new GsonBuilder().disableHtmlEscaping().create();

  /**
   * Serializes tags or attributes into the compact JSON object cell of the schema file. Keys are
   * sorted so that repeated exports of the same schema are identical.
   *
   * @return an empty string when there is nothing to write, never {@code {}} or {@code null}
   */
  static String toJsonCell(Map<String, String> values) {
    if (values == null || values.isEmpty()) {
      return "";
    }
    return JSON_GSON.toJson(new TreeMap<>(values));
  }

  /**
   * Parses a Tags / Attributes cell written by {@link #toJsonCell(Map)}. The reader enforces the
   * JSON syntax, so a raw control character such as a literal tab inside a string, an invalid
   * escape such as {@code \'}, a trailing token and an unquoted token such as {@code {"room":yes}}
   * are all rejected; the document must be a JSON object whose values are strings.
   *
   * @return {@code null} when the cell carries no value, never an empty map
   * @throws IllegalArgumentException when the cell is not such an object
   */
  static Map<String, String> parseJsonCell(String cell) {
    if (cell == null) {
      return null;
    }
    String trimmed = cell.trim();
    if (trimmed.isEmpty() || "null".equals(trimmed)) {
      return null;
    }
    Map<String, String> values = parseStrictJsonObject(trimmed);
    return values.isEmpty() ? null : values;
  }

  private static Map<String, String> parseStrictJsonObject(String text) {
    JsonReader reader = new JsonReader(new StringReader(text));
    // setLenient(false) only selects LEGACY_STRICT, which still accepts a raw control character
    // inside a string and the escape \'.
    reader.setStrictness(Strictness.STRICT);
    Map<String, String> values = new TreeMap<>();
    try {
      reader.beginObject();
      while (reader.hasNext()) {
        String name = reader.nextName();
        if (reader.peek() != JsonToken.STRING) {
          throw new IllegalArgumentException(
              CliMessages.EXCEPTION_TAGS_AND_ATTRIBUTES_VALUES_MUST_BE_JSON_STRINGS_C0A5BF8E);
        }
        if (values.put(name, reader.nextString()) != null) {
          throw new IllegalArgumentException(
              String.format(
                  CliMessages.EXCEPTION_DUPLICATE_KEY_ARG_IN_A_JSON_OBJECT_F12787DC, name));
        }
      }
      reader.endObject();
      if (reader.peek() != JsonToken.END_DOCUMENT) {
        throw new IllegalArgumentException(
            CliMessages.EXCEPTION_TAGS_AND_ATTRIBUTES_CELLS_MUST_BE_A_JSON_OBJECT_567BB6E5);
      }
      return values;
    } catch (IOException e) {
      throw new IllegalArgumentException(
          CliMessages.EXCEPTION_TAGS_AND_ATTRIBUTES_CELLS_MUST_BE_A_JSON_OBJECT_567BB6E5, e);
    } catch (IllegalStateException e) {
      throw new IllegalArgumentException(
          CliMessages.EXCEPTION_TAGS_AND_ATTRIBUTES_CELLS_MUST_BE_A_JSON_OBJECT_567BB6E5, e);
    }
  }

  static class CSVPrinterWrapper {
    private final String filePath;
    private final CSVFormat csvFormat;
    private CSVPrinter csvPrinter;

    public CSVPrinterWrapper(String filePath) {
      this(filePath, createRfc4180CsvFormat());
    }

    CSVPrinterWrapper(String filePath, CSVFormat.Builder csvFormat) {
      this.filePath = filePath;
      this.csvFormat = csvFormat.setHeader().setSkipHeaderRecord(true).build();
    }

    public void printRecord(final Iterable<?> values) throws IOException {
      if (csvPrinter == null) {
        csvPrinter = csvFormat.print(new PrintWriter(filePath, StandardCharsets.UTF_8));
      }
      csvPrinter.printRecord(values);
    }

    public void printRecordLn(final Iterable<?> values) throws IOException {
      if (csvPrinter == null) {
        csvPrinter = csvFormat.print(new PrintWriter(filePath, StandardCharsets.UTF_8));
      }
      Iterator var2 = values.iterator();

      while (var2.hasNext()) {
        Object value = var2.next();
        csvPrinter.print(value);
      }
      csvPrinter.println();
    }

    public void print(Object value) {
      if (csvPrinter == null) {
        try {
          csvPrinter = csvFormat.print(new PrintWriter(filePath, StandardCharsets.UTF_8));
        } catch (IOException e) {
          ioTPrinter.printException(e);
          return;
        }
      }
      try {
        csvPrinter.print(value);
      } catch (IOException e) {
        ioTPrinter.printException(e);
      }
    }

    public void println() throws IOException {
      csvPrinter.println();
    }

    public void close() throws IOException {
      if (csvPrinter != null) {
        csvPrinter.close();
      }
    }

    public void flush() throws IOException {
      if (csvPrinter != null) {
        csvPrinter.flush();
      }
    }
  }
}
