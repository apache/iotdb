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
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.utils.NodeUrlUtils;
import org.apache.iotdb.exception.ArgsErrorException;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.session.Session;
import org.apache.iotdb.tool.common.Constants;
import org.apache.iotdb.tool.common.ImportTsFileOperation;
import org.apache.iotdb.tool.common.OptionsUtil;

import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.CommandLineParser;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Options;
import org.apache.commons.cli.ParseException;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.external.commons.lang3.ObjectUtils;
import org.apache.tsfile.external.commons.lang3.StringUtils;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.net.UnknownHostException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

public class ImportData extends AbstractDataTool {

  private static final IoTPrinter ioTPrinter = new IoTPrinter(System.out);
  private static Session session;

  public static void main(String[] args) throws IoTDBConnectionException {
    Options helpOptions = OptionsUtil.createHelpOptions();
    Options tsFileOptions = OptionsUtil.createImportTsFileOptions();
    Options csvOptions = OptionsUtil.createImportCsvOptions();
    Options sqlOptions = OptionsUtil.createImportSqlOptions();
    HelpFormatter hf = new HelpFormatter();
    hf.setOptionComparator(null);
    hf.setWidth(Constants.MAX_HELP_CONSOLE_WIDTH);
    CommandLine commandLine = null;
    CommandLineParser parser = new DefaultParser();

    if (args == null || args.length == 0) {
      printHelpOptions(
          Constants.IMPORT_CLI_HEAD,
          Constants.IMPORT_CLI_PREFIX,
          hf,
          tsFileOptions,
          csvOptions,
          sqlOptions,
          true);
      System.exit(Constants.CODE_ERROR);
    }
    try {
      commandLine = parser.parse(helpOptions, args, true);
    } catch (org.apache.commons.cli.ParseException e) {
      printHelpOptions(
          Constants.IMPORT_CLI_HEAD,
          Constants.IMPORT_CLI_PREFIX,
          hf,
          tsFileOptions,
          csvOptions,
          sqlOptions,
          true);
      System.exit(Constants.CODE_ERROR);
    }
    final List<String> argList = Arrays.asList(args);
    int sql_dialect = argList.indexOf(Constants.MINUS + Constants.SQL_DIALECT_ARGS); // -sql_dialect
    if (sql_dialect >= 0) {
      // sql_dialect specified (default: tree)
      final String sqlDialectValue = argList.get(sql_dialect + 1);
      if (Constants.SQL_DIALECT_VALUE_TABLE.equalsIgnoreCase(sqlDialectValue)) {
        sqlDialectTree = false;
        tsFileOptions = OptionsUtil.createTableImportTsFileOptions();
        csvOptions = OptionsUtil.createTableImportCsvOptions();
        sqlOptions = OptionsUtil.createTableImportSqlOptions();
      } else if (!Constants.SQL_DIALECT_VALUE_TREE.equalsIgnoreCase(sqlDialectValue)) {
        // sql_dialect neither tree nor table
        ioTPrinter.println(
            String.format(
                CliMessages.LOG_SQL_DIALECT_ARG_IS_NOT_SUPPORT_5301233A, sqlDialectValue));
        printHelpOptions(
            Constants.IMPORT_CLI_HEAD,
            Constants.IMPORT_CLI_PREFIX,
            hf,
            tsFileOptions,
            csvOptions,
            sqlOptions,
            true);
        System.exit(Constants.CODE_ERROR);
      }
    }
    int ftIndex = argList.indexOf(Constants.MINUS + Constants.FILE_TYPE_ARGS); // -ft
    if (ftIndex < 0) {
      ftIndex = argList.indexOf(Constants.MINUS + Constants.FILE_TYPE_NAME); // -file_type
    }
    int helpIndex = argList.indexOf(Constants.MINUS + Constants.HELP_ARGS);
    if (helpIndex >= 0) {
      fileType = argList.get(helpIndex + 1);
      if (StringUtils.isNotBlank(fileType)) {
        // print help info according to file type
        if (Constants.TSFILE_SUFFIXS.equalsIgnoreCase(fileType)) {
          printHelpOptions(null, Constants.IMPORT_CLI_PREFIX, hf, tsFileOptions, null, null, false);
        } else if (Constants.CSV_SUFFIXS.equalsIgnoreCase(fileType)) {
          printHelpOptions(null, Constants.IMPORT_CLI_PREFIX, hf, null, csvOptions, null, false);
        } else if (Constants.SQL_SUFFIXS.equalsIgnoreCase(fileType)) {
          printHelpOptions(null, Constants.IMPORT_CLI_PREFIX, hf, null, null, sqlOptions, false);
        } else {
          ioTPrinter.println(
              String.format(CliMessages.LOG_FILE_TYPE_ARG_IS_NOT_SUPPORT_D210E109, fileType));
          printHelpOptions(
              Constants.IMPORT_CLI_HEAD,
              Constants.IMPORT_CLI_PREFIX,
              hf,
              tsFileOptions,
              csvOptions,
              sqlOptions,
              true);
        }
      } else {
        // print help info for all file types
        printHelpOptions(
            Constants.IMPORT_CLI_HEAD,
            Constants.IMPORT_CLI_PREFIX,
            hf,
            tsFileOptions,
            csvOptions,
            sqlOptions,
            true);
      }
      System.exit(Constants.CODE_ERROR);
    } else if (ftIndex >= 0) {
      fileType = argList.get(ftIndex + 1);
      if (StringUtils.isNotBlank(fileType)) {
        // parse command line according to file type
        if (Constants.TSFILE_SUFFIXS.equalsIgnoreCase(fileType)) {
          try {
            commandLine = parser.parse(tsFileOptions, args);
          } catch (ParseException e) {
            ioTPrinter.println(
                String.format(
                    CliMessages.EXCEPTION_PARSE_ERROR_ARG_DA103556,
                    Objects.toString(e.getMessage())));
            printHelpOptions(
                null, Constants.IMPORT_CLI_PREFIX, hf, tsFileOptions, null, null, false);
            System.exit(Constants.CODE_ERROR);
          }
        } else if (Constants.CSV_SUFFIXS.equalsIgnoreCase(fileType)) {
          try {
            commandLine = parser.parse(csvOptions, args);
          } catch (ParseException e) {
            ioTPrinter.println(
                String.format(
                    CliMessages.EXCEPTION_PARSE_ERROR_ARG_DA103556,
                    Objects.toString(e.getMessage())));
            printHelpOptions(null, Constants.IMPORT_CLI_PREFIX, hf, null, csvOptions, null, false);
            System.exit(Constants.CODE_ERROR);
          }
        } else if (Constants.SQL_SUFFIXS.equalsIgnoreCase(fileType)) {
          try {
            commandLine = parser.parse(sqlOptions, args);
          } catch (ParseException e) {
            ioTPrinter.println(
                String.format(
                    CliMessages.EXCEPTION_PARSE_ERROR_ARG_DA103556,
                    Objects.toString(e.getMessage())));
            printHelpOptions(null, Constants.IMPORT_CLI_PREFIX, hf, null, null, sqlOptions, false);
            System.exit(Constants.CODE_ERROR);
          }
        } else {
          ioTPrinter.println(
              String.format(CliMessages.LOG_FILE_TYPE_ARG_IS_NOT_SUPPORT_D210E109, fileType));
          printHelpOptions(
              Constants.IMPORT_CLI_HEAD,
              Constants.IMPORT_CLI_PREFIX,
              hf,
              tsFileOptions,
              csvOptions,
              sqlOptions,
              true);
          System.exit(Constants.CODE_ERROR);
        }
      } else {
        ioTPrinter.println(
            String.format(Constants.REQUIRED_ARGS_ERROR_MSG, Constants.FILE_TYPE_NAME));
        System.exit(Constants.CODE_ERROR);
      }
    } else {
      ioTPrinter.println(
          String.format(Constants.REQUIRED_ARGS_ERROR_MSG, Constants.FILE_TYPE_NAME));
      System.exit(Constants.CODE_ERROR);
    }

    try {
      parseBasicParams(commandLine);
      String filename = commandLine.getOptionValue(Constants.FILE_ARGS);
      if (filename == null) {
        ioTPrinter.println(Constants.IMPORT_CLI_HEAD);
        printHelpOptions(
            null, Constants.IMPORT_CLI_PREFIX, hf, tsFileOptions, csvOptions, sqlOptions, true);
        System.exit(Constants.CODE_ERROR);
      }
      parseSpecialParams(commandLine);
    } catch (ArgsErrorException e) {
      ioTPrinter.println(
          String.format(
              CliMessages.EXCEPTION_ARGS_ERROR_ARG_E49DCA27, Objects.toString(e.getMessage())));
      System.exit(Constants.CODE_ERROR);
    } catch (Exception e) {
      ioTPrinter.println(
          String.format(
              CliMessages.EXCEPTION_ENCOUNTER_AN_ERROR_BECAUSE_ARG_49284363,
              Objects.toString(e.getMessage())));
      System.exit(Constants.CODE_ERROR);
    }
    int resultCode =
        importFromTargetPathAsync(sqlDialectTree ? new ImportDataTree() : new ImportDataTable());
    System.exit(resultCode);
  }

  private static void parseSpecialParams(CommandLine commandLine) throws ArgsErrorException {
    timeZoneID = commandLine.getOptionValue(Constants.TIME_ZONE_ARGS);
    if (!sqlDialectTree && Constants.CSV_SUFFIXS.equalsIgnoreCase(fileType)) {
      zoneId = timeZoneID == null ? ZoneId.systemDefault() : ZoneId.of(timeZoneID);
    }
    targetPath = commandLine.getOptionValue(Constants.FILE_ARGS);
    if (commandLine.getOptionValue(Constants.BATCH_POINT_SIZE_ARGS) != null) {
      batchPointSize =
          Integer.parseInt(commandLine.getOptionValue(Constants.BATCH_POINT_SIZE_ARGS));
    }
    if (commandLine.getOptionValue(Constants.FAIL_DIR_ARGS) != null) {
      failedFileDirectory = commandLine.getOptionValue(Constants.FAIL_DIR_ARGS);
      File file = new File(failedFileDirectory);
      if (!file.isDirectory()) {
        file.mkdir();
        failedFileDirectory = file.getAbsolutePath() + File.separator;
      } else if (!failedFileDirectory.endsWith("/") && !failedFileDirectory.endsWith("\\")) {
        failedFileDirectory += File.separator;
      }
    }
    if (commandLine.getOptionValue(Constants.ALIGNED_ARGS) != null) {
      aligned = Boolean.valueOf(commandLine.getOptionValue(Constants.ALIGNED_ARGS));
    }
    if (commandLine.getOptionValue(Constants.THREAD_NUM_ARGS) != null) {
      threadNum = Integer.parseInt(commandLine.getOptionValue(Constants.THREAD_NUM_ARGS));
      if (threadNum <= 0) {
        ioTPrinter.println(
            String.format(
                CliMessages
                    .LOG_ERROR_INVALID_THREAD_NUMBER_ARG_PLEASE_SET_A_POSITIVE_INTEGER_AFD679CF,
                threadNum));
        System.exit(Constants.CODE_ERROR);
      }
    }
    if (commandLine.getOptionValue(Constants.TIMESTAMP_PRECISION_ARGS) != null) {
      timestampPrecision = commandLine.getOptionValue(Constants.TIMESTAMP_PRECISION_ARGS);
    }
    final String[] opTypeInferValues = commandLine.getOptionValues(Constants.TYPE_INFER_ARGS);
    if (opTypeInferValues != null && opTypeInferValues.length > 0) {
      for (String opTypeInferValue : opTypeInferValues) {
        if (opTypeInferValue.contains("=")) {
          final String[] typeInfoExpressionArr = opTypeInferValue.split("=");
          final String key = typeInfoExpressionArr[0];
          final String value = typeInfoExpressionArr[1];
          applyTypeInferArgs(key, value);
        }
      }
    }
    if (commandLine.getOptionValue(Constants.LINES_PER_FAILED_FILE_ARGS) != null) {
      linesPerFailedFile =
          Integer.parseInt(commandLine.getOptionValue(Constants.LINES_PER_FAILED_FILE_ARGS));
    }
    if (commandLine.getOptionValue(Constants.DB_ARGS) != null) {
      database = commandLine.getOptionValue(Constants.DB_ARGS);
    }
    if (commandLine.getOptionValue(Constants.TABLE_ARGS) != null) {
      table = commandLine.getOptionValue(Constants.TABLE_ARGS);
    }
    if (commandLine.getOptionValue(Constants.START_TIME_ARGS) != null) {
      startTime = commandLine.getOptionValue(Constants.START_TIME_ARGS);
    }
    if (commandLine.getOptionValue(Constants.END_TIME_ARGS) != null) {
      endTime = commandLine.getOptionValue(Constants.END_TIME_ARGS);
    }
    try {
      isRemoteLoad = !NodeUrlUtils.containsLocalAddress(Collections.singletonList(host));
      if (!sqlDialectTree && isRemoteLoad && Constants.TSFILE_SUFFIXS.equalsIgnoreCase(fileType)) {
        ioTPrinter.println(
            String.format(
                CliMessages
                    .LOG_HOST_ARG_IS_REMOTE_LOAD_ONLY_LOCAL_LOAD_IS_SUPPORTED_IN_TABLE_MODEL_AB4AEC31,
                Objects.toString(host)));
      }
    } catch (UnknownHostException e) {
      ioTPrinter.println(
          String.format(
              CliMessages.LOG_UNKNOWN_HOST_ARG_EXCEPTION_ARG_WILL_USE_LOCAL_LOAD_28E4A226,
              Objects.toString(host),
              Objects.toString(e.getMessage())));
    }
    final String os = commandLine.getOptionValue(Constants.ON_SUCCESS_ARGS);
    final String onSuccess = StringUtils.isNotBlank(os) ? os.trim().toLowerCase() : null;
    final String of = commandLine.getOptionValue(Constants.ON_FAIL_ARGS);
    final String onFail = StringUtils.isNotBlank(of) ? of.trim().toLowerCase() : null;
    if (Constants.TSFILE_SUFFIXS.equalsIgnoreCase(fileType)
        && (!ImportTsFileOperation.isValidOperation(onSuccess)
            || !ImportTsFileOperation.isValidOperation(onFail))) {
      ioTPrinter.println(
          CliMessages.LOG_ARGS_ERROR_OS_OF_MUST_BE_ONE_OF_NONE_MV_CP_DELETE_6E478D75);
      System.exit(Constants.CODE_ERROR);
    }
    if (Constants.TSFILE_SUFFIXS.equalsIgnoreCase(fileType)) {
      boolean isSuccessDirEqualsSourceDir = false;
      if (ImportTsFileOperation.MV.name().equalsIgnoreCase(onSuccess)
          || ImportTsFileOperation.CP.name().equalsIgnoreCase(onSuccess)) {
        File dir = createSuccessDir(commandLine);
        isSuccessDirEqualsSourceDir = isFileStoreEquals(targetPath, dir);
      }

      boolean isFailDirEqualsSourceDir = false;
      if (ImportTsFileOperation.MV.name().equalsIgnoreCase(onFail)
          || ImportTsFileOperation.CP.name().equalsIgnoreCase(onFail)) {
        File dir = createFailDir(commandLine);
        isFailDirEqualsSourceDir = isFileStoreEquals(targetPath, dir);
      }
      successOperation = ImportTsFileOperation.getOperation(onSuccess, isSuccessDirEqualsSourceDir);
      failOperation = ImportTsFileOperation.getOperation(onFail, isFailDirEqualsSourceDir);
    }
    if (!sqlDialectTree
        && Constants.CSV_SUFFIXS.equalsIgnoreCase(fileType)
        && StringUtils.isBlank(table)) {
      ioTPrinter.println(
          CliMessages.MESSAGE_INVALID_ARGS_REQUIRED_VALUES_FOR_OPTION_TABLE_NOT_PROVIDED_4BC3FCFA);
      System.exit(Constants.CODE_ERROR);
    }
  }

  public static boolean isFileStoreEquals(String pathString, File dir) {
    try {
      return Objects.equals(
          Files.getFileStore(Paths.get(pathString)), Files.getFileStore(dir.toPath()));
    } catch (IOException e) {
      ioTPrinter.println(
          String.format(
              CliMessages.LOG_IOEXCEPTION_WHEN_CHECKING_FILE_STORE_ARG_B5302D40,
              Objects.toString(e.getMessage())));
      return false;
    }
  }

  public static File createSuccessDir(CommandLine commandLine) {
    if (commandLine.getOptionValue(Constants.SUCCESS_DIR_ARGS) != null) {
      successDir = commandLine.getOptionValue(Constants.SUCCESS_DIR_ARGS);
    }
    File file = new File(successDir);
    if (!file.isDirectory()) {
      if (!file.mkdirs()) {
        ioTPrinter.println(
            String.format(
                CliMessages.LOG_FAILED_TO_CREATE_ARG_ARG_3A4A1CFA,
                Constants.SUCCESS_DIR_NAME,
                successDir));
        System.exit(Constants.CODE_ERROR);
      }
    }
    return file;
  }

  public static File createFailDir(CommandLine commandLine) {
    if (commandLine.getOptionValue(Constants.FAIL_DIR_ARGS) != null) {
      failDir = commandLine.getOptionValue(Constants.FAIL_DIR_ARGS);
    }
    File file = new File(failDir);
    if (!file.isDirectory()) {
      if (!file.mkdirs()) {
        ioTPrinter.println(
            String.format(
                CliMessages.LOG_FAILED_TO_CREATE_ARG_ARG_3A4A1CFA,
                Constants.FAIL_DIR_NAME,
                failDir));
        System.exit(Constants.CODE_ERROR);
      }
    }
    return file;
  }

  private static void applyTypeInferArgs(String key, String value) throws ArgsErrorException {
    if (!Constants.TYPE_INFER_KEY_DICT.containsKey(key)) {
      throw new ArgsErrorException(String.format(CliMessages.UNKNOWN_TYPE_INFER_KEY, key));
    }
    if (!Constants.TYPE_INFER_VALUE_DICT.containsKey(value)) {
      throw new ArgsErrorException(String.format(CliMessages.UNKNOWN_TYPE_INFER_VALUE, value));
    }
    if (key.equals(Constants.DATATYPE_NAN)
        && !(value.equals(Constants.DATATYPE_FLOAT)
            || value.equals(Constants.DATATYPE_DOUBLE)
            || value.equals(Constants.DATATYPE_TEXT)
            || value.equals(Constants.DATATYPE_STRING))) {
      throw new ArgsErrorException(String.format(CliMessages.NAN_CANNOT_CONVERT, value));
    }
    if (key.equals(Constants.DATATYPE_BOOLEAN)
        && !(value.equals(Constants.DATATYPE_BOOLEAN)
            || value.equals(Constants.DATATYPE_TEXT)
            || value.equals(Constants.DATATYPE_STRING))) {
      throw new ArgsErrorException(String.format(CliMessages.BOOLEAN_CANNOT_CONVERT, value));
    }
    if (key.equals(Constants.DATATYPE_DATE)
        && !(value.equals(Constants.DATATYPE_DATE)
            || value.equals(Constants.DATATYPE_TEXT)
            || value.equals(Constants.DATATYPE_STRING))) {
      throw new ArgsErrorException(String.format(CliMessages.DATE_CANNOT_CONVERT, value));
    }
    if (key.equals(Constants.DATATYPE_TIMESTAMP)
        && !(value.equals(Constants.DATATYPE_TIMESTAMP)
            || value.equals(Constants.DATATYPE_TEXT)
            || value.equals(Constants.DATATYPE_STRING)
            || value.equals(Constants.DATATYPE_DOUBLE)
            || value.equals(Constants.DATATYPE_LONG))) {
      throw new ArgsErrorException(String.format(CliMessages.TIMESTAMP_CANNOT_CONVERT, value));
    }
    if (key.equals(Constants.DATATYPE_BLOB) && !(value.equals(Constants.DATATYPE_BLOB))) {
      throw new ArgsErrorException(String.format(CliMessages.BLOB_CANNOT_CONVERT, value));
    }
    final TSDataType srcType = Constants.TYPE_INFER_VALUE_DICT.get(key);
    final TSDataType dstType = Constants.TYPE_INFER_VALUE_DICT.get(value);
    if (dstType.getType() < srcType.getType()) {
      throw new ArgsErrorException(String.format(CliMessages.CANNOT_CONVERT, key, value));
    }
    Constants.TYPE_INFER_KEY_DICT.put(key, Constants.TYPE_INFER_VALUE_DICT.get(value));
  }

  static int importFromTargetPathAsync(AbstractImportData importData) {
    try {
      importData.init();
      final File file = new File(targetPath);
      if (!file.isFile() && !file.isDirectory()) {
        ioTPrinter.println(
            String.format(
                CliMessages.MESSAGE_SOURCE_FILE_OR_DIRECTORY_ARG_DOES_NOT_EXIST_0299DF95,
                targetPath));
        System.exit(Constants.CODE_ERROR);
      }
      return AbstractImportData.init(importData) ? Constants.CODE_OK : Constants.CODE_ERROR;
    } catch (InterruptedException e) {
      ioTPrinter.println(
          String.format(CliMessages.LOG_IMPORT_TSFILE_FAIL_ARG_6A83990E, e.getMessage()));
      Thread.currentThread().interrupt();
      return Constants.CODE_ERROR;
    } catch (Exception e) {
      ioTPrinter.println(
          String.format(CliMessages.LOG_IMPORT_TSFILE_FAIL_ARG_6A83990E, e.getMessage()));
      return Constants.CODE_ERROR;
    }
  }

  /**
   * Imports a file or the files in a directory for the CLI import command.
   *
   * @param host
   * @param port
   * @param username
   * @param password
   * @param targetPath the file or directory to import
   * @param timeZone
   * @return the import status, including {@link Constants#CODE_ERROR} if a SQL statement fails
   * @throws IoTDBConnectionException
   */
  @SuppressWarnings({"squid:S2093"}) // ignore try-with-resources
  public static int importFromTargetPath(
      String host, int port, String username, String password, String targetPath, String timeZone)
      throws IoTDBConnectionException {
    boolean sqlImportSucceeded = true;
    try {
      session = new Session(host, port, username, password, false);
      session.open(false);
      timeZoneID = timeZone;
      setTimeZone();

      File file = new File(targetPath);
      if (file.isFile()) {
        if (file.getName().endsWith("." + Constants.SQL_SUFFIXS)) {
          sqlImportSucceeded = importFromSqlFile(session, file);
        } else {
          importFromSingleFile(session, file);
        }
      } else if (file.isDirectory()) {
        File[] files = file.listFiles();
        if (files == null) {
          return Constants.CODE_OK;
        }

        for (File subFile : files) {
          if (subFile.isFile()) {
            if (subFile.getName().endsWith("." + Constants.SQL_SUFFIXS)) {
              if (!importFromSqlFile(session, subFile)) {
                sqlImportSucceeded = false;
              }
            } else {
              importFromSingleFile(session, subFile);
            }
          }
        }
      } else {
        ioTPrinter.println(CliMessages.LOG_FILE_NOT_FOUND_D5ED74DC);
        return Constants.CODE_ERROR;
      }
    } catch (IoTDBConnectionException | StatementExecutionException e) {
      ioTPrinter.println(
          String.format(
              CliMessages.LOG_ENCOUNTER_AN_ERROR_WHEN_CONNECTING_TO_SERVER_BECAUSE_ARG_68D0B497,
              Objects.toString(e.getMessage())));
      return Constants.CODE_ERROR;
    } finally {
      if (session != null) {
        session.close();
      }
    }
    return sqlImportSucceeded ? Constants.CODE_OK : Constants.CODE_ERROR;
  }

  private static void setTimeZone() throws IoTDBConnectionException, StatementExecutionException {
    if (timeZoneID != null) {
      session.setTimeZone(timeZoneID);
    }
    zoneId = ZoneId.of(session.getTimeZone());
  }

  /**
   * import the CSV file and load headers and records. Available for Cli import
   *
   * @param file the File object of the CSV file that you want to import.
   */
  private static void importFromSingleFile(Session session, File file) {
    if (file.getName().endsWith(Constants.CSV_SUFFIXS)
        || file.getName().endsWith(Constants.TXT_SUFFIXS)) {
      try {
        CSVParser csvRecords = readCsvFile(file.getAbsolutePath());
        List<String> headerNames = csvRecords.getHeaderNames();
        Stream<CSVRecord> records = csvRecords.stream();
        if (headerNames.isEmpty()) {
          ioTPrinter.println(CliMessages.LOG_EMPTY_FILE_83778141);
          return;
        }
        if (!timeColumn.equalsIgnoreCase(filterBomHeader(headerNames.get(0)))) {
          ioTPrinter.println(CliMessages.LOG_THE_FIRST_FIELD_OF_HEADER_MUST_BE_TIME_F48E3999);
          return;
        }
        String failedFilePath = null;
        if (failedFileDirectory == null) {
          failedFilePath = file.getAbsolutePath() + ".failed";
        } else {
          failedFilePath = failedFileDirectory + file.getName() + ".failed";
        }
        if (!deviceColumn.equalsIgnoreCase(headerNames.get(1))) {
          writeDataAlignedByTime(session, headerNames, records, failedFilePath);
        } else {
          writeDataAlignedByDevice(session, headerNames, records, failedFilePath);
        }
      } catch (IOException | IllegalPathException e) {
        ioTPrinter.println(
            String.format(
                CliMessages.LOG_CSV_FILE_READ_EXCEPTION_BECAUSE_ARG_5EE7AFBF,
                Objects.toString(e.getMessage())));
      }
    } else {
      ioTPrinter.println(CliMessages.LOG_THE_FILE_NAME_MUST_END_WITH_CSV_OR_TXT_0C020AB3);
    }
  }

  /** Returns whether the file was read and every SQL statement executed successfully. */
  @SuppressWarnings("java:S2259")
  private static boolean importFromSqlFile(Session session, File file) {
    ArrayList<List<Object>> failedRecords = new ArrayList<>();
    String failedFilePath = null;
    if (failedFileDirectory == null) {
      failedFilePath = file.getAbsolutePath() + ".failed";
    } else {
      failedFilePath = failedFileDirectory + file.getName() + ".failed";
    }
    try (BufferedReader br = new BufferedReader(new FileReader(file.getAbsolutePath()))) {
      String sql;
      while ((sql = br.readLine()) != null) {
        if (sql.isBlank()) {
          continue;
        }
        try {
          session.executeNonQueryStatement(sql);
        } catch (IoTDBConnectionException | StatementExecutionException e) {
          failedRecords.add(Arrays.asList(sql));
        }
      }
      if (failedRecords.isEmpty()) {
        ioTPrinter.println(
            String.format(CliMessages.LOG_ARG_IMPORT_COMPLETELY_790B9524, file.getName()));
        return true;
      }
    } catch (IOException e) {
      ioTPrinter.println(
          String.format(
              CliMessages.EXCEPTION_SQL_FILE_READ_EXCEPTION_BECAUSE_ARG_1626B867,
              Objects.toString(e.getMessage())));
    }
    if (!failedRecords.isEmpty()) {
      ioTPrinter.println(
          String.format(
              CliMessages.LOG_FAILED_SQL_STATEMENTS_IN_ARG_ARG_872B53D7,
              file.getName(),
              failedRecords.size()));
      FileWriter writer = null;
      try {
        writer = new FileWriter(failedFilePath);
        for (List<Object> failedRecord : failedRecords) {
          writer.write(failedRecord.get(0).toString() + "\n");
        }
      } catch (IOException e) {
        ioTPrinter.println(
            String.format(
                CliMessages.EXCEPTION_CANNOT_DUMP_FAIL_RESULT_BECAUSE_ARG_5C6E82E0,
                Objects.toString(e.getMessage())));
      } finally {
        if (ObjectUtils.isNotEmpty(writer)) {
          try {
            writer.flush();
            writer.close();
          } catch (IOException e) {
          }
        }
      }
    }
    return false;
  }
}
