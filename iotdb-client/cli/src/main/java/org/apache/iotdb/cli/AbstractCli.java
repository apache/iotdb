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

package org.apache.iotdb.cli;

import org.apache.iotdb.cli.i18n.CliMessages;
import org.apache.iotdb.cli.utils.CliContext;
import org.apache.iotdb.common.rpc.thrift.Model;
import org.apache.iotdb.exception.ArgsErrorException;
import org.apache.iotdb.jdbc.IoTDBConnection;
import org.apache.iotdb.jdbc.IoTDBJDBCResultSet;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.service.rpc.thrift.ServerProperties;
import org.apache.iotdb.tool.data.ImportData;

import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.Option;
import org.apache.commons.cli.Options;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.external.commons.lang3.ArrayUtils;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.service.TypeService;
import org.apache.tsfile.utils.BytesUtils;
import org.apache.tsfile.utils.DateUtils;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.UnSupportedDataTypeException;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import static org.apache.iotdb.jdbc.Config.SQL_DIALECT;

public abstract class AbstractCli {

  static String timestampPrecision = "ms";
  static String timeFormat = RpcUtils.DEFAULT_TIME_FORMAT;

  private static final TypeService<SqlValueGetter> SQL_VALUE_GETTER_SERVICE =
      type ->
          switch (type.getTypeEnum()) {
            case BOOLEAN, INT32, INT64, FLOAT, DOUBLE, TEXT, STRING, OBJECT ->
                (resultSet, columnIndex, zoneId) -> resultSet.getString(columnIndex);
            case VARIANT ->
                (resultSet, columnIndex, zoneId) -> {
                  TsPrimitiveType cell = resultSet.getObject(columnIndex, TsPrimitiveType.class);
                  if (cell == null) {
                    return null;
                  }
                  return cell.getDataType() == TSDataType.TIMESTAMP
                      ? RpcUtils.formatDatetime(
                          timeFormat, timestampPrecision, cell.getLong(), zoneId)
                      : resultSet.getString(columnIndex);
                };
            case BLOB ->
                (resultSet, columnIndex, zoneId) -> {
                  byte[] value = resultSet.getBytes(columnIndex);
                  return value == null ? null : BytesUtils.parseBlobByteArrayToString(value);
                };
            case DATE ->
                (resultSet, columnIndex, zoneId) -> {
                  int value = resultSet.getInt(columnIndex);
                  return resultSet.wasNull() ? null : DateUtils.formatDate(value);
                };
            case TIMESTAMP ->
                (resultSet, columnIndex, zoneId) -> {
                  long value = resultSet.getLong(columnIndex);
                  return resultSet.wasNull()
                      ? null
                      : RpcUtils.formatDatetime(timeFormat, timestampPrecision, value, zoneId);
                };
            case ROW, UNKNOWN, VECTOR ->
                throw new UnSupportedDataTypeException(
                    String.format(
                        CliMessages.EXCEPTION_UNSUPPORTED_DATA_TYPE_ARG_B411C29E,
                        type.getTypeEnum()));
          };

  static final String HOST_ARGS = "h";
  static final String HOST_NAME = "host";

  static final String HELP_ARGS = "help";

  static final String PORT_ARGS = "p";
  static final String PORT_NAME = "port";

  static final String PW_ARGS = "pw";
  private static final String PW_NAME = "password";

  static final String USERNAME_ARGS = "u";
  static final String USERNAME_NAME = "username";

  private static final String EXECUTE_ARGS = "e";

  static final String USE_SSL_ARGS = "usessl";
  static final String TRUST_STORE_ARGS = "ts";
  static final String KEY_STORE_ARGS = "ks";

  static final String TRUST_STORE_PWD_ARGS = "tpw";
  static final String KEY_STORE_PWD_ARGS = "kpw";

  static final String SSL_PROTOCOL_ARGS = "ssl_protocol";

  private static final String EXECUTE_NAME = "execute";

  private static final String USE_SSL = "use_ssl";
  private static final String TRUST_STORE = "trust_store";
  private static final String KEY_STORE = "key_store";

  private static final String TRUST_STORE_PWD = "trust_store_pwd";
  private static final String KEY_STORE_PWD = "key_store_pwd";
  private static final String SSL_PROTOCOL = "ssl_protocol";
  private static final String NULL = "null";

  static final int CODE_OK = 0;
  static final int CODE_ERROR = 1;

  static final String ISO8601_ARGS = "disableISO8601";
  static final String RPC_COMPRESS_ARGS = "c";
  private static final String RPC_COMPRESS_NAME = "rpcCompressed";
  static final String TIMEOUT_ARGS = "timeout";
  private static final String TIMEOUT_NAME = "queryTimeout";
  static final String SET_TIMESTAMP_DISPLAY = "set time_display_type";
  static final String SHOW_TIMESTAMP_DISPLAY = "show time_display_type";
  static final String SET_TIME_ZONE = "set time_zone";
  static final String SHOW_TIMEZONE = "show time_zone";
  static final String SET_FETCH_SIZE = "set fetch_size";
  static final String SHOW_FETCH_SIZE = "show fetch_size";
  private static final String HELP = "help";
  static final String IOTDB = "IoTDB";
  static String cliPrefix = IOTDB;
  static final String SCRIPT_HINT = "./start-cli.sh(start-cli.bat if Windows)";
  static final String QUIT_COMMAND = "quit";
  static final String EXIT_COMMAND = "exit";
  private static final String SHOW_METADATA_COMMAND = "show timeseries";
  static final int MAX_HELP_CONSOLE_WIDTH = 88;
  static final String TIMESTAMP_STR = "Time";
  private static final String IMPORT_CMD = "import";
  static int maxPrintRowCount = 1000;
  private static int fetchSize = 1000;
  static int queryTimeout = 0;
  private static boolean continuePrint = false;

  private static int lineCount = 0;
  private static final String SUCCESS_MESSAGE =
      CliMessages.EXCEPTION_THE_STATEMENT_IS_EXECUTED_SUCCESSFULLY_B07F8CCB;

  private static boolean isReachEnd = false;

  static String host = "127.0.0.1";
  static String port = "6667";
  static String username;
  // TODO: Make non-static
  static String password;
  // TODO: Make non-static
  static String useSsl;
  // TODO: Make non-static
  static String trustStore;
  // TODO: Make non-static
  static String trustStorePwd;
  static String keyStore;
  static String keyStorePwd;
  static String sslProtocol;

  static String execute;
  static boolean hasExecuteSQL = false;

  static Set<String> keywordSet = new HashSet<>();

  static ServerProperties properties = null;

  private static boolean cursorBeforeFirst = true;

  static int lastProcessStatus = CODE_OK;

  static String sqlDialect = "tree";
  static String usingDatabase = null;

  static void init() {
    keywordSet.add("-" + HOST_ARGS);
    keywordSet.add("-" + HELP_ARGS);
    keywordSet.add("-" + PORT_ARGS);
    keywordSet.add("-" + PW_ARGS);
    keywordSet.add("-" + USERNAME_ARGS);
    keywordSet.add("-" + USE_SSL_ARGS);
    keywordSet.add("-" + TRUST_STORE_ARGS);
    keywordSet.add("-" + TRUST_STORE_PWD_ARGS);
    keywordSet.add("-" + KEY_STORE_ARGS);
    keywordSet.add("-" + KEY_STORE_PWD_ARGS);
    keywordSet.add("-" + SSL_PROTOCOL_ARGS);
    keywordSet.add("-" + EXECUTE_ARGS);
    keywordSet.add("-" + ISO8601_ARGS);
    keywordSet.add("-" + RPC_COMPRESS_ARGS);
  }

  static Options createOptions() {
    Options options = new Options();
    Option help =
        new Option(
            HELP_ARGS, false, CliMessages.EXCEPTION_DISPLAY_HELP_INFORMATION_OPTIONAL_BF7EAC3D);
    help.setRequired(false);
    options.addOption(help);

    Option timeFormat =
        new Option(
            ISO8601_ARGS,
            false,
            CliMessages.EXCEPTION_DISPLAY_TIMESTAMP_IN_NUMERIC_FORMAT_OPTIONAL_74353C35);
    timeFormat.setRequired(false);
    options.addOption(timeFormat);

    Option host =
        Option.builder(HOST_ARGS)
            .argName(HOST_NAME)
            .hasArg()
            .desc(CliMessages.EXCEPTION_HOST_NAME_DEFAULT_IS_127_0_0_1_OPTIONAL_487641A0)
            .build();
    options.addOption(host);

    Option port =
        Option.builder(PORT_ARGS)
            .argName(PORT_NAME)
            .hasArg()
            .desc(CliMessages.EXCEPTION_PORT_DEFAULT_IS_6667_OPTIONAL_97563E4C)
            .build();
    options.addOption(port);

    Option username =
        Option.builder(USERNAME_ARGS)
            .argName(USERNAME_NAME)
            .hasArg()
            .desc(CliMessages.EXCEPTION_USER_NAME_REQUIRED_45948411)
            .required()
            .build();
    options.addOption(username);

    Option password =
        Option.builder(PW_ARGS)
            .argName(PW_NAME)
            .hasArg(true)
            .optionalArg(true)
            .desc(CliMessages.EXCEPTION_PASSWORD_DEFAULT_IS_ROOT_OPTIONAL_E6E2197E)
            .build();
    options.addOption(password);

    Option useSSL =
        Option.builder(USE_SSL_ARGS)
            .argName(USE_SSL)
            .hasArg()
            .desc(CliMessages.EXCEPTION_USE_SSL_STATEMENT_OPTIONAL_92E1AA92)
            .build();
    options.addOption(useSSL);

    Option trustStore =
        Option.builder(TRUST_STORE_ARGS)
            .longOpt(TRUST_STORE)
            .argName(TRUST_STORE)
            .hasArg()
            .desc(CliMessages.EXCEPTION_TRUST_STORE_OPTIONAL_EA106F8E)
            .build();
    options.addOption(trustStore);

    Option trustStorePwd =
        Option.builder(TRUST_STORE_PWD_ARGS)
            .longOpt(TRUST_STORE_PWD)
            .argName(TRUST_STORE_PWD)
            .hasArg()
            .desc(CliMessages.EXCEPTION_TRUST_STORE_PASSWORD_OPTIONAL_B017719D)
            .build();
    options.addOption(trustStorePwd);

    Option keyStore =
        Option.builder(KEY_STORE_ARGS)
            .longOpt(KEY_STORE)
            .argName(KEY_STORE)
            .hasArg()
            .desc(CliMessages.EXCEPTION_KEY_STORE_FOR_MUTUAL_SSL_OPTIONAL_A617339F)
            .build();
    options.addOption(keyStore);

    Option keyStorePwd =
        Option.builder(KEY_STORE_PWD_ARGS)
            .longOpt(KEY_STORE_PWD)
            .argName(KEY_STORE_PWD)
            .hasArg()
            .desc(CliMessages.EXCEPTION_KEY_STORE_PASSWORD_FOR_MUTUAL_SSL_OPTIONAL_CA3006DD)
            .build();
    options.addOption(keyStorePwd);

    Option sslProtocol =
        Option.builder(SSL_PROTOCOL_ARGS)
            .longOpt(SSL_PROTOCOL)
            .argName(SSL_PROTOCOL)
            .hasArg()
            .desc(CliMessages.EXCEPTION_SSL_PROTOCOL_OPTIONAL_F7C84E29)
            .build();
    options.addOption(sslProtocol);

    Option execute =
        Option.builder(EXECUTE_ARGS)
            .argName(EXECUTE_NAME)
            .hasArg()
            .desc("Execute a statement. (optional)")
            .build();
    options.addOption(execute);

    Option isRpcCompressed =
        Option.builder(RPC_COMPRESS_ARGS)
            .argName(RPC_COMPRESS_NAME)
            .desc(CliMessages.EXCEPTION_ENABLE_OR_DISABLE_RPC_COMPRESSION_OPTIONAL_9F1F97AB)
            .build();
    options.addOption(isRpcCompressed);

    Option queryTimeout =
        Option.builder(TIMEOUT_ARGS)
            .argName(TIMEOUT_NAME)
            .hasArg()
            .desc(
                CliMessages
                    .EXCEPTION_THE_TIMEOUT_IN_SECONDS_USES_THE_SERVER_CONFIGURATION_IF_NOT_SET_OPTIONAL_49A917F7)
            .build();
    options.addOption(queryTimeout);

    Option sqlDialect =
        Option.builder(SQL_DIALECT)
            .argName(SQL_DIALECT)
            .hasArg()
            .desc(
                CliMessages
                    .EXCEPTION_CURRENTLY_SUPPORTS_TREE_AND_TABLE_USES_TREE_IF_NOT_SET_OPTIONAL_9D030956)
            .build();
    options.addOption(sqlDialect);
    return options;
  }

  static String checkRequiredArg(
      CliContext ctx,
      String arg,
      String name,
      CommandLine commandLine,
      boolean isRequired,
      String defaultValue)
      throws ArgsErrorException {
    String str = commandLine.getOptionValue(arg);
    if (str == null) {
      if (isRequired) {
        String msg =
            String.format(
                CliMessages.EXCEPTION_ARG_REQUIRED_VALUES_FOR_OPTION_ARG_NOT_PROVIDED_1593074C,
                IOTDB,
                name);
        ctx.getPrinter().println(msg);
        ctx.getPrinter().println(CliMessages.USE_HELP_FOR_MORE);
        throw new ArgsErrorException(msg);
      } else if (defaultValue == null) {
        String msg =
            String.format(
                CliMessages.EXCEPTION_ARG_REQUIRED_VALUES_FOR_OPTION_ARG_IS_NULL_E4215AA7,
                IOTDB,
                name);
        throw new ArgsErrorException(msg);
      } else {
        return defaultValue;
      }
    }
    return str;
  }

  private static void setFetchSize(String fetchSizeString) {
    long tmp = Long.parseLong(fetchSizeString.trim());
    if (tmp > Integer.MAX_VALUE || tmp < 0) {
      fetchSize = Integer.MAX_VALUE;
    } else {
      fetchSize = Integer.parseInt(fetchSizeString.trim());
    }
  }

  private static int setFetchSize(CliContext ctx, String specialCmd, String cmd) {
    String[] values = specialCmd.split("=");
    if (values.length != 2) {
      ctx.getPrinter()
          .println(
              String.format(
                  CliMessages.LOG_FETCH_SIZE_FORMAT_ERROR_PLEASE_INPUT_LIKE_ARG_10000_F43DF137,
                  SET_FETCH_SIZE));
      return CODE_ERROR;
    }
    try {
      setFetchSize(cmd.split("=")[1]);
    } catch (Exception e) {
      ctx.getPrinter()
          .println(
              String.format(CliMessages.LOG_FETCH_SIZE_FORMAT_ERROR_ARG_C2A64235, e.getMessage()));
      return CODE_ERROR;
    }
    ctx.getPrinter()
        .println(
            String.format(
                CliMessages.LOG_FETCH_SIZE_HAS_SET_TO_ARG_1EC2519D,
                Objects.toString(values[1].trim())));
    return CODE_OK;
  }

  static void setQueryTimeout(String timeoutString) {
    long timeout = Long.parseLong(timeoutString.trim());
    if (timeout > Integer.MAX_VALUE || timeout < 0) {
      queryTimeout = 0;
    } else {
      queryTimeout = Integer.parseInt(timeoutString.trim());
    }
  }

  static void setSqlDialect(String sqlDialect) {
    AbstractCli.sqlDialect = sqlDialect;
  }

  static String[] removePasswordArgs(String[] args) {
    int index = -1;
    for (int i = 0; i < args.length; i++) {
      if (args[i].equals("-" + PW_ARGS)) {
        index = i;
        break;
      }
    }
    if (index >= 0) {
      if (index + 1 >= args.length || keywordSet.contains(args[index + 1])) {
        return ArrayUtils.remove(args, index);
      }
    }
    return args;
  }

  @SuppressWarnings("squid:S3776") // Suppress high Cognitive Complexity warning
  static String[] processExecuteArgs(String[] args) {
    int index = -1;
    for (int i = 0; i < args.length; i++) {
      if (args[i].equals("-" + EXECUTE_ARGS)) {
        index = i;
        break;
      }
    }
    if (index >= 0
        && ((index + 1 >= args.length)
            || (index + 1 < args.length && keywordSet.contains(args[index + 1])))) {
      return ArrayUtils.remove(args, index);
    } else if (index == -1) {
      return args;
    } else {
      StringBuilder executeCommand = new StringBuilder();
      for (int j = index + 1; j < args.length; j++) {
        executeCommand.append(args[j]).append(" ");
      }
      // remove last space
      executeCommand.deleteCharAt(executeCommand.length() - 1);
      // some bashes may not remove quotes of parameters automatically, remove them in that case
      if (executeCommand.charAt(0) == '\'' || executeCommand.charAt(0) == '\"') {
        executeCommand.deleteCharAt(0);
        if (executeCommand.charAt(executeCommand.length() - 1) == '\''
            || executeCommand.charAt(executeCommand.length() - 1) == '\"') {
          executeCommand.deleteCharAt(executeCommand.length() - 1);
        }
      }

      execute = executeCommand.toString();
      hasExecuteSQL = true;
      // When execute sql in CLI with -e mode, we should print all results by setting continuePrint
      // is true.
      continuePrint = true;
      args = Arrays.copyOfRange(args, 0, index);
      return args;
    }
  }

  static void displayLogo(CliContext ctx, String logo, String version, String buildInfo) {
    ctx.getPrinter()
        .println(
            String.format(
                CliMessages.LOG_ARG_VERSION_ARG_BUILD_ARG_73F1169F,
                Objects.toString(
                    (logo != null
                        ? logo
                        : (" _____       _________  ______   ______    \n"
                            + "|_   _|     |  _   _  ||_   _ `.|_   _ \\   \n"
                            + "  | |   .--.|_/ | | \\_|  | | `. \\ | |_) |  \n"
                            + "  | | / .'`\\ \\  | |      | |  | | |  __'.  \n"
                            + " _| |_| \\__. | _| |_    _| |_.' /_| |__) | \n"
                            + "|_____|'.__.' |_____|  |______.'|_______/  "))),
                Objects.toString(version),
                Objects.toString(
                    (buildInfo != null ? buildInfo : CliMessages.LOG_UNKNOWN_696B0310))));
  }

  static void echoStarting(CliContext ctx) {
    ctx.getPrinter().println("---------------------");
    ctx.getPrinter().println(CliMessages.LOG_STARTING_IOTDB_CLI_D08E81B1);
    ctx.getPrinter().println("---------------------");
  }

  static OperationResult handleInputCmd(CliContext ctx, String cmd, IoTDBConnection connection) {
    lastProcessStatus = CODE_OK;
    String specialCmd = cmd.toLowerCase().trim();

    if (QUIT_COMMAND.equals(specialCmd) || EXIT_COMMAND.equals(specialCmd)) {
      return OperationResult.STOP_OPER;
    }
    if (HELP.equals(specialCmd)) {
      showHelp(ctx);
      return OperationResult.CONTINUE_OPER;
    }
    if (specialCmd.startsWith(SET_TIMESTAMP_DISPLAY)) {
      lastProcessStatus = setTimestampDisplay(ctx, specialCmd, cmd);
      return OperationResult.CONTINUE_OPER;
    }

    if (specialCmd.startsWith(SET_TIME_ZONE)) {
      lastProcessStatus = setTimeZone(ctx, specialCmd, cmd, connection);
      return OperationResult.CONTINUE_OPER;
    }

    if (specialCmd.startsWith(SET_FETCH_SIZE)) {
      lastProcessStatus = setFetchSize(ctx, specialCmd, cmd);
      return OperationResult.CONTINUE_OPER;
    }

    if (specialCmd.startsWith(SHOW_TIMEZONE)) {
      lastProcessStatus = showTimeZone(ctx, connection);
      return OperationResult.CONTINUE_OPER;
    }
    if (specialCmd.startsWith(SHOW_TIMESTAMP_DISPLAY)) {
      ctx.getPrinter()
          .println(
              String.format(
                  CliMessages.LOG_CURRENT_TIME_FORMAT_ARG_4AF56328, Objects.toString(timeFormat)));
      return OperationResult.CONTINUE_OPER;
    }
    if (specialCmd.startsWith(SHOW_FETCH_SIZE)) {
      ctx.getPrinter()
          .println(
              String.format(
                  CliMessages.LOG_CURRENT_FETCH_SIZE_ARG_D0149220, Objects.toString(fetchSize)));
      return OperationResult.CONTINUE_OPER;
    }

    if (specialCmd.startsWith(IMPORT_CMD)) {
      lastProcessStatus = importCmd(ctx, specialCmd, cmd, connection);
      return OperationResult.CONTINUE_OPER;
    }

    lastProcessStatus = executeQuery(ctx, connection, cmd);
    return OperationResult.NO_OPER;
  }

  private static void showHelp(CliContext ctx) {
    ctx.getPrinter().println(CliMessages.LOG_YOUR_SQL_EXECUTE_YOUR_SQL_STATMENT_BFC89C6C);
    ctx.getPrinter()
        .println(
            String.format(
                CliMessages.LOG_ARG_SHOW_HOW_MANY_TIMESERIES_ARE_IN_IOTDB_359C5CCB,
                SHOW_METADATA_COMMAND));
    ctx.getPrinter()
        .println(
            String.format(
                CliMessages.LOG_ARG_XXX_EG_LONG_DEFAULT_ISO8601_YYYY_MM_DD_HH_MM_SS_AB86BCB9,
                SET_TIMESTAMP_DISPLAY));
    ctx.getPrinter()
        .println(
            String.format(
                CliMessages.LOG_ARG_SHOW_TIME_DISPLAY_TYPE_F4FDBA29, SHOW_TIMESTAMP_DISPLAY));
    ctx.getPrinter()
        .println(
            String.format(CliMessages.LOG_ARG_XXX_EG_08_00_ASIA_SHANGHAI_C03D8EBF, SET_TIME_ZONE));
    ctx.getPrinter()
        .println(String.format(CliMessages.LOG_ARG_SHOW_CLI_TIME_ZONE_9F84BADC, SHOW_TIMEZONE));
    ctx.getPrinter()
        .println(
            String.format(
                CliMessages.LOG_ARG_XXX_SET_FETCH_SIZE_WHEN_QUERYING_DATA_FROM_SERVER_4B58C233,
                SET_FETCH_SIZE));
    ctx.getPrinter()
        .println(String.format(CliMessages.LOG_ARG_SHOW_FETCH_SIZE_58D138A1, SHOW_FETCH_SIZE));
  }

  private static int setTimestampDisplay(CliContext ctx, String specialCmd, String cmd) {
    String[] values = specialCmd.split("=");
    if (values.length != 2) {
      ctx.getPrinter()
          .println(
              String.format(
                  CliMessages.LOG_TIME_DISPLAY_FORMAT_ERROR_PLEASE_INPUT_LIKE_ARG_ISO8601_A0F723FB,
                  SET_TIMESTAMP_DISPLAY));
      return CODE_ERROR;
    }
    try {
      timeFormat = RpcUtils.setTimeFormat(cmd.split("=")[1]);
    } catch (Exception e) {
      ctx.getPrinter()
          .println(
              String.format(
                  CliMessages.LOG_TIME_DISPLAY_FORMAT_ERROR_ARG_2BE8FA7D, e.getMessage()));
      return CODE_ERROR;
    }
    ctx.getPrinter()
        .println(
            String.format(
                CliMessages.LOG_TIME_DISPLAY_TYPE_HAS_SET_TO_ARG_1E0B2163,
                Objects.toString(cmd.split("=")[1].trim())));
    return CODE_OK;
  }

  /**
   * If cli has not specified a zoneId, it will be set to cli's system timezone by default otherwise
   * for insert and query accuracy cli should set timezone the same for all sessions.
   *
   * @param specialCmd
   * @param cmd
   * @param connection
   * @return execute result code
   */
  private static int setTimeZone(
      CliContext ctx, String specialCmd, String cmd, IoTDBConnection connection) {
    String[] values = specialCmd.split("=");
    if (values.length != 2) {
      ctx.getPrinter()
          .println(
              String.format(
                  CliMessages.LOG_TIME_ZONE_FORMAT_ERROR_PLEASE_INPUT_LIKE_ARG_08_00_26C955E6,
                  SET_TIME_ZONE));
      return CODE_ERROR;
    }
    try {
      connection.setTimeZone(cmd.split("=")[1].trim());
    } catch (Exception e) {
      ctx.getPrinter()
          .println(
              String.format(CliMessages.LOG_TIME_ZONE_FORMAT_ERROR_ARG_F356979E, e.getMessage()));
      return CODE_ERROR;
    }
    ctx.getPrinter()
        .println(
            String.format(
                CliMessages.LOG_TIME_ZONE_HAS_SET_TO_ARG_4D07E82F,
                Objects.toString(values[1].trim())));
    return CODE_OK;
  }

  private static int showTimeZone(CliContext ctx, IoTDBConnection connection) {
    try {
      ctx.getPrinter()
          .println(
              String.format(
                  CliMessages.LOG_CURRENT_TIME_ZONE_ARG_A0221687,
                  Objects.toString(connection.getTimeZone())));
    } catch (Exception e) {
      ctx.getPrinter()
          .println(
              String.format(
                  CliMessages.LOG_CANNOT_GET_TIME_ZONE_FROM_SERVER_SIDE_BECAUSE_ARG_E3FE596C,
                  Objects.toString(e.getMessage())));
      return CODE_ERROR;
    }
    return CODE_OK;
  }

  private static int importCmd(
      CliContext ctx, String specialCmd, String cmd, IoTDBConnection connection) {
    String[] values = specialCmd.split(" ");
    if (values.length != 2) {
      ctx.getPrinter()
          .println(
              CliMessages
                  .LOG_PLEASE_INPUT_LIKE_IMPORT_USER_MYFILE_NOTED_THAT_YOUR_FILE_PATH_CANNOT_CONTAIN_ANY_SPACE_CHARACTER_F0E1F5B8);
      return CODE_ERROR;
    }
    ctx.getPrinter().println(cmd.split(" ")[1]);
    try {
      return ImportData.importFromTargetPath(
          host,
          Integer.parseInt(port),
          username,
          password,
          cmd.split(" ")[1],
          connection.getTimeZone());
    } catch (IoTDBConnectionException e) {
      ctx.getPrinter().printException(e);
      return CODE_ERROR;
    }
  }

  @SuppressWarnings({"squid:S3776"}) // Suppress high Cognitive Complexity warning
  private static int executeQuery(CliContext ctx, IoTDBConnection connection, String cmd) {
    int executeStatus = CODE_OK;
    long startTime = System.currentTimeMillis();
    try (Statement statement = connection.createStatement()) {
      statement.setFetchSize(fetchSize);
      boolean hasResultSet = statement.execute(cmd.trim());
      long costTime = System.currentTimeMillis() - startTime;
      if (hasResultSet) {
        // print the result
        try (ResultSet resultSet = statement.getResultSet()) {
          ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
          // TZ() of the query, if any, overrides the session time zone when rendering timestamps
          ZoneId zoneId =
              resultSet instanceof IoTDBJDBCResultSet
                  ? ((IoTDBJDBCResultSet) resultSet).getTimeZone()
                  : ZoneId.of(connection.getTimeZone());
          int columnLength = resultSetMetaData.getColumnCount();
          List<Integer> maxSizeList = new ArrayList<>(columnLength);
          List<List<String>> lists =
              cacheResult(ctx, resultSet, maxSizeList, columnLength, resultSetMetaData, zoneId);
          if (isJsonExplainResult(lists)) {
            outputRawJson(ctx, lists, maxSizeList);
          } else {
            output(ctx, lists, maxSizeList);
          }
          ctx.getPrinter()
              .println(String.format(CliMessages.LOG_IT_COSTS_ARG_S_B7D08F3A, costTime / 1000.0));
          while (!isReachEnd) {
            if (continuePrint) {
              maxSizeList = new ArrayList<>(columnLength);
              lists =
                  cacheResult(ctx, resultSet, maxSizeList, columnLength, resultSetMetaData, zoneId);
              output(ctx, lists, maxSizeList);
              continue;
            }
            ctx.getPrinter()
                .println(
                    CliMessages
                        .LOG_THIS_DISPLAY_1000_ROWS_PRESS_ENTER_TO_SHOW_MORE_INPUT_Q_TO_QUIT_F674ED97);

            BufferedReader br = new BufferedReader(new InputStreamReader(ctx.getIn()));
            try {
              String line;
              if (ctx.isDisableCliHistory()) {
                line = ctx.getLineReader().readLine();
              } else {
                line = br.readLine();
              }
              if ("".equals(line)) {
                maxSizeList = new ArrayList<>(columnLength);
                lists =
                    cacheResult(
                        ctx, resultSet, maxSizeList, columnLength, resultSetMetaData, zoneId);
                output(ctx, lists, maxSizeList);
              } else {
                break;
              }
            } catch (Exception e) {
              ctx.getPrinter().printException(e);
              executeStatus = CODE_ERROR;
            }
          }
          // output tracing activity
          if (((IoTDBJDBCResultSet) resultSet).isSetTracingInfo()) {
            maxSizeList = new ArrayList<>(2);
            lists = cacheTracingInfo(resultSet, maxSizeList);
            outputTracingInfo(ctx, lists, maxSizeList);
          }
        }
      } else {
        String serverMessage = connection.getLastStatementMessage();
        if (serverMessage == null || serverMessage.isBlank()) {
          ctx.getPrinter()
              .println(
                  String.format(
                      CliMessages.LOG_MSG_ARG_240992E0, Objects.toString(SUCCESS_MESSAGE)));
        } else {
          ctx.getPrinter()
              .println(
                  String.format(
                      CliMessages.LOG_MSG_ARG_240992E0, SUCCESS_MESSAGE + " " + serverMessage));
        }
      }
    } catch (Exception e) {
      ctx.getPrinter()
          .println(String.format(CliMessages.LOG_MSG_ARG_240992E0, Objects.toString(e)));
      executeStatus = CODE_ERROR;
    } finally {
      updateSqlDialectAndUsingDatabase(
          connection.getParams().getSqlDialect(), connection.getParams().getDb().orElse(null));
      resetArgs();
    }
    return executeStatus;
  }

  /**
   * Cache all results.
   *
   * @param resultSet jdbc resultSet
   * @param maxSizeList the longest result of every column
   * @param columnCount the number of column
   * @param resultSetMetaData jdbc resultSetMetaData
   * @param zoneId your time zone
   * @return {@literal List<List<String>> result}
   * @throws SQLException throw exception
   */
  @SuppressWarnings({"squid:S6541", "squid:S3776"}) // Suppress high Cognitive Complexity warning
  // Methods should not perform too many tasks (aka Brain method)
  private static List<List<String>> cacheResult(
      CliContext ctx,
      ResultSet resultSet,
      List<Integer> maxSizeList,
      int columnCount,
      ResultSetMetaData resultSetMetaData,
      ZoneId zoneId)
      throws SQLException {

    int j = 0;
    if (cursorBeforeFirst) {
      isReachEnd = !resultSet.next();
      cursorBeforeFirst = false;
    }

    List<List<String>> lists = new ArrayList<>(columnCount);
    int endTimeIndex = -1;
    if (resultSet instanceof IoTDBJDBCResultSet) {
      for (int i = 1; i <= columnCount; i++) {
        List<String> list = new ArrayList<>(maxPrintRowCount + 1);
        String columnLabel = resultSetMetaData.getColumnLabel(i);
        if (columnLabel.equalsIgnoreCase("__endTime")) {
          endTimeIndex = i;
        }
        list.add(columnLabel);
        lists.add(list);
        int count = ctx.getPrinter().computeHANCount(columnLabel);
        maxSizeList.add(columnLabel.length() + count);
      }

      IoTDBJDBCResultSet ioTDBJDBCResultSet = (IoTDBJDBCResultSet) resultSet;
      boolean printTimestamp = !ioTDBJDBCResultSet.isIgnoreTimeStamp();
      while (j < maxPrintRowCount && !isReachEnd) {
        for (int i = 1; i <= columnCount; i++) {
          String tmp;
          if (printTimestamp && i == 1) {
            tmp =
                RpcUtils.formatDatetime(
                    timeFormat, timestampPrecision, resultSet.getLong(TIMESTAMP_STR), zoneId);
          } else if (endTimeIndex == i) {
            tmp =
                RpcUtils.formatDatetime(
                    timeFormat, timestampPrecision, resultSet.getLong(i), zoneId);
          } else {
            tmp = getStringByColumnIndex(ioTDBJDBCResultSet, i, zoneId);
          }
          if (tmp == null) {
            tmp = NULL;
          }
          lists.get(i - 1).add(tmp);
          int count = ctx.getPrinter().computeHANCount(tmp);
          int realLength = tmp.length() + count;
          if (maxSizeList.get(i - 1) < realLength) {
            maxSizeList.set(i - 1, realLength);
          }
        }
        j++;
        isReachEnd = !resultSet.next();
      }
      return lists;
    }

    for (int i = 1; i <= columnCount; i += 2) {
      List<String> timeList = new ArrayList<>(maxPrintRowCount + 1);
      timeList.add(resultSetMetaData.getColumnLabel(i).substring(0, TIMESTAMP_STR.length()));
      lists.add(timeList);
      List<String> valueList = new ArrayList<>(maxPrintRowCount + 1);
      valueList.add(resultSetMetaData.getColumnLabel(i + 1));
      lists.add(valueList);
      maxSizeList.add(TIMESTAMP_STR.length());
      maxSizeList.add(resultSetMetaData.getColumnLabel(i + 1).length());
    }

    while (j < maxPrintRowCount && !isReachEnd) {
      for (int i = 1; i <= columnCount; i++) {
        String tmp = resultSet.getString(i);
        if (tmp == null) {
          tmp = NULL;
        }
        if (i % 2 != 0 && !tmp.equals(NULL)) {
          tmp =
              RpcUtils.formatDatetime(timeFormat, timestampPrecision, Long.parseLong(tmp), zoneId);
        }
        lists.get(i - 1).add(tmp);
        if (maxSizeList.get(i - 1) < tmp.length()) {
          maxSizeList.set(i - 1, tmp.length());
        }
      }
      j++;
      isReachEnd = !resultSet.next();
    }
    return lists;
  }

  private static String getStringByColumnIndex(
      IoTDBJDBCResultSet resultSet, int columnIndex, ZoneId zoneId) throws SQLException {
    TSDataType type = resultSet.getColumnTypeByIndex(columnIndex);
    return SQL_VALUE_GETTER_SERVICE
        .call(Type.fromTsDataType(type))
        .get(resultSet, columnIndex, zoneId);
  }

  @FunctionalInterface
  private interface SqlValueGetter {
    String get(ResultSet resultSet, int columnIndex, ZoneId zoneId) throws SQLException;
  }

  private static List<List<String>> cacheTracingInfo(ResultSet resultSet, List<Integer> maxSizeList)
      throws Exception {
    List<List<String>> lists = new ArrayList<>(2);
    lists.add(0, new ArrayList<>());
    lists.add(1, new ArrayList<>());

    String activityStr = "Activity";
    String elapsedTimeStr = CliMessages.EXCEPTION_ELAPSED_TIME_7083D10C;
    lists.get(0).add(activityStr);
    lists.get(1).add(elapsedTimeStr);
    maxSizeList.add(0, activityStr.length());
    maxSizeList.add(1, elapsedTimeStr.length());

    List<String> activityList = ((IoTDBJDBCResultSet) resultSet).getActivityList();
    List<Long> elapsedTimeList = ((IoTDBJDBCResultSet) resultSet).getElapsedTimeList();
    String[] statisticsInfoList = {
      "seriesPathNum", "seqFileNum", "unSeqFileNum", "seqChunkInfo", "unSeqChunkInfo", "pageNumInfo"
    };

    for (int i = 0; i < activityList.size(); i++) {

      if (i == activityList.size() - 1) {
        // cache Statistics
        for (String infoName : statisticsInfoList) {
          String info = ((IoTDBJDBCResultSet) resultSet).getStatisticsInfoByName(infoName);
          lists.get(0).add(info);
          lists.get(1).add("");
          if (info.length() > maxSizeList.get(0)) {
            maxSizeList.set(0, info.length());
          }
        }
      }

      String activity = activityList.get(i);
      String elapsedTime = elapsedTimeList.get(i).toString();
      if (activity.length() > maxSizeList.get(0)) {
        maxSizeList.set(0, activity.length());
      }
      if (elapsedTime.length() > maxSizeList.get(1)) {
        maxSizeList.set(1, elapsedTime.length());
      }
      lists.get(0).add(activity);
      lists.get(1).add(elapsedTime);
    }

    return lists;
  }

  private static final String COLUMN_DISTRIBUTION_PLAN = "distribution plan";
  private static final String COLUMN_EXPLAIN_ANALYZE = "Explain Analyze";

  private static boolean isJsonExplainResult(List<List<String>> lists) {
    if (lists.size() != 1 || lists.get(0).size() < 2) {
      return false;
    }
    String columnName = lists.get(0).get(0);
    if (!COLUMN_DISTRIBUTION_PLAN.equalsIgnoreCase(columnName)
        && !COLUMN_EXPLAIN_ANALYZE.equalsIgnoreCase(columnName)) {
      return false;
    }
    String value = lists.get(0).get(1).trim();
    return value.startsWith("{") || value.startsWith("[");
  }

  private static void outputRawJson(
      CliContext ctx, List<List<String>> lists, List<Integer> maxSizeList) {
    // Use header text length for border width instead of the full content length
    String header = lists.get(0).get(0);
    int headerLen = header.length() + ctx.getPrinter().computeHANCount(header);
    List<Integer> headerSizeList = new ArrayList<>(1);
    headerSizeList.add(headerLen);
    // Print header with table border
    ctx.getPrinter().printBlockLine(headerSizeList);
    ctx.getPrinter().printRow(lists, 0, headerSizeList);
    ctx.getPrinter().printBlockLine(headerSizeList);
    // Print JSON content without '|' borders
    for (int i = 1; i < lists.get(0).size(); i++) {
      ctx.getPrinter().println(lists.get(0).get(i));
    }
    ctx.getPrinter().printBlockLine(headerSizeList);
    if (isReachEnd) {
      lineCount += lists.get(0).size() - 1;
      ctx.getPrinter().printCount(lineCount);
    } else {
      lineCount += maxPrintRowCount;
    }
  }

  private static void output(CliContext ctx, List<List<String>> lists, List<Integer> maxSizeList) {
    ctx.getPrinter().printBlockLine(maxSizeList);
    ctx.getPrinter().printRow(lists, 0, maxSizeList);
    ctx.getPrinter().printBlockLine(maxSizeList);
    if (!lists.isEmpty()) {
      for (int i = 1; i < lists.get(0).size(); i++) {
        ctx.getPrinter().printRow(lists, i, maxSizeList);
      }
    }
    ctx.getPrinter().printBlockLine(maxSizeList);
    if (isReachEnd) {
      lineCount += lists.isEmpty() ? 0 : lists.get(0).size() - 1;
      ctx.getPrinter().printCount(lineCount);
    } else {
      lineCount += maxPrintRowCount;
    }
  }

  private static void outputTracingInfo(
      CliContext ctx, List<List<String>> lists, List<Integer> maxSizeList) {
    ctx.getPrinter().println();
    ctx.getPrinter().println(CliMessages.LOG_TRACING_ACTIVITIES_CE1F6C12);
    ctx.getPrinter().printBlockLine(maxSizeList);
    ctx.getPrinter().printRow(lists, 0, maxSizeList);
    ctx.getPrinter().printBlockLine(maxSizeList);
    for (int i = 1; i < lists.get(0).size(); i++) {
      ctx.getPrinter().printRow(lists, i, maxSizeList);
    }
    ctx.getPrinter().printBlockLine(maxSizeList);
  }

  private static void resetArgs() {
    lineCount = 0;
    cursorBeforeFirst = true;
    isReachEnd = false;
  }

  enum OperationResult {
    STOP_OPER,
    CONTINUE_OPER,
    NO_OPER
  }

  static boolean processCommand(CliContext ctx, String s, IoTDBConnection connection) {
    if (s == null) {
      return true;
    }
    String[] cmds = s.trim().split(";");
    for (String cmd : cmds) {
      if (cmd != null && !"".equals(cmd.trim())) {
        OperationResult result = handleInputCmd(ctx, cmd, connection);
        switch (result) {
          case STOP_OPER:
            return false;
          case CONTINUE_OPER:
            continue;
          default:
            break;
        }
      }
    }
    return true;
  }

  private static void updateSqlDialectAndUsingDatabase(
      String sqlDialectOfConnection, String databaseOfConnection) {
    boolean needUpdateCliPrefix =
        !Objects.equals(sqlDialect, sqlDialectOfConnection)
            || !Objects.equals(usingDatabase, databaseOfConnection);
    sqlDialect = sqlDialectOfConnection;
    usingDatabase = databaseOfConnection;
    if (needUpdateCliPrefix) {
      cliPrefix = IOTDB;
      if (sqlDialect != null && Model.TABLE.name().equals(sqlDialect.toUpperCase())) {
        if (databaseOfConnection != null) {
          cliPrefix += ":" + databaseOfConnection;
        }
      }
    }
  }
}
