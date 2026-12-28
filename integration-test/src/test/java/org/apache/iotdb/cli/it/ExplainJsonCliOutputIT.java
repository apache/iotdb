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

package org.apache.iotdb.cli.it;

import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;

import org.apache.ratis.thirdparty.com.google.gson.JsonParser;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Tests that EXPLAIN (FORMAT JSON) and EXPLAIN ANALYZE (FORMAT JSON) output raw JSON in CLI without
 * table borders (no '|' or '+---' formatting), so users can directly copy the JSON for
 * visualization.
 */
@RunWith(IoTDBTestRunner.class)
@Category({TableLocalStandaloneIT.class})
public class ExplainJsonCliOutputIT extends AbstractScriptIT {

  private static String ip;
  private static String port;
  private static String sbinPath;
  private static String libPath;
  private static String homePath;

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().initClusterEnvironment();
    ip = EnvFactory.getEnv().getIP();
    port = EnvFactory.getEnv().getPort();
    sbinPath = EnvFactory.getEnv().getSbinPath();
    libPath = EnvFactory.getEnv().getLibPath();
    homePath =
        libPath.substring(0, libPath.lastIndexOf(File.separator + "lib" + File.separator + "*"));
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void test() throws IOException {
    String os = System.getProperty("os.name").toLowerCase();
    if (os.startsWith("windows")) {
      testOnWindows();
    } else {
      testOnUnix();
    }
  }

  @Test
  public void testServerMessageIsAppendedToSuccessMessage() throws Exception {
    String tableDatabase = "test_cli_server_message_table";
    String tableSetupSql =
        "CREATE DATABASE IF NOT EXISTS "
            + tableDatabase
            + "; USE "
            + tableDatabase
            + "; CREATE TABLE IF NOT EXISTS drop_column_table(id STRING TAG, v FLOAT FIELD);"
            + " CREATE TABLE IF NOT EXISTS drop_table_table(id STRING TAG, v FLOAT FIELD)";
    assertSuccessfulCliCommand("table", tableSetupSql);

    assertAsyncServerMessage(
        "table",
        "ALTER TABLE " + tableDatabase + ".drop_column_table DROP COLUMN v",
        "Column deletion",
        "Run SELECT * FROM information_schema.drop_table_column_procedures WHERE procedure_id = %s to check its progress.");
    assertAsyncServerMessage(
        "table",
        "DROP TABLE " + tableDatabase + ".drop_table_table",
        "Table deletion",
        "Run SELECT * FROM information_schema.drop_table_procedures WHERE procedure_id = %s to check its progress.");

    String treeDatabase = "root.test_cli_server_message_tree";
    String treeSetupSql =
        "CREATE DATABASE IF NOT EXISTS "
            + treeDatabase
            + "; CREATE TIMESERIES "
            + treeDatabase
            + ".device.s1 WITH DATATYPE=INT64, ENCODING=PLAIN";
    assertSuccessfulCliCommand("tree", treeSetupSql);

    assertAsyncServerMessage(
        "tree",
        "DELETE TIMESERIES " + treeDatabase + ".device.s1",
        "Timeseries deletion",
        "Run SHOW DELETE TIMESERIES PROGRESS WHERE ProcedureId = %s to check its progress.");
  }

  @Override
  protected void testOnWindows() throws IOException {
    // Setup test data
    ProcessBuilder setupBuilder =
        new ProcessBuilder(
            "cmd.exe",
            "/c",
            sbinPath + File.separator + "windows" + File.separator + "start-cli.bat",
            "-h",
            ip,
            "-p",
            port,
            "-sql_dialect",
            "table",
            "-e",
            "CREATE DATABASE IF NOT EXISTS test_cli_json;"
                + " USE test_cli_json;"
                + " CREATE TABLE IF NOT EXISTS t1(id STRING TAG, v FLOAT FIELD);"
                + " INSERT INTO t1 VALUES(1000, 'd1', 1.0)",
            "&",
            "exit",
            "%^errorlevel%");
    setupBuilder.environment().put("IOTDB_HOME", homePath);
    testOutput(setupBuilder, new String[] {"Msg: The statement is executed successfully."}, 0);

    // Test EXPLAIN (FORMAT JSON) output has no table borders
    // Use fully qualified table name (database.table) to avoid multi-statement quoting issues
    // on Windows where cmd.exe mangles ';' separated SQL through the batch script
    ProcessBuilder explainBuilder =
        new ProcessBuilder(
            "cmd.exe",
            "/c",
            sbinPath + File.separator + "windows" + File.separator + "start-cli.bat",
            "-h",
            ip,
            "-p",
            port,
            "-sql_dialect",
            "table",
            "-e",
            "EXPLAIN (FORMAT JSON) SELECT time,id,v FROM test_cli_json.t1",
            "&",
            "exit",
            "%^errorlevel%");
    explainBuilder.environment().put("IOTDB_HOME", homePath);
    assertRawJsonOutput(explainBuilder, "distribution plan");

    // Test EXPLAIN ANALYZE (FORMAT JSON) output has no table borders
    ProcessBuilder analyzeBuilder =
        new ProcessBuilder(
            "cmd.exe",
            "/c",
            sbinPath + File.separator + "windows" + File.separator + "start-cli.bat",
            "-h",
            ip,
            "-p",
            port,
            "-sql_dialect",
            "table",
            "-e",
            "EXPLAIN ANALYZE (FORMAT JSON) SELECT time,id,v FROM test_cli_json.t1",
            "&",
            "exit",
            "%^errorlevel%");
    analyzeBuilder.environment().put("IOTDB_HOME", homePath);
    assertRawJsonOutput(analyzeBuilder, "Explain Analyze");
  }

  @Override
  protected void testOnUnix() throws IOException {
    // Setup test data
    ProcessBuilder setupBuilder =
        new ProcessBuilder(
            "bash",
            sbinPath + File.separator + "start-cli.sh",
            "-h",
            ip,
            "-p",
            port,
            "-sql_dialect",
            "table",
            "-e",
            "\"CREATE DATABASE IF NOT EXISTS test_cli_json;"
                + " USE test_cli_json;"
                + " CREATE TABLE IF NOT EXISTS t1(id STRING TAG, v FLOAT FIELD);"
                + " INSERT INTO t1 VALUES(1000, 'd1', 1.0)\"");
    setupBuilder.environment().put("IOTDB_HOME", homePath);
    testOutput(setupBuilder, new String[] {"Msg: The statement is executed successfully."}, 0);

    // Test EXPLAIN (FORMAT JSON) output has no table borders
    // Use fully qualified table name (database.table) for consistency with Windows tests
    ProcessBuilder explainBuilder =
        new ProcessBuilder(
            "bash",
            sbinPath + File.separator + "start-cli.sh",
            "-h",
            ip,
            "-p",
            port,
            "-sql_dialect",
            "table",
            "-e",
            "\"EXPLAIN (FORMAT JSON) SELECT time,id,v FROM test_cli_json.t1\"");
    explainBuilder.environment().put("IOTDB_HOME", homePath);
    assertRawJsonOutput(explainBuilder, "distribution plan");

    // Test EXPLAIN ANALYZE (FORMAT JSON) output has no table borders
    ProcessBuilder analyzeBuilder =
        new ProcessBuilder(
            "bash",
            sbinPath + File.separator + "start-cli.sh",
            "-h",
            ip,
            "-p",
            port,
            "-sql_dialect",
            "table",
            "-e",
            "\"EXPLAIN ANALYZE (FORMAT JSON) SELECT time,id,v FROM test_cli_json.t1\"");
    analyzeBuilder.environment().put("IOTDB_HOME", homePath);
    assertRawJsonOutput(analyzeBuilder, "Explain Analyze");
  }

  /**
   * Formats all output lines into a single string for use in assertion messages. Each line is
   * prefixed with its index for easy identification.
   */
  private String formatOutputForDiag(List<String> outputList) {
    StringBuilder sb = new StringBuilder();
    sb.append("Total lines: ").append(outputList.size()).append("\n");
    for (int i = 0; i < outputList.size(); i++) {
      sb.append(String.format("  [%3d] |%s|%n", i, outputList.get(i)));
    }
    return sb.toString();
  }

  /**
   * Collects all output lines from a process, then verifies: 1. The column header is printed before
   * JSON content 2. No JSON content line has table border characters ('|' prefix or '+---'
   * separator) 3. The combined JSON content is valid JSON
   */
  private void assertRawJsonOutput(ProcessBuilder builder, String expectedHeader)
      throws IOException {
    builder.redirectErrorStream(true);
    Process p = builder.start();
    BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream()));
    String line;
    List<String> outputList = new ArrayList<>();
    while (true) {
      line = r.readLine();
      if (line == null) {
        break;
      } else {
        outputList.add(line);
      }
    }
    r.close();
    p.destroy();

    System.out.println("Process output:");
    for (String s : outputList) {
      System.out.println(s);
    }

    String fullOutput = formatOutputForDiag(outputList);

    // Find the JSON content region: from the first line starting with '{' to the corresponding '}'
    int jsonStart = -1;
    int jsonEnd = -1;
    for (int i = 0; i < outputList.size(); i++) {
      String trimmed = outputList.get(i).trim();
      if (jsonStart == -1 && trimmed.startsWith("{")) {
        jsonStart = i;
      }
      // The last line that is just '}' marks the end of JSON
      if (jsonStart != -1 && trimmed.equals("}")) {
        jsonEnd = i;
      }
    }

    assertTrue("Should find JSON start '{'. Full process output:\n" + fullOutput, jsonStart >= 0);
    assertTrue(
        "Should find JSON end '}'. jsonStart="
            + jsonStart
            + ". Full process output:\n"
            + fullOutput,
        jsonEnd >= jsonStart);

    // Verify the column header with table border appears before JSON content
    // Expected format: +---+  |header|  +---+  {json...}  +---+
    assertTrue(
        "Header border should appear before JSON content. jsonStart="
            + jsonStart
            + ". Full process output:\n"
            + fullOutput,
        jsonStart >= 3);
    assertTrue(
        "Header border line should be present at line "
            + (jsonStart - 3)
            + ", got: '"
            + outputList.get(jsonStart - 3).trim()
            + "'. Full process output:\n"
            + fullOutput,
        outputList.get(jsonStart - 3).trim().matches("\\+[-+]+\\+"));
    assertTrue(
        "Column header '"
            + expectedHeader
            + "' should be present at line "
            + (jsonStart - 2)
            + ", got: '"
            + outputList.get(jsonStart - 2)
            + "'. Full process output:\n"
            + fullOutput,
        outputList.get(jsonStart - 2).contains(expectedHeader));
    assertTrue(
        "Header border line should be present at line "
            + (jsonStart - 1)
            + ", got: '"
            + outputList.get(jsonStart - 1).trim()
            + "'. Full process output:\n"
            + fullOutput,
        outputList.get(jsonStart - 1).trim().matches("\\+[-+]+\\+"));

    // Verify JSON content lines do not have '|' borders
    for (int i = jsonStart; i <= jsonEnd; i++) {
      String s = outputList.get(i).trim();
      assertFalse(
          "JSON line " + i + " should not start with '|', but found: " + s, s.startsWith("|"));
    }

    // Concatenate JSON lines and verify it's valid JSON
    StringBuilder jsonBuilder = new StringBuilder();
    for (int i = jsonStart; i <= jsonEnd; i++) {
      jsonBuilder.append(outputList.get(i));
    }
    String jsonStr = jsonBuilder.toString();
    try {
      JsonParser.parseString(jsonStr).getAsJsonObject();
    } catch (Exception e) {
      fail(
          "Output should be valid JSON, but got parse error: "
              + e.getMessage()
              + "\nJSON string: "
              + jsonStr
              + "\nFull process output:\n"
              + fullOutput);
    }

    // Verify process exit code
    while (p.isAlive()) {
      try {
        Thread.sleep(100);
      } catch (InterruptedException e) {
        e.printStackTrace();
        fail();
      }
    }
    assertEquals("Process exit code should be 0. Full output:\n" + fullOutput, 0, p.exitValue());
  }

  private void assertSuccessfulCliCommand(String sqlDialect, String sql) throws IOException {
    ProcessBuilder builder = createCliCommandBuilder(sqlDialect, sql);
    builder.environment().put("IOTDB_HOME", homePath);
    testOutput(builder, new String[] {"Msg: The statement is executed successfully."}, 0);
  }

  private void assertAsyncServerMessage(
      String sqlDialect, String sql, String taskName, String progressMessageFormat)
      throws Exception {
    ProcessBuilder builder = createCliCommandBuilder(sqlDialect, sql);
    builder.environment().put("IOTDB_HOME", homePath);
    builder.redirectErrorStream(true);
    Process process = builder.start();
    String output;
    try (var inputStream = process.getInputStream()) {
      output = new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
    }

    assertEquals("CLI command failed. Full output:\n" + output, 0, process.waitFor());

    String successAndTaskPrefix =
        "Msg: The statement is executed successfully. " + taskName + " task ";
    String[] progressMessageParts = progressMessageFormat.split(Pattern.quote("%s"), -1);
    assertEquals(
        "Expected one procedure ID placeholder in the progress message.",
        2,
        progressMessageParts.length);
    String taskSuffixPrefix =
        " has been submitted for asynchronous execution. " + progressMessageParts[0];
    Pattern expectedOutputLine =
        Pattern.compile(
            "(?m)^"
                + Pattern.quote(successAndTaskPrefix)
                + "\\d+"
                + Pattern.quote(taskSuffixPrefix)
                + "\\d+"
                + Pattern.quote(progressMessageParts[1])
                + "$");
    assertTrue(
        "Expected the success and asynchronous status messages on one line. Full output:\n"
            + output,
        expectedOutputLine.matcher(output.replace("\r", "")).find());
  }

  private ProcessBuilder createCliCommandBuilder(String sqlDialect, String sql) {
    if (System.getProperty("os.name").toLowerCase().startsWith("windows")) {
      return new ProcessBuilder(
          "cmd.exe",
          "/c",
          sbinPath + File.separator + "windows" + File.separator + "start-cli.bat",
          "-h",
          ip,
          "-p",
          port,
          "-sql_dialect",
          sqlDialect,
          "-e",
          sql,
          "&",
          "exit",
          "%^errorlevel%");
    }
    return new ProcessBuilder(
        "bash",
        sbinPath + File.separator + "start-cli.sh",
        "-h",
        ip,
        "-p",
        port,
        "-sql_dialect",
        sqlDialect,
        "-e",
        "\"" + sql + "\"");
  }
}
