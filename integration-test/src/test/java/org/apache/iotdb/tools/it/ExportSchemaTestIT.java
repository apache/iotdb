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
package org.apache.iotdb.tools.it;

import org.apache.iotdb.cli.it.AbstractScriptIT;
import org.apache.iotdb.isession.ISession;
import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.itbase.category.TableClusterIT;
import org.apache.iotdb.itbase.category.TableLocalStandaloneIT;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.tool.common.Constants;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RunWith(IoTDBTestRunner.class)
public class ExportSchemaTestIT extends AbstractScriptIT {
  @Rule public TemporaryFolder folder = new TemporaryFolder();
  private static String ip;

  private static String port;

  private static String toolsPath;

  private static String libPath;

  private static String homePath;

  @BeforeClass
  public static void setUp() throws Exception {
    EnvFactory.getEnv().initClusterEnvironment();
    ip = EnvFactory.getEnv().getIP();
    port = EnvFactory.getEnv().getPort();
    toolsPath = EnvFactory.getEnv().getToolsPath();
    libPath = EnvFactory.getEnv().getLibPath();
    homePath =
        libPath.substring(0, libPath.lastIndexOf(File.separator + "lib" + File.separator + "*"));
  }

  @AfterClass
  public static void tearDown() throws Exception {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  @Category({LocalStandaloneIT.class, ClusterIT.class})
  public void test() throws IOException {
    String os = System.getProperty("os.name").toLowerCase();
    if (os.startsWith("windows")) {
      testOnWindows();
    } else {
      testOnUnix();
    }
  }

  @Override
  protected void testOnWindows() throws IOException {
    prepareSchema();
    final String[] output = {Constants.EXPORT_COMPLETELY};
    ProcessBuilder builder =
        new ProcessBuilder(
            "cmd.exe",
            "/c",
            toolsPath
                + File.separator
                + "windows"
                + File.separator
                + "schema"
                + File.separator
                + "export-schema.bat",
            "-h",
            ip,
            "-p",
            port,
            "-u",
            "root",
            "-pw",
            "root",
            "-t",
            "target",
            "-path",
            "root.**",
            "&",
            "exit",
            "%^errorlevel%");
    builder.environment().put("IOTDB_HOME", homePath);
    testOutput(builder, output, 0);
  }

  @Override
  protected void testOnUnix() throws IOException {
    prepareSchema();
    final String[] output = {Constants.EXPORT_COMPLETELY};
    ProcessBuilder builder =
        new ProcessBuilder(
            "bash",
            toolsPath + File.separator + "schema" + File.separator + "export-schema.sh",
            "-h",
            ip,
            "-p",
            port,
            "-u",
            "root",
            "-pw",
            "root",
            "-t",
            "target",
            "-path",
            "root.**");
    builder.environment().put("IOTDB_HOME", homePath);
    testOutput(builder, output, 0);
  }

  @Test
  @Category({TableLocalStandaloneIT.class, TableClusterIT.class})
  public void testTableExportOutputPath() throws Exception {
    String database = "schema_export_path";
    String ddl;
    try (ITableSession session = EnvFactory.getEnv().getTableSessionConnection()) {
      session.executeNonQueryStatement("CREATE DATABASE " + database);
      session.executeNonQueryStatement("USE " + database);
      session.executeNonQueryStatement("CREATE TABLE sensors (v INT64 FIELD)");
      try (SessionDataSet result = session.executeQueryStatement("SHOW CREATE TABLE sensors")) {
        assertTrue(result.hasNext());
        ddl = result.next().getField(1).getStringValue();
      }
    }
    String fileName = "dump_" + database + ".sql";
    String expectedSql = "DROP TABLE IF EXISTS \"sensors\";\n" + ddl + ";\n";
    Path target = folder.getRoot().toPath().resolve("parent").resolve("schemas");
    String output = exportTableSchema(database, target, Constants.CODE_OK);
    assertTrue(output, output.contains(Constants.EXPORT_COMPLETELY));
    assertEquals(expectedSql, Files.readString(target.resolve(fileName)));

    // Creating a symbolic link on Windows can require elevated privileges.
    if (File.separatorChar != '\\') {
      Path archive = folder.newFolder("archive").toPath();
      Path link = Files.createSymbolicLink(folder.getRoot().toPath().resolve("latest"), archive);
      exportTableSchema(database, link, Constants.CODE_OK);
      assertEquals(expectedSql, Files.readString(archive.resolve(fileName)));
    }

    Path blocked = folder.newFolder("blocked").toPath();
    Files.createDirectory(blocked.resolve(fileName));
    output = exportTableSchema(database, blocked, Constants.CODE_ERROR);
    assertTrue(output, output.contains(fileName));
    assertFalse(output, output.contains(Constants.EXPORT_COMPLETELY));
  }

  private String exportTableSchema(String database, Path target, int expectedStatus)
      throws Exception {
    ProcessBuilder builder = new ProcessBuilder();
    List<String> command = builder.command();
    if (File.separatorChar == '\\') {
      command.addAll(
          List.of(
              "cmd.exe",
              "/c",
              Path.of(toolsPath, "windows", "schema", "export-schema.bat").toString()));
    } else {
      command.addAll(List.of("bash", Path.of(toolsPath, "schema", "export-schema.sh").toString()));
    }
    command.addAll(
        List.of(
            "-h",
            ip,
            "-p",
            port,
            "-sql_dialect",
            "table",
            "-db",
            database,
            "-t",
            target.toString()));
    builder.environment().put("IOTDB_HOME", homePath);
    File console = folder.newFile();
    Process process = builder.redirectErrorStream(true).redirectOutput(console).start();
    try {
      assertTrue("Export command timed out", process.waitFor(60, TimeUnit.SECONDS));
      String output = Files.readString(console.toPath());
      assertEquals(output, expectedStatus, process.exitValue());
      return output;
    } finally {
      if (process.isAlive()) {
        List<ProcessHandle> descendants = process.descendants().toList();
        try {
          descendants.forEach(ProcessHandle::destroyForcibly);
          for (ProcessHandle child : descendants) {
            child.onExit().orTimeout(10, TimeUnit.SECONDS).join();
          }
        } finally {
          process.destroyForcibly().onExit().orTimeout(10, TimeUnit.SECONDS).join();
        }
      }
    }
  }

  public void prepareSchema() {
    try (ISession session = EnvFactory.getEnv().getSessionConnection()) {
      session.open();
      session.createTimeseries(
          "root.schema.t2.c1",
          TSDataType.DOUBLE,
          TSEncoding.GORILLA,
          CompressionType.LZ4,
          null,
          null,
          null,
          null);
    } catch (IoTDBConnectionException | StatementExecutionException e) {
      throw new RuntimeException(e);
    }
  }
}
