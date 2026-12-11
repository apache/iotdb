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
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.ClusterIT;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.tool.data.ImportData;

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

import static org.apache.iotdb.db.it.utils.TestUtils.resultSetEqualTest;
import static org.apache.iotdb.tool.common.Constants.CODE_ERROR;
import static org.apache.iotdb.tool.common.Constants.CODE_OK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;

@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class, ClusterIT.class})
public class ImportDataTestIT extends AbstractScriptIT {

  private static String ip;

  private static String port;

  private static String toolsPath;

  private static String libPath;

  @Rule public TemporaryFolder folder = new TemporaryFolder();

  @BeforeClass
  public static void setUp() {
    EnvFactory.getEnv().initClusterEnvironment();
    ip = EnvFactory.getEnv().getIP();
    port = EnvFactory.getEnv().getPort();
    toolsPath = EnvFactory.getEnv().getToolsPath();
    libPath = EnvFactory.getEnv().getLibPath();
  }

  @AfterClass
  public static void tearDown() {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testSynchronousSqlImportStatus() throws Exception {
    Path schema = folder.newFile("schema.sql").toPath();
    Files.writeString(schema, "CREATE TIMESERIES root.sync_import.d.s WITH DATATYPE=INT32");
    assertEquals(CODE_OK, importPath(schema));

    String invalid = "INVALID SQL";
    Path mixed = folder.newFile("mixed.sql").toPath();
    Files.write(mixed, List.of(invalid, "INSERT INTO root.sync_import.d(time,s) VALUES (1,11)"));
    assertEquals(CODE_ERROR, importPath(mixed));
    assertEquals(List.of(invalid), Files.readAllLines(mixed.resolveSibling("mixed.sql.failed")));

    Path directory = folder.newFolder("directory").toPath();
    Files.write(
        directory.resolve("one.sql"),
        List.of(invalid, "INSERT INTO root.sync_import.d(time,s) VALUES (2,22)"));
    Files.write(
        directory.resolve("two.sql"),
        List.of(invalid, "INSERT INTO root.sync_import.d(time,s) VALUES (3,33)"));
    assertEquals(CODE_ERROR, importPath(directory));
    assertEquals(List.of(invalid), Files.readAllLines(directory.resolve("one.sql.failed")));
    assertEquals(List.of(invalid), Files.readAllLines(directory.resolve("two.sql.failed")));
    resultSetEqualTest(
        "SELECT s FROM root.sync_import.d ORDER BY TIME",
        "Time,root.sync_import.d.s,",
        new String[] {"1,11,", "2,22,", "3,33,"});
  }

  @Test
  public void testSynchronousSqlImportSkipsBlankLines() throws Exception {
    Path schema = folder.newFile("blank-lines-schema.sql").toPath();
    Files.writeString(schema, "CREATE TIMESERIES root.sync_import_blank.d.s WITH DATATYPE=INT32");
    assertEquals(CODE_OK, importPath(schema));

    Path sql = folder.newFile("blank-lines.sql").toPath();
    Files.writeString(
        sql,
        "INSERT INTO root.sync_import_blank.d(time,s) VALUES (1,11)\n\n"
            + "INSERT INTO root.sync_import_blank.d(time,s) VALUES (2,22)\n");
    assertEquals(CODE_OK, importPath(sql));
    resultSetEqualTest(
        "SELECT s FROM root.sync_import_blank.d ORDER BY TIME",
        "Time,root.sync_import_blank.d.s,",
        new String[] {"1,11,", "2,22,"});
  }

  @Test
  public void testSynchronousSqlImportRequiresSqlExtension() throws Exception {
    Path schema = folder.newFile("extension-schema.sql").toPath();
    Files.writeString(
        schema, "CREATE TIMESERIES root.sync_import_extension.d.s WITH DATATYPE=INT32");
    assertEquals(CODE_OK, importPath(schema));

    Path nonSqlFile = folder.newFile("notes.nosql").toPath();
    Files.writeString(nonSqlFile, "INVALID SQL\n");
    assertEquals(CODE_OK, importPath(nonSqlFile));
    assertFalse(Files.exists(nonSqlFile.resolveSibling("notes.nosql.failed")));

    Path directory = folder.newFolder("extension-directory").toPath();
    Files.writeString(
        directory.resolve("valid.sql"),
        "INSERT INTO root.sync_import_extension.d(time,s) VALUES (1,11)\n");
    Files.writeString(directory.resolve("notes.nosql"), "INVALID SQL\n");
    assertEquals(CODE_OK, importPath(directory));
    assertFalse(Files.exists(directory.resolve("notes.nosql.failed")));
    resultSetEqualTest(
        "SELECT s FROM root.sync_import_extension.d ORDER BY TIME",
        "Time,root.sync_import_extension.d.s,",
        new String[] {"1,11,"});
  }

  @Test
  public void testDirectoryImportRetainsFailureAfterSuccessfulFile() throws Exception {
    Path directory = folder.newFolder("mixed-status").toPath();
    String alter = "ALTER TIMESERIES root.sync_import_order.d.s UPSERT TAGS('unit'='flag')";
    // The first ALTER fails until the first INSERT creates the series, whichever file runs first.
    for (int time = 1; time <= 2; time++) {
      Files.write(
          directory.resolve(time + ".sql"),
          List.of(
              alter, "INSERT INTO root.sync_import_order.d(time,s) VALUES (" + time + ",true)"));
    }

    assertEquals(CODE_ERROR, importPath(directory));
    assertNotEquals(
        "Exactly one file should have a rejected statement",
        Files.exists(directory.resolve("1.sql.failed")),
        Files.exists(directory.resolve("2.sql.failed")));
    resultSetEqualTest(
        "SELECT s FROM root.sync_import_order.d ORDER BY TIME",
        "Time,root.sync_import_order.d.s,",
        new String[] {"1,true,", "2,true,"});
  }

  private static int importPath(Path path) throws IoTDBConnectionException {
    return ImportData.importFromTargetPath(
        ip,
        Integer.parseInt(port),
        SessionConfig.DEFAULT_USER,
        SessionConfig.DEFAULT_PASSWORD,
        path.toString(),
        null);
  }

  @Test
  public void testTimeAlignedCsvPreservesQuotedMeasurement() throws Exception {
    String header =
        "Time,root.csv_names.d.`root.csv_names.d.temp`(INT32),root.csv_names.d.temp(INT32)";
    Path csv = folder.newFile("measurements.csv").toPath();
    Files.write(csv, List.of(header, "1,11,", "2,,22"));
    assertEquals(CODE_OK, importPath(csv));

    Files.write(csv, List.of(header, "3,33,", "4,,44"));
    ProcessBuilder builder =
        new ProcessBuilder(
            Path.of(System.getProperty("java.home"), "bin", "java").toString(),
            "-cp",
            libPath,
            ImportData.class.getName(),
            "-h",
            ip,
            "-p",
            port,
            "-u",
            SessionConfig.DEFAULT_USER,
            "-pw",
            SessionConfig.DEFAULT_PASSWORD,
            "-ft",
            "csv",
            "-s",
            csv.toString());
    testOutput(builder, null, CODE_OK);

    resultSetEqualTest(
        "SELECT `root.csv_names.d.temp`, temp FROM root.csv_names.d ORDER BY TIME",
        "Time,root.csv_names.d.`root.csv_names.d.temp`,root.csv_names.d.temp,",
        new String[] {"1,11,null,", "2,null,22,", "3,33,null,", "4,null,44,"});
  }

  @Test
  public void testSqlFailureDirectoryPreservesSourcePaths() throws IOException {
    Path source = folder.newFolder("source").toPath();
    Path first = Files.createDirectory(source.resolve("a")).resolve("data.sql");
    Path second = Files.createDirectory(source.resolve("b")).resolve("data.sql");
    Files.writeString(first, "INVALID SQL A\n");
    Files.writeString(second, "INVALID SQL B\n");

    for (String dialect : List.of("tree", "table")) {
      Path failed = folder.newFolder(dialect).toPath();
      ProcessBuilder builder =
          new ProcessBuilder(
              Path.of(System.getProperty("java.home"), "bin", "java").toString(),
              "-cp",
              libPath,
              ImportData.class.getName(),
              "-h",
              ip,
              "-p",
              port,
              "-u",
              SessionConfig.DEFAULT_USER,
              "-pw",
              SessionConfig.DEFAULT_PASSWORD,
              "-sql_dialect",
              dialect,
              "-ft",
              "sql",
              "-s",
              source.toString(),
              "-fd",
              failed.toString(),
              "-tn",
              "1");
      testOutput(builder, null, CODE_ERROR);
      assertEquals(
          List.of("INVALID SQL A"), Files.readAllLines(failed.resolve("a/data.sql.failed")));
      assertEquals(
          List.of("INVALID SQL B"), Files.readAllLines(failed.resolve("b/data.sql.failed")));
      assertFalse(Files.exists(failed.resolve("data.sql.failed")));
    }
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

  @Override
  protected void testOnWindows() throws IOException {
    final String[] output = {
      "Source file or directory ./csv/ does not exist",
    };
    ProcessBuilder builder =
        new ProcessBuilder(
            "cmd.exe",
            "/c",
            toolsPath + File.separator + "windows" + File.separator + "import-data.bat",
            "-h",
            ip,
            "-p",
            port,
            "-u",
            "root",
            "-pw",
            "root",
            "-ft",
            "csv",
            "-s",
            "./csv/",
            "&",
            "exit",
            "%^errorlevel%");
    builder.environment().put("CLASSPATH", libPath);
    testOutput(builder, output, 1);
  }

  @Override
  protected void testOnUnix() throws IOException {
    final String[] output = {
      "Source file or directory ./csv/ does not exist",
    };
    ProcessBuilder builder =
        new ProcessBuilder(
            "bash",
            toolsPath + File.separator + "import-data.sh",
            "-h",
            ip,
            "-p",
            port,
            "-u",
            "root",
            "-pw",
            "root",
            "-ft",
            "csv",
            "-s",
            "./csv/");
    builder.environment().put("CLASSPATH", libPath);
    testOutput(builder, output, 1);
  }
}
