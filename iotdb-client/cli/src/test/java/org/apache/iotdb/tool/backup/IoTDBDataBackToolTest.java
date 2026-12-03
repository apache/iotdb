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
package org.apache.iotdb.tool.backup;

import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.IoTDBConstant;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.io.Reader;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class IoTDBDataBackToolTest {

  private static final Path SEQUENCE_FILE = Path.of("sequence", "sample.tsfile");

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  private Path home;
  private Path backup;
  private Path log;

  @Before
  public void setUp() throws IOException {
    home = temporaryFolder.newFolder("home").toPath();
    backup = temporaryFolder.getRoot().toPath().resolve("backup");
    log = temporaryFolder.getRoot().toPath().resolve("backup-output.log");
    Files.createDirectory(home.resolve("conf"));
    Files.createDirectory(home.resolve("logs"));
  }

  @Test
  public void testBackupAllDataDirectoriesWithWhitespace() throws Exception {
    assertBackupWithWhitespace("OBJECT_STORAGE");
  }

  @Test
  public void testBackupWithLowercaseObjectStorage() throws Exception {
    assertBackupWithWhitespace("object_storage");
  }

  private void assertBackupWithWhitespace(String marker) throws Exception {
    Path first = home.resolve("first");
    Path second = temporaryFolder.newFolder("disk two").toPath();
    writeSequenceFile(first, "first");
    writeSequenceFile(second, "second");
    writeSequenceFile(home, "home");
    writeSample(home.resolve(marker), "decoy");

    Properties properties = new Properties();
    properties.setProperty("dn_data_dirs", "first, " + second + " ,; " + marker);
    String[] tiers = runBackup(properties).getProperty("dn_data_dirs").split(";", -1);

    assertEquals(2, tiers.length);
    assertTrue(tiers[1], marker.equalsIgnoreCase(tiers[1]));
    Path data = backup.resolve("data").resolve("datanode").resolve("data");
    String[] dirs = tiers[0].split(",", -1);
    assertArrayEquals(
        new String[] {
          data.resolve("data1").toString(),
          data.resolve("data2").toString(),
          data.resolve("data3").toString()
        },
        dirs);
    assertRestoredSequenceFile(first, dirs[0]);
    assertRestoredSequenceFile(second, dirs[1]);
    assertRestoredSequenceFile(home, dirs[2]);
    assertFalse(Files.exists(data.resolve("data4")));
  }

  @Test
  public void testBackupExplicitlyEmptyDataDirectory() throws Exception {
    writeSequenceFile(home, "home");
    Properties properties = new Properties();
    properties.setProperty("dn_data_dirs", "");

    Properties restored = runBackup(properties);

    assertRestoredSequenceFile(home, restored.getProperty("dn_data_dirs"));
  }

  @Test
  public void testBackupEmptyDataDirectoryAtEndOfTier() throws Exception {
    Path hot = temporaryFolder.newFolder("hot").toPath();
    Path cold = temporaryFolder.newFolder("cold").toPath();
    writeSequenceFile(hot, "hot");
    writeSequenceFile(home, "home");
    writeSequenceFile(cold, "cold");
    Properties properties = new Properties();
    properties.setProperty("dn_data_dirs", hot + ", ;" + cold);

    Properties restored = runBackup(properties);

    String[] tiers = restored.getProperty("dn_data_dirs").split(";", -1);
    assertEquals(2, tiers.length);
    String[] firstTier = tiers[0].split(",", -1);
    assertEquals(2, firstTier.length);
    assertRestoredSequenceFile(hot, firstTier[0]);
    assertRestoredSequenceFile(home, firstTier[1]);
    assertRestoredSequenceFile(cold, tiers[1]);
  }

  @Test
  public void testExplicitBackupDirectoriesWithObjectStorage() throws Exception {
    writeSample(home.resolve("hot"), "hot");
    writeSample(home.resolve("cold"), "cold");
    writeSample(home.resolve("wal1"), "wal1");
    writeSample(home.resolve("wal2"), "wal2");
    writeSample(home.resolve("system"), "system");
    Properties properties = new Properties();
    properties.setProperty("dn_data_dirs", "hot ; cold ; " + IoTDBConstant.OBJECT_STORAGE_DIR);
    properties.setProperty("dn_wal_dirs", "wal1,wal2  ");
    properties.setProperty("dn_system_dir", "system  ");

    Path hot = backup.resolve("hot tier");
    Path cold = backup.resolve("cold tier");
    Path wal1 = backup.resolve("first wal");
    Path wal2 = backup.resolve("second wal");
    Properties restored =
        runBackup(
            properties, "-targetdatadir", hot + " ; " + cold, "-targetwaldir", wal1 + " , " + wal2);

    assertEquals(
        hot + ";" + cold + ";" + IoTDBConstant.OBJECT_STORAGE_DIR,
        restored.getProperty("dn_data_dirs"));
    assertEquals(wal1 + "," + wal2, restored.getProperty("dn_wal_dirs"));
    assertEquals("hot", Files.readString(hot.resolve("sample")));
    assertEquals("cold", Files.readString(cold.resolve("sample")));
    assertEquals("wal1", Files.readString(wal1.resolve("sample")));
    assertEquals("wal2", Files.readString(wal2.resolve("sample")));
    assertEquals(
        "system", Files.readString(Path.of(restored.getProperty("dn_system_dir"), "sample")));
  }

  @Test
  public void testMissingConfigurationStopsBackup() throws Exception {
    assertBackupFailsBeforeCreatingTarget();
  }

  @Test
  public void testMalformedConfigurationStopsBackup() throws Exception {
    Path external = temporaryFolder.newFolder("external").toPath();
    writeSequenceFile(external, "external data");
    Properties properties = new Properties();
    properties.setProperty("dn_data_dirs", external.toString());
    try (Writer writer =
        Files.newBufferedWriter(home.resolve("conf").resolve(CommonConfig.SYSTEM_CONFIG_NAME))) {
      writer.write("broken=\\uZZZZ\n");
      properties.store(writer, null);
    }

    assertBackupFailsBeforeCreatingTarget();
  }

  private void assertBackupFailsBeforeCreatingTarget() throws Exception {
    int exitCode = runBackupProcess();
    assertNotEquals(Files.readString(log), 0, exitCode);
    assertFalse(Files.exists(backup));
  }

  private static void writeSample(Path directory, String value) throws IOException {
    Files.writeString(Files.createDirectory(directory).resolve("sample"), value);
  }

  private static void writeSequenceFile(Path dataDir, String value) throws IOException {
    Path file = dataDir.resolve(SEQUENCE_FILE);
    Files.createDirectories(file.getParent());
    Files.writeString(file, value);
  }

  private void assertRestoredSequenceFile(Path sourceDir, String restoredDir) throws IOException {
    Path targetDir = Path.of(restoredDir);
    assertTrue(restoredDir, targetDir.startsWith(backup));
    assertArrayEquals(
        Files.readAllBytes(sourceDir.resolve(SEQUENCE_FILE)),
        Files.readAllBytes(targetDir.resolve(SEQUENCE_FILE)));
  }

  private Properties runBackup(Properties properties, String... targetOptions) throws Exception {
    Path config = home.resolve("conf").resolve(CommonConfig.SYSTEM_CONFIG_NAME);
    try (Writer writer = Files.newBufferedWriter(config)) {
      properties.store(writer, null);
    }

    int exitCode = runBackupProcess(targetOptions);
    assertEquals(Files.readString(log), 0, exitCode);
    Properties restored = new Properties();
    Path restoredConfig = backup.resolve("conf").resolve(config.getFileName());
    try (Reader reader = Files.newBufferedReader(restoredConfig)) {
      restored.load(reader);
    }
    return restored;
  }

  private int runBackupProcess(String... targetOptions) throws Exception {
    String java = File.separatorChar == '\\' ? "java.exe" : "java";
    ProcessBuilder builder =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", java).toString(),
                "-D" + IoTDBConstant.IOTDB_HOME + "=" + home,
                "-cp",
                System.getProperty(
                    "surefire.test.class.path", System.getProperty("java.class.path")),
                IoTDBDataBackTool.class.getName(),
                "-node",
                "datanode",
                "-targetdir",
                backup.toString())
            .directory(temporaryFolder.getRoot())
            .redirectErrorStream(true)
            .redirectOutput(log.toFile());
    builder.command().addAll(Arrays.asList(targetOptions));
    builder.environment().put(IoTDBConstant.IOTDB_HOME, home.toString());
    Process process = builder.start();
    try {
      assertTrue(process.waitFor(60, TimeUnit.SECONDS));
      return process.exitValue();
    } finally {
      process.destroyForcibly();
    }
  }
}
