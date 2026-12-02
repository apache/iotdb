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

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.Reader;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class IoTDBDataBackToolTest {

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testBackupAllDataDirectoriesWithWhitespace() throws Exception {
    Path home = temporaryFolder.newFolder("home").toPath();
    Path backup = temporaryFolder.getRoot().toPath().resolve("backup");
    Path second = temporaryFolder.newFolder("disk two").toPath();
    Files.writeString(Files.createDirectory(home.resolve("first")).resolve("sample"), "first");
    Files.writeString(second.resolve("sample"), "second");
    Files.writeString(Files.createDirectory(home.resolve("cold tier")).resolve("sample"), "third");

    Path config =
        Files.createDirectory(home.resolve("conf")).resolve(CommonConfig.SYSTEM_CONFIG_NAME);
    Properties properties = new Properties();
    properties.setProperty("dn_data_dirs", "first, " + second + " ; cold tier");
    try (Writer writer = Files.newBufferedWriter(config)) {
      properties.store(writer, null);
    }

    Path log = temporaryFolder.getRoot().toPath().resolve("backup-output.log");
    ProcessBuilder builder =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-D" + IoTDBConstant.IOTDB_HOME + "=" + home,
                "-cp",
                System.getProperty("java.class.path"),
                IoTDBDataBackTool.class.getName(),
                "-node",
                "datanode",
                "-targetdir",
                backup.toString())
            .directory(temporaryFolder.getRoot())
            .redirectErrorStream(true)
            .redirectOutput(log.toFile());
    builder.environment().put(IoTDBConstant.IOTDB_HOME, home.toString());
    Process process = builder.start();
    try {
      assertTrue(process.waitFor(60, TimeUnit.SECONDS));
      assertEquals(Files.readString(log), 0, process.exitValue());
    } finally {
      process.destroyForcibly();
    }

    Path data = backup.resolve("data").resolve("datanode").resolve("data");
    assertEquals("first", Files.readString(data.resolve("data1").resolve("sample")));
    assertEquals("second", Files.readString(data.resolve("data2").resolve("sample")));
    assertEquals("third", Files.readString(data.resolve("data3").resolve("sample")));
    Properties restored = new Properties();
    Path restoredConfig = backup.resolve("conf").resolve(config.getFileName());
    try (Reader reader = Files.newBufferedReader(restoredConfig)) {
      restored.load(reader);
    }
    assertEquals(
        data.resolve("data1") + "," + data.resolve("data2") + ";" + data.resolve("data3"),
        restored.getProperty("dn_data_dirs"));
  }
}
