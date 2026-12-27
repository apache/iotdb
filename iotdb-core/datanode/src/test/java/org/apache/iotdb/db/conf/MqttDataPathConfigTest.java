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

package org.apache.iotdb.db.conf;

import org.apache.iotdb.commons.conf.IoTDBConstant;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;

public class MqttDataPathConfigTest {

  private String originalHome;
  private String originalDataHome;
  private Path home;

  @Before
  public void setUp() throws Exception {
    originalHome = System.getProperty(IoTDBConstant.IOTDB_HOME);
    originalDataHome = System.getProperty(IoTDBConstant.IOTDB_DATA_HOME);
    home = Files.createTempDirectory("mqtt-data-path-home");
    System.setProperty(IoTDBConstant.IOTDB_HOME, home.toString());
    System.clearProperty(IoTDBConstant.IOTDB_DATA_HOME);
  }

  @After
  public void tearDown() throws Exception {
    restore(IoTDBConstant.IOTDB_HOME, originalHome);
    restore(IoTDBConstant.IOTDB_DATA_HOME, originalDataHome);
    Files.deleteIfExists(home);
  }

  // A relative mqtt_data_path is resolved against the data home, like the other directories, not
  // against the working directory of the process.
  @Test
  public void testRelativeMqttDataPathIsResolvedAgainstHome() throws Exception {
    final IoTDBConfig config = new IoTDBConfig();
    config.setMqttDataPath("data/");

    config.updatePath();

    Assert.assertEquals(
        new File(home.toFile().getCanonicalFile(), "data").getPath(),
        new File(config.getMqttDataPath()).getPath());
  }

  @Test
  public void testAbsoluteMqttDataPathIsKept() throws Exception {
    final IoTDBConfig config = new IoTDBConfig();
    final String absolute = home.resolve("elsewhere").toAbsolutePath().toString();
    config.setMqttDataPath(absolute);

    config.updatePath();

    Assert.assertEquals(absolute, config.getMqttDataPath());
  }

  private static void restore(final String key, final String value) {
    if (value == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, value);
    }
  }
}
