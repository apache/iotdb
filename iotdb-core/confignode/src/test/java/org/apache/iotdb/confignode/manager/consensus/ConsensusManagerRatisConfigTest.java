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

package org.apache.iotdb.confignode.manager.consensus;

import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.confignode.conf.ConfigNodeConfig;
import org.apache.iotdb.consensus.config.RatisConfig;

import org.apache.ratis.util.SizeInBytes;
import org.junit.Test;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;

import static org.junit.Assert.assertEquals;

public class ConsensusManagerRatisConfigTest {

  @Test
  public void buildRatisConfigShouldWireSegmentSizeMaxWithoutOverridingSegmentCacheSizeMax() {
    final long customSegmentSize = 1024 * 1024L;
    final ConfigNodeConfig conf = new ConfigNodeConfig();
    conf.setConfigNodeRatisLogSegmentSizeMax(customSegmentSize);
    final CommonConfig commonConf = CommonDescriptor.getInstance().getConfig();

    final RatisConfig ratisConfig = ConsensusManager.buildRatisConfig(conf, commonConf);

    assertEquals(SizeInBytes.valueOf(customSegmentSize), ratisConfig.getLog().getSegmentSizeMax());
    final SizeInBytes defaultSegmentCacheSizeMax =
        RatisConfig.Log.newBuilder().build().getSegmentCacheSizeMax();
    assertEquals(defaultSegmentCacheSizeMax, ratisConfig.getLog().getSegmentCacheSizeMax());
  }

  @Test
  public void edgeDefaultConfigNodeRatisLogSegmentSizeMaxShouldBeOneMegabyte() throws Exception {
    final Path testClassesDir =
        Paths.get(
            ConsensusManagerRatisConfigTest.class
                .getProtectionDomain()
                .getCodeSource()
                .getLocation()
                .toURI());
    final Path iotdbCoreDir = testClassesDir.getParent().getParent().getParent();
    final Path edgePropertiesPath =
        iotdbCoreDir.resolve(
            Paths.get(
                "node-commons",
                "src",
                "assembly",
                "resources",
                "conf",
                "edge",
                "iotdb-system.properties"));
    final Properties properties = new Properties();
    try (InputStream in = Files.newInputStream(edgePropertiesPath)) {
      properties.load(in);
    }
    assertEquals(
        "1048576", properties.getProperty("config_node_ratis_log_segment_size_max_in_byte"));
  }
}
