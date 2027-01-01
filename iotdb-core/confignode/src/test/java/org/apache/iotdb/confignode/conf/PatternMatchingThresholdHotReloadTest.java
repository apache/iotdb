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

package org.apache.iotdb.confignode.conf;

import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.ConfigurationFileUtils;
import org.apache.iotdb.commons.conf.TrimProperties;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

public class PatternMatchingThresholdHotReloadTest {

  private static final String KEY = "pattern_matching_threshold";

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testConfigNodeHotReloadUpdatesResetsAndValidatesThreshold() throws Exception {
    final String originalConf = System.getProperty(ConfigNodeConstant.CONFIGNODE_CONF);
    final int originalTsFileValue =
        TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold();
    final File confDir = temporaryFolder.newFolder();
    Files.writeString(
        confDir.toPath().resolve(CommonConfig.SYSTEM_CONFIG_NAME),
        "cn_seed_config_node=127.0.0.1:10710\npattern_matching_threshold=15000\n",
        StandardCharsets.UTF_8);
    System.setProperty(ConfigNodeConstant.CONFIGNODE_CONF, confDir.getAbsolutePath());

    try {
      final ConfigNodeDescriptor descriptor = ConfigNodeDescriptor.getInstance();
      Assert.assertEquals(
          15000, TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold());

      final TrimProperties updatedProps = new TrimProperties();
      updatedProps.setProperty(KEY, "35000");
      descriptor.loadHotModifiedProps(updatedProps);
      Assert.assertEquals("35000", ConfigurationFileUtils.getAppliedProperties().get(KEY));
      Assert.assertEquals(
          35000, TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold());

      // Removing the property on reload restores the default (1000000).
      descriptor.loadHotModifiedProps(new TrimProperties());
      Assert.assertEquals("1000000", ConfigurationFileUtils.getAppliedProperties().get(KEY));
      Assert.assertEquals(
          1000000, TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold());

      // Invalid values fail reload without mutating the applied threshold.
      descriptor.loadHotModifiedProps(updatedProps);
      for (final String badValue : new String[] {"0", "-10"}) {
        final TrimProperties invalidProps = new TrimProperties();
        invalidProps.setProperty(KEY, badValue);
        Assert.assertThrows(IOException.class, () -> descriptor.loadHotModifiedProps(invalidProps));
      }
      Assert.assertEquals("35000", ConfigurationFileUtils.getAppliedProperties().get(KEY));
      Assert.assertEquals(
          35000, TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold());
    } finally {
      TSFileDescriptor.getInstance().getConfig().setPatternMatchingThreshold(originalTsFileValue);
      ConfigurationFileUtils.updateAppliedProperties(KEY, Integer.toString(originalTsFileValue));
      if (originalConf == null) {
        System.clearProperty(ConfigNodeConstant.CONFIGNODE_CONF);
      } else {
        System.setProperty(ConfigNodeConstant.CONFIGNODE_CONF, originalConf);
      }
    }
  }
}
