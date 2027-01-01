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

import org.apache.iotdb.calc.exception.QueryProcessException;
import org.apache.iotdb.commons.conf.ConfigurationFileUtils;
import org.apache.iotdb.commons.conf.TrimProperties;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.junit.Assert;
import org.junit.Test;

public class PatternMatchingThresholdHotReloadTest {

  private static final String KEY = "pattern_matching_threshold";

  @Test
  public void testDataNodeHotReloadUpdatesResetsAndValidatesThreshold() throws Exception {
    final IoTDBDescriptor descriptor = IoTDBDescriptor.getInstance();
    final IoTDBConfig conf = descriptor.getConfig();
    final int originalConfValue = conf.getPatternMatchingThreshold();
    final int originalTsFileValue =
        TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold();

    try {
      final TrimProperties updatedProps = new TrimProperties();
      updatedProps.setProperty(KEY, "15000");
      descriptor.loadProperties(updatedProps);
      Assert.assertEquals(15000, conf.getPatternMatchingThreshold());
      Assert.assertEquals(
          15000, TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold());

      updatedProps.setProperty(KEY, "25000");
      descriptor.loadHotModifiedProps(updatedProps);
      Assert.assertEquals("25000", ConfigurationFileUtils.getAppliedProperties().get(KEY));
      Assert.assertEquals(25000, conf.getPatternMatchingThreshold());
      Assert.assertEquals(
          25000, TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold());

      // Removing the property on reload restores the default (1000000) in both configs.
      descriptor.loadHotModifiedProps(new TrimProperties());
      Assert.assertEquals("1000000", ConfigurationFileUtils.getAppliedProperties().get(KEY));
      Assert.assertEquals(1000000, conf.getPatternMatchingThreshold());
      Assert.assertEquals(
          1000000, TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold());

      // Invalid values fail reload without mutating either config.
      descriptor.loadHotModifiedProps(updatedProps);
      for (final String badValue : new String[] {"0", "-5"}) {
        final TrimProperties invalidProps = new TrimProperties();
        invalidProps.setProperty(KEY, badValue);
        Assert.assertThrows(
            QueryProcessException.class, () -> descriptor.loadHotModifiedProps(invalidProps));
      }
      Assert.assertEquals("25000", ConfigurationFileUtils.getAppliedProperties().get(KEY));
      Assert.assertEquals(25000, conf.getPatternMatchingThreshold());
      Assert.assertEquals(
          25000, TSFileDescriptor.getInstance().getConfig().getPatternMatchingThreshold());
    } finally {
      conf.setPatternMatchingThreshold(originalConfValue);
      TSFileDescriptor.getInstance().getConfig().setPatternMatchingThreshold(originalTsFileValue);
      ConfigurationFileUtils.updateAppliedProperties(KEY, Integer.toString(originalConfValue));
    }
  }
}
