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

package org.apache.iotdb.commons.conf;

import org.junit.Test;

import java.io.File;
import java.lang.reflect.Constructor;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class CommonDescriptorSubscriptionFallbackPollingTest {

  @Test
  public void testFallbackPollingEnabledByDefault() throws Exception {
    final CommonDescriptor descriptor = newDescriptor();
    descriptor.loadCommonProps(new TrimProperties());

    assertTrue(descriptor.getConfig().isSubscriptionConsensusFallbackPollingEnabled());
  }

  @Test
  public void testLoadFallbackPollingSwitch() throws Exception {
    final CommonDescriptor descriptor = newDescriptor();
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("subscription_consensus_fallback_polling_enabled", "false");
    descriptor.loadCommonProps(properties);

    assertFalse(descriptor.getConfig().isSubscriptionConsensusFallbackPollingEnabled());

    properties.setProperty("subscription_consensus_fallback_polling_enabled", "true");
    descriptor.loadCommonProps(properties);

    assertTrue(descriptor.getConfig().isSubscriptionConsensusFallbackPollingEnabled());
  }

  @Test
  public void testEmptyWalDirsPreserveLegacyHomeDirectory() throws Exception {
    final CommonDescriptor descriptor = newDescriptor();
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("dn_wal_dirs", "");

    descriptor.loadCommonProps(properties);
    assertArrayEquals(new String[] {""}, descriptor.getConfig().getWalDirs());

    final String home = new File("legacy-home").getAbsolutePath();
    descriptor.getConfig().updatePath(home);
    assertArrayEquals(new String[] {home + File.separator}, descriptor.getConfig().getWalDirs());
  }

  @Test
  public void testEmptyWalDirEntryPreservesLegacyHomeDirectory() throws Exception {
    final CommonDescriptor descriptor = newDescriptor();
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("dn_wal_dirs", ",data/wal");

    descriptor.loadCommonProps(properties);
    assertArrayEquals(new String[] {"", "data/wal"}, descriptor.getConfig().getWalDirs());

    final String home = new File("legacy-home").getAbsolutePath();
    descriptor.getConfig().updatePath(home);
    assertArrayEquals(
        new String[] {home + File.separator, home + File.separator + "data/wal"},
        descriptor.getConfig().getWalDirs());
  }

  private static CommonDescriptor newDescriptor() throws Exception {
    final Constructor<CommonDescriptor> constructor =
        CommonDescriptor.class.getDeclaredConstructor();
    constructor.setAccessible(true);
    return constructor.newInstance();
  }
}
