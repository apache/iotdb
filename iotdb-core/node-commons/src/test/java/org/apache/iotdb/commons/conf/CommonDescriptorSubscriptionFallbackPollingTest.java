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
import static org.junit.Assert.assertEquals;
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

  @Test
  public void testLegacyNegativeConsensusSubscriptionValuesRemainEffective() throws Exception {
    final CommonDescriptor descriptor = newDescriptor();
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("subscription_consensus_batch_max_delay_in_ms", "-2");
    properties.setProperty("subscription_consensus_batch_max_size_in_bytes", "-2");
    properties.setProperty("subscription_consensus_batch_max_tablet_count", "-2");
    properties.setProperty("subscription_consensus_batch_max_wal_entries", "-2");
    properties.setProperty("subscription_consensus_wal_retention_size_in_bytes", "-2");
    properties.setProperty("subscription_consensus_wal_retention_time_ms", "-2");
    properties.setProperty("subscription_consensus_commit_persist_interval", "-2");
    properties.setProperty("subscription_consensus_consumer_eviction_timeout_ms", "-2");
    properties.setProperty("subscription_consensus_prefetching_queue_capacity", "-2");
    properties.setProperty("subscription_consensus_watermark_interval_ms", "-2");
    properties.setProperty("subscription_consensus_idle_safe_time_barrier_interval_ms", "-2");

    descriptor.loadCommonProps(properties);

    assertEquals(-2, descriptor.getConfig().getSubscriptionConsensusBatchMaxDelayInMs());
    assertEquals(-2L, descriptor.getConfig().getSubscriptionConsensusBatchMaxSizeInBytes());
    assertEquals(-2, descriptor.getConfig().getSubscriptionConsensusBatchMaxTabletCount());
    assertEquals(-2, descriptor.getConfig().getSubscriptionConsensusBatchMaxWalEntries());
    assertEquals(-2L, descriptor.getConfig().getSubscriptionConsensusWalRetentionSizeInBytes());
    assertEquals(-2L, descriptor.getConfig().getSubscriptionConsensusWalRetentionTimeMs());
    assertEquals(-2, descriptor.getConfig().getSubscriptionConsensusCommitPersistInterval());
    assertEquals(-2L, descriptor.getConfig().getSubscriptionConsensusConsumerEvictionTimeoutMs());
    assertEquals(-2, descriptor.getConfig().getSubscriptionConsensusPrefetchingQueueCapacity());
    assertEquals(-2L, descriptor.getConfig().getSubscriptionConsensusWatermarkIntervalMs());
    assertEquals(
        -2L, descriptor.getConfig().getSubscriptionConsensusIdleSafeTimeBarrierIntervalMs());
  }

  @Test
  public void testLegacyNegativeSubscriptionPrefetchValuesRemainEffective() throws Exception {
    final CommonDescriptor descriptor = newDescriptor();
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("subscription_prefetch_tablet_batch_max_delay_in_ms", "-2");
    properties.setProperty("subscription_prefetch_tablet_batch_max_size_in_bytes", "-2");
    properties.setProperty("subscription_prefetch_ts_file_batch_max_delay_in_ms", "-2");
    properties.setProperty("subscription_prefetch_ts_file_batch_max_size_in_bytes", "-2");
    properties.setProperty("subscription_prefetch_memory_threshold", "-2");
    properties.setProperty("subscription_prefetch_missing_rate_threshold", "-2");
    properties.setProperty("subscription_prefetch_event_local_count_threshold", "-2");
    properties.setProperty("subscription_prefetch_event_global_count_threshold", "-2");
    properties.setProperty("subscription_poll_max_blocking_time_ms", "-2");
    properties.setProperty("subscription_max_allowed_event_count_in_tablet_batch", "-2");
    properties.setProperty("subscription_log_manager_base_interval_ms", "-2");
    properties.setProperty("subscription_estimated_insert_node_tablet_insertion_event_size", "-2");
    properties.setProperty("subscription_estimated_raw_tablet_insertion_event_size", "-2");

    descriptor.loadCommonProps(properties);

    assertEquals(-2, descriptor.getConfig().getSubscriptionPrefetchTabletBatchMaxDelayInMs());
    assertEquals(-2L, descriptor.getConfig().getSubscriptionPrefetchTabletBatchMaxSizeInBytes());
    assertEquals(-2, descriptor.getConfig().getSubscriptionPrefetchTsFileBatchMaxDelayInMs());
    assertEquals(-2L, descriptor.getConfig().getSubscriptionPrefetchTsFileBatchMaxSizeInBytes());
    assertEquals(-2.0f, descriptor.getConfig().getSubscriptionPrefetchMemoryThreshold(), 0.0f);
    assertEquals(-2.0f, descriptor.getConfig().getSubscriptionPrefetchMissingRateThreshold(), 0.0f);
    assertEquals(-2, descriptor.getConfig().getSubscriptionPrefetchEventLocalCountThreshold());
    assertEquals(-2, descriptor.getConfig().getSubscriptionPrefetchEventGlobalCountThreshold());
    assertEquals(-2, descriptor.getConfig().getSubscriptionPollMaxBlockingTimeMs());
    assertEquals(-2L, descriptor.getConfig().getSubscriptionMaxAllowedEventCountInTabletBatch());
    assertEquals(-2L, descriptor.getConfig().getSubscriptionLogManagerBaseIntervalMs());
    assertEquals(
        -2L, descriptor.getConfig().getSubscriptionEstimatedInsertNodeTabletInsertionEventSize());
    assertEquals(-2L, descriptor.getConfig().getSubscriptionEstimatedRawTabletInsertionEventSize());
  }

  @Test
  public void testNegativeSubscriptionIntervalsThatCannotRunFallBack() throws Exception {
    final CommonDescriptor descriptor = newDescriptor();
    final int defaultSubscriptionTimeout =
        descriptor.getConfig().getSubscriptionDefaultTimeoutInMs();
    final long defaultLaunchRetryInterval =
        descriptor.getConfig().getSubscriptionLaunchRetryIntervalMs();
    final long defaultDeduplicationWindow =
        descriptor.getConfig().getSubscriptionTsFileDeduplicationWindowSeconds();
    final long defaultMemoryCheckInterval =
        descriptor.getConfig().getSubscriptionCheckMemoryEnoughIntervalMs();
    final long defaultLogManagerWindow =
        descriptor.getConfig().getSubscriptionLogManagerWindowSeconds();
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("subscription_launch_retry_interval_ms", "-2");
    properties.setProperty("subscription_default_timeout_in_ms", "-2");
    properties.setProperty("subscription_ts_file_deduplication_window_seconds", "-2");
    properties.setProperty("subscription_check_memory_enough_interval_ms", "-2");
    properties.setProperty("subscription_log_manager_window_seconds", "-2");

    descriptor.loadCommonProps(properties);

    assertEquals(
        defaultLaunchRetryInterval, descriptor.getConfig().getSubscriptionLaunchRetryIntervalMs());
    assertEquals(
        defaultSubscriptionTimeout, descriptor.getConfig().getSubscriptionDefaultTimeoutInMs());
    assertEquals(
        defaultDeduplicationWindow,
        descriptor.getConfig().getSubscriptionTsFileDeduplicationWindowSeconds());
    assertEquals(
        defaultMemoryCheckInterval,
        descriptor.getConfig().getSubscriptionCheckMemoryEnoughIntervalMs());
    assertEquals(
        defaultLogManagerWindow, descriptor.getConfig().getSubscriptionLogManagerWindowSeconds());
  }

  @Test
  public void testLegacyNegativeDatabaseLimitsRemainUnlimited() throws Exception {
    final CommonDescriptor descriptor = newDescriptor();
    final TrimProperties properties = new TrimProperties();
    properties.setProperty("database_limit_threshold", "-2");
    properties.setProperty("cluster_timeseries_limit_threshold", "-2");
    properties.setProperty("cluster_device_limit_threshold", "-2");

    descriptor.loadCommonProps(properties);

    assertEquals(-2, descriptor.getConfig().getDatabaseLimitThreshold());
    assertEquals(-2L, descriptor.getConfig().getSeriesLimitThreshold());
    assertEquals(-2L, descriptor.getConfig().getDeviceLimitThreshold());
  }

  private static CommonDescriptor newDescriptor() throws Exception {
    final Constructor<CommonDescriptor> constructor =
        CommonDescriptor.class.getDeclaredConstructor();
    constructor.setAccessible(true);
    return constructor.newInstance();
  }
}
