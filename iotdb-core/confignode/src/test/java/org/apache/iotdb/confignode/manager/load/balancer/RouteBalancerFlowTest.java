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

package org.apache.iotdb.confignode.manager.load.balancer;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.confignode.conf.ConfigNodeConfig;
import org.apache.iotdb.confignode.conf.ConfigNodeDescriptor;
import org.apache.iotdb.confignode.manager.IManager;
import org.apache.iotdb.confignode.manager.load.LoadManager;
import org.apache.iotdb.confignode.manager.load.balancer.router.leader.AbstractLeaderBalancer;
import org.apache.iotdb.confignode.manager.load.cache.LoadCache;
import org.apache.iotdb.confignode.manager.load.subscriber.RegionGroupStatisticsChangeEvent;

import org.apache.tsfile.utils.Pair;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class RouteBalancerFlowTest {

  @Test
  public void testRegionEventAppliesEmptyLeaderDistribution() {
    ConfigNodeConfig config = ConfigNodeDescriptor.getInstance().getConf();
    String originalPolicy = config.getLeaderDistributionPolicy();
    config.setLeaderDistributionPolicy(AbstractLeaderBalancer.CFS_POLICY);
    try {
      IManager manager = mock(IManager.class);
      LoadManager loadManager = mock(LoadManager.class);
      LoadCache cache = mock(LoadCache.class);
      when(manager.getLoadManager()).thenReturn(loadManager);
      when(loadManager.getLoadCache()).thenReturn(cache);

      TConsensusGroupId group = new TConsensusGroupId(TConsensusGroupType.DataRegion, 1);
      RegionGroupStatisticsChangeEvent event =
          new RegionGroupStatisticsChangeEvent(
              Collections.singletonMap(group, new Pair<>(null, null)));

      new RouteBalancer(manager).onRegionGroupStatisticsChanged(event);

      verify(cache).getRegionLeaderMap(TConsensusGroupType.DataRegion);
      verify(loadManager, times(1)).forceUpdateConsensusGroupCache(Collections.emptyMap());
    } finally {
      config.setLeaderDistributionPolicy(originalPolicy);
    }
  }

  @Test
  public void testWaitForPriorityUpdateReturnsWhenRegionGroupIsDeleted() throws Exception {
    RouteBalancer routeBalancer = new RouteBalancer(mock(IManager.class));
    TConsensusGroupId regionGroupId = new TConsensusGroupId(TConsensusGroupType.SchemaRegion, 2);
    AtomicInteger existenceChecks = new AtomicInteger();
    ExecutorService executor = Executors.newSingleThreadExecutor();

    try {
      executor
          .submit(
              () ->
                  routeBalancer.waitForPriorityUpdate(
                      Collections.singletonList(regionGroupId),
                      ignored -> existenceChecks.getAndIncrement() == 0))
          .get(5, TimeUnit.SECONDS);
      Assert.assertTrue(existenceChecks.get() >= 2);
    } finally {
      executor.shutdownNow();
    }
  }
}
