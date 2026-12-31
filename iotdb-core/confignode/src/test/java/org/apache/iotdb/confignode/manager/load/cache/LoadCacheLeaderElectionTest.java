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

package org.apache.iotdb.confignode.manager.load.cache;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.consensus.ConsensusFactory;

import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class LoadCacheLeaderElectionTest {

  // IoTConsensusV2 aliases must skip DataRegion samples while retaining SchemaRegion elections.
  @Test
  public void testIoTConsensusV2SkipsDataRegionsForAllClassNames() {
    TConsensusGroupId dataRegionId = new TConsensusGroupId(TConsensusGroupType.DataRegion, 101);
    TConsensusGroupId schemaRegionId = new TConsensusGroupId(TConsensusGroupType.SchemaRegion, 102);
    List<TConsensusGroupId> regionGroupIds = List.of(dataRegionId, schemaRegionId);

    Assert.assertEquals(
        List.of(schemaRegionId),
        LoadCache.getRegionGroupsToWaitForLeaderElection(
            regionGroupIds, ConsensusFactory.IOT_CONSENSUS_V2));
    Assert.assertEquals(
        List.of(schemaRegionId),
        LoadCache.getRegionGroupsToWaitForLeaderElection(
            regionGroupIds, ConsensusFactory.LEGACY_IOT_CONSENSUS_V2));
    Assert.assertEquals(
        List.of(schemaRegionId),
        LoadCache.getRegionGroupsToWaitForLeaderElection(
            regionGroupIds, ConsensusFactory.REAL_IOT_CONSENSUS_V2));
  }

  // IoTConsensus and Ratis DataRegions publish leader samples and must remain in the wait list.
  @Test
  public void testOtherConsensusProtocolsKeepDataRegionsInWaitList() {
    List<TConsensusGroupId> regionGroupIds =
        List.of(
            new TConsensusGroupId(TConsensusGroupType.DataRegion, 103),
            new TConsensusGroupId(TConsensusGroupType.SchemaRegion, 104));

    Assert.assertEquals(
        regionGroupIds,
        LoadCache.getRegionGroupsToWaitForLeaderElection(
            regionGroupIds, ConsensusFactory.IOT_CONSENSUS));
    Assert.assertEquals(
        regionGroupIds,
        LoadCache.getRegionGroupsToWaitForLeaderElection(
            regionGroupIds, ConsensusFactory.RATIS_CONSENSUS));
  }

  @Test
  public void testWaitForLeaderElectionReturnsWhenRegionGroupIsDeleted() throws Exception {
    LoadCache loadCache = new LoadCache();
    TConsensusGroupId regionGroupId = new TConsensusGroupId(TConsensusGroupType.SchemaRegion, 105);
    AtomicInteger existenceChecks = new AtomicInteger();
    ExecutorService executor = Executors.newSingleThreadExecutor();

    try {
      executor
          .submit(
              () ->
                  loadCache.waitForLeaderElection(
                      List.of(regionGroupId), ignored -> existenceChecks.getAndIncrement() == 0))
          .get(5, TimeUnit.SECONDS);
      Assert.assertTrue(existenceChecks.get() >= 2);
    } finally {
      executor.shutdownNow();
    }
  }
}
