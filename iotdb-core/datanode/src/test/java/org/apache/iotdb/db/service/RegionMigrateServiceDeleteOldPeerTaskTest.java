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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.iotdb.db.service;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TRegionMaintainTaskStatus;
import org.apache.iotdb.common.rpc.thrift.TRegionMigrateFailedType;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.consensus.ConsensusGroupId;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.consensus.IConsensus;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.consensus.exception.ConsensusGroupNotExistException;
import org.apache.iotdb.db.consensus.DataRegionConsensusImpl;
import org.apache.iotdb.db.protocol.thrift.impl.DataNodeRegionManager;
import org.apache.iotdb.mpp.rpc.thrift.TRegionMigrateResult;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.lang.reflect.Constructor;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyZeroInteractions;
import static org.mockito.Mockito.when;

@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@RunWith(PowerMockRunner.class)
@PrepareForTest(DataNodeRegionManager.class)
public class RegionMigrateServiceDeleteOldPeerTaskTest {

  @Test
  public void testDoesNotDeleteRegionWhenConsensusPeerDeletionFails() throws Exception {
    final IConsensus originalConsensus = DataRegionConsensusImpl.getInstance();
    final IConsensus consensus = mock(IConsensus.class);
    final DataNodeRegionManager regionManager = mock(DataNodeRegionManager.class);
    final ConsensusGroupId consensusGroupId = new DataRegionId(12345);
    final TConsensusGroupId regionId = new TConsensusGroupId(TConsensusGroupType.DataRegion, 12345);
    final TDataNodeLocation originalDataNode = new TDataNodeLocation().setDataNodeId(1);
    final long taskId = System.nanoTime();

    doThrow(new ConsensusException("injected peer deletion failure"))
        .when(consensus)
        .deleteLocalPeer(consensusGroupId);
    DataRegionConsensusImpl.setInstance(consensus);
    PowerMockito.mockStatic(DataNodeRegionManager.class);
    PowerMockito.when(DataNodeRegionManager.getInstance()).thenReturn(regionManager);

    try {
      final Class<?> taskClass =
          Class.forName(RegionMigrateService.class.getName() + "$DeleteOldRegionPeerTask");
      final Constructor<?> constructor =
          taskClass.getDeclaredConstructor(
              long.class, TConsensusGroupId.class, TDataNodeLocation.class);
      constructor.setAccessible(true);
      final Runnable task = (Runnable) constructor.newInstance(taskId, regionId, originalDataNode);

      task.run();

      final TRegionMigrateResult result =
          RegionMigrateService.getInstance().getRegionMaintainResult(taskId);
      assertEquals(TRegionMaintainTaskStatus.FAIL, result.getTaskStatus());
      assertEquals(
          TSStatusCode.MIGRATE_REGION_ERROR.getStatusCode(), result.getMigrateResult().getCode());
      verifyZeroInteractions(regionManager);
    } finally {
      DataRegionConsensusImpl.setInstance(originalConsensus);
    }
  }

  @Test
  public void testPreservesFailureWhenRegionDeletionFails() throws Exception {
    final IConsensus originalConsensus = DataRegionConsensusImpl.getInstance();
    final IConsensus consensus = mock(IConsensus.class);
    final DataNodeRegionManager regionManager = mock(DataNodeRegionManager.class);
    final DataRegionId consensusGroupId = new DataRegionId(12346);
    final TConsensusGroupId regionId = new TConsensusGroupId(TConsensusGroupType.DataRegion, 12346);
    final TDataNodeLocation originalDataNode = new TDataNodeLocation().setDataNodeId(1);
    final long taskId = System.nanoTime();

    when(regionManager.deleteDataRegion(consensusGroupId))
        .thenReturn(new TSStatus(TSStatusCode.DELETE_REGION_ERROR.getStatusCode()));
    DataRegionConsensusImpl.setInstance(consensus);
    PowerMockito.mockStatic(DataNodeRegionManager.class);
    PowerMockito.when(DataNodeRegionManager.getInstance()).thenReturn(regionManager);

    try {
      final Class<?> taskClass =
          Class.forName(RegionMigrateService.class.getName() + "$DeleteOldRegionPeerTask");
      final Constructor<?> constructor =
          taskClass.getDeclaredConstructor(
              long.class, TConsensusGroupId.class, TDataNodeLocation.class);
      constructor.setAccessible(true);
      final Runnable task = (Runnable) constructor.newInstance(taskId, regionId, originalDataNode);

      task.run();

      final TRegionMigrateResult result =
          RegionMigrateService.getInstance().getRegionMaintainResult(taskId);
      assertEquals(TRegionMaintainTaskStatus.FAIL, result.getTaskStatus());
      assertEquals(
          TSStatusCode.DELETE_REGION_ERROR.getStatusCode(), result.getMigrateResult().getCode());
      assertEquals(
          TRegionMigrateFailedType.DeleteRegionFailed,
          result.getFailedNodeAndReason().get(originalDataNode));
      verify(regionManager).deleteDataRegion(consensusGroupId);
    } finally {
      DataRegionConsensusImpl.setInstance(originalConsensus);
    }
  }

  @Test
  public void testDeletesRegionWhenConsensusPeerIsAlreadyGone() throws Exception {
    final IConsensus originalConsensus = DataRegionConsensusImpl.getInstance();
    final IConsensus consensus = mock(IConsensus.class);
    final DataNodeRegionManager regionManager = mock(DataNodeRegionManager.class);
    final DataRegionId consensusGroupId = new DataRegionId(12347);
    final TConsensusGroupId regionId = new TConsensusGroupId(TConsensusGroupType.DataRegion, 12347);
    final TDataNodeLocation originalDataNode = new TDataNodeLocation().setDataNodeId(1);
    final long taskId = System.nanoTime();

    doThrow(new ConsensusGroupNotExistException(consensusGroupId))
        .when(consensus)
        .deleteLocalPeer(consensusGroupId);
    when(regionManager.deleteDataRegion(consensusGroupId))
        .thenReturn(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    DataRegionConsensusImpl.setInstance(consensus);
    PowerMockito.mockStatic(DataNodeRegionManager.class);
    PowerMockito.when(DataNodeRegionManager.getInstance()).thenReturn(regionManager);

    try {
      final Class<?> taskClass =
          Class.forName(RegionMigrateService.class.getName() + "$DeleteOldRegionPeerTask");
      final Constructor<?> constructor =
          taskClass.getDeclaredConstructor(
              long.class, TConsensusGroupId.class, TDataNodeLocation.class);
      constructor.setAccessible(true);
      final Runnable task = (Runnable) constructor.newInstance(taskId, regionId, originalDataNode);

      task.run();

      final TRegionMigrateResult result =
          RegionMigrateService.getInstance().getRegionMaintainResult(taskId);
      assertEquals(TRegionMaintainTaskStatus.SUCCESS, result.getTaskStatus());
      verify(regionManager).deleteDataRegion(consensusGroupId);
    } finally {
      DataRegionConsensusImpl.setInstance(originalConsensus);
    }
  }
}
