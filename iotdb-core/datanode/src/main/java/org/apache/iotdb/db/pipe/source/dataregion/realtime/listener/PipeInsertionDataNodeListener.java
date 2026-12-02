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

package org.apache.iotdb.db.pipe.source.dataregion.realtime.listener;

import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.consensus.deletion.DeletionResource;
import org.apache.iotdb.db.pipe.consensus.deletion.DeletionResourceManager;
import org.apache.iotdb.db.pipe.event.realtime.PipeRealtimeEventFactory;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.PipeRealtimeDataRegionSource;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.assigner.PipeDataRegionAssigner;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.assigner.PipeDataRegionAssigner.CompletionToken;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.AbstractDeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalDeleteDataNode;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * PipeInsertionEventListener is a singleton in each data node.
 *
 * <p>It is used to listen to events from storage engine and publish them to pipe engine.
 *
 * <p>2 kinds of events are extracted: 1. level-0 tsfile sealed event 2. insertion operation event
 *
 * <p>All events extracted by this listener will be first published to different
 * PipeEventDataRegionAssigners (identified by data region id), and then PipeEventDataRegionAssigner
 * will filter events and assign them to different PipeRealtimeEventDataRegionSources.
 */
public class PipeInsertionDataNodeListener {
  private final ConcurrentMap<Integer, PipeDataRegionAssigner> dataRegionId2Assigner =
      new ConcurrentHashMap<>();

  private final Set<Integer> deletedRegions = ConcurrentHashMap.newKeySet();

  //////////////////////////// start & stop ////////////////////////////

  public synchronized boolean startListenAndAssign(
      final int dataRegionId, final PipeRealtimeDataRegionSource source) {
    if (deletedRegions.contains(dataRegionId)) {
      return false;
    }
    // Keep registration inside compute so the assigner is fully started before it becomes visible
    // to concurrent listeners.
    dataRegionId2Assigner.compute(
        dataRegionId,
        (id, assigner) -> {
          final PipeDataRegionAssigner actualAssigner =
              assigner == null ? new PipeDataRegionAssigner(dataRegionId) : assigner;
          actualAssigner.startAssignTo(source);
          return actualAssigner;
        });
    return true;
  }

  /** Stop admission and drain the region assigner before its DAL is closed. */
  public void releaseDataRegion(final int dataRegionId) {
    final PipeDataRegionAssigner assigner;
    synchronized (this) {
      deletedRegions.add(dataRegionId);
      assigner = dataRegionId2Assigner.remove(dataRegionId);
    }
    if (assigner != null) {
      assigner.close();
    }
  }

  public synchronized void onRegionCreated(final int dataRegionId) {
    deletedRegions.remove(dataRegionId);
  }

  public void stopListenAndAssign(
      final int dataRegionId, final PipeRealtimeDataRegionSource source) {
    PipeDataRegionAssigner assignerToClose = null;

    synchronized (this) {
      final PipeDataRegionAssigner assigner = dataRegionId2Assigner.get(dataRegionId);
      if (assigner == null) {
        return;
      }

      assigner.stopAssignTo(source);

      if (assigner.notMoreSourceNeededToBeAssigned()) {
        // The removed assigner will is the same as the one referenced by the variable `assigner`
        dataRegionId2Assigner.remove(dataRegionId);
        // This will help to release the memory occupied by the assigner
        assignerToClose = assigner;
      }
    }

    if (assignerToClose != null) {
      // Closing the disruptor may block for a while, so keep it out of the global listener lock.
      assignerToClose.close();
    }
  }

  //////////////////////////// listen to events ////////////////////////////

  public void listenToTsFile(
      final int dataRegionId,
      final String databaseName,
      final TsFileResource tsFileResource,
      final boolean isLoaded) {
    final PipeDataRegionAssigner assigner = dataRegionId2Assigner.get(dataRegionId);

    if (assigner == null) {
      return;
    }
    // only events from registered data region with tsfile listeners will be extracted
    if (!assigner.shouldListenToTsFile()) {
      assigner.invalidateCompletion();
      return;
    }

    assigner.publishDataEventToAssign(
        () ->
            PipeRealtimeEventFactory.createRealtimeEvent(
                assigner.isTableModel(), databaseName, tsFileResource, isLoaded));
  }

  public void listenToInsertNode(
      final int dataRegionId,
      final String databaseName,
      final InsertNode insertNode,
      final TsFileResource tsFileResource) {
    final PipeDataRegionAssigner assigner = dataRegionId2Assigner.get(dataRegionId);

    if (assigner == null) {
      return;
    }
    // only events from registered data region with insert listeners will be extracted
    if (!assigner.shouldListenToInsertNode()) {
      assigner.invalidateCompletionBarrier();
      return;
    }

    assigner.publishInsertDataEventToAssign(
        () ->
            PipeRealtimeEventFactory.createRealtimeEvent(
                assigner.isTableModel(), databaseName, insertNode, tsFileResource));
  }

  public DeletionResource listenToDeleteData(
      final int regionId, final AbstractDeleteDataNode node) {
    final PipeDataRegionAssigner assigner = dataRegionId2Assigner.get(regionId);
    // only events from registered data region will be extracted
    if (assigner == null
        || node instanceof RelationalDeleteDataNode
            && ((RelationalDeleteDataNode) node).getModEntries().isEmpty()) {
      return null;
    }
    final AtomicReference<DeletionResource> deletionResourceHolder = new AtomicReference<>();
    assigner.publishDataEventToAssign(
        () -> {
          // Register a deletionResource and return it to DataRegion. A deleteNode generated by a
          // remote consensus leader should not be persisted to DAL.
          final DeletionResourceManager manager = DeletionResourceManager.getInstance(regionId);
          if (Objects.nonNull(manager)
              && DeletionResource.isDeleteNodeGeneratedInLocalByIoTV2(node)) {
            final DeletionResource deletionResource = manager.registerDeletionResource(node);
            deletionResourceHolder.set(deletionResource);
            // If persistence failed, skip this event to stay consistent with storage engine.
            if (deletionResource.waitForResult() == DeletionResource.Status.FAILURE) {
              return null;
            }
          }
          return PipeRealtimeEventFactory.createRealtimeEvent(node);
        });

    return deletionResourceHolder.get();
  }

  public void listenToHeartbeat(final boolean shouldPrintMessage) {
    dataRegionId2Assigner.forEach(
        (key, value) ->
            value.publishToAssign(
                PipeRealtimeEventFactory.createRealtimeEvent(key, shouldPrintMessage)));
  }

  public CompletionToken invalidateDataRegionCompletion(final int dataRegionId) {
    final PipeDataRegionAssigner assigner = dataRegionId2Assigner.get(dataRegionId);
    return assigner == null ? null : assigner.invalidateCompletionAndGetToken();
  }

  public void listenToCompletionBarrier(
      final int dataRegionId, final CompletionToken completionToken) {
    final PipeDataRegionAssigner assigner = dataRegionId2Assigner.get(dataRegionId);
    if (assigner != null) {
      assigner.publishCompletionBarrier(completionToken);
    }
  }

  public boolean isEmpty() {
    return dataRegionId2Assigner.isEmpty();
  }

  //////////////////////////// Permission change ////////////////////////////

  public void invalidateAllCache() {
    dataRegionId2Assigner.values().forEach(PipeDataRegionAssigner::invalidateCache);
  }

  /////////////////////////////// singleton ///////////////////////////////

  private PipeInsertionDataNodeListener() {
    PipeDataNodeAgent.runtime()
        .registerPeriodicalJob(
            "PipeInsertionDataNodeListener#listenToHeartbeat(false)",
            () -> listenToHeartbeat(false),
            PipeConfig.getInstance().getPipeSubtaskExecutorCronHeartbeatEventIntervalSeconds());
  }

  public static PipeInsertionDataNodeListener getInstance() {
    return PipeChangeDataCaptureListenerHolder.INSTANCE;
  }

  private static class PipeChangeDataCaptureListenerHolder {
    private static final PipeInsertionDataNodeListener INSTANCE =
        new PipeInsertionDataNodeListener();
  }
}
