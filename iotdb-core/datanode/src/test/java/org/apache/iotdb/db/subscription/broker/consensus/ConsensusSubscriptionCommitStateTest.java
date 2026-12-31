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

package org.apache.iotdb.db.subscription.broker.consensus;

import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.subscription.meta.consumer.CommitProgressKeeper;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.rpc.subscription.payload.poll.RegionProgress;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterId;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterProgress;

import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ConsensusSubscriptionCommitStateTest {

  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testCommitAdvancesContiguousWriterProgress() {
    final WriterId writerId = new WriterId("1_1", 7);
    final Map<WriterId, WriterProgress> initialCommitted = new LinkedHashMap<>();
    initialCommitted.put(writerId, new WriterProgress(100L, 0L));
    final ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState state =
        new ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState(
            "1_1", new SubscriptionConsensusProgress(new RegionProgress(initialCommitted), 0L));

    state.recordMapping(writerId, new WriterProgress(101L, 1L));
    state.recordMapping(writerId, new WriterProgress(102L, 2L));
    state.recordMapping(writerId, new WriterProgress(103L, 3L));

    assertTrue(state.commit(writerId, new WriterProgress(102L, 2L)));
    assertEquals(100L, state.getCommittedPhysicalTime());
    assertEquals(0L, state.getCommittedLocalSeq());
    assertEquals(
        new WriterProgress(100L, 0L),
        state.getCommittedRegionProgress().getWriterPositions().get(writerId));

    assertTrue(state.commit(writerId, new WriterProgress(101L, 1L)));
    assertEquals(102L, state.getCommittedPhysicalTime());
    assertEquals(2L, state.getCommittedLocalSeq());
    assertEquals(7, state.getCommittedWriterNodeId());
    assertEquals(writerId, state.getCommittedWriterId());
    assertEquals(
        new WriterProgress(102L, 2L),
        state.getCommittedRegionProgress().getWriterPositions().get(writerId));

    assertTrue(state.commit(writerId, new WriterProgress(103L, 3L)));
    assertEquals(103L, state.getCommittedPhysicalTime());
    assertEquals(3L, state.getCommittedLocalSeq());
    assertEquals(7, state.getCommittedWriterNodeId());
  }

  @Test
  public void testReverseAckWithLargeBacklogAdvancesToLatestProgress() {
    final WriterId writerId = new WriterId("1_2", 7);
    final ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState state =
        new ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState(
            "1_2", new SubscriptionConsensusProgress());
    final int backlogSize = 2048;

    for (int localSeq = 0; localSeq < backlogSize; localSeq++) {
      state.recordMapping(writerId, new WriterProgress(1_000L + localSeq, localSeq));
    }
    for (int localSeq = backlogSize - 1; localSeq >= 0; localSeq--) {
      assertTrue(state.commit(writerId, new WriterProgress(1_000L + localSeq, localSeq)));
    }

    assertEquals(
        new WriterProgress(1_000L + backlogSize - 1, backlogSize - 1L),
        state.getCommittedRegionProgress().getWriterPositions().get(writerId));
  }

  @Test
  public void testSerializeDeserializeWriterProgress() throws Exception {
    final ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState state =
        new ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState(
            "2_5", new SubscriptionConsensusProgress());
    state.setAwaitingInitialConfigNodeProgress(true);
    final Map<WriterId, WriterProgress> seekProgress = new LinkedHashMap<>();
    final WriterId writerA = new WriterId("2_5", 4);
    final WriterId writerB = new WriterId("2_5", 5);
    seekProgress.put(writerA, new WriterProgress(222L, 11L));
    seekProgress.put(writerB, new WriterProgress(230L, 4L));
    state.resetForSeek(new RegionProgress(seekProgress));

    final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (DataOutputStream dos = new DataOutputStream(baos)) {
      state.serialize(dos);
    }

    final ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState restored =
        ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState.deserialize(
            "2_5", ByteBuffer.wrap(baos.toByteArray()));

    assertEquals(new RegionProgress(seekProgress), restored.getCommittedRegionProgress());
    assertEquals(230L, restored.getCommittedPhysicalTime());
    assertEquals(4L, restored.getCommittedLocalSeq());
    assertEquals(5, restored.getCommittedWriterNodeId());
    assertEquals(writerB, restored.getCommittedWriterId());
    assertEquals(new WriterProgress(230L, 4L), restored.getCommittedWriterProgress());
    assertTrue(restored.getProgress().isAwaitingInitialConfigNodeProgress());
  }

  @Test
  public void testDeserializeOldProgressPayloadLeavesReplayStartModeUnset() throws Exception {
    final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (DataOutputStream dos = new DataOutputStream(baos)) {
      new RegionProgress(Collections.emptyMap()).serialize(dos);
      ReadWriteIOUtils.write(3L, dos);
      ReadWriteIOUtils.write(false, dos);
    }

    final SubscriptionConsensusProgress restored =
        SubscriptionConsensusProgress.deserialize(ByteBuffer.wrap(baos.toByteArray()));

    assertFalse(restored.hasEmptyReplayStartMode());
    assertFalse(restored.isEmptyReplayStartsFromBeginning());
    assertEquals(3L, restored.getPersistenceThrottleCounter());
    assertEquals(0L, restored.getSeekEpoch());
  }

  @Test
  public void testMixedRegionPayloadVersionsStayWithinTheirLengthPrefixes() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("mixedRegionVersions");
    try {
      final DataRegionId first = new DataRegionId(51);
      final DataRegionId second = new DataRegionId(52);
      final ConsensusSubscriptionCommitManager manager = newCommitManager(systemDir);
      manager.receiveProgressBroadcast(
          "cg",
          "topic",
          first.toString(),
          new WriterId(first.toString(), 1),
          new WriterProgress(10L, 1L));
      final File[] files =
          new File(systemDir, "subscription/consensus_progress")
              .listFiles((dir, name) -> name.endsWith(".meta"));
      assertNotNull(files);
      assertEquals(1, files.length);
      final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      try (DataOutputStream meta = new DataOutputStream(new FileOutputStream(files[0]));
          DataOutputStream payload = new DataOutputStream(bytes)) {
        meta.writeInt(1);
        meta.writeInt(2);
        ReadWriteIOUtils.write(first.toString(), meta);
        new RegionProgress(Collections.emptyMap()).serialize(payload);
        payload.writeLong(17L);
        payload.writeBoolean(true);
        meta.writeInt(bytes.size());
        bytes.writeTo(meta);
        bytes.reset();
        ReadWriteIOUtils.write(second.toString(), meta);
        final SubscriptionConsensusProgress current = new SubscriptionConsensusProgress();
        current.setEmptyReplayStartMode(false);
        current.setEmptyReplayStartAnchor(new RegionProgress(Collections.emptyMap()), 55L);
        current.serialize(payload);
        meta.writeInt(bytes.size());
        bytes.writeTo(meta);
      }
      final ConsensusSubscriptionCommitManager recovered = newCommitManager(systemDir);
      final SubscriptionConsensusProgress legacy =
          recovered.getOrCreateState("cg", "topic", first).getProgress();
      assertEquals(17L, legacy.getPersistenceThrottleCounter());
      assertTrue(legacy.isExplicitSeekReset());
      assertFalse(legacy.hasEmptyReplayStartMode());
      assertEquals(1L, legacy.getSeekEpoch());
      final SubscriptionConsensusProgress current =
          recovered.getOrCreateState("cg", "topic", second).getProgress();
      assertTrue(current.hasEmptyReplayStartAnchor());
      assertEquals(55L, current.getEmptyReplayStartSearchIndex());
      assertEquals(0L, current.getSeekEpoch());
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testInitialTopicSearchIndexesRecoverAsOneBatch() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("initialTopicSearchIndexes");
    try {
      final ConsensusSubscriptionCommitManager manager = newCommitManager(systemDir);
      final Map<String, Long> initialIndexes = new LinkedHashMap<>();
      initialIndexes.put("DataRegion[51]", 10L);
      initialIndexes.put("DataRegion[52]", 20L);

      assertTrue(manager.initializeTopicSubscription("cg", "topic", initialIndexes));
      assertFalse(
          manager.initializeTopicSubscription(
              "cg", "topic", Collections.singletonMap("DataRegion[51]", 100L)));
      assertEquals(
          11L,
          manager.getOrCreateInitialSearchIndex("cg", "topic", new DataRegionId(51), 100L, false));
      assertEquals(
          21L,
          manager.getOrCreateInitialSearchIndex("cg", "topic", new DataRegionId(52), 100L, false));

      final File progressDir = new File(systemDir, "subscription/consensus_progress");
      final File[] startIndexFiles =
          progressDir.listFiles(
              (dir, name) ->
                  name.startsWith("consensus_subscription_start_index_") && name.endsWith(".meta"));
      assertNotNull(startIndexFiles);
      assertEquals(1, startIndexFiles.length);

      final ConsensusSubscriptionCommitManager recovered = newCommitManager(systemDir);
      assertFalse(
          recovered.initializeTopicSubscription(
              "cg", "topic", Collections.singletonMap("DataRegion[51]", 100L)));
      assertEquals(
          11L,
          recovered.getOrCreateInitialSearchIndex(
              "cg", "topic", new DataRegionId(51), 100L, false));
      assertEquals(
          21L,
          recovered.getOrCreateInitialSearchIndex(
              "cg", "topic", new DataRegionId(52), 100L, false));
      assertEquals(
          1L,
          recovered.getOrCreateInitialSearchIndex(
              "cg", "topic", new DataRegionId(53), 100L, false));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testFailedInitialTopicSearchIndexPersistenceCanRetry() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemPath = temporaryFolder.newFile("initialTopicSearchIndexesNotDirectory");
    try {
      final ConsensusSubscriptionCommitManager manager = newCommitManager(systemPath);
      try {
        manager.initializeTopicSubscription(
            "cg", "topic", Collections.singletonMap("DataRegion[51]", 10L));
        fail("Expected initial topic search index persistence to fail");
      } catch (final IOException expected) {
        // A failed batch must not leave an unpersisted boundary in the in-memory cache.
      }

      assertTrue(systemPath.delete());
      assertTrue(systemPath.mkdir());
      assertTrue(
          manager.initializeTopicSubscription(
              "cg", "topic", Collections.singletonMap("DataRegion[51]", 20L)));
      assertEquals(
          21L,
          manager.getOrCreateInitialSearchIndex("cg", "topic", new DataRegionId(51), 100L, false));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testPendingInitialRegionBoundarySurvivesRestartUntilPeerCallback() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("pendingInitialRegionBoundary");
    try {
      final DataRegionId regionId = new DataRegionId(53);
      final ConsensusSubscriptionCommitManager manager = newCommitManager(systemDir);
      assertTrue(
          manager.initializeTopicSubscription(
              "cg", "topic", Collections.emptyMap(), Collections.singleton(regionId.toString())));

      final ConsensusSubscriptionCommitManager recovered = newCommitManager(systemDir);
      assertTrue(
          recovered.initializeTopicSubscription(
              "cg", "topic", Collections.emptyMap(), Collections.singleton(regionId.toString())));
      assertEquals(
          21L, recovered.getOrCreateInitialSearchIndex("cg", "topic", regionId, 20L, false));

      final ConsensusSubscriptionCommitManager afterCallback = newCommitManager(systemDir);
      assertFalse(
          afterCallback.initializeTopicSubscription(
              "cg", "topic", Collections.emptyMap(), Collections.emptySet()));
      assertEquals(
          21L, afterCallback.getOrCreateInitialSearchIndex("cg", "topic", regionId, 40L, false));
      assertFalse(
          afterCallback.shouldStartFromBeginningWhenProgressIsAbsent("cg", "topic", regionId));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testSetupRollbackRestoresPendingInitialRegionBoundary() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("rollbackPendingInitialRegionBoundary");
    try {
      final DataRegionId regionId = new DataRegionId(54);
      final ConsensusSubscriptionCommitManager manager = newCommitManager(systemDir);
      assertTrue(
          manager.initializeTopicSubscription(
              "cg", "topic", Collections.emptyMap(), Collections.singleton(regionId.toString())));
      final ConsensusSubscriptionCommitManager.SetupSnapshot snapshot =
          manager.captureSetupSnapshot("cg", Collections.singleton("topic"));

      assertTrue(
          manager.initializeTopicSubscription(
              "cg", "topic", Collections.singletonMap(regionId.toString(), 100L)));
      manager.restoreSetupSnapshot(snapshot, Collections.singleton("topic"));

      final ConsensusSubscriptionCommitManager recovered = newCommitManager(systemDir);
      assertTrue(
          recovered.initializeTopicSubscription(
              "cg", "topic", Collections.emptyMap(), Collections.singleton(regionId.toString())));
      assertEquals(
          21L, recovered.getOrCreateInitialSearchIndex("cg", "topic", regionId, 20L, false));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testRegionCleanupRemovesInitialSearchIndex() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("regionInitialSearchIndexCleanup");
    try {
      final ConsensusSubscriptionCommitManager manager = newCommitManager(systemDir);
      final DataRegionId removedRegion = new DataRegionId(35);
      final DataRegionId retainedRegion = new DataRegionId(36);
      final Map<String, Long> initialIndexes = new LinkedHashMap<>();
      initialIndexes.put(removedRegion.toString(), 100L);
      initialIndexes.put(retainedRegion.toString(), 100L);
      assertTrue(manager.initializeTopicSubscription("cg", "topic", initialIndexes));
      assertEquals(
          101L, manager.getOrCreateInitialSearchIndex("cg", "topic", removedRegion, 900L, false));
      assertEquals(
          101L, manager.getOrCreateInitialSearchIndex("cg", "topic", retainedRegion, 900L, false));

      manager.removeAllStatesForRegion(removedRegion);

      final ConsensusSubscriptionCommitManager recoveredManager = newCommitManager(systemDir);
      assertEquals(
          1L,
          recoveredManager.getOrCreateInitialSearchIndex(
              "cg", "topic", removedRegion, 900L, false));
      assertEquals(
          101L,
          recoveredManager.getOrCreateInitialSearchIndex(
              "cg", "topic", retainedRegion, 900L, false));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testDerivedCommittedWriterProgressOrdersByPhysicalTimeNodeIdLocalSeq() {
    final WriterId writerA = new WriterId("2_6", 7);
    final WriterId writerB = new WriterId("2_6", 8);

    final Map<WriterId, WriterProgress> samePhysicalTimeProgress = new LinkedHashMap<>();
    samePhysicalTimeProgress.put(writerA, new WriterProgress(100L, 100L));
    samePhysicalTimeProgress.put(writerB, new WriterProgress(100L, 1L));
    final SubscriptionConsensusProgress samePhysicalTime =
        new SubscriptionConsensusProgress(new RegionProgress(samePhysicalTimeProgress), 0L);
    assertEquals(writerB, samePhysicalTime.getCommittedWriterId());
    assertEquals(new WriterProgress(100L, 1L), samePhysicalTime.getCommittedWriterProgress());

    final WriterId writerC = new WriterId("2_6", 6);
    samePhysicalTimeProgress.put(writerC, new WriterProgress(101L, 0L));
    final SubscriptionConsensusProgress higherPhysicalTime =
        new SubscriptionConsensusProgress(new RegionProgress(samePhysicalTimeProgress), 0L);
    assertEquals(writerC, higherPhysicalTime.getCommittedWriterId());
    assertEquals(new WriterProgress(101L, 0L), higherPhysicalTime.getCommittedWriterProgress());
  }

  @Test
  public void testDirectCommitWithoutOutstandingRequiresOutstandingMapping() {
    final WriterId writerId = new WriterId("3_1", 9);
    final Map<WriterId, WriterProgress> initialCommitted = new LinkedHashMap<>();
    initialCommitted.put(writerId, new WriterProgress(100L, 0L));
    final ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState state =
        new ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState(
            "3_1", new SubscriptionConsensusProgress(new RegionProgress(initialCommitted), 0L));

    assertFalse(state.commitWithoutOutstanding(writerId, new WriterProgress(103L, 3L)));
    assertEquals(100L, state.getCommittedPhysicalTime());
    assertEquals(0L, state.getCommittedLocalSeq());
  }

  @Test
  public void testDirectCommitWithoutOutstandingRespectsOutstandingGap() {
    final ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState state =
        new ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState(
            "3_2", new SubscriptionConsensusProgress());

    final WriterId writerId = new WriterId("3_2", 8);
    state.recordMapping(writerId, new WriterProgress(101L, 1L));
    state.recordMapping(writerId, new WriterProgress(102L, 2L));
    state.recordMapping(writerId, new WriterProgress(103L, 3L));

    assertTrue(state.commitWithoutOutstanding(writerId, new WriterProgress(103L, 3L)));
    assertEquals(new WriterProgress(0L, -1L), state.getCommittedWriterProgress());

    assertTrue(state.commitWithoutOutstanding(writerId, new WriterProgress(101L, 1L)));
    assertEquals(new WriterProgress(101L, 1L), state.getCommittedWriterProgress());

    assertTrue(state.commitWithoutOutstanding(writerId, new WriterProgress(102L, 2L)));
    assertEquals(new WriterProgress(103L, 3L), state.getCommittedWriterProgress());
  }

  @Test
  public void testBroadcastAdvanceIncrementsPersistenceCounter() {
    final String regionId = "3_3";
    final WriterId writerId = new WriterId(regionId, 8);
    final SubscriptionConsensusProgress progress =
        new SubscriptionConsensusProgress(new RegionProgress(new LinkedHashMap<>()), 7L);
    final ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState state =
        new ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState(regionId, progress);

    state.updateFromBroadcast(writerId, new WriterProgress(101L, 1L));
    assertEquals(8L, progress.getPersistenceThrottleCounter());

    state.updateFromBroadcast(writerId, new WriterProgress(100L, 0L));
    assertEquals(8L, progress.getPersistenceThrottleCounter());
  }

  @Test
  public void testBroadcastEpochRejectsStaleFrontierAndAdoptsNewEpoch() {
    final String regionId = "3_4";
    final WriterId writerId = new WriterId(regionId, 8);
    final SubscriptionConsensusProgress progress = new SubscriptionConsensusProgress();
    final ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState state =
        new ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState(regionId, progress);

    state.updateFromBroadcast(writerId, new WriterProgress(100L, 10L), 0L);
    state.updateFromBroadcast(writerId, new WriterProgress(200L, 20L), 1L);
    state.updateFromBroadcast(writerId, new WriterProgress(300L, 30L), 0L);

    assertEquals(1L, progress.getSeekEpoch());
    assertEquals(
        new WriterProgress(200L, 20L),
        state.getCommittedRegionProgress().getWriterPositions().get(writerId));
  }

  @Test(timeout = 10_000)
  public void testExplicitSeekUsesBroadcastLockOrder() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    try {
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              temporaryFolder.newFolder("broadcastSeekLockOrder"),
              (consumerGroupId, topicName, regionId) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.unavailable());
      final DataRegionId regionId = new DataRegionId(9);
      final ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState state =
          manager.getOrCreateState("cg", "topic", regionId);
      final Field broadcastLockField = state.getClass().getDeclaredField("broadcastLifecycleLock");
      broadcastLockField.setAccessible(true);
      final Object broadcastLifecycleLock = broadcastLockField.get(state);
      final CountDownLatch broadcastLockAcquired = new CountDownLatch(1);
      final CountDownLatch allowBroadcastToReadState = new CountDownLatch(1);
      final CountDownLatch broadcastReadFinished = new CountDownLatch(1);
      final CountDownLatch seekFinished = new CountDownLatch(1);
      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread broadcastThread =
          new Thread(
              () -> {
                synchronized (broadcastLifecycleLock) {
                  broadcastLockAcquired.countDown();
                  try {
                    if (allowBroadcastToReadState.await(5, TimeUnit.SECONDS)) {
                      state.getCommittedRegionProgress();
                    }
                  } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    failure.compareAndSet(null, e);
                  } finally {
                    broadcastReadFinished.countDown();
                  }
                }
              },
              "subscription-test-progress-broadcast");
      broadcastThread.setDaemon(true);
      final Thread seekThread =
          new Thread(
              () -> {
                try {
                  manager.resetState(
                      "cg", "topic", regionId, new RegionProgress(Collections.emptyMap()));
                } catch (final Throwable t) {
                  failure.compareAndSet(null, t);
                } finally {
                  seekFinished.countDown();
                }
              },
              "subscription-test-explicit-seek");
      seekThread.setDaemon(true);

      broadcastThread.start();
      assertTrue(broadcastLockAcquired.await(5, TimeUnit.SECONDS));
      seekThread.start();
      await()
          .atMost(5, TimeUnit.SECONDS)
          .until(() -> seekThread.getState() == Thread.State.BLOCKED);
      allowBroadcastToReadState.countDown();

      assertTrue(seekFinished.await(5, TimeUnit.SECONDS));
      assertTrue(broadcastReadFinished.await(5, TimeUnit.SECONDS));
      assertTrue(failure.get() == null);
      broadcastThread.join(5_000L);
      seekThread.join(5_000L);
      assertFalse(broadcastThread.isAlive());
      assertFalse(seekThread.isAlive());
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testBroadcastThrottleKeyIsPerWriter() {
    final String baseKey = CommitProgressKeeper.generateRegionKey("cg", "topic", "1_1");
    final WriterId writerA = new WriterId("1_1", 7);
    final WriterId writerB = new WriterId("1_1", 8);

    assertNotEquals(
        ConsensusSubscriptionCommitManager.buildBroadcastKey(baseKey, writerA),
        ConsensusSubscriptionCommitManager.buildBroadcastKey(baseKey, writerB));
  }

  @Test
  public void testFreshTailProposalUsesConfirmedBroadcastWhenConfigNodeIsUnavailable()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("pendingInitialProposal");
    try {
      final AtomicReference<ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult>
          queryResult =
              new AtomicReference<>(
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(systemDir, (consumerGroupId, topicName, regionId) -> queryResult.get());
      final DataRegionId regionId = new DataRegionId(21);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final RegionProgress tailProposal =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(200L, 2L)));

      manager.initializeStateFromTailProposal("cg", "topic", regionId, tailProposal);

      assertTrue(manager.hasPersistedState("cg", "topic", regionId));
      assertTrue(manager.isInitialProgressPending("cg", "topic", regionId));
      assertTrue(
          manager
              .getCommittedRegionProgress("cg", "topic", regionId)
              .getWriterPositions()
              .isEmpty());
      final WriterProgress broadcastProgress = new WriterProgress(300L, 3L);
      manager.receiveProgressBroadcast(
          "cg", "topic", regionId.toString(), writerId, broadcastProgress);
      assertTrue(manager.refreshPendingInitialProgress("cg", "topic", regionId));
      assertFalse(manager.isInitialProgressPending("cg", "topic", regionId));
      assertFalse(manager.refreshAuthoritativeProgress("cg", "topic", regionId).isAvailable());

      queryResult.set(
          ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
              new RegionProgress(Collections.emptyMap())));
      assertTrue(manager.refreshAuthoritativeProgress("cg", "topic", regionId).isAvailable());
      assertTrue(manager.isConfigNodeProgressAvailable("cg", "topic", regionId));
      assertTrue(
          manager
              .getCommittedRegionProgress("cg", "topic", regionId)
              .getWriterPositions()
              .get(writerId)
              .equals(broadcastProgress));
      assertTrue(manager.refreshAuthoritativeProgress("cg", "topic", regionId).isAvailable());
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testAuthoritativeRefreshPreservesBroadcastDuringPendingTailProposal()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("pendingTailBroadcast");
    try {
      final DataRegionId regionId = new DataRegionId(33);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final AtomicReference<ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult>
          queryResult =
              new AtomicReference<>(
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(systemDir, (consumerGroupId, topicName, ignored) -> queryResult.get());
      manager.initializeStateFromTailProposal(
          "cg",
          "topic",
          regionId,
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(200L, 2L))));
      final WriterProgress broadcastProgress = new WriterProgress(300L, 3L);
      manager.receiveProgressBroadcast(
          "cg", "topic", regionId.toString(), writerId, broadcastProgress);

      queryResult.set(
          ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
              new RegionProgress(
                  Collections.singletonMap(writerId, new WriterProgress(100L, 1L)))));

      assertEquals(
          broadcastProgress,
          manager
              .refreshAuthoritativeProgress("cg", "topic", regionId)
              .getRegionProgress()
              .getWriterPositions()
              .get(writerId));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testFreshTailProposalUsesAvailableConfigNodeProgressExactly() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("availableInitialProgress");
    try {
      final DataRegionId regionId = new DataRegionId(22);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final RegionProgress configNodeProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(100L, 1L)));
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignoredRegionId) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      configNodeProgress));
      final RegionProgress laterTailProposal =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(200L, 2L)));

      manager.initializeStateFromTailProposal("cg", "topic", regionId, laterTailProposal);

      assertEquals(configNodeProgress, manager.getCommittedRegionProgress("cg", "topic", regionId));
      assertFalse(manager.isInitialProgressPending("cg", "topic", regionId));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testNewRegionStartsFromBeginningWhenConfigNodeExplicitlyHasNoProgress()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("newRegionAbsentProgress");
    try {
      final DataRegionId regionId = new DataRegionId(24);
      final AtomicReference<ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult>
          queryResult =
              new AtomicReference<>(
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir, (consumerGroupId, topicName, ignoredRegionId) -> queryResult.get());

      manager.initializeStateWithoutTailProposal("cg", "topic", regionId);

      assertTrue(manager.hasPersistedState("cg", "topic", regionId));
      assertFalse(manager.isInitialProgressPending("cg", "topic", regionId));
      assertTrue(manager.isConfigNodeProgressAvailable("cg", "topic", regionId));
      assertTrue(
          manager
              .getCommittedRegionProgress("cg", "topic", regionId)
              .getWriterPositions()
              .isEmpty());
      manager.initializeStateWithoutTailProposal("cg", "topic", regionId);
      assertFalse(manager.isInitialProgressPending("cg", "topic", regionId));
      assertTrue(manager.isConfigNodeProgressAvailable("cg", "topic", regionId));
      assertTrue(manager.refreshAuthoritativeProgress("cg", "topic", regionId).isAvailable());

      queryResult.set(
          ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
              new RegionProgress(
                  Collections.singletonMap(
                      new WriterId(regionId.toString(), 7), new WriterProgress(100L, 1L)))));
      assertTrue(manager.refreshAuthoritativeProgress("cg", "topic", regionId).isAvailable());

      queryResult.set(ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      assertFalse(manager.refreshAuthoritativeProgress("cg", "topic", regionId).isAvailable());
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testAuthoritativeRefreshPreservesReplicatedProgressWhenConfigNodeIsEmpty()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("refreshDoesNotRegressReplicatedProgress");
    try {
      final DataRegionId regionId = new DataRegionId(27);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final WriterProgress replicatedProgress = new WriterProgress(200L, 2L);
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignoredRegionId) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      new RegionProgress(Collections.emptyMap())));
      manager.receiveProgressBroadcast(
          "cg", "topic", regionId.toString(), writerId, replicatedProgress);

      final RegionProgress refreshedProgress =
          manager.refreshAuthoritativeProgress("cg", "topic", regionId).getRegionProgress();

      assertEquals(replicatedProgress, refreshedProgress.getWriterPositions().get(writerId));
      assertEquals(
          replicatedProgress,
          manager
              .getCommittedRegionProgress("cg", "topic", regionId)
              .getWriterPositions()
              .get(writerId));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testAuthoritativeRefreshResolvesPendingTailProposalExactly() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    try {
      final DataRegionId regionId = new DataRegionId(28);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      for (final RegionProgress configNodeProgress :
          Arrays.asList(
              new RegionProgress(Collections.emptyMap()),
              new RegionProgress(
                  Collections.singletonMap(writerId, new WriterProgress(100L, 1L))))) {
        final File systemDir = temporaryFolder.newFolder();
        final AtomicReference<ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult>
            queryResult =
                new AtomicReference<>(
                    ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
        final ConsensusSubscriptionCommitManager manager =
            newCommitManager(systemDir, (consumerGroupId, topicName, ignored) -> queryResult.get());
        manager.initializeStateFromTailProposal(
            "cg",
            "topic",
            regionId,
            new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(200L, 2L))));
        assertTrue(manager.isInitialProgressPending("cg", "topic", regionId));

        queryResult.set(
            ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                configNodeProgress));
        assertEquals(
            configNodeProgress,
            manager.refreshAuthoritativeProgress("cg", "topic", regionId).getRegionProgress());
        assertEquals(
            configNodeProgress, manager.getCommittedRegionProgress("cg", "topic", regionId));
        assertFalse(manager.isInitialProgressPending("cg", "topic", regionId));
      }
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testAuthoritativeRefreshMergesEachWriterByPhysicalTimeThenLocalSeq()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("refreshPerWriterProgress");
    try {
      final DataRegionId regionId = new DataRegionId(29);
      final WriterId writerA = new WriterId(regionId.toString(), 7);
      final WriterId writerB = new WriterId(regionId.toString(), 8);
      final WriterId writerC = new WriterId(regionId.toString(), 9);
      final WriterId writerD = new WriterId(regionId.toString(), 10);
      final WriterId localOnlyWriter = new WriterId(regionId.toString(), 11);
      final WriterId remoteOnlyWriter = new WriterId(regionId.toString(), 12);
      final Map<WriterId, WriterProgress> localPositions = new LinkedHashMap<>();
      localPositions.put(writerA, new WriterProgress(200L, 2L));
      localPositions.put(writerB, new WriterProgress(100L, 99L));
      localPositions.put(writerC, new WriterProgress(200L, 2L));
      localPositions.put(writerD, new WriterProgress(200L, 3L));
      localPositions.put(localOnlyWriter, new WriterProgress(300L, 1L));
      final Map<WriterId, WriterProgress> remotePositions = new LinkedHashMap<>();
      remotePositions.put(writerA, new WriterProgress(100L, 999L));
      remotePositions.put(writerB, new WriterProgress(200L, 1L));
      remotePositions.put(writerC, new WriterProgress(200L, 3L));
      remotePositions.put(writerD, new WriterProgress(200L, 2L));
      remotePositions.put(remoteOnlyWriter, new WriterProgress(50L, 1L));
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignored) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      new RegionProgress(remotePositions)));
      localPositions.forEach(
          (writerId, progress) ->
              manager.receiveProgressBroadcast(
                  "cg", "topic", regionId.toString(), writerId, progress));
      final Map<WriterId, WriterProgress> expectedPositions = new LinkedHashMap<>(localPositions);
      expectedPositions.put(writerB, remotePositions.get(writerB));
      expectedPositions.put(writerC, remotePositions.get(writerC));
      expectedPositions.put(remoteOnlyWriter, remotePositions.get(remoteOnlyWriter));
      final RegionProgress expectedProgress = new RegionProgress(expectedPositions);

      assertEquals(
          expectedProgress,
          manager.refreshAuthoritativeProgress("cg", "topic", regionId).getRegionProgress());
      assertEquals(expectedProgress, manager.getCommittedRegionProgress("cg", "topic", regionId));
      assertEquals(
          expectedProgress,
          newCommitManager(systemDir)
              .getOrCreateState("cg", "topic", regionId)
              .getCommittedRegionProgress());
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testAuthoritativeRefreshKeepsExplicitSeekReset() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("refreshAfterSeekReset");
    try {
      final DataRegionId regionId = new DataRegionId(30);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final RegionProgress staleConfigNodeProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(200L, 2L)));
      final AtomicReference<ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult>
          queryResult =
              new AtomicReference<>(
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      staleConfigNodeProgress));
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(systemDir, (consumerGroupId, topicName, ignored) -> queryResult.get());
      manager.receiveProgressBroadcast(
          "cg", "topic", regionId.toString(), writerId, new WriterProgress(200L, 2L));

      for (final RegionProgress seekProgress :
          Arrays.asList(
              new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(100L, 1L))),
              new RegionProgress(Collections.emptyMap()))) {
        manager.resetState("cg", "topic", regionId, seekProgress);
        assertEquals(seekProgress, manager.getCommittedRegionProgress("cg", "topic", regionId));
        queryResult.set(
            ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                staleConfigNodeProgress));
        assertEquals(
            seekProgress,
            manager.refreshAuthoritativeProgress("cg", "topic", regionId).getRegionProgress());
      }
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testExplicitSeekResetSurvivesManagerRecovery() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("seekResetRecovery");
    try {
      final DataRegionId regionId = new DataRegionId(34);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final RegionProgress staleConfigNodeProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(200L, 2L)));
      final RegionProgress seekProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(100L, 1L)));
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignored) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      staleConfigNodeProgress));
      manager.getOrCreateState("cg", "topic", regionId);
      manager.resetState("cg", "topic", regionId, seekProgress);

      final ConsensusSubscriptionCommitManager recoveredManager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignored) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      staleConfigNodeProgress));

      assertEquals(
          seekProgress,
          recoveredManager
              .refreshAuthoritativeProgress("cg", "topic", regionId)
              .getRegionProgress());
      assertEquals(
          seekProgress, recoveredManager.getCommittedRegionProgress("cg", "topic", regionId));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testNewRegionActivationPreservesReplicatedProgressWhenConfigNodeHasNoEntry()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("newRegionActivationReplicatedProgress");
    try {
      final DataRegionId regionId = new DataRegionId(31);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignored) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      manager.initializeStateWithoutTailProposal("cg", "topic", regionId);
      final WriterProgress replicatedProgress = new WriterProgress(200L, 2L);
      manager.receiveProgressBroadcast(
          "cg", "topic", regionId.toString(), writerId, replicatedProgress);

      assertEquals(
          new RegionProgress(Collections.singletonMap(writerId, replicatedProgress)),
          manager.refreshAuthoritativeProgress("cg", "topic", regionId).getRegionProgress());
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testAuthoritativeRefreshDoesNotOverwriteConcurrentProgressBroadcast()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("refreshConcurrentProgressBroadcast");
    Thread broadcastThread = null;
    try {
      final DataRegionId regionId = new DataRegionId(32);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignored) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      new RegionProgress(Collections.emptyMap())));
      manager.getOrCreateState("cg", "topic", regionId);
      final AtomicReference<Runnable> afterSnapshot = new AtomicReference<>();
      final ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState state =
          new ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState(
              regionId.toString(), new SubscriptionConsensusProgress()) {
            @Override
            public RegionProgress getCommittedRegionProgress() {
              final RegionProgress snapshot = super.getCommittedRegionProgress();
              final Runnable callback = afterSnapshot.getAndSet(null);
              if (callback != null) {
                callback.run();
              }
              return snapshot;
            }
          };
      final Field statesField =
          ConsensusSubscriptionCommitManager.class.getDeclaredField("commitStates");
      statesField.setAccessible(true);
      @SuppressWarnings("unchecked")
      final Map<String, ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState>
          states =
              (Map<String, ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState>)
                  statesField.get(manager);
      states.put(CommitProgressKeeper.generateRegionKey("cg", "topic", regionId.toString()), state);
      state.updateFromBroadcast(writerId, new WriterProgress(100L, 1L));
      final WriterProgress latestProgress = new WriterProgress(200L, 2L);
      final FutureTask<Void> broadcast =
          new FutureTask<>(
              () -> {
                state.updateFromBroadcast(writerId, latestProgress);
                return null;
              });
      final Thread progressBroadcastThread = new Thread(broadcast);
      progressBroadcastThread.setDaemon(true);
      broadcastThread = progressBroadcastThread;
      afterSnapshot.set(
          () -> {
            // Deliver a newer broadcast after the activation snapshot was captured. With an
            // atomic refresh it waits for the reset; otherwise it is overwritten.
            progressBroadcastThread.start();
            await()
                .pollInterval(1L, TimeUnit.MILLISECONDS)
                .atMost(5L, TimeUnit.SECONDS)
                .until(
                    () ->
                        broadcast.isDone()
                            || progressBroadcastThread.getState() == Thread.State.BLOCKED);
          });

      manager.refreshAuthoritativeProgress("cg", "topic", regionId);
      broadcast.get(5L, TimeUnit.SECONDS);

      assertEquals(
          latestProgress, state.getCommittedRegionProgress().getWriterPositions().get(writerId));
    } finally {
      if (broadcastThread != null) {
        broadcastThread.join(TimeUnit.SECONDS.toMillis(5L));
      }
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testNewRegionWaitsThroughUnavailableConfigNodeThenAcceptsExplicitAbsence()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("newRegionUnavailableProgress");
    try {
      final AtomicReference<ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult>
          queryResult =
              new AtomicReference<>(
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.unavailable());
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir, (consumerGroupId, topicName, ignoredRegionId) -> queryResult.get());
      final DataRegionId regionId = new DataRegionId(25);

      manager.initializeStateWithoutTailProposal("cg", "topic", regionId);

      assertFalse(manager.hasPersistedState("cg", "topic", regionId));
      assertTrue(manager.isInitialProgressPending("cg", "topic", regionId));
      assertFalse(manager.refreshPendingInitialProgress("cg", "topic", regionId));

      queryResult.set(ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      assertTrue(manager.refreshPendingInitialProgress("cg", "topic", regionId));
      assertTrue(manager.hasPersistedState("cg", "topic", regionId));
      assertFalse(manager.isInitialProgressPending("cg", "topic", regionId));
      assertTrue(manager.isConfigNodeProgressAvailable("cg", "topic", regionId));
      assertTrue(
          manager
              .getCommittedRegionProgress("cg", "topic", regionId)
              .getWriterPositions()
              .isEmpty());
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testPersistedProgressIsNotRegressedByOlderConfigNodeProgress() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("persistedProgressMerge");
    try {
      final DataRegionId regionId = new DataRegionId(23);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final WriterProgress persistedProgress = new WriterProgress(200L, 2L);
      final ConsensusSubscriptionCommitManager firstManager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignoredRegionId) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.unavailable());
      firstManager.receiveProgressBroadcast(
          "cg", "topic", regionId.toString(), writerId, persistedProgress);

      final RegionProgress olderConfigNodeProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(100L, 1L)));
      final AtomicReference<ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult>
          queryResult =
              new AtomicReference<>(
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      final ConsensusSubscriptionCommitManager recoveredManager =
          newCommitManager(
              systemDir, (consumerGroupId, topicName, ignoredRegionId) -> queryResult.get());
      recoveredManager.initializeStateFromTailProposal(
          "cg",
          "topic",
          regionId,
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(300L, 3L))));

      assertTrue(recoveredManager.isInitialProgressPending("cg", "topic", regionId));
      assertEquals(
          persistedProgress,
          recoveredManager
              .getCommittedRegionProgress("cg", "topic", regionId)
              .getWriterPositions()
              .get(writerId));

      queryResult.set(
          ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
              olderConfigNodeProgress));
      assertTrue(recoveredManager.refreshPendingInitialProgress("cg", "topic", regionId));
      assertFalse(recoveredManager.isInitialProgressPending("cg", "topic", regionId));
      assertEquals(
          persistedProgress,
          recoveredManager
              .getCommittedRegionProgress("cg", "topic", regionId)
              .getWriterPositions()
              .get(writerId));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testClientConfirmedProgressWinsOverOlderConfigNodeProgress() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("clientConfirmedProgressMerge");
    try {
      final DataRegionId regionId = new DataRegionId(24);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final RegionProgress clientProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(200L, 2L)));
      final AtomicReference<ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult>
          queryResult =
              new AtomicReference<>(
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.unavailable());
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir, (consumerGroupId, topicName, ignoredRegionId) -> queryResult.get());

      manager.initializeStateFromTailProposal(
          "cg",
          "topic",
          regionId,
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(300L, 3L))));
      manager.mergeClientCommittedProgress("cg", "topic", regionId, clientProgress);
      queryResult.set(
          ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
              new RegionProgress(
                  Collections.singletonMap(writerId, new WriterProgress(100L, 1L)))));

      assertTrue(manager.refreshPendingInitialProgress("cg", "topic", regionId));
      assertEquals(clientProgress, manager.getCommittedRegionProgress("cg", "topic", regionId));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testClientConfirmedProgressMergesEachWriterWithoutRegression() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("clientConfirmedPerWriterMerge");
    try {
      final DataRegionId regionId = new DataRegionId(35);
      final WriterId writerA = new WriterId(regionId.toString(), 7);
      final WriterId writerB = new WriterId(regionId.toString(), 8);
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignoredRegionId) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      new RegionProgress(
                          Collections.singletonMap(writerA, new WriterProgress(100L, 1L)))));

      manager.receiveProgressBroadcast(
          "cg", "topic", regionId.toString(), writerA, new WriterProgress(250L, 5L));
      final Map<WriterId, WriterProgress> clientPositions = new LinkedHashMap<>();
      clientPositions.put(writerA, new WriterProgress(200L, 2L));
      clientPositions.put(writerB, new WriterProgress(300L, 3L));
      clientPositions.put(new WriterId(regionId.toString(), 9), new WriterProgress(350L, 4L));
      final ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState state =
          manager.getOrCreateState("cg", "topic", regionId);
      final long revision = state.getCommittedProgressRevision();
      final long throttle = state.getProgress().getPersistenceThrottleCounter();
      manager.mergeClientCommittedProgress(
          "cg", "topic", regionId, new RegionProgress(clientPositions));
      assertEquals(revision + 1, state.getCommittedProgressRevision());
      assertEquals(throttle + 2, state.getProgress().getPersistenceThrottleCounter());
      manager.mergeClientCommittedProgress(
          "cg", "topic", regionId, new RegionProgress(clientPositions));
      assertEquals(revision + 1, state.getCommittedProgressRevision());
      assertEquals(throttle + 2, state.getProgress().getPersistenceThrottleCounter());
      assertEquals(
          state.getCommittedRegionProgress(),
          newCommitManager(systemDir)
              .getOrCreateState("cg", "topic", regionId)
              .getCommittedRegionProgress());

      assertEquals(
          new WriterProgress(250L, 5L),
          manager
              .getCommittedRegionProgress("cg", "topic", regionId)
              .getWriterPositions()
              .get(writerA));
      assertEquals(
          new WriterProgress(300L, 3L),
          manager
              .getCommittedRegionProgress("cg", "topic", regionId)
              .getWriterPositions()
              .get(writerB));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testClientConfirmedProgressDoesNotRestoreCheckpointAfterExplicitSeekReset()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("clientProgressAfterExplicitSeekReset");
    try {
      final DataRegionId regionId = new DataRegionId(37);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final RegionProgress preSeekProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(200L, 2L)));
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignoredRegionId) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      preSeekProgress));
      manager.getOrCreateState("cg", "topic", regionId);
      manager.resetState("cg", "topic", regionId, new RegionProgress(Collections.emptyMap()));
      manager.persistAll();
      final ConsensusSubscriptionCommitManager recoveredManager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignoredRegionId) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      preSeekProgress));

      recoveredManager.mergeClientCommittedProgress("cg", "topic", regionId, preSeekProgress);
      recoveredManager.mergeConfirmedProgress("cg", "topic", regionId, preSeekProgress);

      assertTrue(recoveredManager.isExplicitSeekReset("cg", "topic", regionId));
      assertEquals(
          new RegionProgress(Collections.emptyMap()),
          recoveredManager.getCommittedRegionProgress("cg", "topic", regionId));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testOldCheckpointRejectedAfterSeekMarkerClearsAndRestart() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("checkpointEpoch");
    try {
      final DataRegionId regionId = new DataRegionId(53);
      final WriterId writer = new WriterId(regionId.toString(), 7);
      final RegionProgress configNode =
          new RegionProgress(Collections.singletonMap(writer, new WriterProgress(100L, 8L)));
      final RegionProgress old =
          new RegionProgress(Collections.singletonMap(writer, new WriterProgress(100L, 12L)));
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir,
              (group, topic, region) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      configNode));
      manager.getOrCreateState("cg", "topic", regionId);
      manager.mergeClientCommittedProgress("cg", "topic", regionId, old.withSeekEpoch(0L));
      final RegionProgress preSeek = manager.getCommittedRegionProgress("cg", "topic", regionId);
      assertEquals(old, preSeek);
      assertEquals(0L, preSeek.getSeekEpoch());
      manager.resetState("cg", "topic", regionId, new RegionProgress(Collections.emptyMap()));
      manager.receiveProgressBroadcast(
          "cg", "topic", regionId.toString(), writer, new WriterProgress(100L, 8L), 1L);
      manager.refreshAuthoritativeProgress("cg", "topic", regionId);
      assertFalse(manager.isExplicitSeekReset("cg", "topic", regionId));

      final ConsensusSubscriptionCommitManager recovered = newCommitManager(systemDir);
      recovered.mergeClientCommittedProgress("cg", "topic", regionId, preSeek);
      recovered.mergeClientCommittedProgress("cg", "topic", regionId, old);
      recovered.mergeConfirmedProgress("cg", "topic", regionId, preSeek);
      final RegionProgress current = recovered.getCommittedRegionProgress("cg", "topic", regionId);
      assertEquals(configNode, current);
      assertEquals(1L, current.getSeekEpoch());
      assertFalse(recovered.isExplicitSeekReset("cg", "topic", regionId));

      final ConsensusSubscriptionCommitManager.SetupSnapshot snapshot =
          recovered.captureSetupSnapshot("cg", Collections.singleton("topic"));
      recovered.resetState("cg", "topic", regionId, new RegionProgress(Collections.emptyMap()));
      recovered.restoreSetupSnapshot(snapshot, Collections.singleton("topic"));
      recovered.mergeClientCommittedProgress(
          "cg", "topic", regionId, old.withSeekEpoch(current.getSeekEpoch()));
      assertEquals(old, recovered.getCommittedRegionProgress("cg", "topic", regionId));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testInitializationSnapshotCannotOverwriteNewerConfirmedProgress() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("initializationProgressRevision");
    try {
      final DataRegionId regionId = new DataRegionId(36);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignoredRegionId) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.unavailable());
      manager.initializeStateFromTailProposal(
          "cg", "topic", regionId, new RegionProgress(Collections.emptyMap()));
      final ConsensusSubscriptionCommitManager.CommittedProgressSnapshot snapshot =
          manager.getCommittedProgressSnapshot("cg", "topic", regionId);
      final RegionProgress newerProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(400L, 4L)));
      manager.mergeClientCommittedProgress("cg", "topic", regionId, newerProgress);

      assertFalse(
          manager.runIfCommittedProgressUnchanged(
              "cg", "topic", regionId, snapshot.getRevision(), () -> {}));
      assertEquals(newerProgress, manager.getCommittedRegionProgress("cg", "topic", regionId));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testFirstSubscribeReportsOnlyLocalWriterTailBeforeBindIndex() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("initialSubscribeWriterTail");
    try {
      final DataRegionId regionId = new DataRegionId(48);
      final WriterId localWriterId = new WriterId(regionId.toString(), 7);
      final WriterId remoteWriterId = new WriterId(regionId.toString(), 8);
      final Map<WriterId, WriterProgress> tailProgress = new LinkedHashMap<>();
      tailProgress.put(localWriterId, new WriterProgress(200L, 8L));
      tailProgress.put(remoteWriterId, new WriterProgress(300L, 20L));
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignoredRegionId) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.unavailable());

      manager.initializeStateFromTailProposal(
          "cg", "topic", regionId, new RegionProgress(tailProgress), 10L);

      final ByteBuffer ordinaryProgress =
          manager
              .collectAllRegionProgress(7)
              .get(CommitProgressKeeper.generateKey("cg", "topic", regionId.toString(), 7));
      assertTrue(
          RegionProgress.deserialize(ordinaryProgress.slice()).getWriterPositions().isEmpty());

      final Map<String, ByteBuffer> initialProgress =
          manager.collectAllRegionProgress(7, "cg", Collections.singleton("topic"));
      assertEquals(
          Collections.singletonMap(localWriterId, new WriterProgress(200L, 8L)),
          RegionProgress.deserialize(
                  initialProgress
                      .get(CommitProgressKeeper.generateKey("cg", "topic", regionId.toString(), 7))
                      .slice())
              .getWriterPositions());

      final Map<String, ByteBuffer> otherGroupProgress =
          manager.collectAllRegionProgress(7, "another-group", Collections.singleton("topic"));
      assertTrue(
          RegionProgress.deserialize(
                  otherGroupProgress
                      .get(CommitProgressKeeper.generateKey("cg", "topic", regionId.toString(), 7))
                      .slice())
              .getWriterPositions()
              .isEmpty());

      final Map<WriterId, WriterProgress> concurrentTailProgress = new LinkedHashMap<>();
      concurrentTailProgress.put(localWriterId, new WriterProgress(400L, 10L));
      final DataRegionId concurrentRegionId = new DataRegionId(49);
      manager.initializeStateFromTailProposal(
          "cg", "topic", concurrentRegionId, new RegionProgress(concurrentTailProgress), 10L);
      final RegionProgress concurrentInitialProgress =
          RegionProgress.deserialize(
              manager
                  .collectAllRegionProgress(7, "cg", Collections.singleton("topic"))
                  .get(
                      CommitProgressKeeper.generateKey(
                          "cg", "topic", concurrentRegionId.toString(), 7))
                  .slice());
      assertTrue(concurrentInitialProgress.getWriterPositions().isEmpty());

      final DataRegionId committedRegionId = new DataRegionId(50);
      final WriterId committedWriterId = new WriterId(committedRegionId.toString(), 7);
      manager.initializeStateFromTailProposal(
          "cg",
          "topic",
          committedRegionId,
          new RegionProgress(
              Collections.singletonMap(committedWriterId, new WriterProgress(500L, 8L))),
          10L);
      final RegionProgress clientCheckpoint =
          new RegionProgress(
              Collections.singletonMap(committedWriterId, new WriterProgress(450L, 6L)));
      manager.mergeClientCommittedProgress("cg", "topic", committedRegionId, clientCheckpoint);
      final RegionProgress committedInitialProgress =
          RegionProgress.deserialize(
              manager
                  .collectAllRegionProgress(7, "cg", Collections.singleton("topic"))
                  .get(
                      CommitProgressKeeper.generateKey(
                          "cg", "topic", committedRegionId.toString(), 7))
                  .slice());
      assertEquals(clientCheckpoint, committedInitialProgress);

      final DataRegionId soughtRegionId = new DataRegionId(51);
      final WriterId soughtWriterId = new WriterId(soughtRegionId.toString(), 7);
      manager.initializeStateFromTailProposal(
          "cg",
          "topic",
          soughtRegionId,
          new RegionProgress(
              Collections.singletonMap(soughtWriterId, new WriterProgress(600L, 8L))),
          10L);
      manager.resetState(
          "cg", "topic", soughtRegionId, new RegionProgress(Collections.emptyMap()), true);
      final RegionProgress soughtInitialProgress =
          RegionProgress.deserialize(
              manager
                  .collectAllRegionProgress(7, "cg", Collections.singleton("topic"))
                  .get(
                      CommitProgressKeeper.generateKey("cg", "topic", soughtRegionId.toString(), 7))
                  .slice());
      assertTrue(soughtInitialProgress.getWriterPositions().isEmpty());
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testExistingEmptyCheckpointPersistsTailReplayModeAcrossRestart() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("persistedTailReplayMode");
    try {
      final DataRegionId regionId = new DataRegionId(38);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final RegionProgress initialTailProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(200L, 2L)));
      final ConsensusSubscriptionCommitManager firstManager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignoredRegionId) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.unavailable());

      firstManager.initializeStateFromTailProposal(
          "cg", "topic", regionId, initialTailProgress, 50L);
      final ConsensusSubscriptionCommitManager.CommittedProgressSnapshot firstSnapshot =
          firstManager.getCommittedProgressSnapshot("cg", "topic", regionId);
      assertTrue(firstSnapshot.hasEmptyReplayStartMode());
      assertFalse(firstSnapshot.isEmptyReplayStartsFromBeginning());
      assertTrue(firstSnapshot.hasEmptyReplayStartAnchor());
      assertEquals(initialTailProgress, firstSnapshot.getEmptyReplayStartRegionProgress());
      assertEquals(50L, firstSnapshot.getEmptyReplayStartSearchIndex());

      final ConsensusSubscriptionCommitManager recoveredManager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignoredRegionId) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.unavailable());
      recoveredManager.initializeStateFromTailProposal(
          "cg",
          "topic",
          regionId,
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(300L, 3L))),
          70L);
      final ConsensusSubscriptionCommitManager.CommittedProgressSnapshot recoveredSnapshot =
          recoveredManager.getCommittedProgressSnapshot("cg", "topic", regionId);
      assertTrue(recoveredSnapshot.hasEmptyReplayStartMode());
      assertFalse(recoveredSnapshot.isEmptyReplayStartsFromBeginning());
      assertTrue(recoveredSnapshot.hasEmptyReplayStartAnchor());
      assertEquals(initialTailProgress, recoveredSnapshot.getEmptyReplayStartRegionProgress());
      assertEquals(50L, recoveredSnapshot.getEmptyReplayStartSearchIndex());

      recoveredManager.setEmptyReplayStartMode(
          "cg", "topic", regionId, false, new RegionProgress(Collections.emptyMap()), 90L);
      final ConsensusSubscriptionCommitManager.CommittedProgressSnapshot seekToEndSnapshot =
          recoveredManager.getCommittedProgressSnapshot("cg", "topic", regionId);
      assertEquals(
          new RegionProgress(Collections.emptyMap()), seekToEndSnapshot.getRegionProgress());
      assertEquals(
          new RegionProgress(Collections.emptyMap()),
          seekToEndSnapshot.getEmptyReplayStartRegionProgress());
      assertEquals(90L, seekToEndSnapshot.getEmptyReplayStartSearchIndex());
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testNewRegionEmptyCheckpointPersistsBeginningReplayModeAcrossRestart()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("persistedBeginningReplayMode");
    try {
      final DataRegionId regionId = new DataRegionId(39);
      final ConsensusSubscriptionCommitManager firstManager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignoredRegionId) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());

      firstManager.initializeStateWithoutTailProposal("cg", "topic", regionId);
      final ConsensusSubscriptionCommitManager.CommittedProgressSnapshot firstSnapshot =
          firstManager.getCommittedProgressSnapshot("cg", "topic", regionId);
      assertTrue(firstSnapshot.hasEmptyReplayStartMode());
      assertTrue(firstSnapshot.isEmptyReplayStartsFromBeginning());

      final ConsensusSubscriptionCommitManager recoveredManager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignoredRegionId) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      recoveredManager.initializeStateWithoutTailProposal("cg", "topic", regionId);
      final ConsensusSubscriptionCommitManager.CommittedProgressSnapshot recoveredSnapshot =
          recoveredManager.getCommittedProgressSnapshot("cg", "topic", regionId);
      assertTrue(recoveredSnapshot.hasEmptyReplayStartMode());
      assertTrue(recoveredSnapshot.isEmptyReplayStartsFromBeginning());
      assertEquals(
          new RegionProgress(Collections.emptyMap()), recoveredSnapshot.getRegionProgress());
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testRecoveredNewRegionUsesDurableAckBeforeFirstConfigNodeSync() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("newRegionBeforeFirstSync");
    try {
      final DataRegionId regionId = new DataRegionId(42);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final RegionProgress committed =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(200L, 2L)));
      final AtomicReference<ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult>
          queryResult =
              new AtomicReference<>(
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      final ConsensusSubscriptionCommitManager original =
          newCommitManager(systemDir, (group, topic, id) -> queryResult.get());
      original.initializeStateWithoutTailProposal("cg", "topic", regionId);
      original.mergeClientCommittedProgress("cg", "topic", regionId, committed);

      final ConsensusSubscriptionCommitManager recovered =
          newCommitManager(systemDir, (group, topic, id) -> queryResult.get());
      recovered.initializeStateWithoutTailProposal("cg", "topic", regionId);
      assertFalse(recovered.isInitialProgressPending("cg", "topic", regionId));
      final ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult activation =
          recovered.refreshAuthoritativeProgress("cg", "topic", regionId);
      assertTrue(activation.isAvailable());
      assertEquals(committed, activation.getRegionProgress());

      // A failed fetch during a restart must not be mistaken for a successful sync.
      queryResult.set(
          ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.unavailable());
      final ConsensusSubscriptionCommitManager retry =
          newCommitManager(systemDir, (group, topic, id) -> queryResult.get());
      retry.initializeStateWithoutTailProposal("cg", "topic", regionId);
      assertFalse(retry.refreshAuthoritativeProgress("cg", "topic", regionId).isAvailable());
      assertTrue(retry.refreshPendingInitialProgress("cg", "topic", regionId));
      queryResult.set(ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      assertEquals(
          committed,
          retry.refreshAuthoritativeProgress("cg", "topic", regionId).getRegionProgress());

      // Once the entry is published, subsequent absence must no longer authorize activation.
      queryResult.set(
          ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(committed));
      assertTrue(retry.refreshAuthoritativeProgress("cg", "topic", regionId).isAvailable());
      queryResult.set(ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      assertFalse(retry.refreshAuthoritativeProgress("cg", "topic", regionId).isAvailable());

      // The first ConfigNode entry is durable. A later missing response after restart must not
      // reuse the local acknowledgement as a new-region fallback.
      final ConsensusSubscriptionCommitManager afterPublication =
          newCommitManager(systemDir, (group, topic, id) -> queryResult.get());
      afterPublication.initializeStateWithoutTailProposal("cg", "topic", regionId);
      assertTrue(afterPublication.isInitialProgressPending("cg", "topic", regionId));
      assertFalse(
          afterPublication.refreshAuthoritativeProgress("cg", "topic", regionId).isAvailable());
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testExplicitSeekKeepsBeginningReplayModeAfterSeekMarkerClears() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("explicitSeekReplayMode");
    try {
      final DataRegionId regionId = new DataRegionId(40);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final WriterProgress preSeekProgress = new WriterProgress(200L, 2L);
      final RegionProgress authoritativeProgress =
          new RegionProgress(Collections.singletonMap(writerId, preSeekProgress));
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignoredRegionId) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      authoritativeProgress));

      manager.initializeStateFromTailProposal("cg", "topic", regionId, authoritativeProgress, 55L);
      assertTrue(
          manager
              .getCommittedProgressSnapshot("cg", "topic", regionId)
              .hasEmptyReplayStartAnchor());
      manager.resetState("cg", "topic", regionId, new RegionProgress(Collections.emptyMap()));
      manager.persistAll();
      assertTrue(manager.isExplicitSeekReset("cg", "topic", regionId));

      manager.receiveProgressBroadcast(
          "cg", "topic", regionId.toString(), writerId, preSeekProgress, 1L);
      manager.refreshAuthoritativeProgress("cg", "topic", regionId);

      final ConsensusSubscriptionCommitManager.CommittedProgressSnapshot snapshot =
          manager.getCommittedProgressSnapshot("cg", "topic", regionId);
      assertFalse(manager.isExplicitSeekReset("cg", "topic", regionId));
      assertTrue(snapshot.hasEmptyReplayStartMode());
      assertTrue(snapshot.isEmptyReplayStartsFromBeginning());
      assertFalse(snapshot.hasEmptyReplayStartAnchor());

      // An explicit seek must not turn an existing region into a newly created one on recovery.
      final ConsensusSubscriptionCommitManager recovered =
          newCommitManager(
              systemDir,
              (group, topic, id) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      recovered.initializeStateWithoutTailProposal("cg", "topic", regionId);
      assertFalse(recovered.refreshAuthoritativeProgress("cg", "topic", regionId).isAvailable());
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testSetupRollbackRestoresExistingProgressAndInitializationMarkers() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("setupRollbackExistingProgress");
    try {
      final DataRegionId regionId = new DataRegionId(26);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final RegionProgress existingProgress =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(100L, 1L)));
      final AtomicReference<ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult>
          queryResult =
              new AtomicReference<>(
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.available(
                      existingProgress));
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir, (consumerGroupId, topicName, ignoredRegionId) -> queryResult.get());
      manager.getOrCreateState("cg", "topic", regionId);
      manager.persistAll();
      final ConsensusSubscriptionCommitManager.SetupSnapshot setupSnapshot =
          manager.captureSetupSnapshot("cg", Collections.singleton("topic"));

      queryResult.set(ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      manager.initializeStateFromTailProposal(
          "cg",
          "topic",
          regionId,
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(200L, 2L))));
      assertTrue(manager.isInitialProgressPending("cg", "topic", regionId));

      manager.restoreSetupSnapshot(setupSnapshot, Collections.singleton("topic"));

      assertEquals(existingProgress, manager.getCommittedRegionProgress("cg", "topic", regionId));
      assertFalse(manager.isInitialProgressPending("cg", "topic", regionId));
      assertTrue(manager.isConfigNodeProgressAvailable("cg", "topic", regionId));

      manager.initializeStateFromTailProposal(
          "cg",
          "topic",
          regionId,
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(300L, 3L))));
      assertTrue(manager.isInitialProgressPending("cg", "topic", regionId));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testSetupRollbackRemovesFreshProposalAndReportedProgress() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("setupRollbackFreshProgress");
    try {
      final ConsensusSubscriptionCommitManager manager =
          newCommitManager(
              systemDir,
              (consumerGroupId, topicName, ignoredRegionId) ->
                  ConsensusSubscriptionCommitManager.ConfigNodeProgressQueryResult.absent());
      final DataRegionId regionId = new DataRegionId(27);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final ConsensusSubscriptionCommitManager.SetupSnapshot setupSnapshot =
          manager.captureSetupSnapshot("cg", Collections.singleton("topic"));

      manager.initializeStateFromTailProposal(
          "cg",
          "topic",
          regionId,
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(200L, 2L))));
      assertTrue(manager.hasPersistedState("cg", "topic", regionId));

      manager.restoreSetupSnapshot(setupSnapshot, Collections.singleton("topic"));

      assertFalse(manager.hasPersistedState("cg", "topic", regionId));
      assertFalse(manager.isInitialProgressPending("cg", "topic", regionId));
      assertFalse(
          manager
              .collectAllRegionProgress(11)
              .containsKey(
                  CommitProgressKeeper.generateKey("cg", "topic", regionId.toString(), 11)));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testPersistGroupedTopicProgressAndRecoverAllRegions() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("system");
    try {
      final ConsensusSubscriptionCommitManager manager = newCommitManager(systemDir);
      final DataRegionId region1 = new DataRegionId(1);
      final DataRegionId region2 = new DataRegionId(2);
      final String region1Id = region1.toString();
      final String region2Id = region2.toString();
      final WriterId writer1 = new WriterId(region1Id, 7);
      final WriterId writer2 = new WriterId(region2Id, 8);
      final WriterProgress progress1 = new WriterProgress(100L, 1L);
      final WriterProgress progress2 = new WriterProgress(200L, 2L);

      manager.receiveProgressBroadcast("cg", "topic", region1Id, writer1, progress1);
      manager.receiveProgressBroadcast("cg", "topic", region2Id, writer2, progress2);

      final File progressDir = new File(systemDir, "subscription/consensus_progress");
      final File[] metaFiles = progressDir.listFiles((dir, name) -> name.endsWith(".meta"));
      final File[] indexFiles = progressDir.listFiles((dir, name) -> name.endsWith(".meta.index"));
      assertNotNull(metaFiles);
      assertNotNull(indexFiles);
      assertEquals(1, metaFiles.length);
      assertEquals(0, indexFiles.length);
      assertTrue(manager.hasPersistedState("cg", "topic", region1));
      assertTrue(manager.hasPersistedState("cg", "topic", region2));

      final ConsensusSubscriptionCommitManager recoveredManager = newCommitManager(systemDir);
      final Map<String, ByteBuffer> collectedProgress =
          recoveredManager.collectAllRegionProgress(11);
      for (final ByteBuffer progressBuffer : collectedProgress.values()) {
        assertTrue(progressBuffer.hasArray());
        assertFalse(progressBuffer.isReadOnly());
      }

      assertEquals(
          progress1,
          RegionProgress.deserialize(
                  collectedProgress.get(
                      CommitProgressKeeper.generateKey("cg", "topic", region1Id, 11)))
              .getWriterPositions()
              .get(writer1));
      assertEquals(
          progress1,
          RegionProgress.deserialize(
                  collectedProgress.get(
                      CommitProgressKeeper.generateLegacyKey("cg", "topic", region1Id, 11)))
              .getWriterPositions()
              .get(writer1));
      assertEquals(
          progress2,
          RegionProgress.deserialize(
                  collectedProgress.get(
                      CommitProgressKeeper.generateKey("cg", "topic", region2Id, 11)))
              .getWriterPositions()
              .get(writer2));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testPersistedStateKeysAndRegionCleanup() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("persistedStateKeys");
    try {
      final ConsensusSubscriptionCommitManager manager = newCommitManager(systemDir);
      final DataRegionId firstRegion = new DataRegionId(31);
      final DataRegionId secondRegion = new DataRegionId(32);
      manager.receiveProgressBroadcast(
          "cg",
          "topic",
          firstRegion.toString(),
          new WriterId(firstRegion.toString(), 7),
          new WriterProgress(100L, 1L));
      manager.receiveProgressBroadcast(
          "cg",
          "topic",
          secondRegion.toString(),
          new WriterId(secondRegion.toString(), 7),
          new WriterProgress(200L, 2L));

      assertEquals(2, manager.getPersistedStateKeys().size());
      manager.removeAllStatesForRegion(firstRegion);

      assertFalse(manager.hasPersistedState("cg", "topic", firstRegion));
      assertTrue(manager.hasPersistedState("cg", "topic", secondRegion));
      assertEquals(1, manager.getPersistedStateKeys().size());

      manager.removeAllStatesForConsumerGroup("cg");
      assertTrue(manager.getPersistedStateKeys().isEmpty());
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testProgressFileNameEncodesForbiddenTopicComponents() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("systemWithForbiddenTopicComponents");
    try {
      final ConsensusSubscriptionCommitManager manager = newCommitManager(systemDir);
      final DataRegionId region = new DataRegionId(9);
      final String regionId = region.toString();
      final WriterId writerId = new WriterId(regionId, 9);
      final WriterProgress progress = new WriterProgress(900L, 9L);
      final String consumerGroupId = "cg:/\\*?\"<>|";
      final String topicName = "topic:/\\*?\"<>|";

      manager.receiveProgressBroadcast(consumerGroupId, topicName, regionId, writerId, progress);

      final File progressDir = new File(systemDir, "subscription/consensus_progress");
      final File[] metaFiles = progressDir.listFiles((dir, name) -> name.endsWith(".meta"));
      assertNotNull(metaFiles);
      assertEquals(1, metaFiles.length);
      for (final char forbidden : ":/\\*?\"<>|".toCharArray()) {
        assertFalse(
            "Meta file should not contain OS-forbidden character " + forbidden,
            metaFiles[0].getName().indexOf(forbidden) >= 0);
      }

      final ConsensusSubscriptionCommitManager recoveredManager = newCommitManager(systemDir);
      final Map<String, ByteBuffer> collectedProgress =
          recoveredManager.collectAllRegionProgress(13);
      assertEquals(
          progress,
          RegionProgress.deserialize(
                  collectedProgress.get(
                      CommitProgressKeeper.generateKey(consumerGroupId, topicName, regionId, 13)))
              .getWriterPositions()
              .get(writerId));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testRecoverAllSkipsMalformedTopicProgressFile() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("systemWithMalformedProgress");
    try {
      final ConsensusSubscriptionCommitManager manager = newCommitManager(systemDir);
      final DataRegionId region = new DataRegionId(3);
      final String regionId = region.toString();
      final WriterId writerId = new WriterId(regionId, 9);
      final WriterProgress progress = new WriterProgress(300L, 3L);

      manager.receiveProgressBroadcast("cg", "goodTopic", regionId, writerId, progress);
      writeMalformedTopicProgressFile(systemDir);

      final ConsensusSubscriptionCommitManager recoveredManager = newCommitManager(systemDir);
      final Map<String, ByteBuffer> collectedProgress =
          recoveredManager.collectAllRegionProgress(12);

      assertEquals(
          progress,
          RegionProgress.deserialize(
                  collectedProgress.get(
                      CommitProgressKeeper.generateKey("cg", "goodTopic", regionId, 12)))
              .getWriterPositions()
              .get(writerId));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testCommitStatesDoNotCollideWhenIdentifiersContainSeparator() throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("systemWithCollidingLegacyKeys");
    try {
      final ConsensusSubscriptionCommitManager manager = newCommitManager(systemDir);
      final DataRegionId region = new DataRegionId(10);
      final String regionId = region.toString();
      final WriterId firstWriterId = new WriterId(regionId, 7);
      final WriterId secondWriterId = new WriterId(regionId, 8);
      final WriterProgress firstProgress = new WriterProgress(100L, 1L);
      final WriterProgress secondProgress = new WriterProgress(200L, 2L);

      manager.receiveProgressBroadcast("a##b", "c", regionId, firstWriterId, firstProgress);
      manager.receiveProgressBroadcast("a", "b##c", regionId, secondWriterId, secondProgress);

      final Map<String, ByteBuffer> collectedProgress =
          newCommitManager(systemDir).collectAllRegionProgress(14);
      assertEquals(2, collectedProgress.size());
      assertEquals(
          firstProgress,
          RegionProgress.deserialize(
                  collectedProgress.get(
                      CommitProgressKeeper.generateKey("a##b", "c", regionId, 14)))
              .getWriterPositions()
              .get(firstWriterId));
      assertEquals(
          secondProgress,
          RegionProgress.deserialize(
                  collectedProgress.get(
                      CommitProgressKeeper.generateKey("a", "b##c", regionId, 14)))
              .getWriterPositions()
              .get(secondWriterId));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  @Test
  public void testClearTransientInFlightStateUnblocksRebatchedCommitAndPrunesUncommittedKeys() {
    final WriterId writerId = new WriterId("4_1", 7);
    final ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState state =
        new ConsensusSubscriptionCommitManager.ConsensusSubscriptionCommitState(
            "4_1", new SubscriptionConsensusProgress());

    state.recordMapping(writerId, new WriterProgress(1059L, 59L));
    assertTrue(state.commit(writerId, new WriterProgress(1059L, 59L)));
    assertEquals(
        new WriterProgress(1059L, 59L),
        state.getCommittedRegionProgress().getWriterPositions().get(writerId));

    // Leave seq 63 outstanding and ACK seq 65 out of order so 65 stays in both
    // committedPendingKeysByWriter and recentlyCommittedKeys.
    state.recordMapping(writerId, new WriterProgress(1063L, 63L));
    state.recordMapping(writerId, new WriterProgress(1065L, 65L));
    assertTrue(state.commit(writerId, new WriterProgress(1065L, 65L)));
    assertEquals(
        new WriterProgress(1059L, 59L),
        state.getCommittedRegionProgress().getWriterPositions().get(writerId));

    state.clearTransientInFlightState();

    // Committed frontier is preserved, and already-committed keys remain idempotently committable.
    assertEquals(
        new WriterProgress(1059L, 59L),
        state.getCommittedRegionProgress().getWriterPositions().get(writerId));
    assertTrue(state.commit(writerId, new WriterProgress(1059L, 59L)));
    assertTrue(state.commitWithoutOutstanding(writerId, new WriterProgress(1059L, 59L)));

    // Uncommitted seq 65 was pruned from recentlyCommittedKeys, so committing without a new
    // mapping is rejected; once replayed and mapped, direct commit advances past the old gap 63.
    assertFalse(state.commitWithoutOutstanding(writerId, new WriterProgress(1065L, 65L)));
    state.recordMapping(writerId, new WriterProgress(1065L, 65L));
    assertTrue(state.commitWithoutOutstanding(writerId, new WriterProgress(1065L, 65L)));
    assertEquals(
        new WriterProgress(1065L, 65L),
        state.getCommittedRegionProgress().getWriterPositions().get(writerId));

    // Replaying into a different dynamic batch boundary after another transient clear advances
    // cleanly.
    state.recordMapping(writerId, new WriterProgress(1068L, 68L));
    state.recordMapping(writerId, new WriterProgress(1070L, 70L));
    assertTrue(state.commit(writerId, new WriterProgress(1070L, 70L)));
    state.clearTransientInFlightState();

    state.recordMapping(writerId, new WriterProgress(1075L, 75L));
    assertTrue(state.commit(writerId, new WriterProgress(1075L, 75L)));
    assertEquals(
        new WriterProgress(1075L, 75L),
        state.getCommittedRegionProgress().getWriterPositions().get(writerId));
  }

  @Test
  public void testTransientOwnerFencingProtectsReplacementQueueFromDelayedCleanupAndMappings()
      throws Exception {
    final String originalSystemDir = IoTDBDescriptor.getInstance().getConfig().getSystemDir();
    final File systemDir = temporaryFolder.newFolder("transientOwnerFencing");
    try {
      final ConsensusSubscriptionCommitManager manager = newCommitManager(systemDir);
      final DataRegionId regionId = new DataRegionId(42);
      final WriterId writerId = new WriterId(regionId.toString(), 7);
      final Object owner1 = new Object();
      final Object owner2 = new Object();

      // Clearing before any state is created must not materialize an empty commit state.
      manager.clearTransientInFlightState("cg", "topic", regionId, owner1);
      assertFalse(manager.hasPersistedState("cg", "topic", regionId));
      assertTrue(
          manager
              .getCommittedRegionProgress("cg", "topic", regionId)
              .getWriterPositions()
              .isEmpty());

      manager.claimTransientInFlightState("cg", "topic", regionId, owner1);
      manager.recordMapping(
          "cg", "topic", regionId, writerId, new WriterProgress(1063L, 63L), owner1);

      // Replacement queue claims ownership and records a re-batched mapping.
      manager.claimTransientInFlightState("cg", "topic", regionId, owner2);
      manager.recordMapping(
          "cg", "topic", regionId, writerId, new WriterProgress(1075L, 75L), owner2);

      // Delayed mapping, commits, seek resets, null-owner clears, and async cleanup from owner1
      // cannot touch owner2's live state.
      assertTrue(manager.isSupersededTransientOwner("cg", "topic", regionId, owner1));
      assertFalse(manager.isSupersededTransientOwner("cg", "topic", regionId, owner2));
      assertFalse(
          manager.recordMapping(
              "cg", "topic", regionId, writerId, new WriterProgress(1064L, 64L), owner1));
      assertFalse(
          manager.commit(
              "cg", "topic", regionId, writerId, new WriterProgress(1075L, 75L), owner1));
      assertFalse(
          manager.commitWithoutOutstanding(
              "cg", "topic", regionId, writerId, new WriterProgress(1075L, 75L), owner1));
      manager.clearTransientInFlightState("cg", "topic", regionId, null);
      manager.clearTransientInFlightState("cg", "topic", regionId, owner1);
      final java.util.concurrent.atomic.AtomicBoolean supersededAfterResetInvoked =
          new java.util.concurrent.atomic.AtomicBoolean(false);
      org.junit.Assert.assertNull(
          manager.resetState(
              "cg",
              "topic",
              regionId,
              new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(1000L, 1L))),
              true,
              ignored -> supersededAfterResetInvoked.set(true),
              owner1));
      assertFalse(supersededAfterResetInvoked.get());
      assertFalse(manager.isSupersededTransientOwner("cg", "topic", regionId, owner2));

      assertTrue(
          manager.commit(
              "cg", "topic", regionId, writerId, new WriterProgress(1075L, 75L), owner2));
      assertEquals(
          new WriterProgress(1075L, 75L),
          manager
              .getCommittedRegionProgress("cg", "topic", regionId)
              .getWriterPositions()
              .get(writerId));

      // Active owner can still seek-reset the state cleanly.
      final RegionProgress activeSeekTarget =
          new RegionProgress(Collections.singletonMap(writerId, new WriterProgress(1080L, 80L)));
      final java.util.concurrent.atomic.AtomicBoolean activeAfterResetInvoked =
          new java.util.concurrent.atomic.AtomicBoolean(false);
      assertEquals(
          activeSeekTarget,
          manager.resetState(
              "cg",
              "topic",
              regionId,
              activeSeekTarget,
              true,
              ignored -> activeAfterResetInvoked.set(true),
              owner2));
      assertTrue(activeAfterResetInvoked.get());
      assertEquals(
          new WriterProgress(1080L, 80L),
          manager
              .getCommittedRegionProgress("cg", "topic", regionId)
              .getWriterPositions()
              .get(writerId));
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setSystemDir(originalSystemDir);
    }
  }

  private static void writeMalformedTopicProgressFile(final File systemDir) throws Exception {
    final File progressDir = new File(systemDir, "subscription/consensus_progress");
    final File malformedFile =
        new File(progressDir, "consensus_subscription_progress_" + "Y2c##YmFkVG9waWM" + ".meta");
    try (final FileOutputStream outputStream = new FileOutputStream(malformedFile)) {
      outputStream.write(new byte[] {0, 0, 0, 1, 0});
    }
  }

  private static ConsensusSubscriptionCommitManager newCommitManager(final File systemDir)
      throws Exception {
    IoTDBDescriptor.getInstance().getConfig().setSystemDir(systemDir.getAbsolutePath());
    final Constructor<ConsensusSubscriptionCommitManager> constructor =
        ConsensusSubscriptionCommitManager.class.getDeclaredConstructor();
    constructor.setAccessible(true);
    return constructor.newInstance();
  }

  private static ConsensusSubscriptionCommitManager newCommitManager(
      final File systemDir,
      final ConsensusSubscriptionCommitManager.ConfigNodeProgressFetcher progressFetcher) {
    IoTDBDescriptor.getInstance().getConfig().setSystemDir(systemDir.getAbsolutePath());
    return new ConsensusSubscriptionCommitManager(progressFetcher);
  }
}
