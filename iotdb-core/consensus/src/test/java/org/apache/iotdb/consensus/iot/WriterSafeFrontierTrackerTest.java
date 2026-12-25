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

package org.apache.iotdb.consensus.iot;

import org.junit.Test;

import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class WriterSafeFrontierTrackerTest {

  @Test
  public void testSafeFrontierSnapshotCarriesAppliedSequenceAndIsDetached() {
    final WriterSafeFrontierTracker tracker = new WriterSafeFrontierTracker();
    tracker.recordAppliedProgress(100L, 7, 10L);
    tracker.observePendingWriterSafeTimeBarrier(130L, 7, 20L);
    final Map<Integer, WriterSafeFrontierTracker.SafeFrontier> before =
        tracker.snapshotSafeFrontiers();
    assertEquals(100L, before.get(7).getPhysicalTime());
    assertEquals(10L, before.get(7).getLocalSeq());
    assertTrue(before.get(7).isLocallyReplayable());
    assertTrue(before.get(7).hasPendingSafeTimeBarrier());

    tracker.recordAppliedProgress(125L, 7, 20L);
    final WriterSafeFrontierTracker.SafeFrontier after = tracker.snapshotSafeFrontiers().get(7);
    assertEquals(130L, after.getPhysicalTime());
    assertEquals(20L, after.getLocalSeq());
    assertFalse(after.hasPendingSafeTimeBarrier());
    assertEquals(100L, before.get(7).getPhysicalTime());
    assertEquals(10L, before.get(7).getLocalSeq());
  }

  @Test
  public void testRemoteAppliedProgressIsNotLocallyReplayable() {
    final WriterSafeFrontierTracker tracker = new WriterSafeFrontierTracker();

    tracker.recordRemoteAppliedProgress(100L, 7, 10L);

    final WriterSafeFrontierTracker.SafeFrontier frontier = tracker.snapshotSafeFrontiers().get(7);
    assertEquals(100L, frontier.getPhysicalTime());
    assertEquals(10L, frontier.getLocalSeq());
    assertFalse(frontier.isLocallyReplayable());
    assertTrue(frontier.hasRemoteAppliedProgress());
  }

  @Test
  public void testSafeFrontierSnapshotIncludesAtomicVersion() {
    final WriterSafeFrontierTracker tracker = new WriterSafeFrontierTracker();
    tracker.recordAppliedProgress(100L, 7, 10L);

    final WriterSafeFrontierTracker.SafeFrontierSnapshot snapshot =
        tracker.snapshotSafeFrontiersWithVersion();
    assertEquals(tracker.getSafeFrontierVersion(), snapshot.getVersion());
    assertEquals(10L, snapshot.getSafeFrontiers().get(7).getLocalSeq());

    tracker.recordAppliedProgress(125L, 7, 20L);
    assertEquals(10L, snapshot.getSafeFrontiers().get(7).getLocalSeq());
  }

  @Test
  public void testPendingWriterSafeTimeBarrierPromotesWhenBarrierIsApplied() {
    final WriterSafeFrontierTracker tracker = new WriterSafeFrontierTracker();

    tracker.recordAppliedProgress(100L, 7, 10L);
    assertEquals(100L, tracker.getEffectiveSafePt(7));

    tracker.observePendingWriterSafeTimeBarrier(130L, 7, 20L);
    assertEquals(100L, tracker.getEffectiveSafePt(7));

    tracker.recordAppliedProgress(125L, 7, 19L);
    assertEquals(125L, tracker.getEffectiveSafePt(7));

    tracker.recordAppliedProgress(126L, 7, 20L);
    assertEquals(130L, tracker.getEffectiveSafePt(7));
  }

  @Test
  public void testSameWriterKeepsOnlyNewestPendingWriterSafeTimeBarrier() {
    final WriterSafeFrontierTracker tracker = new WriterSafeFrontierTracker();

    tracker.observePendingWriterSafeTimeBarrier(200L, 9, 30L);
    tracker.observePendingWriterSafeTimeBarrier(220L, 9, 35L);
    tracker.observePendingWriterSafeTimeBarrier(210L, 9, 32L);

    tracker.recordAppliedProgress(0L, 9, 35L);
    assertEquals(220L, tracker.getEffectiveSafePt(9));
  }

  @Test
  public void testEffectiveSafePtSnapshotIncludesAtomicVersion() {
    final WriterSafeFrontierTracker tracker = new WriterSafeFrontierTracker();

    tracker.observePendingWriterSafeTimeBarrier(200L, 9, 30L);
    assertEquals(0L, tracker.getEffectiveSafePtVersion());

    tracker.recordAppliedProgress(150L, 9, 30L);
    assertEquals(200L, tracker.getEffectiveSafePt(9));
    assertEquals(1L, tracker.getEffectiveSafePtVersion());

    tracker.recordAppliedProgress(160L, 9, 31L);
    assertEquals(1L, tracker.getEffectiveSafePtVersion());

    tracker.recordAppliedProgress(250L, 9, 32L);
    final WriterSafeFrontierTracker.Snapshot snapshot =
        tracker.snapshotEffectiveSafePtsWithVersion();
    assertEquals(2L, snapshot.getVersion());
    assertEquals(Long.valueOf(250L), snapshot.getEffectiveSafePts().get(9));
  }

  @Test
  public void testSafeFrontierVersionTracksSnapshotChanges() {
    final WriterSafeFrontierTracker tracker = new WriterSafeFrontierTracker();
    final long initialVersion = tracker.getSafeFrontierVersion();

    tracker.observePendingWriterSafeTimeBarrier(200L, 9, 30L);
    final long afterWriterRegistration = tracker.getSafeFrontierVersion();
    assertTrue(afterWriterRegistration > initialVersion);

    tracker.recordAppliedProgress(150L, 9, 29L);
    final long afterAppliedProgress = tracker.getSafeFrontierVersion();
    assertTrue(afterAppliedProgress > afterWriterRegistration);
    assertEquals(29L, tracker.snapshotSafeFrontiers().get(9).getLocalSeq());
    assertTrue(tracker.snapshotSafeFrontiers().get(9).hasPendingSafeTimeBarrier());

    tracker.recordAppliedProgress(150L, 9, 29L);
    assertEquals(afterAppliedProgress, tracker.getSafeFrontierVersion());

    tracker.recordAppliedProgress(150L, 9, 30L);
    assertTrue(tracker.getSafeFrontierVersion() > afterAppliedProgress);
    assertFalse(tracker.snapshotSafeFrontiers().get(9).hasPendingSafeTimeBarrier());
    assertEquals(200L, tracker.snapshotSafeFrontiers().get(9).getPhysicalTime());
  }

  @Test
  public void testAddingPendingBarrierAdvancesSafeFrontierVersion() {
    final WriterSafeFrontierTracker tracker = new WriterSafeFrontierTracker();
    tracker.recordAppliedProgress(100L, 9, 10L);
    final long beforePendingBarrier = tracker.getSafeFrontierVersion();

    tracker.observePendingWriterSafeTimeBarrier(130L, 9, 20L);

    assertTrue(tracker.getSafeFrontierVersion() > beforePendingBarrier);
    assertTrue(tracker.snapshotSafeFrontiers().get(9).hasPendingSafeTimeBarrier());
  }
}
