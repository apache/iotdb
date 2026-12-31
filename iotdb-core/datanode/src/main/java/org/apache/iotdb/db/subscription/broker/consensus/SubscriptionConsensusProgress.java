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

import org.apache.iotdb.rpc.subscription.payload.poll.RegionProgress;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterId;
import org.apache.iotdb.rpc.subscription.payload.poll.WriterProgress;

import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Persisted commit metadata for a single (consumerGroup, topic, region) combination.
 *
 * <p>This object stores the committed per-writer region frontier plus the persistence throttling
 * counter.
 */
public class SubscriptionConsensusProgress {

  private volatile RegionProgress committedRegionProgress;

  private final AtomicLong persistenceThrottleCounter;

  private volatile boolean explicitSeekReset;

  // Unlike the temporary ConfigNode catch-up marker, this survives every explicit seek.
  private volatile long seekEpoch;

  /** Whether the empty-frontier replay policy has been explicitly persisted. */
  private volatile boolean emptyReplayStartModeSet;

  /** Replay policy to use when the committed per-writer frontier is empty. */
  private volatile boolean emptyReplayStartsFromBeginning;

  /** Whether a new region is still waiting for its first ConfigNode progress entry. */
  private volatile boolean awaitingInitialConfigNodeProgress;

  /** Bind-time replay anchor used when an existing region starts from an empty tail frontier. */
  private volatile boolean emptyReplayStartAnchorSet;

  private volatile RegionProgress emptyReplayStartRegionProgress;

  private volatile long emptyReplayStartSearchIndex;

  public SubscriptionConsensusProgress() {
    this(new RegionProgress(Collections.emptyMap()), 0L);
  }

  public SubscriptionConsensusProgress(
      final RegionProgress committedRegionProgress, final long persistenceThrottleCounter) {
    this(committedRegionProgress, persistenceThrottleCounter, false);
  }

  public SubscriptionConsensusProgress(
      final RegionProgress committedRegionProgress,
      final long persistenceThrottleCounter,
      final boolean explicitSeekReset) {
    this(committedRegionProgress, persistenceThrottleCounter, explicitSeekReset, false, false);
  }

  public SubscriptionConsensusProgress(
      final RegionProgress committedRegionProgress,
      final long persistenceThrottleCounter,
      final boolean explicitSeekReset,
      final boolean emptyReplayStartModeSet,
      final boolean emptyReplayStartsFromBeginning) {
    this(
        committedRegionProgress,
        persistenceThrottleCounter,
        explicitSeekReset,
        emptyReplayStartModeSet,
        emptyReplayStartsFromBeginning,
        false,
        new RegionProgress(Collections.emptyMap()),
        -1L);
  }

  public SubscriptionConsensusProgress(
      final RegionProgress committedRegionProgress,
      final long persistenceThrottleCounter,
      final boolean explicitSeekReset,
      final boolean emptyReplayStartModeSet,
      final boolean emptyReplayStartsFromBeginning,
      final boolean emptyReplayStartAnchorSet,
      final RegionProgress emptyReplayStartRegionProgress,
      final long emptyReplayStartSearchIndex) {
    this.committedRegionProgress = normalize(committedRegionProgress);
    this.persistenceThrottleCounter = new AtomicLong(persistenceThrottleCounter);
    this.explicitSeekReset = explicitSeekReset;
    this.seekEpoch =
        this.committedRegionProgress.getSeekEpoch() == RegionProgress.UNKNOWN_SEEK_EPOCH
            ? 0L
            : this.committedRegionProgress.getSeekEpoch();
    this.emptyReplayStartModeSet = emptyReplayStartModeSet;
    this.emptyReplayStartsFromBeginning = emptyReplayStartsFromBeginning;
    this.emptyReplayStartAnchorSet = emptyReplayStartAnchorSet;
    this.emptyReplayStartRegionProgress = normalize(emptyReplayStartRegionProgress);
    this.emptyReplayStartSearchIndex = emptyReplayStartSearchIndex;
  }

  public RegionProgress getCommittedRegionProgress() {
    return committedRegionProgress;
  }

  SubscriptionConsensusProgress copy() {
    final SubscriptionConsensusProgress copy =
        new SubscriptionConsensusProgress(
            committedRegionProgress,
            persistenceThrottleCounter.get(),
            explicitSeekReset,
            emptyReplayStartModeSet,
            emptyReplayStartsFromBeginning,
            emptyReplayStartAnchorSet,
            emptyReplayStartRegionProgress,
            emptyReplayStartSearchIndex);
    copy.seekEpoch = seekEpoch;
    copy.awaitingInitialConfigNodeProgress = awaitingInitialConfigNodeProgress;
    return copy;
  }

  long getSeekEpoch() {
    return seekEpoch;
  }

  void advanceSeekEpoch() {
    seekEpoch++;
  }

  boolean setSeekEpochAtLeast(final long candidateSeekEpoch) {
    if (candidateSeekEpoch == RegionProgress.UNKNOWN_SEEK_EPOCH
        || candidateSeekEpoch <= seekEpoch) {
      return false;
    }
    seekEpoch = candidateSeekEpoch;
    return true;
  }

  public void setCommittedRegionProgress(final RegionProgress committedRegionProgress) {
    this.committedRegionProgress = normalize(committedRegionProgress);
    if (this.committedRegionProgress.getSeekEpoch() != RegionProgress.UNKNOWN_SEEK_EPOCH) {
      seekEpoch = Math.max(seekEpoch, this.committedRegionProgress.getSeekEpoch());
    }
  }

  public boolean isExplicitSeekReset() {
    return explicitSeekReset;
  }

  public void setExplicitSeekReset(final boolean explicitSeekReset) {
    this.explicitSeekReset = explicitSeekReset;
  }

  public boolean hasEmptyReplayStartMode() {
    return emptyReplayStartModeSet;
  }

  public boolean isEmptyReplayStartsFromBeginning() {
    return emptyReplayStartsFromBeginning;
  }

  public void setEmptyReplayStartMode(final boolean startsFromBeginning) {
    this.emptyReplayStartModeSet = true;
    this.emptyReplayStartsFromBeginning = startsFromBeginning;
    if (startsFromBeginning) {
      emptyReplayStartAnchorSet = false;
      emptyReplayStartRegionProgress = new RegionProgress(Collections.emptyMap());
      emptyReplayStartSearchIndex = -1L;
    }
  }

  public boolean isAwaitingInitialConfigNodeProgress() {
    return awaitingInitialConfigNodeProgress;
  }

  public void setAwaitingInitialConfigNodeProgress(final boolean awaiting) {
    awaitingInitialConfigNodeProgress = awaiting;
  }

  public boolean hasEmptyReplayStartAnchor() {
    return emptyReplayStartAnchorSet;
  }

  public RegionProgress getEmptyReplayStartRegionProgress() {
    return emptyReplayStartRegionProgress;
  }

  public long getEmptyReplayStartSearchIndex() {
    return emptyReplayStartSearchIndex;
  }

  public void setEmptyReplayStartAnchor(
      final RegionProgress regionProgress, final long searchIndex) {
    this.emptyReplayStartRegionProgress = normalize(regionProgress);
    this.emptyReplayStartSearchIndex = searchIndex;
    this.emptyReplayStartAnchorSet = true;
  }

  public WriterId getCommittedWriterId() {
    return getDerivedCommittedWriterState().writerId;
  }

  public WriterProgress getCommittedWriterProgress() {
    return getDerivedCommittedWriterState().writerProgress;
  }

  public long getPersistenceThrottleCounter() {
    return persistenceThrottleCounter.get();
  }

  public void incrementPersistenceThrottleCounter() {
    persistenceThrottleCounter.incrementAndGet();
  }

  public void serialize(final DataOutputStream stream) throws IOException {
    new RegionProgress(committedRegionProgress.getWriterPositions()).serialize(stream);
    ReadWriteIOUtils.write(persistenceThrottleCounter.get(), stream);
    ReadWriteIOUtils.write(explicitSeekReset, stream);
    ReadWriteIOUtils.write(emptyReplayStartModeSet, stream);
    if (emptyReplayStartModeSet) {
      ReadWriteIOUtils.write(emptyReplayStartsFromBeginning, stream);
    }
    ReadWriteIOUtils.write(emptyReplayStartAnchorSet, stream);
    if (emptyReplayStartAnchorSet) {
      new RegionProgress(emptyReplayStartRegionProgress.getWriterPositions()).serialize(stream);
      ReadWriteIOUtils.write(emptyReplayStartSearchIndex, stream);
    }
    ReadWriteIOUtils.write(seekEpoch, stream);
    ReadWriteIOUtils.write(awaitingInitialConfigNodeProgress, stream);
  }

  /** The topic file length-prefixes each region. Only this region's bytes may be in the buffer. */
  public static SubscriptionConsensusProgress deserialize(final ByteBuffer buffer) {
    final RegionProgress committedRegionProgress = RegionProgress.deserialize(buffer);
    final long persistenceThrottleCounter = ReadWriteIOUtils.readLong(buffer);
    final boolean explicitSeekReset = buffer.hasRemaining() && ReadWriteIOUtils.readBool(buffer);
    boolean emptyReplayStartModeSet = buffer.hasRemaining() && ReadWriteIOUtils.readBool(buffer);
    boolean emptyReplayStartsFromBeginning = false;
    if (emptyReplayStartModeSet) {
      if (buffer.hasRemaining()) {
        emptyReplayStartsFromBeginning = ReadWriteIOUtils.readBool(buffer);
      } else {
        // Treat a truncated optional suffix as an old-format record. Falling back to the queue's
        // constructor policy is safer than interpreting a partial record as an explicit mode.
        emptyReplayStartModeSet = false;
      }
    }
    boolean emptyReplayStartAnchorSet = false;
    RegionProgress emptyReplayStartRegionProgress = new RegionProgress(Collections.emptyMap());
    long emptyReplayStartSearchIndex = -1L;
    if (buffer.hasRemaining()) {
      emptyReplayStartAnchorSet = ReadWriteIOUtils.readBool(buffer);
      if (emptyReplayStartAnchorSet) {
        if (buffer.remaining() >= Integer.BYTES) {
          emptyReplayStartRegionProgress = RegionProgress.deserialize(buffer);
          if (buffer.remaining() >= Long.BYTES) {
            emptyReplayStartSearchIndex = ReadWriteIOUtils.readLong(buffer);
          } else {
            // Ignore a truncated optional anchor instead of using a partial replay position.
            emptyReplayStartAnchorSet = false;
          }
        } else {
          emptyReplayStartAnchorSet = false;
        }
      }
    }
    final SubscriptionConsensusProgress result =
        new SubscriptionConsensusProgress(
            committedRegionProgress,
            persistenceThrottleCounter,
            explicitSeekReset,
            emptyReplayStartModeSet,
            emptyReplayStartsFromBeginning,
            emptyReplayStartAnchorSet,
            emptyReplayStartRegionProgress,
            emptyReplayStartSearchIndex);
    // A legacy pending seek must still fence unversioned checkpoints after the marker clears.
    final boolean hasPersistedSeekEpoch = buffer.remaining() >= Long.BYTES;
    result.seekEpoch =
        hasPersistedSeekEpoch ? ReadWriteIOUtils.readLong(buffer) : (explicitSeekReset ? 1L : 0L);
    if (hasPersistedSeekEpoch) {
      result.committedRegionProgress =
          result.committedRegionProgress.withSeekEpoch(result.seekEpoch);
    }
    // Older files cannot prove that ConfigNode has never published this region.
    result.awaitingInitialConfigNodeProgress =
        hasPersistedSeekEpoch && buffer.hasRemaining() && ReadWriteIOUtils.readBool(buffer);
    return result;
  }

  @Override
  public boolean equals(final Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    final SubscriptionConsensusProgress that = (SubscriptionConsensusProgress) o;
    return persistenceThrottleCounter.get() == that.persistenceThrottleCounter.get()
        && explicitSeekReset == that.explicitSeekReset
        && seekEpoch == that.seekEpoch
        && emptyReplayStartModeSet == that.emptyReplayStartModeSet
        && emptyReplayStartsFromBeginning == that.emptyReplayStartsFromBeginning
        && awaitingInitialConfigNodeProgress == that.awaitingInitialConfigNodeProgress
        && emptyReplayStartAnchorSet == that.emptyReplayStartAnchorSet
        && emptyReplayStartSearchIndex == that.emptyReplayStartSearchIndex
        && Objects.equals(committedRegionProgress, that.committedRegionProgress)
        && Objects.equals(emptyReplayStartRegionProgress, that.emptyReplayStartRegionProgress);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        committedRegionProgress,
        persistenceThrottleCounter.get(),
        explicitSeekReset,
        seekEpoch,
        emptyReplayStartModeSet,
        emptyReplayStartsFromBeginning,
        awaitingInitialConfigNodeProgress,
        emptyReplayStartAnchorSet,
        emptyReplayStartRegionProgress,
        emptyReplayStartSearchIndex);
  }

  @Override
  public String toString() {
    return "SubscriptionConsensusProgress{"
        + "committedRegionProgress="
        + committedRegionProgress
        + ", persistenceThrottleCounter="
        + persistenceThrottleCounter.get()
        + ", explicitSeekReset="
        + explicitSeekReset
        + ", seekEpoch="
        + seekEpoch
        + ", emptyReplayStartModeSet="
        + emptyReplayStartModeSet
        + ", emptyReplayStartsFromBeginning="
        + emptyReplayStartsFromBeginning
        + ", awaitingInitialConfigNodeProgress="
        + awaitingInitialConfigNodeProgress
        + ", emptyReplayStartAnchorSet="
        + emptyReplayStartAnchorSet
        + ", emptyReplayStartRegionProgress="
        + emptyReplayStartRegionProgress
        + ", emptyReplayStartSearchIndex="
        + emptyReplayStartSearchIndex
        + '}';
  }

  private static RegionProgress normalize(final RegionProgress committedRegionProgress) {
    if (Objects.isNull(committedRegionProgress)) {
      return new RegionProgress(Collections.emptyMap());
    }
    if (committedRegionProgress.getWriterPositions().isEmpty()) {
      return new RegionProgress(Collections.emptyMap())
          .withSeekEpoch(committedRegionProgress.getSeekEpoch());
    }
    final Map<WriterId, WriterProgress> normalized = new LinkedHashMap<>();
    for (final Map.Entry<WriterId, WriterProgress> entry :
        committedRegionProgress.getWriterPositions().entrySet()) {
      if (Objects.nonNull(entry.getKey()) && Objects.nonNull(entry.getValue())) {
        normalized.put(entry.getKey(), entry.getValue());
      }
    }
    return new RegionProgress(normalized).withSeekEpoch(committedRegionProgress.getSeekEpoch());
  }

  private DerivedCommittedWriterState getDerivedCommittedWriterState() {
    WriterId latestWriterId = null;
    WriterProgress latestWriterProgress = null;
    for (final Map.Entry<WriterId, WriterProgress> entry :
        committedRegionProgress.getWriterPositions().entrySet()) {
      if (Objects.isNull(latestWriterProgress)
          || compareWriterPosition(
                  entry.getKey(), entry.getValue(), latestWriterId, latestWriterProgress)
              > 0) {
        latestWriterId = entry.getKey();
        latestWriterProgress = entry.getValue();
      }
    }
    return new DerivedCommittedWriterState(
        latestWriterId,
        Objects.nonNull(latestWriterProgress) ? latestWriterProgress : new WriterProgress(0L, -1L));
  }

  private static int compareWriterPosition(
      final WriterId leftWriterId,
      final WriterProgress leftProgress,
      final WriterId rightWriterId,
      final WriterProgress rightProgress) {
    int cmp = Long.compare(leftProgress.getPhysicalTime(), rightProgress.getPhysicalTime());
    if (cmp != 0) {
      return cmp;
    }
    cmp = compareWriterId(leftWriterId, rightWriterId);
    if (cmp != 0) {
      return cmp;
    }
    return Long.compare(leftProgress.getLocalSeq(), rightProgress.getLocalSeq());
  }

  private static int compareWriterId(final WriterId leftWriterId, final WriterId rightWriterId) {
    if (Objects.isNull(leftWriterId) && Objects.isNull(rightWriterId)) {
      return 0;
    }
    if (Objects.isNull(leftWriterId)) {
      return -1;
    }
    if (Objects.isNull(rightWriterId)) {
      return 1;
    }
    int cmp = Integer.compare(leftWriterId.getNodeId(), rightWriterId.getNodeId());
    if (cmp != 0) {
      return cmp;
    }
    return 0;
  }

  private static final class DerivedCommittedWriterState {

    private final WriterId writerId;

    private final WriterProgress writerProgress;

    private DerivedCommittedWriterState(
        final WriterId writerId, final WriterProgress writerProgress) {
      this.writerId = writerId;
      this.writerProgress = writerProgress;
    }
  }
}
