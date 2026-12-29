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

package org.apache.iotdb.db.pipe.event.common.tsfile;

import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.agent.task.progress.CommitterKey;
import org.apache.iotdb.commons.pipe.agent.task.progress.PipeEventCommitManager;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TablePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TreePattern;
import org.apache.iotdb.commons.pipe.event.EnrichedEvent;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.assigner.PipeTsFileEpochProgressIndexAndFlushManager;
import org.apache.iotdb.db.storageengine.dataregion.memtable.TsFileProcessor;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

public class PipeCompactedTsFileInsertionEvent extends PipeTsFileInsertionEvent {

  private final int dataRegionId;
  private final Map<String, Set<String>> originFilePathsByDedupScope;
  private final List<Long> commitIds;
  private final Set<CommitBarrier> commitBarriers =
      Collections.newSetFromMap(new IdentityHashMap<>());
  private volatile List<Long> commitIdsForBarrierCommit;

  public PipeCompactedTsFileInsertionEvent(
      final CommitterKey committerKey,
      final Set<PipeTsFileInsertionEvent> originalEvents,
      final PipeTsFileInsertionEvent anyOfOriginalEvents,
      final TsFileResource tsFileResource,
      final boolean shouldReportProgress) {
    super(
        anyOfOriginalEvents.isTableModelEvent(),
        anyOfOriginalEvents.getTreeModelDatabaseName(),
        tsFileResource,
        null,
        bindIsWithMod(originalEvents),
        bindIsLoaded(originalEvents),
        bindIsGeneratedByHistoricalExtractor(originalEvents),
        // The table name shall not be used anymore when compacted
        null,
        committerKey.getPipeName(),
        committerKey.getCreationTime(),
        anyOfOriginalEvents.getPipeTaskMeta(),
        anyOfOriginalEvents.getTreePattern(),
        anyOfOriginalEvents.getTablePattern(),
        anyOfOriginalEvents.getUserId(),
        anyOfOriginalEvents.getUserName(),
        anyOfOriginalEvents.getCliHostname(),
        anyOfOriginalEvents.isSkipIfNoPrivileges(),
        anyOfOriginalEvents.getStartTime(),
        anyOfOriginalEvents.getEndTime());

    this.dataRegionId = committerKey.getRegionId();
    this.originFilePathsByDedupScope = bindOriginFilePathsByDedupScope(originalEvents);
    this.commitIds =
        originalEvents.stream()
            .flatMap(event -> event.getCommitIds().stream())
            .distinct()
            .sorted()
            .collect(Collectors.toList());

    // init fields of EnrichedEvent
    this.committerKey = committerKey;
    isPatternParsed = bindIsPatternParsed(originalEvents);
    isTimeParsed = bindIsTimeParsed(originalEvents);
    this.shouldReportOnCommit = shouldReportProgress;

    // init fields of PipeTsFileInsertionEvent
    flushPointCount = bindFlushPointCount(originalEvents);
    overridingProgressIndex = bindOverridingProgressIndex(originalEvents);
    bindTsFileDedupScopeID(
        originFilePathsByDedupScope.size() == 1
            ? originFilePathsByDedupScope.keySet().iterator().next()
            : null);
    setTsFileParser(anyOfOriginalEvents.getTsFileParser());
    setTsFileParserPreAllocatedMemorySizeInBytes(
        anyOfOriginalEvents.getTsFileParserPreAllocatedMemorySizeInBytes());
  }

  private static Map<String, Set<String>> bindOriginFilePathsByDedupScope(
      final Set<PipeTsFileInsertionEvent> originalEvents) {
    final Map<String, Set<String>> originFilePathsByDedupScope = new HashMap<>();
    for (final PipeTsFileInsertionEvent originalEvent : originalEvents) {
      if (originalEvent instanceof PipeCompactedTsFileInsertionEvent) {
        ((PipeCompactedTsFileInsertionEvent) originalEvent)
            .originFilePathsByDedupScope.forEach(
                (dedupScopeID, originFilePaths) ->
                    originFilePathsByDedupScope
                        .computeIfAbsent(dedupScopeID, key -> new HashSet<>())
                        .addAll(originFilePaths));
      } else {
        final String dedupScopeID = originalEvent.getTsFileDedupScopeID();
        if (Objects.nonNull(dedupScopeID)) {
          originFilePathsByDedupScope
              .computeIfAbsent(dedupScopeID, key -> new HashSet<>())
              .add(originalEvent.getSourceTsFile().getPath());
        }
      }
    }
    return originFilePathsByDedupScope;
  }

  private static boolean bindIsWithMod(Set<PipeTsFileInsertionEvent> originalEvents) {
    return originalEvents.stream().anyMatch(PipeTsFileInsertionEvent::isWithMod);
  }

  private static boolean bindIsLoaded(Set<PipeTsFileInsertionEvent> originalEvents) {
    return originalEvents.stream().anyMatch(PipeTsFileInsertionEvent::isLoaded);
  }

  private static boolean bindIsGeneratedByHistoricalExtractor(
      Set<PipeTsFileInsertionEvent> originalEvents) {
    return originalEvents.stream()
        .anyMatch(PipeTsFileInsertionEvent::isGeneratedByHistoricalExtractor);
  }

  @Override
  protected boolean isTsFileAlreadyInPipeDir() {
    // Keep historical progress semantics while pinning the compacted storage target.
    return false;
  }

  @Override
  protected boolean shouldCheckModFileExistence() {
    return true;
  }

  private static boolean bindIsTimeParsed(Set<PipeTsFileInsertionEvent> originalEvents) {
    return originalEvents.stream().noneMatch(EnrichedEvent::shouldParseTime);
  }

  private static boolean bindIsPatternParsed(Set<PipeTsFileInsertionEvent> originalEvents) {
    return originalEvents.stream().noneMatch(EnrichedEvent::shouldParsePattern);
  }

  private static long bindFlushPointCount(Set<PipeTsFileInsertionEvent> originalEvents) {
    return originalEvents.stream()
        .mapToLong(
            e ->
                e.getFlushPointCount() == TsFileProcessor.FLUSH_POINT_COUNT_NOT_SET
                    ? 0
                    : e.getFlushPointCount())
        .sum();
  }

  private ProgressIndex bindOverridingProgressIndex(Set<PipeTsFileInsertionEvent> originalEvents) {
    ProgressIndex overridingProgressIndex = MinimumProgressIndex.INSTANCE;
    for (PipeTsFileInsertionEvent originalEvent : originalEvents) {
      if (originalEvent.overridingProgressIndex != null) {
        overridingProgressIndex =
            overridingProgressIndex.updateToMinimumEqualOrIsAfterProgressIndex(
                originalEvent.overridingProgressIndex);
      }
    }
    return overridingProgressIndex != null
            && !overridingProgressIndex.equals(MinimumProgressIndex.INSTANCE)
        ? overridingProgressIndex
        : null;
  }

  @Override
  public int getRebootTimes() {
    throw new UnsupportedOperationException(
        DataNodePipeMessages.PIPECOMPACTEDTSFILEINSERTIONEVENT_DOES_NOT_SUPPORT_GETREBOOTTIMES);
  }

  @Override
  public boolean hasMultipleCommitIds() {
    return true;
  }

  @Override
  public boolean needToCommit() {
    // The source IDs are committed by a barrier after every target file has been transferred.
    return commitIdsForBarrierCommit != null;
  }

  @Override
  public long getCommitId() {
    // max of commitIds is used as the commit id for this event
    return getCommitIds().stream()
        .max(Long::compareTo)
        .orElseThrow(
            () ->
                new IllegalStateException(
                    DataNodePipeMessages.NO_COMMIT_IDS_FOUND_IN_PIPECOMPACTEDTSFILEINSERTIONEVENT));
  }

  // return dummy events for each commit ID (except the max one)
  @Override
  public List<EnrichedEvent> getDummyEventsForCommitIds() {
    final List<Long> commitIdsForCommit = getCommitIds();
    if (commitIdsForCommit.isEmpty()) {
      return Collections.emptyList();
    }
    final long maxCommitId = commitIdsForCommit.stream().max(Long::compareTo).orElseThrow();
    return commitIdsForCommit.stream()
        .filter(commitId -> commitId != maxCommitId)
        .map(PipeCompactedTsFileInsertionDummyEvent::new)
        .collect(Collectors.toList());
  }

  @Override
  public List<Long> getCommitIds() {
    final List<Long> barrierCommitIds = commitIdsForBarrierCommit;
    return barrierCommitIds == null ? commitIds : barrierCommitIds;
  }

  @Override
  public synchronized boolean decreaseReferenceCount(
      final String holderMessage, final boolean shouldReport) {
    final boolean decreased = super.decreaseReferenceCount(holderMessage, shouldReport);
    if (decreased && isReleased() && !shouldDeferCommitForCompactionReplacement) {
      getCommitBarriers().forEach(CommitBarrier::targetCompleted);
    }
    return decreased;
  }

  @Override
  public synchronized boolean clearReferenceCount(final String holderMessage) {
    getCommitBarriers().forEach(CommitBarrier::cancel);
    return super.clearReferenceCount(holderMessage);
  }

  public synchronized Set<CommitBarrier> getCommitBarriers() {
    final Set<CommitBarrier> barriers = Collections.newSetFromMap(new IdentityHashMap<>());
    barriers.addAll(commitBarriers);
    return barriers;
  }

  public synchronized void addCommitBarrier(final CommitBarrier commitBarrier) {
    commitBarriers.add(commitBarrier);
  }

  private synchronized void commitBarrierIds(final List<Long> barrierCommitIds) {
    commitIdsForBarrierCommit = barrierCommitIds;
    try {
      PipeEventCommitManager.getInstance().commit(this, committerKey);
    } finally {
      commitIdsForBarrierCommit = null;
    }
  }

  public static final class CommitBarrier {
    private final List<Long> commitIds;
    private final Set<CommitBarrier> unresolvedDependencies =
        Collections.newSetFromMap(new IdentityHashMap<>());
    private final Set<CommitBarrier> dependents =
        Collections.newSetFromMap(new IdentityHashMap<>());
    private int remainingTargetCount;
    private PipeCompactedTsFileInsertionEvent commitEvent;
    private final BiConsumer<PipeCompactedTsFileInsertionEvent, List<Long>> commitAction;
    private boolean commitInProgress;
    private boolean committed;
    private boolean cancelled;

    public CommitBarrier(
        final List<Long> commitIds,
        final int targetCount,
        final PipeCompactedTsFileInsertionEvent commitEvent,
        final Collection<CommitBarrier> dependencies) {
      this(
          commitIds,
          targetCount,
          commitEvent,
          dependencies,
          PipeCompactedTsFileInsertionEvent::commitBarrierIds);
    }

    CommitBarrier(
        final List<Long> commitIds,
        final int targetCount,
        final PipeCompactedTsFileInsertionEvent commitEvent,
        final Collection<CommitBarrier> dependencies,
        final BiConsumer<PipeCompactedTsFileInsertionEvent, List<Long>> commitAction) {
      this.commitIds = Collections.unmodifiableList(new ArrayList<>(commitIds));
      this.remainingTargetCount = targetCount;
      this.commitEvent = commitEvent;
      this.commitAction = commitAction;
      for (final CommitBarrier dependency : dependencies) {
        if (unresolvedDependencies.add(dependency)) {
          dependency.addDependent(this);
        }
      }
    }

    private void addDependent(final CommitBarrier dependent) {
      final boolean dependencyCompleted;
      final boolean dependencyCancelled;
      synchronized (this) {
        dependencyCompleted = committed;
        dependencyCancelled = cancelled;
        if (!dependencyCompleted && !dependencyCancelled) {
          dependents.add(dependent);
        }
      }
      if (dependencyCompleted || dependencyCancelled) {
        dependent.dependencyCompleted(this, dependencyCancelled);
      }
    }

    private void dependencyCompleted(
        final CommitBarrier dependency, final boolean dependencyCancelled) {
      synchronized (this) {
        if (!unresolvedDependencies.remove(dependency)) {
          return;
        }
      }
      if (dependencyCancelled) {
        cancel();
      } else {
        tryCommit();
      }
    }

    public void replaceTargets(
        final int replacedTargetCount,
        final int newTargetCount,
        final PipeCompactedTsFileInsertionEvent newCommitEvent) {
      synchronized (this) {
        if (committed || cancelled) {
          return;
        }
        final int newRemainingTargetCount =
            remainingTargetCount + newTargetCount - replacedTargetCount;
        if (newRemainingTargetCount < 0) {
          return;
        }
        remainingTargetCount = newRemainingTargetCount;
        if (Objects.nonNull(commitEvent)
            && Objects.nonNull(newCommitEvent)
            && commitEvent != newCommitEvent) {
          newCommitEvent.getOnCommittedHooks().addAll(commitEvent.getOnCommittedHooks());
          commitEvent.getOnCommittedHooks().clear();
        }
        commitEvent = newCommitEvent;
      }
      tryCommit();
    }

    private void targetCompleted() {
      synchronized (this) {
        if (committed || cancelled) {
          return;
        }
        if (remainingTargetCount <= 0) {
          return;
        }
        remainingTargetCount--;
      }
      tryCommit();
    }

    private void tryCommit() {
      final PipeCompactedTsFileInsertionEvent event;
      synchronized (this) {
        if (committed
            || cancelled
            || commitInProgress
            || remainingTargetCount != 0
            || !unresolvedDependencies.isEmpty()) {
          return;
        }
        commitInProgress = true;
        event = commitEvent;
      }

      boolean commitSucceeded = false;
      List<CommitBarrier> completedDependents = Collections.emptyList();
      try {
        commitAction.accept(event, commitIds);
        commitSucceeded = true;
      } finally {
        synchronized (this) {
          commitInProgress = false;
          if (commitSucceeded) {
            committed = true;
            completedDependents = new ArrayList<>(dependents);
            dependents.clear();
          }
        }
      }
      if (commitSucceeded) {
        completedDependents.forEach(dependent -> dependent.dependencyCompleted(this, false));
      }
    }

    private void cancel() {
      final List<CommitBarrier> cancelledDependents;
      synchronized (this) {
        if (committed || cancelled) {
          return;
        }
        cancelled = true;
        cancelledDependents = new ArrayList<>(dependents);
        dependents.clear();
      }
      cancelledDependents.forEach(dependent -> dependent.dependencyCompleted(this, true));
    }

    public synchronized boolean isCommitted() {
      return committed;
    }
  }

  @Override
  public boolean equalsInIoTConsensusV2(final Object o) {
    throw new UnsupportedOperationException(
        DataNodePipeMessages
            .PIPECOMPACTEDTSFILEINSERTIONEVENT_DOES_NOT_SUPPORT_EQUALSINIOTCONSENSUSV2);
  }

  @Override
  public void eliminateProgressIndex() {
    if (Objects.isNull(overridingProgressIndex)) {
      originFilePathsByDedupScope.forEach(
          (dedupScopeID, originFilePaths) ->
              originFilePaths.forEach(
                  originFilePath ->
                      PipeTsFileEpochProgressIndexAndFlushManager.getInstance()
                          .eliminateProgressIndex(dataRegionId, dedupScopeID, originFilePath)));
    }
  }

  public class PipeCompactedTsFileInsertionDummyEvent extends EnrichedEvent {

    private final long commitId;

    public PipeCompactedTsFileInsertionDummyEvent(final long commitId) {
      super(
          PipeCompactedTsFileInsertionEvent.this.pipeName,
          PipeCompactedTsFileInsertionEvent.this.creationTime,
          PipeCompactedTsFileInsertionEvent.this.pipeTaskMeta,
          null, // PipePattern is not needed for dummy event
          null,
          null,
          null,
          null,
          true,
          Long.MIN_VALUE,
          Long.MAX_VALUE);
      this.commitId = commitId; // Use the commitId passed in
      this.shouldReportOnCommit = false; // Dummy events do not report progress
    }

    @Override
    public long getCommitId() {
      return commitId;
    }

    @Override
    public boolean internallyIncreaseResourceReferenceCount(String holderMessage) {
      return true;
    }

    @Override
    public boolean internallyDecreaseResourceReferenceCount(String holderMessage) {
      return true;
    }

    @Override
    public ProgressIndex getProgressIndex() {
      return MinimumProgressIndex.INSTANCE;
    }

    @Override
    public EnrichedEvent shallowCopySelfAndBindPipeTaskMetaForProgressReport(
        final String pipeName,
        final long creationTime,
        final PipeTaskMeta pipeTaskMeta,
        final TreePattern treePattern,
        final TablePattern tablePattern,
        final String userId,
        final String userName,
        final String cliHostname,
        final boolean skipIfNoPrivileges,
        final long startTime,
        final long endTime) {
      return null;
    }

    @Override
    public boolean isGeneratedByPipe() {
      return false;
    }

    @Override
    public boolean mayEventTimeOverlappedWithTimeRange() {
      return false;
    }

    @Override
    public boolean mayEventPathsOverlappedWithPattern() {
      return false;
    }

    @Override
    public String coreReportMessage() {
      return "PipeCompactedTsFileInsertionDummyEvent";
    }
  }
}
