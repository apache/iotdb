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

package org.apache.iotdb.db.pipe.event.common.tablet;

import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.datastructure.pattern.PipePattern;
import org.apache.iotdb.commons.pipe.event.EnrichedEvent;
import org.apache.iotdb.commons.pipe.resource.ref.PipePhantomReferenceManager.PipeEventResource;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.pipe.event.ReferenceTrackableEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.metric.overview.PipeDataNodeSinglePipeMetrics;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.pipe.resource.memory.PipeTabletMemoryBlock;
import org.apache.iotdb.pipe.api.access.Row;
import org.apache.iotdb.pipe.api.collector.RowCollector;
import org.apache.iotdb.pipe.api.collector.TabletCollector;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;

import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.write.record.Tablet;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

public class PipeRawTabletInsertionEvent extends EnrichedEvent
    implements TabletInsertionEvent, ReferenceTrackableEvent, AutoCloseable {

  // For better calculation
  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(PipeRawTabletInsertionEvent.class);
  private Tablet tablet;
  private String deviceId; // Only used when the tablet is released.
  private final boolean isAligned;
  private final Boolean isTableModelEvent;
  private final String sourceDatabaseNameFromDataRegion;
  private final String tableModelDatabaseName;
  private final String treeModelDatabaseName;

  private final EnrichedEvent sourceEvent;
  private final PipeTsFileInsertionEvent sourceTsFileInsertionEvent;
  private final AtomicBoolean generatedEventRegisteredWithSource = new AtomicBoolean(false);
  private final AtomicBoolean generatedEventOutcomeReported = new AtomicBoolean(false);
  private boolean needToReport;
  private volatile boolean shouldReportGeneratedEventsOnCommit = true;
  private boolean tabletFilteringApplied;
  private Tablet filteredTablet;

  private final PipeTabletMemoryBlock allocatedMemoryBlock;

  private TabletInsertionDataContainer dataContainer;

  private volatile ProgressIndex overridingProgressIndex;

  private PipeRawTabletInsertionEvent(
      final Boolean isTableModelEvent,
      final String sourceDatabaseNameFromDataRegion,
      final String tableModelDatabaseName,
      final String treeModelDatabaseName,
      final Tablet tablet,
      final boolean isAligned,
      final EnrichedEvent sourceEvent,
      final boolean needToReport,
      final String pipeName,
      final long creationTime,
      final PipeTaskMeta pipeTaskMeta,
      final PipePattern pattern,
      final long startTime,
      final long endTime) {
    super(pipeName, creationTime, pipeTaskMeta, pattern, startTime, endTime);
    this.tablet = Objects.requireNonNull(tablet);
    this.isAligned = isAligned;
    this.isTableModelEvent = isTableModelEvent;
    this.sourceDatabaseNameFromDataRegion = sourceDatabaseNameFromDataRegion;
    this.tableModelDatabaseName = tableModelDatabaseName;
    this.treeModelDatabaseName = treeModelDatabaseName;
    this.sourceEvent = sourceEvent;
    this.sourceTsFileInsertionEvent =
        sourceEvent instanceof PipeTsFileInsertionEvent
            ? (PipeTsFileInsertionEvent) sourceEvent
            : sourceEvent instanceof PipeRawTabletInsertionEvent
                ? ((PipeRawTabletInsertionEvent) sourceEvent).getSourceTsFileInsertionEvent()
                : null;
    this.needToReport = needToReport;
    inheritSourceAuthentication(sourceEvent);
    inheritProgressReportPolicy(sourceEvent);

    // Allocate empty memory block, will be resized later.
    this.allocatedMemoryBlock =
        PipeDataNodeResourceManager.memory().forceAllocateForTabletWithRetry(0);

    if (needToReport || sourceTsFileInsertionEvent != null) {
      addOnCommittedHook(
          () -> {
            // The last generated tablet still owns the progress-index cleanup. Other generated
            // tablets only contribute to the transfer completion of their source TsFile.
            if (shouldReportOnCommit && needToReport) {
              eliminateProgressIndex();
            }
            if (sourceTsFileInsertionEvent != null
                && generatedEventOutcomeReported.compareAndSet(false, true)) {
              sourceTsFileInsertionEvent.markGeneratedTabletInsertionEventAsTransferred();
            }
          });
    }
  }

  public PipeRawTabletInsertionEvent(
      final Boolean isTableModelEvent,
      final String sourceDatabaseNameFromDataRegion,
      final String tableModelDatabaseName,
      final String treeModelDatabaseName,
      final Tablet tablet,
      final boolean isAligned,
      final String pipeName,
      final long creationTime,
      final PipeTaskMeta pipeTaskMeta,
      final EnrichedEvent sourceEvent,
      final boolean needToReport) {
    this(
        isTableModelEvent,
        sourceDatabaseNameFromDataRegion,
        tableModelDatabaseName,
        treeModelDatabaseName,
        tablet,
        isAligned,
        sourceEvent,
        needToReport,
        pipeName,
        creationTime,
        pipeTaskMeta,
        null,
        Long.MIN_VALUE,
        Long.MAX_VALUE);
  }

  public PipeRawTabletInsertionEvent(
      final Tablet tablet,
      final boolean isAligned,
      final String pipeName,
      final long creationTime,
      final PipeTaskMeta pipeTaskMeta,
      final EnrichedEvent sourceEvent,
      final boolean needToReport) {
    this(
        null,
        null,
        null,
        null,
        tablet,
        isAligned,
        sourceEvent,
        needToReport,
        pipeName,
        creationTime,
        pipeTaskMeta,
        null,
        Long.MIN_VALUE,
        Long.MAX_VALUE);
  }

  @TestOnly
  public PipeRawTabletInsertionEvent(final Tablet tablet, final boolean isAligned) {
    this(
        null,
        null,
        null,
        null,
        tablet,
        isAligned,
        null,
        false,
        null,
        0,
        null,
        null,
        Long.MIN_VALUE,
        Long.MAX_VALUE);
  }

  @TestOnly
  public PipeRawTabletInsertionEvent(
      final Tablet tablet, final boolean isAligned, final PipePattern pattern) {
    this(
        null,
        null,
        null,
        null,
        tablet,
        isAligned,
        null,
        false,
        null,
        0,
        null,
        pattern,
        Long.MIN_VALUE,
        Long.MAX_VALUE);
  }

  @TestOnly
  public PipeRawTabletInsertionEvent(
      final Tablet tablet, final long startTime, final long endTime) {
    this(
        null, null, null, null, tablet, false, null, false, null, 0, null, null, startTime,
        endTime);
  }

  @Override
  public boolean internallyIncreaseResourceReferenceCount(final String holderMessage) {
    PipeDataNodeResourceManager.memory()
        .forceResize(
            allocatedMemoryBlock,
            PipeMemoryWeightUtil.calculateTabletSizeInBytes(tablet) + INSTANCE_SIZE);
    if (Objects.nonNull(pipeName)) {
      PipeDataNodeSinglePipeMetrics.getInstance()
          .increaseRawTabletEventCount(pipeName, creationTime);
    }
    return true;
  }

  @Override
  public boolean internallyDecreaseResourceReferenceCount(final String holderMessage) {
    if (Objects.nonNull(pipeName)) {
      PipeDataNodeSinglePipeMetrics.getInstance()
          .decreaseRawTabletEventCount(pipeName, creationTime);
    }
    allocatedMemoryBlock.close();

    // Record the deviceId before the memory is released,
    // for later possibly updating the leader cache.
    deviceId = tablet.deviceId;

    // Actually release the occupied memory.
    tablet = null;
    filteredTablet = null;
    dataContainer = null;

    // Update metrics of the source event
    if (needToReport && shouldReportOnCommit && Objects.nonNull(pipeName)) {
      if (sourceEvent instanceof PipeInsertNodeTabletInsertionEvent) {
        PipeDataNodeSinglePipeMetrics.getInstance()
            .updateInsertNodeTransferTimer(
                pipeName,
                creationTime,
                System.nanoTime()
                    - ((PipeInsertNodeTabletInsertionEvent) sourceEvent).getExtractTime());
      } else if (sourceEvent instanceof PipeTsFileInsertionEvent) {
        PipeDataNodeSinglePipeMetrics.getInstance()
            .updateTsFileTransferTimer(
                pipeName,
                creationTime,
                System.nanoTime() - ((PipeTsFileInsertionEvent) sourceEvent).getExtractTime());
      }
    }

    return true;
  }

  /** Marks this generated tablet as accepted by the processor output collector. */
  public void markAsGeneratedEventRegisteredWithSource() {
    generatedEventRegisteredWithSource.set(true);
  }

  @Override
  public boolean clearReferenceCount(final String holderMessage) {
    final boolean cleared = super.clearReferenceCount(holderMessage);
    if (generatedEventRegisteredWithSource.get()
        && generatedEventOutcomeReported.compareAndSet(false, true)
        && sourceTsFileInsertionEvent != null) {
      sourceTsFileInsertionEvent.markGeneratedTabletInsertionEventAsDiscarded();
    }
    return cleared;
  }

  protected void eliminateProgressIndex() {
    if (sourceEvent instanceof PipeTsFileInsertionEvent) {
      ((PipeTsFileInsertionEvent) sourceEvent).eliminateProgressIndex();
    }
  }

  @Override
  public void bindProgressIndex(final ProgressIndex overridingProgressIndex) {
    // Normally not all events need to report progress, but if the overridingProgressIndex
    // is given, indicating that the progress needs to be reported.
    if (Objects.nonNull(overridingProgressIndex)) {
      markAsNeedToReport();
    }

    this.overridingProgressIndex = overridingProgressIndex;
  }

  @Override
  public ProgressIndex getProgressIndex() {
    // If the overridingProgressIndex is given, ignore the sourceEvent's progressIndex.
    if (Objects.nonNull(overridingProgressIndex)) {
      return overridingProgressIndex;
    }

    return sourceEvent != null ? sourceEvent.getProgressIndex() : MinimumProgressIndex.INSTANCE;
  }

  @Override
  public EnrichedEvent shallowCopySelfAndBindPipeTaskMetaForProgressReport(
      final String pipeName,
      final long creationTime,
      final PipeTaskMeta pipeTaskMeta,
      final PipePattern pattern,
      final long startTime,
      final long endTime) {
    return new PipeRawTabletInsertionEvent(
        isTableModelEvent,
        sourceDatabaseNameFromDataRegion,
        tableModelDatabaseName,
        treeModelDatabaseName,
        tablet,
        isAligned,
        sourceEvent,
        needToReport,
        pipeName,
        creationTime,
        pipeTaskMeta,
        pattern,
        startTime,
        endTime);
  }

  @Override
  public boolean isGeneratedByPipe() {
    throw new UnsupportedOperationException("isGeneratedByPipe() is not supported!");
  }

  @Override
  public boolean mayEventTimeOverlappedWithTimeRange() {
    final long[] timestamps = tablet.timestamps;
    final int rowSize = tablet.rowSize;
    if (Objects.isNull(timestamps) || rowSize <= 0) {
      return false;
    }
    // We assume that `timestamps` is ordered.
    return startTime <= timestamps[rowSize - 1] && timestamps[0] <= endTime;
  }

  @Override
  public boolean mayEventPathsOverlappedWithPattern() {
    final String deviceId = getDeviceId();
    return Objects.isNull(deviceId) || pipePattern.mayOverlapWithDevice(deviceId);
  }

  public void markAsNeedToReport() {
    if (!needToReport && !(sourceEvent instanceof PipeTsFileInsertionEvent)) {
      addOnCommittedHook(
          () -> {
            if (shouldReportOnCommit) {
              eliminateProgressIndex();
            }
          });
    }
    this.needToReport = true;
    inheritProgressReportPolicy(sourceEvent);
  }

  public PipeRawTabletInsertionEvent skipReportOnCommitAndGeneratedEvents() {
    shouldReportGeneratedEventsOnCommit = false;
    skipReportOnCommit();
    return this;
  }

  public boolean shouldReportGeneratedEventsOnCommit() {
    return shouldReportGeneratedEventsOnCommit;
  }

  private void inheritProgressReportPolicy(final EnrichedEvent source) {
    if ((source instanceof PipeTsFileInsertionEvent
            && !((PipeTsFileInsertionEvent) source).shouldReportGeneratedEventsOnCommit())
        || (source instanceof PipeInsertNodeTabletInsertionEvent
            && !((PipeInsertNodeTabletInsertionEvent) source).shouldReportGeneratedEventsOnCommit())
        || (source instanceof PipeRawTabletInsertionEvent
            && !((PipeRawTabletInsertionEvent) source).shouldReportGeneratedEventsOnCommit())) {
      skipReportOnCommitAndGeneratedEvents();
    }
  }

  // This getter is reserved for user-defined plugins
  public boolean isNeedToReport() {
    return needToReport;
  }

  public String getDeviceId() {
    // NonNull indicates that the internallyDecreaseResourceReferenceCount has not been called.
    return Objects.nonNull(tablet) ? tablet.deviceId : deviceId;
  }

  public EnrichedEvent getSourceEvent() {
    return sourceEvent;
  }

  public boolean isTableModelEvent() {
    return Boolean.TRUE.equals(isTableModelEvent);
  }

  public Boolean getRawIsTableModelEvent() {
    return isTableModelEvent;
  }

  public String getSourceDatabaseNameFromDataRegion() {
    return sourceDatabaseNameFromDataRegion;
  }

  public String getRawTableModelDataBase() {
    return tableModelDatabaseName;
  }

  public String getRawTreeModelDataBase() {
    return treeModelDatabaseName;
  }

  public String getTreeModelDatabaseName() {
    return treeModelDatabaseName != null ? treeModelDatabaseName : sourceDatabaseNameFromDataRegion;
  }

  public String getTableModelDatabaseName() {
    return tableModelDatabaseName != null
        ? tableModelDatabaseName
        : sourceDatabaseNameFromDataRegion;
  }

  /** Returns the original TsFile, including when a processor has transformed its tablets. */
  public PipeTsFileInsertionEvent getSourceTsFileInsertionEvent() {
    return sourceTsFileInsertionEvent;
  }

  @Override
  public boolean isShouldReportOnCommit() {
    return shouldReportOnCommit && needToReport;
  }

  /////////////////////////// TabletInsertionEvent ///////////////////////////

  @Override
  public Iterable<TabletInsertionEvent> processRowByRow(
      final BiConsumer<Row, RowCollector> consumer) {
    if (dataContainer == null) {
      dataContainer =
          new TabletInsertionDataContainer(pipeTaskMeta, this, tablet, isAligned, pipePattern);
    }
    return dataContainer.processRowByRow(consumer);
  }

  @Override
  public Iterable<TabletInsertionEvent> processTablet(
      final BiConsumer<Tablet, RowCollector> consumer) {
    if (dataContainer == null) {
      dataContainer =
          new TabletInsertionDataContainer(pipeTaskMeta, this, tablet, isAligned, pipePattern);
    }
    return dataContainer.processTablet(consumer);
  }

  @Override
  public Iterable<TabletInsertionEvent> processTabletWithCollect(
      BiConsumer<Tablet, TabletCollector> consumer) {
    if (dataContainer == null) {
      dataContainer =
          new TabletInsertionDataContainer(pipeTaskMeta, this, tablet, isAligned, pipePattern);
    }
    return dataContainer.processTabletWithCollect(consumer);
  }

  /////////////////////////// convertToTablet ///////////////////////////

  public boolean isAligned() {
    return isAligned;
  }

  public Tablet convertToTablet() {
    if (!shouldConvertTablet()) {
      final Tablet result = filteredTablet == null ? tablet : filteredTablet;
      PipeTabletUtils.compactBitMaps(result);
      return result;
    }

    // if notNullPattern is not "root", we need to convert the tablet
    if (dataContainer == null) {
      dataContainer =
          new TabletInsertionDataContainer(pipeTaskMeta, this, tablet, isAligned, pipePattern);
    }
    filteredTablet = dataContainer.convertToTablet();
    tabletFilteringApplied = true;
    isPatternParsed = true;
    isTimeParsed = true;
    return filteredTablet;
  }

  public long count() {
    final Tablet convertedTablet = convertToTablet();
    return (long) convertedTablet.rowSize * convertedTablet.getSchemas().size();
  }

  private boolean shouldConvertTablet() {
    if (tabletFilteringApplied) {
      return false;
    }
    if (shouldParseTimeOrPattern()) {
      return true;
    }
    if (!isSourcePrivilegeCheckEnabled()) {
      return false;
    }
    return getSourceUserEntity() == null
        || !AuthorityChecker.SUPER_USER.equals(getSourceUserEntity().getUsername());
  }

  /////////////////////////// parsePatternOrTime ///////////////////////////

  public PipeRawTabletInsertionEvent parseEventWithPatternOrTime() {
    final PipeRawTabletInsertionEvent parsedEvent =
        new PipeRawTabletInsertionEvent(
            isTableModelEvent,
            sourceDatabaseNameFromDataRegion,
            tableModelDatabaseName,
            treeModelDatabaseName,
            convertToTablet(),
            isAligned,
            pipeName,
            creationTime,
            pipeTaskMeta,
            this,
            needToReport);
    parsedEvent.markTabletFilteringApplied();
    return parsedEvent;
  }

  public boolean hasNoNeedParsingAndIsEmpty() {
    return isTabletEmpty(convertToTablet());
  }

  void markTabletFilteringApplied() {
    tabletFilteringApplied = true;
  }

  public static boolean isTabletEmpty(final Tablet tablet) {
    return Objects.isNull(tablet)
        || tablet.rowSize == 0
        || Objects.isNull(tablet.getSchemas())
        || tablet.getSchemas().isEmpty();
  }

  /////////////////////////// Object ///////////////////////////

  @Override
  public String toString() {
    return String.format(
            "PipeRawTabletInsertionEvent{tablet=%s, isAligned=%s, sourceEvent=%s, needToReport=%s, allocatedMemoryBlock=%s, dataContainer=%s}",
            tablet, isAligned, sourceEvent, needToReport, allocatedMemoryBlock, dataContainer)
        + " - "
        + super.toString();
  }

  @Override
  public String coreReportMessage() {
    return String.format(
            "PipeRawTabletInsertionEvent{tablet=%s, isAligned=%s, sourceEvent=%s, needToReport=%s, allocatedMemoryBlock=%s}",
            tablet,
            isAligned,
            sourceEvent == null ? "null" : sourceEvent.coreReportMessage(),
            needToReport,
            allocatedMemoryBlock)
        + " - "
        + super.coreReportMessage();
  }

  /////////////////////////// ReferenceTrackableEvent ///////////////////////////

  @Override
  protected void trackResource() {
    PipeDataNodeResourceManager.ref().trackPipeEventResource(this, eventResourceBuilder());
  }

  @Override
  public PipeEventResource eventResourceBuilder() {
    return new PipeRawTabletInsertionEventResource(
        this.isReleased, this.referenceCount, this.allocatedMemoryBlock);
  }

  private static class PipeRawTabletInsertionEventResource extends PipeEventResource {

    private final PipeTabletMemoryBlock allocatedMemoryBlock;

    private PipeRawTabletInsertionEventResource(
        final AtomicBoolean isReleased,
        final AtomicInteger referenceCount,
        final PipeTabletMemoryBlock allocatedMemoryBlock) {
      super(isReleased, referenceCount);
      this.allocatedMemoryBlock = allocatedMemoryBlock;
    }

    @Override
    protected void finalizeResource() {
      allocatedMemoryBlock.close();
    }
  }

  /////////////////////////// AutoCloseable ///////////////////////////

  @Override
  public void close() {
    // The semantic of close is to release the memory occupied by parsing, this method does nothing
    // to unify the external close semantic:
    //   1. PipeRawTabletInsertionEvent: the tablet occupying memory upon construction, even when
    // parsing is involved.
    //   2. PipeInsertNodeTabletInsertionEvent: the tablet is only constructed when it's actually
    // involved in parsing.
  }
}
