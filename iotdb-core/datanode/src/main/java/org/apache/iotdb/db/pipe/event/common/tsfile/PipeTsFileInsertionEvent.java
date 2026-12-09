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

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.auth.AccessDeniedException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TablePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TreePattern;
import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.commons.pipe.resource.ref.PipePhantomReferenceManager.PipeEventResource;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.task.subtask.processor.PipeProcessorSubtaskExecutionGuard;
import org.apache.iotdb.db.pipe.agent.task.subtask.processor.PipeProcessorSubtaskYieldException;
import org.apache.iotdb.db.pipe.event.ReferenceTrackableEvent;
import org.apache.iotdb.db.pipe.event.common.PipeInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.aggregator.TsFileInsertionPointCounter;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParser;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserProvider;
import org.apache.iotdb.db.pipe.metric.overview.PipeDataNodeSinglePipeMetrics;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryBlock;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryBlockCategory;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryManager.TsFileParserMemoryReservation;
import org.apache.iotdb.db.pipe.resource.tsfile.PipeTsFileResourceManager;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.assigner.PipeTsFileEpochProgressIndexKeeper;
import org.apache.iotdb.db.storageengine.dataregion.memtable.TsFileProcessor;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;
import org.apache.iotdb.pipe.api.event.dml.insertion.TsFileInsertionEvent;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.file.metadata.IDeviceID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

public class PipeTsFileInsertionEvent extends PipeInsertionEvent
    implements TsFileInsertionEvent, ReferenceTrackableEvent {

  private static final long INITIAL_MANUAL_INTERVENTION_MARKER_RETRY_INTERVAL_MILLIS = 1_000;
  private static final long MAX_MANUAL_INTERVENTION_MARKER_RETRY_INTERVAL_MILLIS = 60_000;

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeTsFileInsertionEvent.class);

  private final TsFileResource resource;

  /** Event-level aggregate for parser and generated tablet blocks. */
  private final PipeMemoryBlock eventMemoryBlock;

  private final String dataRegionId;
  private File tsFile;
  private long extractTime = 0;

  // This is true iff the modFile exists and should be transferred
  private boolean isWithMod;
  private File modFile;
  private final File sharedModFile;

  protected final boolean isLoaded;
  protected final boolean isGeneratedByPipe;
  protected final boolean isGeneratedByIoTConsensusV2;
  protected final boolean isGeneratedByHistoricalExtractor;
  // Realtime TsFile events are created after TsFileProcessor#endFile(), so the file is already
  // immutable even if TsFileResource status is still UNCLOSED.
  private final boolean isTsFileSealed;
  private final AtomicBoolean isClosed;
  private final AtomicReference<TsFileInsertionEventParser> eventParser;
  private final AtomicBoolean isTsFileParserMemoryReserved = new AtomicBoolean(false);
  private final TsFileParserMemoryReservation tsFileParserMemoryReservationKey =
      new TsFileParserMemoryReservation();
  private final AtomicReference<Iterator<TabletInsertionEvent>> tabletInsertionEventIterator =
      new AtomicReference<>();
  private final AtomicReference<PipeRawTabletInsertionEvent> pendingTabletInsertionEvent =
      new AtomicReference<>();
  // Only one caller may advance the parser at a time. close() deliberately does not acquire this
  // monitor: a parser consumer may be blocked in a user callback, while close() still needs to
  // detach the parser and release resources promptly.
  private final Object tabletConsumptionLock = new Object();
  // Guarded by eventParser. A close() increments this generation so an invocation that was waiting
  // for parser memory cannot install a parser after the parser state has been reset.
  private long parserStateGeneration;
  // Guarded by eventParser. The pending tablet remains owned by the consumer until its callback
  // returns, even when close() races with that callback.
  private PipeRawTabletInsertionEvent consumingPendingTabletInsertionEvent;
  // Guarded by eventParser. Set by close() when it detached a tablet that is still in a consumer
  // callback; the callback clears and releases it after returning.
  private boolean pendingTabletReleaseDeferred;
  private final AtomicInteger parsedTabletInsertionEventCount = new AtomicInteger(0);
  private final AtomicBoolean isTsFileParsingCompleted = new AtomicBoolean(false);
  private final AtomicLong parsedPointCountForCount = new AtomicLong(0);
  private final AtomicInteger generatedTabletInsertionEventCount = new AtomicInteger(0);
  private final AtomicInteger transferredGeneratedTabletInsertionEventCount = new AtomicInteger(0);
  private final AtomicInteger discardedGeneratedTabletInsertionEventCount = new AtomicInteger(0);
  private final AtomicBoolean generatedTabletInsertionEventsParsingStarted =
      new AtomicBoolean(false);
  private final AtomicBoolean generatedTabletInsertionEventsParsingCompleted =
      new AtomicBoolean(false);
  private final AtomicBoolean isTsFileEventCommitted = new AtomicBoolean(false);
  private final AtomicBoolean isTransferred = new AtomicBoolean(false);
  private final AtomicBoolean isDiscarded = new AtomicBoolean(false);
  private final AtomicBoolean hasLoggedManualInterventionMarkerCreationFailure =
      new AtomicBoolean(false);
  private final AtomicLong nextManualInterventionMarkerCreationAttemptTime = new AtomicLong();
  private final AtomicLong manualInterventionMarkerCreationRetryIntervalMillis =
      new AtomicLong(INITIAL_MANUAL_INTERVENTION_MARKER_RETRY_INTERVAL_MILLIS);
  private final List<Runnable> onTransferredHooks = new ArrayList<>();
  private final List<Runnable> onDiscardedHooks = new ArrayList<>();

  // The point count of the TsFile. Used for metrics on IoTConsensusV2' receiver side.
  // May be updated after it is flushed. Should be negative if not set.
  protected long flushPointCount = TsFileProcessor.FLUSH_POINT_COUNT_NOT_SET;

  protected volatile ProgressIndex overridingProgressIndex;
  private Set<String> tableNames;
  private String tsFileDedupScopeID;
  private String tsFileParser;
  private volatile boolean skipOnFailedClose;
  // The memory that the parser of this pipe pre-allocates for the chunks of a chunk group, carried
  // by the event so that the parse, which may start long after the source customized the pipe,
  // still reserves what the pipe asked for
  private long tsFileParserPreAllocatedMemorySizeInBytes;
  // False when generated tablet events should wait for an external progress report.
  private volatile boolean shouldReportGeneratedEventsOnCommit = true;

  // This is set to check the tsFile paths by privilege
  private Map<IDeviceID, String[]> treeSchemaMap;

  public PipeTsFileInsertionEvent(
      final Boolean isTableModelEvent,
      final String databaseNameFromDataRegion,
      final TsFileResource resource,
      final boolean isLoaded) {
    // The modFile must be copied before the event is assigned to the listening pipes
    this(
        isTableModelEvent,
        databaseNameFromDataRegion,
        resource,
        null,
        true,
        isLoaded,
        false,
        null,
        null,
        0,
        null,
        null,
        null,
        null,
        null,
        null,
        true,
        Long.MIN_VALUE,
        Long.MAX_VALUE,
        true);
  }

  public PipeTsFileInsertionEvent(
      final Boolean isTableModelEvent,
      final String databaseNameFromDataRegion,
      final TsFileResource resource,
      final File tsFile,
      final boolean isWithMod,
      final boolean isLoaded,
      final boolean isGeneratedByHistoricalExtractor,
      final Set<String> tableNames,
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
    this(
        isTableModelEvent,
        databaseNameFromDataRegion,
        resource,
        tsFile,
        isWithMod,
        isLoaded,
        isGeneratedByHistoricalExtractor,
        tableNames,
        pipeName,
        creationTime,
        pipeTaskMeta,
        treePattern,
        tablePattern,
        userId,
        userName,
        cliHostname,
        skipIfNoPrivileges,
        startTime,
        endTime,
        false);
  }

  private PipeTsFileInsertionEvent(
      final Boolean isTableModelEvent,
      final String databaseNameFromDataRegion,
      final TsFileResource resource,
      final File tsFile,
      final boolean isWithMod,
      final boolean isLoaded,
      final boolean isGeneratedByHistoricalExtractor,
      final Set<String> tableNames,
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
      final long endTime,
      final boolean isTsFileSealed) {
    super(
        pipeName,
        creationTime,
        pipeTaskMeta,
        treePattern,
        tablePattern,
        userId,
        userName,
        cliHostname,
        skipIfNoPrivileges,
        startTime,
        endTime,
        isTableModelEvent,
        databaseNameFromDataRegion);

    this.resource = resource;
    this.dataRegionId = getDataRegionId(resource);

    // For events created at assigner or historical extractor, the tsFile is get from the resource
    // For events created for source, the tsFile is inherited from the assigner, because the
    // original tsFile may be gone, and we need to get the assigner's hard-linked tsFile to
    // hard-link it to each pipe dir
    this.tsFile = Objects.isNull(tsFile) ? resource.getTsFile() : tsFile;

    // Historical files and their mods have already been pinned. Compaction may have removed
    // the original resource before this event is created, so inspect the pinned mods later.
    this.isWithMod = isWithMod && (isGeneratedByHistoricalExtractor || resource.anyModFileExists());
    this.modFile = this.isWithMod ? resource.getExclusiveModFile().getFile() : null;
    // TODO: process the shared mod file
    this.sharedModFile =
        resource.getSharedModFile() != null ? resource.getSharedModFile().getFile() : null;

    this.isLoaded = isLoaded;
    this.isGeneratedByPipe = resource.isGeneratedByPipe();
    this.isGeneratedByIoTConsensusV2 = resource.isGeneratedByIoTConsensusV2();
    this.isGeneratedByHistoricalExtractor = isGeneratedByHistoricalExtractor;
    this.isTsFileSealed = isTsFileSealed;
    this.tableNames = tableNames;

    isClosed = new AtomicBoolean(resource.isClosed());
    // Register close listener if TsFile is not closed
    if (!isClosed.get()) {
      final TsFileProcessor processor = resource.getProcessor();
      if (processor != null) {
        processor.addCloseFileListener(
            o -> {
              synchronized (isClosed) {
                isClosed.set(true);
                isClosed.notifyAll();
                // Update flushPointCount after TsFile is closed
                flushPointCount = processor.getMemTableFlushPointCount();
              }
            });
      }
    }
    // Check again after register close listener in case TsFile is closed during the process
    // TsFile flushing steps:
    // 1. Flush tsFile
    // 2. First listener (Set resource status "closed" -> Set processor == null -> processor == null
    // is seen)
    // 3. Other listeners (Set "closed" status for events)
    // Then we can imply that:
    // 1. If the listener cannot be executed because all listeners passed, then resources status is
    // set "closed" and can be set here
    // 2. If the listener cannot be executed because processor == null is seen, then resources
    // status is set "closed" and can be set here
    // Then we know:
    // 1. The status in the event can be closed eventually.
    // 2. If the status is "closed", then the resource status is "closed".
    // Then we know:
    // If the status is "closed", then the resource status is "closed", the tsFile won't be altered
    // and can be sent.
    isClosed.set(resource.isClosed());

    this.eventParser = new AtomicReference<>(null);

    // Allocate the event aggregate after all immutable event fields have been initialized so its
    // diagnostic snapshot contains the complete event identity.
    this.eventMemoryBlock =
        PipeDataNodeResourceManager.memory()
            .forceAllocate(
                PipeTsFileInsertionEvent.class.getSimpleName(),
                0,
                PipeMemoryBlockCategory.EVENT,
                this,
                null);

    addOnCommittedHook(
        () -> {
          if (shouldReportOnCommit) {
            eliminateProgressIndex();
          }
          markAsTransferredOnCommit();
        });
  }

  private static String getDataRegionId(final TsFileResource resource) {
    // TsFileResource#getDataRegionId assumes the storage-engine directory structure, while a
    // synthetic resource may wrap a standalone file.
    final File resourceTsFile = resource.getTsFile();
    final File timePartitionDir =
        Objects.isNull(resourceTsFile) ? null : resourceTsFile.getParentFile();
    final File dataRegionDir =
        Objects.isNull(timePartitionDir) ? null : timePartitionDir.getParentFile();
    return Objects.isNull(dataRegionDir) ? "" : dataRegionDir.getName();
  }

  /**
   * @return {@code false} if this file can't be sent by pipe because it is empty. {@code true}
   *     otherwise.
   */
  public boolean waitForTsFileClose() throws InterruptedException {
    return waitForTsFileClose(PipeProcessorSubtaskExecutionGuard.disabled());
  }

  public boolean waitForTsFileClose(
      final PipeProcessorSubtaskExecutionGuard processorExecutionGuard)
      throws InterruptedException {
    processorExecutionGuard.check();
    if (Objects.isNull(resource)) {
      return true;
    }

    if (isTsFileSealed && !resource.isEmpty() && (!skipOnFailedClose || resource.isClosed())) {
      return true;
    }

    if (!isClosed.get()) {
      isClosed.set(resource.isClosed());

      while (!isClosed.get()) {
        processorExecutionGuard.check();
        if (resource.isClosed()) {
          synchronized (isClosed) {
            if (!isClosed.get()) {
              isClosed.set(true);
              isClosed.notifyAll();

              // Update flushPointCount after TsFile is closed
              final TsFileProcessor processor = resource.getProcessor();
              if (processor != null) {
                flushPointCount = processor.getMemTableFlushPointCount();
              }
            }
          }
          continue;
        }

        if (skipOnFailedClose
            && shouldAttemptManualInterventionMarkerCreation()
            && retainTsFileAfterCloseFailure()) {
          return false;
        }

        synchronized (isClosed) {
          if (!isClosed.get()) {
            isClosed.wait(100);
          }
        }
        processorExecutionGuard.check();
      }
    }

    // From illustrations above we know If the status is "closed", then the tsFile is flushed
    // And here we guarantee that the isEmpty() is set before flushing if tsFile is empty
    // Then we know: "isClosed" --> tsFile flushed --> (isEmpty() <--> tsFile is empty)
    return !resource.isEmpty();
  }

  private boolean shouldAttemptManualInterventionMarkerCreation() {
    if (resource.getCloseFailure() == null || resource.isClosed()) {
      return false;
    }

    final long now = System.currentTimeMillis();
    final long nextAttemptTime = nextManualInterventionMarkerCreationAttemptTime.get();
    if (now < nextAttemptTime) {
      return false;
    }

    final long retryInterval = manualInterventionMarkerCreationRetryIntervalMillis.get();
    if (!nextManualInterventionMarkerCreationAttemptTime.compareAndSet(
        nextAttemptTime, now + retryInterval)) {
      return false;
    }
    manualInterventionMarkerCreationRetryIntervalMillis.updateAndGet(
        currentInterval ->
            Math.min(currentInterval * 2, MAX_MANUAL_INTERVENTION_MARKER_RETRY_INTERVAL_MILLIS));
    return true;
  }

  private boolean retainTsFileAfterCloseFailure() {
    final Throwable closeFailure = resource.getCloseFailure();
    if (closeFailure == null || resource.isClosed()) {
      return false;
    }

    final String pipeTsFileResourcePipeName =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, creationTime);
    final File pipeTsFile = tsFile;
    try {
      if (!PipeDataNodeResourceManager.tsfile()
          .retainTsFileForManualIntervention(pipeTsFile, pipeTsFileResourcePipeName)) {
        return false;
      }
    } catch (final IOException | SecurityException | UnsupportedOperationException e) {
      if (hasLoggedManualInterventionMarkerCreationFailure.compareAndSet(false, true)) {
        LOGGER.error(
            DataNodePipeMessages
                .LOG_FAILED_TO_CREATE_THE_MANUAL_INTERVENTION_MARKER_FOR_PIPE_TSFILE_HARDLINK_ARG_636392CC,
            pipeTsFile,
            e);
      }
      return false;
    }

    LOGGER.error(
        DataNodePipeMessages
            .LOG_TSFILE_CLOSE_FAILED_RETAINING_PIPE_HARDLINK_FOR_MANUAL_INTERVENTION_ARG_3196C2CC,
        pipeTsFile,
        closeFailure);
    return true;
  }

  @Override
  public File getTsFile() {
    return tsFile;
  }

  public File getModFile() {
    return modFile;
  }

  public File getSharedModFile() {
    return sharedModFile;
  }

  public boolean isWithMod() {
    return isWithMod;
  }

  // If the previous "isWithMod" is false, the modFile has been set to "null", then the isWithMod
  // can't be set to true
  public void disableMod4NonTransferPipes(final boolean isWithMod) {
    this.isWithMod = isWithMod && this.isWithMod;
  }

  public boolean isLoaded() {
    return isLoaded;
  }

  /**
   * Only used for metrics on IoTConsensusV2' receiver side. If the event is recovered after data
   * node's restart, the flushPointCount can be not set. It's totally fine for the IoTConsensusV2'
   * receiver side. The receiver side will count the actual point count from the TsFile.
   *
   * <p>If you want to get the actual point count with no risk, you can call {@link
   * #count(boolean)}.
   */
  public long getFlushPointCount() {
    return flushPointCount;
  }

  public long getTimePartitionId() {
    return resource.getTimePartition();
  }

  public long getExtractTime() {
    return extractTime;
  }

  /////////////////////////// EnrichedEvent ///////////////////////////

  @Override
  public boolean internallyIncreaseResourceReferenceCount(final String holderMessage) {
    extractTime = System.nanoTime();
    final String pipeTsFileResourcePipeName =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, creationTime);
    final File originalTsFile = tsFile;
    final File originalModFile = modFile;
    final boolean originalIsWithMod = isWithMod;
    File increasedTsFile = null;
    boolean increased = false;
    try {
      if (isGeneratedByHistoricalExtractor) {
        tsFile =
            PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
                tsFile, pipeTsFileResourcePipeName);
        if (isWithMod) {
          modFile = ModificationFile.getExclusiveMods(tsFile);
          isWithMod = modFile.exists();
          if (!isWithMod) {
            modFile = null;
          }
        }
      }
      increasedTsFile =
          PipeDataNodeResourceManager.tsfile()
              .increaseFileReference(tsFile, true, pipeTsFileResourcePipeName);
      tsFile = increasedTsFile;
      if (isWithMod) {
        modFile =
            PipeDataNodeResourceManager.tsfile()
                .increaseFileReference(modFile, false, pipeTsFileResourcePipeName);
      }
      increased = true;
      return true;
    } catch (final Exception e) {
      // A TsFile reference may have been acquired before the mod-file reference failed.  Roll it
      // back and restore the original paths so a later retry starts from a valid source file.
      if (increasedTsFile != null) {
        try {
          PipeDataNodeResourceManager.tsfile()
              .decreaseFileReference(increasedTsFile, pipeTsFileResourcePipeName);
        } catch (final Exception rollbackException) {
          e.addSuppressed(rollbackException);
        }
      }
      tsFile = originalTsFile;
      modFile = originalModFile;
      isWithMod = originalIsWithMod;
      LOGGER.warn(
          String.format(
              DataNodePipeMessages.INCREASE_REFERENCE_COUNT_TSFILE_OR_MODFILE_ERROR_HOLDER_FMT,
              tsFile,
              modFile,
              holderMessage),
          e);
      return false;
    } finally {
      if (increased && Objects.nonNull(pipeName)) {
        try {
          PipeDataNodeSinglePipeMetrics.getInstance()
              .increaseTsFileEventCount(pipeName, creationTime);
        } catch (final Exception e) {
          LOGGER.warn(DataNodePipeMessages.DECREASE_REFERENCE_COUNT_FOR_TSFILE_ERROR, tsFile, e);
        }
      }
    }
  }

  @Override
  public boolean internallyDecreaseResourceReferenceCount(final String holderMessage) {
    final String pipeTsFileResourcePipeName =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, creationTime);
    boolean isSuccessful = true;
    try {
      PipeDataNodeResourceManager.tsfile()
          .decreaseFileReference(tsFile, pipeTsFileResourcePipeName);
    } catch (final Exception e) {
      isSuccessful = false;
      LOGGER.warn(
          String.format(
              DataNodePipeMessages.DECREASE_REFERENCE_COUNT_TSFILE_ERROR_HOLDER_FMT,
              tsFile,
              holderMessage),
          e);
    }

    // Keep each cleanup independent.  In particular, a failed TsFile path resolution must not
    // prevent releasing the mod-file reference or the parser memory.
    if (isWithMod) {
      try {
        PipeDataNodeResourceManager.tsfile()
            .decreaseFileReference(modFile, pipeTsFileResourcePipeName);
      } catch (final Exception e) {
        isSuccessful = false;
        LOGGER.warn(
            String.format(
                DataNodePipeMessages.DECREASE_REFERENCE_COUNT_TSFILE_ERROR_HOLDER_FMT,
                modFile,
                holderMessage),
            e);
      }
    }

    try {
      close();
    } catch (final Exception e) {
      isSuccessful = false;
      LOGGER.warn(
          String.format(
              DataNodePipeMessages.DECREASE_REFERENCE_COUNT_TSFILE_ERROR_HOLDER_FMT,
              tsFile,
              holderMessage),
          e);
    } finally {
      // Retries must repeat the privilege check, so release its metadata only with the event.
      tableNames = null;
      treeSchemaMap = null;
      if (Objects.nonNull(pipeName)) {
        try {
          PipeDataNodeSinglePipeMetrics.getInstance()
              .decreaseTsFileEventCount(
                  pipeName,
                  creationTime,
                  shouldReportOnCommit ? System.nanoTime() - extractTime : -1);
        } catch (final Exception e) {
          isSuccessful = false;
          LOGGER.warn(DataNodePipeMessages.DECREASE_REFERENCE_COUNT_FOR_TSFILE_ERROR, tsFile, e);
        }
      }
    }
    return isSuccessful;
  }

  @Override
  public synchronized boolean decreaseReferenceCount(
      final String holderMessage, final boolean shouldReport) {
    final boolean decreased = super.decreaseReferenceCount(holderMessage, shouldReport);
    if (decreased && isReleased() && Objects.isNull(getCommitterKey())) {
      // A split TsFile may only commit its generated tablets. Releasing that original event ends
      // its processing, but the transfer hook must still wait for parsing and all tablet commits.
      markAsTransferredIfGeneratedTabletEventsCompleted();
    }
    return decreased;
  }

  @Override
  public boolean clearReferenceCount(final String holderMessage) {
    final boolean cleared = super.clearReferenceCount(holderMessage);
    // clearReferenceCount intentionally bypasses the commit queue. Notify the realtime source even
    // when the event was already released by a previous holder: its commit hook may still be
    // waiting behind an earlier commit, while the explicit discard must release the in-flight slot.
    markAsDiscarded();
    return cleared;
  }

  @Override
  public void bindProgressIndex(final ProgressIndex overridingProgressIndex) {
    this.overridingProgressIndex = overridingProgressIndex;
  }

  @Override
  public ProgressIndex getProgressIndex() {
    return resource.getMaxProgressIndex();
  }

  /**
   * Get ProgressIndex without waiting for tsfile close. Can be used in getting progressIndex when
   * memTable becomes immutable.
   */
  public ProgressIndex forceGetProgressIndex() {
    if (resource.isClosed() && resource.isEmpty()) {
      LOGGER.warn(
          DataNodePipeMessages.SKIPPING_TEMPORARY_TSFILE_S_PROGRESSINDEX_WILL_REPORT, tsFile);
      return MinimumProgressIndex.INSTANCE;
    }
    if (Objects.nonNull(overridingProgressIndex)) {
      return overridingProgressIndex;
    }
    return resource.getMaxProgressIndex();
  }

  public PipeTsFileInsertionEvent skipReportOnCommitAndGeneratedEvents() {
    return setShouldReportGeneratedEventsOnCommit(false);
  }

  public boolean shouldReportGeneratedEventsOnCommit() {
    return shouldReportGeneratedEventsOnCommit;
  }

  private PipeTsFileInsertionEvent setShouldReportGeneratedEventsOnCommit(
      final boolean shouldReportGeneratedEventsOnCommit) {
    this.shouldReportGeneratedEventsOnCommit = shouldReportGeneratedEventsOnCommit;
    if (!shouldReportGeneratedEventsOnCommit) {
      skipReportOnCommit();
    }
    return this;
  }

  public void eliminateProgressIndex() {
    if (Objects.isNull(overridingProgressIndex)
        && Objects.nonNull(resource)
        && Objects.nonNull(tsFileDedupScopeID)) {
      PipeTsFileEpochProgressIndexKeeper.getInstance()
          .eliminateProgressIndex(
              Integer.parseInt(resource.getDataRegionId()),
              tsFileDedupScopeID,
              resource.getTsFilePath());
    }
  }

  /**
   * Records a tablet generated from this TsFile that has been accepted by the processor output
   * collector. The transfer hook must wait for all such tablets, rather than the first one, before
   * allowing the region-level downgrade to end.
   */
  public void registerGeneratedTabletInsertionEvent() {
    generatedTabletInsertionEventCount.incrementAndGet();
  }

  public void registerGeneratedTabletInsertionEvent(final PipeRawTabletInsertionEvent event) {
    event.markAsGeneratedEventRegisteredWithSource();
    registerGeneratedTabletInsertionEvent();
  }

  /** Marks that a processor has obtained the tablet iterable and may consume it later. */
  public void markGeneratedTabletInsertionEventsParsingStarted() {
    generatedTabletInsertionEventsParsingStarted.set(true);
  }

  /** Records that one tablet generated from this TsFile has been committed downstream. */
  public void markGeneratedTabletInsertionEventAsTransferred() {
    transferredGeneratedTabletInsertionEventCount.incrementAndGet();
    markAsTransferredIfGeneratedTabletEventsCompleted();
  }

  /** Records that one generated tablet was discarded before it could be committed downstream. */
  public void markGeneratedTabletInsertionEventAsDiscarded() {
    discardedGeneratedTabletInsertionEventCount.incrementAndGet();
    markAsTransferredIfGeneratedTabletEventsCompleted();
  }

  /** Marks the end of tablet generation for this TsFile. */
  public void markGeneratedTabletInsertionEventsParsingCompleted() {
    generatedTabletInsertionEventsParsingCompleted.set(true);
    markAsTransferredIfGeneratedTabletEventsCompleted();
  }

  private void markAsTransferredIfGeneratedTabletEventsCompleted() {
    final boolean generationBoundaryReached =
        !generatedTabletInsertionEventsParsingStarted.get()
            || generatedTabletInsertionEventsParsingCompleted.get();
    // The collector only assigns commit ids to the generated tablets when it splits a TsFile.
    // The original event then finishes processing without entering the commit queue. If the
    // original event does enter that queue, resource release alone must not bypass its commit.
    if ((isTsFileEventCommitted.get()
            || (isReleased() && Objects.isNull(getCommitterKey()))
            || !generatedTabletInsertionEventsParsingStarted.get())
        && generationBoundaryReached
        && transferredGeneratedTabletInsertionEventCount.get()
                + discardedGeneratedTabletInsertionEventCount.get()
            >= generatedTabletInsertionEventCount.get()) {
      markAsTransferred();
    }
  }

  private void markAsTransferredOnCommit() {
    // A processor may retain the iterable returned by toTabletInsertionEvents() and consume it
    // after process() returns. In that case the iterable wrapper keeps the generation boundary open
    // until its iterator is exhausted. If no processor ever requests the iterable (for example,
    // DoNothingProcessor), committing the TsFile itself is the completion boundary.
    isTsFileEventCommitted.set(true);
    markAsTransferredIfGeneratedTabletEventsCompleted();
  }

  private void markAsTransferred() {
    final List<Runnable> hooksToRun;
    synchronized (onTransferredHooks) {
      if (isDiscarded.get() || !isTransferred.compareAndSet(false, true)) {
        return;
      }
      hooksToRun = new ArrayList<>(onTransferredHooks);
      onTransferredHooks.clear();
      onDiscardedHooks.clear();
    }
    hooksToRun.forEach(Runnable::run);
  }

  private void markAsDiscarded() {
    final List<Runnable> hooksToRun;
    synchronized (onTransferredHooks) {
      if (isTransferred.get() || !isDiscarded.compareAndSet(false, true)) {
        return;
      }
      hooksToRun = new ArrayList<>(onDiscardedHooks);
      onDiscardedHooks.clear();
      onTransferredHooks.clear();
    }
    hooksToRun.forEach(Runnable::run);
  }

  /**
   * Adds a hook that is invoked after this TsFile, or the last tablet generated from it, is
   * committed downstream.
   */
  public void addOnTransferredHook(final Runnable hook) {
    boolean runHook = false;
    synchronized (onTransferredHooks) {
      if (!isTransferred.get() && !isDiscarded.get()) {
        onTransferredHooks.add(hook);
        return;
      }
      runHook = isTransferred.get();
    }
    if (runHook) {
      hook.run();
    }
  }

  /**
   * Adds a hook that runs when this TsFile event is explicitly discarded via clearReferenceCount.
   */
  public void addOnDiscardedHook(final Runnable hook) {
    boolean runHook = false;
    synchronized (onTransferredHooks) {
      if (!isTransferred.get() && !isDiscarded.get()) {
        onDiscardedHooks.add(hook);
        return;
      }
      runHook = isDiscarded.get();
    }
    if (runHook) {
      hook.run();
    }
  }

  public PipeTsFileInsertionEvent bindTsFileDedupScopeID(final String tsFileDedupScopeID) {
    this.tsFileDedupScopeID = tsFileDedupScopeID;
    return this;
  }

  public String getTsFileDedupScopeID() {
    return tsFileDedupScopeID;
  }

  public String getTsFileParser() {
    return tsFileParser;
  }

  public void setTsFileParser(final String tsFileParser) {
    this.tsFileParser = tsFileParser;
  }

  public PipeTsFileInsertionEvent setSkipOnFailedClose(final boolean skipOnFailedClose) {
    this.skipOnFailedClose = skipOnFailedClose;
    return this;
  }

  public boolean isSkipOnFailedClose() {
    return skipOnFailedClose;
  }

  public long getTsFileParserPreAllocatedMemorySizeInBytes() {
    return tsFileParserPreAllocatedMemorySizeInBytes;
  }

  public void setTsFileParserPreAllocatedMemorySizeInBytes(
      final long tsFileParserPreAllocatedMemorySizeInBytes) {
    this.tsFileParserPreAllocatedMemorySizeInBytes = tsFileParserPreAllocatedMemorySizeInBytes;
  }

  @Override
  public PipeTsFileInsertionEvent shallowCopySelfAndBindPipeTaskMetaForProgressReport(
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
    final PipeTsFileInsertionEvent copiedEvent =
        new PipeTsFileInsertionEvent(
                getRawIsTableModelEvent(),
                getSourceDatabaseNameFromDataRegion(),
                resource,
                tsFile,
                isWithMod,
                isLoaded,
                isGeneratedByHistoricalExtractor,
                tableNames,
                pipeName,
                creationTime,
                pipeTaskMeta,
                treePattern,
                tablePattern,
                userId,
                userName,
                cliHostname,
                skipIfNoPrivileges,
                startTime,
                endTime,
                isTsFileSealed)
            .bindTsFileDedupScopeID(tsFileDedupScopeID)
            .setShouldReportGeneratedEventsOnCommit(shouldReportGeneratedEventsOnCommit)
            .setSkipOnFailedClose(skipOnFailedClose);
    copiedEvent.setTsFileParser(tsFileParser);
    copiedEvent.setTsFileParserPreAllocatedMemorySizeInBytes(
        tsFileParserPreAllocatedMemorySizeInBytes);
    return copiedEvent;
  }

  @Override
  public boolean isGeneratedByPipe() {
    return isGeneratedByPipe;
  }

  @Override
  public void throwIfNoPrivilege() {
    try {
      if (AuthorityChecker.SUPER_USER.equals(userName)) {
        return;
      }
      if (!waitForTsFileClose()) {
        LOGGER.info(DataNodePipeMessages.TEMPORARY_TSFILE_DETECTED_WILL_SKIP_ITS_TRANSFER, tsFile);
        return;
      }
      if (isTableModelEvent()) {
        if (Objects.isNull(tableNames)) {
          final Set<IDeviceID> devices = resource.getDevices();
          if (devices.isEmpty() && !resource.isEmpty()) {
            throw new IOException(
                DataNodePipeMessages
                    .EXCEPTION_CANNOT_DETERMINE_TABLE_NAMES_BECAUSE_THE_NON_EMPTY_TSFILE_RESOURCE_HAS_NO_DEVICE_METADATA_6A0CBC2B);
          }
          tableNames = devices.stream().map(IDeviceID::getTableName).collect(Collectors.toSet());
        }
        for (final String table : tableNames) {
          if (!tablePattern.matchesDatabase(getTableModelDatabaseName())
              || !tablePattern.matchesTable(table)) {
            continue;
          }
          if (!AuthorityChecker.getAccessControl()
              .checkCanSelectFromTable4Pipe(
                  userName,
                  new QualifiedObjectName(getTableModelDatabaseName(), table),
                  new UserEntity(Long.parseLong(userId), userName, cliHostname))) {
            if (skipIfNoPrivileges) {
              shouldParse4Privilege = true;
            } else {
              throw new AccessDeniedException(
                  String.format(
                      DataNodePipeMessages
                          .PIPE_EXCEPTION_NO_PRIVILEGE_FOR_SELECT_FOR_USER_S_AT_TABLE_S_S_84B0C299,
                      userName,
                      tableModelDatabaseName,
                      table));
            }
          }
        }
      }
      // Real-time tsFiles
      else if (Objects.nonNull(treeSchemaMap)) {
        final List<MeasurementPath> measurementList = new ArrayList<>();
        for (final Map.Entry<IDeviceID, String[]> entry : treeSchemaMap.entrySet()) {
          final IDeviceID deviceID = entry.getKey();
          for (final String measurement : entry.getValue()) {
            if (treePattern.matchesMeasurement(deviceID, measurement)) {
              measurementList.add(new MeasurementPath(deviceID, measurement));
            }
          }
        }
        final TSStatus status =
            AuthorityChecker.getAccessControl()
                .checkSeriesPrivilege4Pipe(
                    new UserEntity(Long.parseLong(userId), userName, cliHostname),
                    measurementList,
                    PrivilegeType.READ_DATA);
        if (TSStatusCode.SUCCESS_STATUS.getStatusCode() != status.getCode()) {
          if (skipIfNoPrivileges) {
            shouldParse4Privilege = true;
          } else {
            throw new AccessDeniedException(status.getMessage());
          }
        }
      }
      // Historical tsFiles
      // Coarse filter, will be judged in inner class
      else {
        final Set<IDeviceID> devices = getDeviceSet();
        if (Objects.nonNull(devices)) {
          final List<MeasurementPath> measurementList = new ArrayList<>();
          for (final IDeviceID device : devices) {
            if (treePattern.mayOverlapWithDevice(device)) {
              measurementList.add(
                  new MeasurementPath(device, IoTDBConstant.ONE_LEVEL_PATH_WILDCARD));
            }
          }
          final TSStatus status =
              AuthorityChecker.getAccessControl()
                  .checkSeriesPrivilege4Pipe(
                      new UserEntity(Long.parseLong(userId), userName, cliHostname),
                      measurementList,
                      PrivilegeType.READ_DATA);
          if (TSStatusCode.SUCCESS_STATUS.getStatusCode() != status.getCode()) {
            // Note that this is only coarse filter, thus the exception cannot be thrown here.
            // The actual process is in the event parser
            shouldParse4Privilege = true;
          }
        } else {
          shouldParse4Privilege = true;
        }
      }
    } catch (final AccessDeniedException | PipeRuntimeOutOfMemoryCriticalException e) {
      throw e;
    } catch (final Exception e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }

      final String errorMsg =
          e instanceof InterruptedException
              ? String.format(
                  DataNodePipeMessages.INTERRUPTED_WHEN_WAITING_FOR_PARSING_PRIVILEGE_FOR_TSFILE,
                  resource.getTsFilePath())
              : String.format(
                  DataNodePipeMessages.PARSE_TSFILE_WHEN_CHECKING_PRIVILEGE_ERROR,
                  resource.getTsFilePath(),
                  e.getMessage());
      LOGGER.warn(errorMsg, e);
      throw new PipeException(errorMsg, e);
    }
  }

  @Override
  public boolean mayEventTimeOverlappedWithTimeRange() {
    // Only called during realtime extraction, after writer.endFile() has finalized the time bounds.
    // The resource may not yet be marked closed, but its end time can already be used for overlap.
    return Objects.isNull(resource)
        || startTime <= resource.getFileEndTime() && resource.getFileStartTime() <= endTime;
  }

  @Override
  public boolean shouldParseTime() {
    // Historical extraction may observe incomplete time bounds while an asynchronous close is in
    // progress. Realtime TsFile events are published after writer.endFile(), when the bounds are
    // final even if the resource's closed flag has not yet been updated by the close callbacks.
    if (!isTimeParsed
        && Objects.nonNull(resource)
        && (!isGeneratedByHistoricalExtractor || resource.isClosed())
        && startTime <= resource.getFileStartTime()
        && resource.getFileEndTime() <= endTime) {
      isTimeParsed = true;
    }
    return !isTimeParsed;
  }

  @Override
  public boolean mayEventPathsOverlappedWithPattern() {
    if (Objects.isNull(resource) || !resource.isClosed() || isTableModelEvent()) {
      return true;
    }

    try {
      return getDeviceSet().stream().anyMatch(treePattern::mayOverlapWithDevice);
    } catch (final Exception e) {
      LOGGER.info(
          DataNodePipeMessages.PIPE_FAILED_TO_GET_DEVICES_FROM_TSFILE,
          pipeName,
          resource.getTsFilePath(),
          e);
      return true;
    }
  }

  private Set<IDeviceID> getDeviceSet() throws IOException {
    final Map<IDeviceID, Boolean> deviceIsAlignedMap =
        PipeDataNodeResourceManager.tsfile()
            .getDeviceIsAlignedMapFromCache(
                PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
                    resource.getTsFile(),
                    PipeTsFileResourceManager.getPipeTsFileResourcePipeName(
                        pipeName, creationTime)),
                false);
    if (Objects.nonNull(deviceIsAlignedMap)) {
      return deviceIsAlignedMap.keySet();
    }
    try {
      return resource.getDevices();
    } catch (final Exception e) {
      return null;
    }
  }

  public void setTableNames(final Set<String> tableNames) {
    this.tableNames = tableNames;
  }

  public void setTreeSchemaMap(final Map<IDeviceID, String[]> treeSchemaMap) {
    this.treeSchemaMap = treeSchemaMap;
  }

  /////////////////////////// PipeInsertionEvent ///////////////////////////

  @Override
  public boolean isTableModelEvent() {
    if (getRawIsTableModelEvent() == null) {
      if (getSourceDatabaseNameFromDataRegion() != null) {
        return super.isTableModelEvent();
      }
    }

    return getRawIsTableModelEvent();
  }

  /////////////////////////// TsFileInsertionEvent ///////////////////////////

  @FunctionalInterface
  public interface TabletInsertionEventConsumer {
    void consume(final PipeRawTabletInsertionEvent event) throws IllegalPathException;
  }

  public void consumeTabletInsertionEventsWithRetry(
      final TabletInsertionEventConsumer consumer, final String callerName) throws Exception {
    consumeTabletInsertionEventsWithRetry(
        consumer, callerName, PipeProcessorSubtaskExecutionGuard.disabled());
  }

  public void consumeTabletInsertionEventsWithRetry(
      final TabletInsertionEventConsumer consumer,
      final String callerName,
      final PipeProcessorSubtaskExecutionGuard processorExecutionGuard)
      throws Exception {
    markGeneratedTabletInsertionEventsParsingStarted();
    synchronized (tabletConsumptionLock) {
      final long parserStateGeneration;
      synchronized (eventParser) {
        parserStateGeneration = this.parserStateGeneration;
      }

      try {
        while (true) {
          processorExecutionGuard.check();
          final PipeRawTabletInsertionEvent parsedEvent =
              getNextTabletInsertionEventFromSavedProgress(
                  processorExecutionGuard, parserStateGeneration);
          if (parsedEvent == null) {
            final boolean isCurrentGeneration;
            synchronized (eventParser) {
              isCurrentGeneration = parserStateGeneration == this.parserStateGeneration;
              if (isCurrentGeneration) {
                isTsFileParsingCompleted.set(true);
              }
            }
            releaseTsFileParserMemoryIfReserved();
            if (!isCurrentGeneration) {
              return;
            }
            markGeneratedTabletInsertionEventsParsingCompleted();
            return;
          }

          boolean consumed = false;
          try {
            processorExecutionGuard.check();
            consumeParsedTabletInsertionEventWithRetry(
                consumer,
                callerName,
                parsedTabletInsertionEventCount.get(),
                parsedEvent,
                processorExecutionGuard);
            consumed = true;
          } finally {
            finishConsumingTabletInsertionEvent(parsedEvent, consumed);
          }

          synchronized (eventParser) {
            if (parserStateGeneration != this.parserStateGeneration) {
              return;
            }
          }
          processorExecutionGuard.check();
        }
      } catch (final PipeProcessorSubtaskYieldException e) {
        releaseTsFileParserMemoryIfReserved();
        if (!processorExecutionGuard.isCurrentInvocationValid()) {
          cancelTsFileParserMemoryReservationIfPending();
        }
        throw e;
      } catch (final PipeRuntimeOutOfMemoryCriticalException e) {
        // Yield the active parser slot to the next pipe while retaining the iterator and current
        // tablet. The next retry resumes from this exact tablet instead of reparsing the TsFile.
        releaseTsFileParserMemoryIfReserved();
        LOGGER.warn(
            DataNodePipeMessages.FAILED_TO_ALLOCATE_MEMORY_FOR_PARSING_TSFILE,
            callerName,
            getTsFile(),
            parsedTabletInsertionEventCount.get(),
            e);
        throw e;
      } catch (final Exception e) {
        releaseTsFileParserMemoryIfReserved();
        throw e;
      }
    }
  }

  private PipeRawTabletInsertionEvent getNextTabletInsertionEventFromSavedProgress(
      final PipeProcessorSubtaskExecutionGuard processorExecutionGuard,
      final long expectedParserStateGeneration)
      throws Exception {
    synchronized (eventParser) {
      if (expectedParserStateGeneration != parserStateGeneration
          || isTsFileParsingCompleted.get()) {
        return null;
      }
    }

    // Reacquire parser memory after a previous failure yielded the active parser slot. Processor
    // subtasks use non-blocking admission here, while other callers retain the bounded wait.
    if (!reserveResource4Parsing(processorExecutionGuard, expectedParserStateGeneration)) {
      return null;
    }

    synchronized (eventParser) {
      if (expectedParserStateGeneration != parserStateGeneration
          || isTsFileParsingCompleted.get()) {
        return null;
      }

      final PipeRawTabletInsertionEvent pendingEvent = pendingTabletInsertionEvent.get();
      if (pendingEvent != null) {
        markTabletInsertionEventAsConsuming(pendingEvent);
        return pendingEvent;
      }
    }

    if (!waitForTsFileClose(processorExecutionGuard)) {
      LOGGER.warn(DataNodePipeMessages.PIPE_SKIPPING_TEMPORARY_TSFILE_S_PARSING_WHICH, tsFile);
      return null;
    }

    synchronized (eventParser) {
      if (expectedParserStateGeneration != parserStateGeneration
          || isTsFileParsingCompleted.get()) {
        return null;
      }

      Iterator<TabletInsertionEvent> iterator = tabletInsertionEventIterator.get();
      if (iterator == null) {
        iterator = initEventParser().toTabletInsertionEvents().iterator();
        if (expectedParserStateGeneration != parserStateGeneration) {
          return null;
        }
        tabletInsertionEventIterator.set(iterator);
      }

      if (!iterator.hasNext()) {
        return null;
      }

      final PipeRawTabletInsertionEvent nextEvent = (PipeRawTabletInsertionEvent) iterator.next();
      pendingTabletInsertionEvent.set(nextEvent);
      parsedTabletInsertionEventCount.incrementAndGet();
      markTabletInsertionEventAsConsuming(nextEvent);
      return nextEvent;
    }
  }

  private void markTabletInsertionEventAsConsuming(final PipeRawTabletInsertionEvent event) {
    consumingPendingTabletInsertionEvent = event;
  }

  private void finishConsumingTabletInsertionEvent(
      final PipeRawTabletInsertionEvent event, final boolean consumed) {
    PipeRawTabletInsertionEvent eventToRelease = null;
    synchronized (eventParser) {
      if (consumingPendingTabletInsertionEvent != event) {
        return;
      }

      consumingPendingTabletInsertionEvent = null;
      if (consumed && pendingTabletInsertionEvent.get() == event) {
        pendingTabletInsertionEvent.compareAndSet(event, null);
      }
      if (pendingTabletReleaseDeferred) {
        pendingTabletReleaseDeferred = false;
        eventToRelease = event;
      }
    }

    if (eventToRelease != null) {
      releaseParsedTabletEvent(eventToRelease);
    }
  }

  private void consumeParsedTabletInsertionEventWithRetry(
      final TabletInsertionEventConsumer consumer,
      final String callerName,
      final int tabletEventCount,
      final TabletInsertionEvent parsedEvent,
      final PipeProcessorSubtaskExecutionGuard processorExecutionGuard)
      throws Exception {
    final PipeMemoryManager memoryManager = PipeDataNodeResourceManager.memory();
    long firstOutOfMemoryTimeInMs = Long.MIN_VALUE;
    int retryCount = 0;
    while (true) {
      processorExecutionGuard.check();
      try {
        consumer.consume((PipeRawTabletInsertionEvent) parsedEvent);
        return;
      } catch (final PipeRuntimeOutOfMemoryCriticalException e) {
        if (firstOutOfMemoryTimeInMs == Long.MIN_VALUE) {
          firstOutOfMemoryTimeInMs = System.currentTimeMillis();
        }
        if (memoryManager.shouldReleaseTsFileParserOnOutOfMemory(
            firstOutOfMemoryTimeInMs, ++retryCount)) {
          throw e;
        }
        logParserRetryOnOutOfMemory(callerName, tabletEventCount, retryCount, e);
        try {
          sleepForParserRetry(getParserRetryBackoffInMs(retryCount), processorExecutionGuard);
        } catch (final InterruptedException interruptedException) {
          Thread.currentThread().interrupt();
          throw e;
        }
      }
    }
  }

  private void sleepForParserRetry(
      final long sleepTimeInMs, final PipeProcessorSubtaskExecutionGuard processorExecutionGuard)
      throws InterruptedException {
    if (!processorExecutionGuard.isEnabled()) {
      Thread.sleep(sleepTimeInMs);
      return;
    }

    final long deadlineInMs = System.currentTimeMillis() + sleepTimeInMs;
    long remainingTimeInMs = sleepTimeInMs;
    while (remainingTimeInMs > 0) {
      processorExecutionGuard.check();
      Thread.sleep(Math.min(remainingTimeInMs, 100));
      processorExecutionGuard.check();
      remainingTimeInMs = deadlineInMs - System.currentTimeMillis();
    }
  }

  private long getParserRetryBackoffInMs(final int retryCount) {
    final long initialBackoffInMs =
        Math.max(1, PipeConfig.getInstance().getPipeMemoryAllocateRetryIntervalInMs());
    final int maxRetries = Math.max(1, PipeConfig.getInstance().getPipeMemoryAllocateMaxRetries());
    final long maxBackoffInMs =
        initialBackoffInMs > Long.MAX_VALUE / maxRetries
            ? Long.MAX_VALUE
            : initialBackoffInMs * maxRetries;
    long backoffInMs = initialBackoffInMs;
    for (int retry = 1; retry < retryCount && backoffInMs < maxBackoffInMs; retry++) {
      backoffInMs = backoffInMs >= maxBackoffInMs - backoffInMs ? maxBackoffInMs : backoffInMs << 1;
    }
    return backoffInMs;
  }

  private void logParserRetryOnOutOfMemory(
      final String callerName,
      final int tabletEventCount,
      final int retryCount,
      final PipeRuntimeOutOfMemoryCriticalException e) {
    if (retryCount != 1 && retryCount % 10 != 0) {
      return;
    }
    LOGGER.warn(
        DataNodePipeMessages.FAILED_TO_CONSUME_PARSED_TABLET_FROM_TSFILE_KEEP_PARSER,
        callerName,
        getTsFile(),
        tabletEventCount,
        retryCount,
        e);
  }

  private void releaseParsedTabletEvent(final TabletInsertionEvent parsedEvent) {
    if (parsedEvent instanceof PipeRawTabletInsertionEvent
        && ((PipeRawTabletInsertionEvent) parsedEvent).getReferenceCount() == 0
        && !((PipeRawTabletInsertionEvent) parsedEvent).isReleased()) {
      ((PipeRawTabletInsertionEvent) parsedEvent).clearReferenceCount(getClass().getName());
    }
  }

  @Override
  public Iterable<TabletInsertionEvent> toTabletInsertionEvents() throws PipeException {
    // 20 - 40 seconds for waiting
    // Can not be unlimited or will cause deadlock
    return toTabletInsertionEvents((long) ((1 + Math.random()) * 20 * 1000));
  }

  public Iterable<TabletInsertionEvent> toTabletInsertionEvents(final long timeoutMs)
      throws PipeException {
    markGeneratedTabletInsertionEventsParsingStarted();

    try {
      if (!waitForTsFileClose()) {
        LOGGER.warn(DataNodePipeMessages.PIPE_SKIPPING_TEMPORARY_TSFILE_S_PARSING_WHICH, tsFile);
        markGeneratedTabletInsertionEventsParsingCompleted();
        return Collections.emptyList();
      }
      final long parserStateGeneration;
      synchronized (eventParser) {
        parserStateGeneration = this.parserStateGeneration;
      }
      if (!waitForResourceEnough4Parsing(timeoutMs, parserStateGeneration)) {
        return Collections.emptyList();
      }
      synchronized (eventParser) {
        if (parserStateGeneration != this.parserStateGeneration) {
          return Collections.emptyList();
        }
        return wrapGeneratedTabletInsertionEvents(initEventParser().toTabletInsertionEvents());
      }
    } catch (final Exception e) {
      markGeneratedTabletInsertionEventsParsingCompleted();
      close();

      // close() should be called before re-interrupting the thread
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }

      final String errorMsg =
          e instanceof InterruptedException
              ? String.format(
                  DataNodePipeMessages.INTERRUPTED_WHEN_WAITING_FOR_CLOSING_TSFILE,
                  resource.getTsFilePath())
              : String.format(
                  DataNodePipeMessages.PARSE_TSFILE_ERROR_BECAUSE,
                  resource.getTsFilePath(),
                  e.getMessage());
      if (e instanceof PipeRuntimeOutOfMemoryCriticalException) {
        PipeLogger.log(LOGGER::warn, errorMsg);
      } else {
        PipeLogger.log(LOGGER::warn, e, errorMsg);
      }
      throw new PipeException(errorMsg, e);
    }
  }

  private Iterable<TabletInsertionEvent> wrapGeneratedTabletInsertionEvents(
      final Iterable<TabletInsertionEvent> iterable) {
    return () -> {
      final Iterator<TabletInsertionEvent> iterator;
      try {
        iterator = iterable.iterator();
      } catch (final RuntimeException e) {
        markGeneratedTabletInsertionEventsParsingCompleted();
        throw e;
      }
      return new Iterator<TabletInsertionEvent>() {
        @Override
        public boolean hasNext() {
          try {
            final boolean hasNext = iterator.hasNext();
            if (!hasNext) {
              markGeneratedTabletInsertionEventsParsingCompleted();
            }
            return hasNext;
          } catch (final RuntimeException e) {
            markGeneratedTabletInsertionEventsParsingCompleted();
            throw e;
          }
        }

        @Override
        public TabletInsertionEvent next() {
          try {
            return iterator.next();
          } catch (final RuntimeException e) {
            markGeneratedTabletInsertionEventsParsingCompleted();
            throw e;
          }
        }

        @Override
        public void remove() {
          iterator.remove();
        }
      };
    };
  }

  private boolean reserveResource4Parsing(
      final PipeProcessorSubtaskExecutionGuard processorExecutionGuard,
      final long expectedParserStateGeneration)
      throws InterruptedException {
    // Register before enqueueing: memory may be released as soon as admission fails, before this
    // invocation yields or its worker enters the idle wait.
    tsFileParserMemoryReservationKey.setWakeUpCallback(
        processorExecutionGuard.getWorkerWakeUpCallback());
    if (!processorExecutionGuard.isEnabled()) {
      return waitForResourceEnough4Parsing(
          (long) ((1 + Math.random()) * 20 * 1000), expectedParserStateGeneration);
    }

    processorExecutionGuard.check();
    if (!isParserStateGenerationCurrent(expectedParserStateGeneration)) {
      return false;
    }
    final PipeMemoryManager memoryManager = PipeDataNodeResourceManager.memory();
    if (tryReserveTsFileParserMemory(memoryManager)) {
      try {
        processorExecutionGuard.check();
        if (isParserStateGenerationCurrent(expectedParserStateGeneration)) {
          return true;
        }
        releaseTsFileParserMemoryIfReserved();
        return false;
      } catch (final PipeProcessorSubtaskYieldException e) {
        releaseTsFileParserMemoryIfReserved();
        throw e;
      }
    }

    if (!processorExecutionGuard.isCurrentInvocationValid()) {
      cancelTsFileParserMemoryReservationIfPending();
      processorExecutionGuard.check();
    }
    if (!isParserStateGenerationCurrent(expectedParserStateGeneration)) {
      cancelTsFileParserMemoryReservationIfPending();
      return false;
    }
    processorExecutionGuard.yieldIfParserNotAdmitted();
    return false;
  }

  private boolean waitForResourceEnough4Parsing(
      final long timeoutMs, final long expectedParserStateGeneration) throws InterruptedException {
    final PipeMemoryManager memoryManager = PipeDataNodeResourceManager.memory();
    if (!isParserStateGenerationCurrent(expectedParserStateGeneration)) {
      return false;
    }
    if (tryReserveTsFileParserMemory(memoryManager)) {
      if (isParserStateGenerationCurrent(expectedParserStateGeneration)) {
        return true;
      }
      releaseTsFileParserMemoryIfReserved();
      return false;
    }

    final long startTime = System.currentTimeMillis();
    long lastRecordTime = startTime;

    while (!tryReserveTsFileParserMemory(memoryManager)) {
      if (!isParserStateGenerationCurrent(expectedParserStateGeneration)) {
        cancelTsFileParserMemoryReservationIfPending();
        return false;
      }
      final long currentTime = System.currentTimeMillis();
      final long elapsedRecordTimeInMs = currentTime - lastRecordTime;
      final long waitTimeInMs = currentTime - startTime;
      final double waitTimeSeconds = waitTimeInMs / 1000.0;
      if (elapsedRecordTimeInMs > 10_000) {
        LOGGER.info(
            DataNodePipeMessages.WAIT_FOR_MEMORY_ENOUGH_FOR_PARSING_FOR,
            resource != null ? resource.getTsFilePath() : "tsfile",
            waitTimeSeconds);
        lastRecordTime = currentTime;
      } else if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(
            DataNodePipeMessages.WAIT_FOR_MEMORY_ENOUGH_FOR_PARSING_FOR,
            resource != null ? resource.getTsFilePath() : "tsfile",
            waitTimeSeconds);
      }

      if (waitTimeInMs > timeoutMs) {
        // should contain 'TimeoutException' in exception message
        throw new PipeRuntimeOutOfMemoryCriticalException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_TIMEOUTEXCEPTION_WAITED_S_SECONDS_FOR_MEMORY_TO_PARSE_TSFILE_0E4EF8FD,
                waitTimeSeconds));
      }

      tsFileParserMemoryReservationKey.await(
          Math.max(
              1,
              Math.min(
                  timeoutMs - waitTimeInMs, 10_000 - Math.min(10_000, elapsedRecordTimeInMs))));
    }

    final long currentTime = System.currentTimeMillis();
    final double waitTimeSeconds = (currentTime - startTime) / 1000.0;
    LOGGER.info(
        DataNodePipeMessages.WAIT_FOR_MEMORY_ENOUGH_FOR_PARSING_FOR,
        resource != null ? resource.getTsFilePath() : "tsfile",
        waitTimeSeconds);
    if (isParserStateGenerationCurrent(expectedParserStateGeneration)) {
      return true;
    }
    releaseTsFileParserMemoryIfReserved();
    return false;
  }

  private boolean isParserStateGenerationCurrent(final long expectedParserStateGeneration) {
    synchronized (eventParser) {
      return expectedParserStateGeneration == parserStateGeneration;
    }
  }

  private boolean tryReserveTsFileParserMemory(final PipeMemoryManager memoryManager) {
    synchronized (isTsFileParserMemoryReserved) {
      if (isTsFileParserMemoryReserved.get()) {
        return true;
      }

      if (!memoryManager.tryReserveTsFileParserMemory(
          pipeName, creationTime, dataRegionId, tsFileParserMemoryReservationKey)) {
        return false;
      }

      isTsFileParserMemoryReserved.set(true);
      return true;
    }
  }

  private void releaseTsFileParserMemoryIfReserved() {
    synchronized (isTsFileParserMemoryReserved) {
      if (isTsFileParserMemoryReserved.compareAndSet(true, false)) {
        PipeDataNodeResourceManager.memory()
            .releaseTsFileParserMemory(
                pipeName, creationTime, dataRegionId, tsFileParserMemoryReservationKey);
      }
    }
  }

  public boolean isWaitingForTsFileParserMemory() {
    return tsFileParserMemoryReservationKey.isWaitingForSignal();
  }

  public void cancelTsFileParserMemoryReservationIfPending() {
    synchronized (isTsFileParserMemoryReserved) {
      if (!isTsFileParserMemoryReserved.get()) {
        PipeDataNodeResourceManager.memory()
            .cancelTsFileParserMemoryReservation(
                pipeName, creationTime, dataRegionId, tsFileParserMemoryReservationKey);
      }
    }
  }

  /** The method is used to prevent circular replication in IoTConsensusV2 */
  public boolean isGeneratedByIoTConsensusV2() {
    return isGeneratedByIoTConsensusV2;
  }

  public boolean isGeneratedByHistoricalExtractor() {
    return isGeneratedByHistoricalExtractor;
  }

  private TsFileInsertionEventParser initEventParser() {
    try {
      synchronized (eventParser) {
        final TsFileInsertionEventParser parser = eventParser.get();
        if (parser != null) {
          return parser;
        }

        final TsFileInsertionEventParser createdParser =
            new TsFileInsertionEventParserProvider(
                    pipeName,
                    creationTime,
                    tsFile,
                    treePattern,
                    tablePattern,
                    startTime,
                    endTime,
                    pipeTaskMeta,
                    // Do not parse privilege if it should not be parsed
                    // To avoid renaming of the tsFile database
                    shouldParse4Privilege
                        ? new UserEntity(Long.parseLong(userId), userName, cliHostname)
                        : null,
                    this,
                    tsFileParser)
                .provide(isWithMod);
        eventParser.set(createdParser);
        return createdParser;
      }
    } catch (final Exception e) {
      close();

      final String errorMsg =
          String.format(DataNodePipeMessages.READ_TSFILE_ERROR, tsFile.getPath());
      LOGGER.warn(errorMsg, e);
      throw new PipeException(errorMsg, e);
    }
  }

  public long count(final boolean skipReportOnCommit) throws Exception {
    if (shouldParseTime()) {
      try {
        consumeTabletInsertionEventsWithRetry(
            event -> {
              parsedPointCountForCount.addAndGet(event.count());
              if (skipReportOnCommit) {
                event.skipReportOnCommit();
              }
            },
            "PipeTsFileInsertionEvent::count");
        return parsedPointCountForCount.getAndSet(0);
      } finally {
        if (isTsFileParsingCompleted.get()) {
          close();
        }
      }
    }

    try (final TsFileInsertionPointCounter counter =
        new TsFileInsertionPointCounter(tsFile, treePattern)) {
      return counter.count();
    }
  }

  /** Release the resource of {@link TsFileInsertionEventParser}. */
  @Override
  public void close() {
    // Every cleanup step is best effort and independent.  A parser/reader close failure must not
    // strand its reservation or the pending tablet event.
    final PipeRawTabletInsertionEvent detachedPendingEvent;
    final boolean pendingEventIsBeingConsumed;
    final TsFileInsertionEventParser parserToClose;
    synchronized (eventParser) {
      ++parserStateGeneration;
      tabletInsertionEventIterator.set(null);
      detachedPendingEvent = pendingTabletInsertionEvent.getAndSet(null);
      parsedTabletInsertionEventCount.set(0);
      parsedPointCountForCount.set(0);
      isTsFileParsingCompleted.set(false);

      parserToClose = eventParser.getAndSet(null);
      pendingEventIsBeingConsumed =
          detachedPendingEvent != null
              && detachedPendingEvent == consumingPendingTabletInsertionEvent;
      if (pendingEventIsBeingConsumed) {
        // The consumer owns this tablet until its callback returns. It must not observe a released
        // tablet merely because another thread closed the source event.
        pendingTabletReleaseDeferred = true;
      }
    }

    // Invalidate old invocations before cancelling: an invocation that passed its generation
    // check can enqueue while close waits for eventParser. It must either be removed here or
    // observe the new generation and cancel its own request.
    try {
      cancelTsFileParserMemoryReservationIfPending();
    } catch (final Exception e) {
      LOGGER.warn(DataNodePipeMessages.DECREASE_REFERENCE_COUNT_FOR_TSFILE_ERROR, tsFile, e);
    }

    if (detachedPendingEvent != null && !pendingEventIsBeingConsumed) {
      try {
        releaseParsedTabletEvent(detachedPendingEvent);
      } catch (final Exception e) {
        LOGGER.warn(DataNodePipeMessages.DECREASE_REFERENCE_COUNT_FOR_TSFILE_ERROR, tsFile, e);
      }
    }

    if (parserToClose != null) {
      try {
        parserToClose.close();
      } catch (final Exception e) {
        LOGGER.warn(DataNodePipeMessages.DECREASE_REFERENCE_COUNT_FOR_TSFILE_ERROR, tsFile, e);
      }
    }

    try {
      releaseTsFileParserMemoryIfReserved();
    } catch (final Exception e) {
      LOGGER.warn(DataNodePipeMessages.DECREASE_REFERENCE_COUNT_FOR_TSFILE_ERROR, tsFile, e);
    }

    try {
      eventMemoryBlock.close();
    } catch (final Exception e) {
      LOGGER.warn(DataNodePipeMessages.DECREASE_REFERENCE_COUNT_FOR_TSFILE_ERROR, tsFile, e);
    }
  }

  @Override
  public PipeMemoryBlock getEventMemoryBlock() {
    return eventMemoryBlock;
  }

  /////////////////////////// Object ///////////////////////////

  @Override
  public String toString() {
    return String.format(
            "PipeTsFileInsertionEvent{resource=%s, tsFile=%s, isLoaded=%s, isGeneratedByPipe=%s, isClosed=%s, eventParser=%s}",
            resource, tsFile, isLoaded, isGeneratedByPipe, isClosed.get(), eventParser)
        + " - "
        + super.toString();
  }

  @Override
  public String coreReportMessage() {
    return String.format(
            "PipeTsFileInsertionEvent{resource=%s, tsFile=%s, isLoaded=%s, isGeneratedByPipe=%s}",
            resource, tsFile, isLoaded, isGeneratedByPipe)
        + " - "
        + super.coreReportMessage();
  }

  /////////////////////////// ReferenceTrackableEvent ///////////////////////////

  @Override
  public void trackResource() {
    PipeDataNodeResourceManager.ref().trackPipeEventResource(this, eventResourceBuilder());
  }

  @Override
  public PipeEventResource eventResourceBuilder() {
    return new PipeTsFileInsertionEventResource(
        this.isReleased,
        this.referenceCount,
        this.pipeName,
        this.creationTime,
        this.dataRegionId,
        this.tsFile,
        this.isWithMod,
        this.modFile,
        this.sharedModFile,
        this.eventParser,
        this.isTsFileParserMemoryReserved,
        this.tsFileParserMemoryReservationKey,
        this.eventMemoryBlock);
  }

  private static class PipeTsFileInsertionEventResource extends PipeEventResource {

    private final File tsFile;
    private final boolean isWithMod;
    private final File modFile;
    private final File sharedModFile; // unused now
    private final AtomicReference<TsFileInsertionEventParser> eventParser;
    private final String pipeName;
    private final long creationTime;
    private final String dataRegionId;
    private final AtomicBoolean isTsFileParserMemoryReserved;
    private final TsFileParserMemoryReservation tsFileParserMemoryReservationKey;
    private final PipeMemoryBlock eventMemoryBlock;

    private PipeTsFileInsertionEventResource(
        final AtomicBoolean isReleased,
        final AtomicInteger referenceCount,
        final String pipeName,
        final long creationTime,
        final String dataRegionId,
        final File tsFile,
        final boolean isWithMod,
        final File modFile,
        final File sharedModFile,
        final AtomicReference<TsFileInsertionEventParser> eventParser,
        final AtomicBoolean isTsFileParserMemoryReserved,
        final TsFileParserMemoryReservation tsFileParserMemoryReservationKey,
        final PipeMemoryBlock eventMemoryBlock) {
      super(isReleased, referenceCount);
      this.pipeName = pipeName;
      this.creationTime = creationTime;
      this.dataRegionId = dataRegionId;
      this.tsFile = tsFile;
      this.isWithMod = isWithMod;
      this.modFile = modFile;
      this.sharedModFile = sharedModFile;
      this.eventParser = eventParser;
      this.isTsFileParserMemoryReserved = isTsFileParserMemoryReserved;
      this.tsFileParserMemoryReservationKey = tsFileParserMemoryReservationKey;
      this.eventMemoryBlock = eventMemoryBlock;
    }

    @Override
    protected void finalizeResource() {
      try {
        PipeDataNodeResourceManager.memory()
            .cancelTsFileParserMemoryReservation(
                pipeName, creationTime, dataRegionId, tsFileParserMemoryReservationKey);
      } catch (final Exception e) {
        LOGGER.warn(DataNodePipeMessages.DECREASE_REFERENCE_COUNT_FOR_TSFILE_ERROR, tsFile, e);
      }

      final String pipeTsFileResourcePipeName =
          PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, creationTime);
      try {
        PipeDataNodeResourceManager.tsfile()
            .decreaseFileReference(tsFile, pipeTsFileResourcePipeName);
      } catch (final Exception e) {
        LOGGER.warn(DataNodePipeMessages.DECREASE_REFERENCE_COUNT_FOR_TSFILE_ERROR, tsFile, e);
      }
      if (isWithMod) {
        try {
          PipeDataNodeResourceManager.tsfile()
              .decreaseFileReference(modFile, pipeTsFileResourcePipeName);
        } catch (final Exception e) {
          LOGGER.warn(DataNodePipeMessages.DECREASE_REFERENCE_COUNT_FOR_TSFILE_ERROR, modFile, e);
        }
      }

      synchronized (eventParser) {
        final TsFileInsertionEventParser parser = eventParser.get();
        if (parser != null) {
          try {
            parser.close();
            eventParser.compareAndSet(parser, null);
          } catch (final Exception e) {
            LOGGER.warn(DataNodePipeMessages.DECREASE_REFERENCE_COUNT_FOR_TSFILE_ERROR, tsFile, e);
          }
        }
      }
      try {
        synchronized (isTsFileParserMemoryReserved) {
          if (isTsFileParserMemoryReserved.compareAndSet(true, false)) {
            PipeDataNodeResourceManager.memory()
                .releaseTsFileParserMemory(
                    pipeName, creationTime, dataRegionId, tsFileParserMemoryReservationKey);
          }
        }
      } catch (final Exception e) {
        LOGGER.warn(DataNodePipeMessages.DECREASE_REFERENCE_COUNT_FOR_TSFILE_ERROR, tsFile, e);
      }
      try {
        eventMemoryBlock.close();
      } catch (final Exception e) {
        LOGGER.warn(DataNodePipeMessages.DECREASE_REFERENCE_COUNT_FOR_TSFILE_ERROR, tsFile, e);
      }
    }
  }
}
