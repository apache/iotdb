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

package org.apache.iotdb.db.pipe.source.dataregion.realtime;

import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeNonCriticalException;
import org.apache.iotdb.commons.pipe.agent.task.connection.UnboundedBlockingPendingQueue;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.plugin.env.PipeTaskSourceRuntimeEnvironment;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TablePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TreePattern;
import org.apache.iotdb.commons.pipe.event.EnrichedEvent;
import org.apache.iotdb.commons.pipe.event.ProgressReportEvent;
import org.apache.iotdb.commons.queryengine.utils.DateTimeUtils;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.commons.utils.TimePartitionUtils;
import org.apache.iotdb.consensus.pipe.IoTConsensusV2;
import org.apache.iotdb.db.consensus.DataRegionConsensusImpl;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.consensus.ReplicateProgressDataNodeManager;
import org.apache.iotdb.db.pipe.event.common.PipeInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.deletion.PipeDeleteDataNodeEvent;
import org.apache.iotdb.db.pipe.event.common.heartbeat.PipeHeartbeatEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.event.realtime.PipeRealtimeEvent;
import org.apache.iotdb.db.pipe.metric.overview.PipeDataNodeSinglePipeMetrics;
import org.apache.iotdb.db.pipe.metric.source.PipeDataRegionEventCounter;
import org.apache.iotdb.db.pipe.processor.iotconsensusv2.IoTConsensusV2Processor;
import org.apache.iotdb.db.pipe.source.dataregion.DataRegionListeningFilter;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.assigner.PipeTsFileEpochProgressIndexAndFlushManager;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.epoch.TsFileEpoch;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.listener.PipeInsertionDataNodeListener;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.listener.PipeTimePartitionListener;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.common.MergeReaderPriority;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.pipe.api.PipeExtractor;
import org.apache.iotdb.pipe.api.customizer.configuration.PipeExtractorRuntimeConfiguration;
import org.apache.iotdb.pipe.api.customizer.configuration.PipeRuntimeEnvironment;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.exception.PipeParameterNotValidException;

import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_END_TIME_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_LOOSE_RANGE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODS_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODS_ENABLE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODS_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODS_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_REALTIME_LOOSE_RANGE_ALL_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_REALTIME_LOOSE_RANGE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_REALTIME_LOOSE_RANGE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_REALTIME_LOOSE_RANGE_PATH_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_REALTIME_LOOSE_RANGE_TIME_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_START_TIME_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_TSFILE_PARSER_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_TSFILE_PARSER_PRE_ALLOCATED_MEMORY_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_END_TIME_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_LOOSE_RANGE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_MODS_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_MODS_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_REALTIME_LOOSE_RANGE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_START_TIME_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_TSFILE_PARSER_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_TSFILE_PARSER_PRE_ALLOCATED_MEMORY_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.TSFILE_PARSER_PRE_ALLOCATED_MEMORY_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.source.IoTDBSource.getSkipIfNoPrivileges;
import static org.apache.ratis.thirdparty.com.google.common.base.MoreObjects.toStringHelper;

public abstract class PipeRealtimeDataRegionSource implements PipeExtractor {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeRealtimeDataRegionSource.class);
  private static final AtomicLong SOURCE_ID_GENERATOR = new AtomicLong(0);

  protected String pipeName;
  protected long creationTime;
  protected int dataRegionId = -1;
  protected PipeTaskMeta pipeTaskMeta;
  // A lifecycle identity for this source instance, also attached to its events for attribution.
  private final long sourceId = SOURCE_ID_GENERATOR.incrementAndGet();
  private final AtomicLong completionStateVersion = new AtomicLong(0);

  protected boolean shouldExtractInsertion;
  protected boolean shouldExtractDeletion;

  protected TreePattern treePattern;
  protected TablePattern dataTablePattern;
  private boolean isDbNameCoveredByPattern = false;

  protected long realtimeDataExtractionStartTime = Long.MIN_VALUE; // Event time
  protected long realtimeDataExtractionEndTime = Long.MAX_VALUE; // Event time

  private boolean disableCheckingDataRegionTimePartitionCovering = false;
  private long startTimePartitionIdLowerBound; // calculated by realtimeDataExtractionStartTime
  private long endTimePartitionIdUpperBound; // calculated by realtimeDataExtractionEndTime

  // This variable is used to record the upper and lower bounds that the time partition ID
  // corresponding to this data region has ever reached. It may be updated by
  // PipeTimePartitionListener.
  private final AtomicReference<Pair<Long, Long>> dataRegionTimePartitionIdBound =
      new AtomicReference<>();

  protected boolean isForwardingPipeRequests;

  private boolean shouldTransferModFile; // Whether to transfer mods
  private String tsFileParser;
  // The parser memory of this pipe that is pre-allocated instead of grown column by column,
  // configured with source.tsfile.parser.pre-allocated-memory
  private long tsFileParserPreAllocatedMemorySizeInBytes;

  private boolean sloppyTimeRange; // true to disable time range filter after extraction
  private boolean sloppyPattern; // true to disable pattern filter after extraction

  private AtomicLong extractEpochSize = new AtomicLong();

  // This queue is used to store pending events extracted by the method extract(). The method
  // supply() will poll events from this queue and send them to the next pipe plugin.
  protected final UnboundedBlockingPendingQueue<Event> pendingQueue =
      new UnboundedBlockingPendingQueue<>(new PipeDataRegionEventCounter());

  protected final AtomicBoolean isClosed = new AtomicBoolean(false);

  protected String pipeID;
  private String taskID;
  private String tsFileDedupScopeID;
  protected long userId;
  protected String userName;
  protected String cliHostname;
  protected boolean skipIfNoPrivileges = true;

  protected PipeRealtimeDataRegionSource() {
    // Do nothing
  }

  @Override
  public void validate(final PipeParameterValidator validator) throws Exception {
    final PipeParameters parameters = validator.getParameters();

    try {
      realtimeDataExtractionStartTime =
          parameters.hasAnyAttributes(SOURCE_START_TIME_KEY, EXTRACTOR_START_TIME_KEY)
              ? DateTimeUtils.convertTimestampOrDatetimeStrToLongWithDefaultZone(
                  parameters.getStringByKeys(SOURCE_START_TIME_KEY, EXTRACTOR_START_TIME_KEY))
              : Long.MIN_VALUE;
      realtimeDataExtractionEndTime =
          parameters.hasAnyAttributes(SOURCE_END_TIME_KEY, EXTRACTOR_END_TIME_KEY)
              ? DateTimeUtils.convertTimestampOrDatetimeStrToLongWithDefaultZone(
                  parameters.getStringByKeys(SOURCE_END_TIME_KEY, EXTRACTOR_END_TIME_KEY))
              : Long.MAX_VALUE;
      if (realtimeDataExtractionStartTime > realtimeDataExtractionEndTime) {
        throw new PipeParameterNotValidException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_S_S_S_SHOULD_BE_LESS_THAN_OR_EQUAL_TO_S_S_S_0B9726E1,
                SOURCE_START_TIME_KEY,
                EXTRACTOR_START_TIME_KEY,
                realtimeDataExtractionStartTime,
                SOURCE_END_TIME_KEY,
                EXTRACTOR_END_TIME_KEY,
                realtimeDataExtractionEndTime));
      }
    } catch (final PipeParameterNotValidException e) {
      throw e;
    } catch (final Exception e) {
      // compatible with the current validation framework
      throw new PipeParameterNotValidException(e.getMessage());
    }

    final String extractorRealtimeLooseRangeValue =
        parameters
            .getStringOrDefault(
                Arrays.asList(
                    EXTRACTOR_REALTIME_LOOSE_RANGE_KEY,
                    SOURCE_REALTIME_LOOSE_RANGE_KEY,
                    EXTRACTOR_LOOSE_RANGE_KEY,
                    SOURCE_LOOSE_RANGE_KEY),
                EXTRACTOR_REALTIME_LOOSE_RANGE_DEFAULT_VALUE)
            .trim();
    if (EXTRACTOR_REALTIME_LOOSE_RANGE_ALL_VALUE.equalsIgnoreCase(extractorRealtimeLooseRangeValue)
        || Boolean.parseBoolean(extractorRealtimeLooseRangeValue)) {
      sloppyTimeRange = true;
      sloppyPattern = true;
    } else if (Boolean.FALSE.toString().equalsIgnoreCase(extractorRealtimeLooseRangeValue)) {
      sloppyTimeRange = false;
      sloppyPattern = false;
    } else {
      final Set<String> sloppyOptionSet =
          Arrays.stream(extractorRealtimeLooseRangeValue.split(","))
              .map(String::trim)
              .filter(s -> !s.isEmpty())
              .map(String::toLowerCase)
              .collect(Collectors.toSet());
      sloppyTimeRange = sloppyOptionSet.remove(EXTRACTOR_REALTIME_LOOSE_RANGE_TIME_VALUE);
      sloppyPattern = sloppyOptionSet.remove(EXTRACTOR_REALTIME_LOOSE_RANGE_PATH_VALUE);
      if (!sloppyOptionSet.isEmpty()) {
        throw new PipeParameterNotValidException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_PARAMETERS_IN_SET_S_ARE_NOT_ALLOWED_IN_REALTIME_LOOSE_RANGE_BACD2475,
                sloppyOptionSet));
      }
    }
  }

  @Override
  public void customize(
      final PipeParameters parameters, final PipeExtractorRuntimeConfiguration configuration)
      throws Exception {
    final PipeRuntimeEnvironment environment = configuration.getRuntimeEnvironment();

    final Pair<Boolean, Boolean> insertionDeletionListeningOptionPair =
        DataRegionListeningFilter.parseInsertionDeletionListeningOptionPair(parameters);
    shouldExtractInsertion = insertionDeletionListeningOptionPair.getLeft();
    shouldExtractDeletion = insertionDeletionListeningOptionPair.getRight();

    pipeName = environment.getPipeName();
    dataRegionId = environment.getRegionId();
    if (environment instanceof PipeTaskSourceRuntimeEnvironment) {
      pipeTaskMeta = ((PipeTaskSourceRuntimeEnvironment) environment).getPipeTaskMeta();
    }

    // Metrics related to TsFileEpoch are managed in PipeExtractorMetrics. These metrics are
    // indexed by the taskID of IoTDBDataRegionExtractor. To avoid PipeRealtimeDataRegionExtractor
    // holding a reference to IoTDBDataRegionExtractor, the taskID should be constructed to
    // match that of IoTDBDataRegionExtractor.
    creationTime = environment.getCreationTime();
    pipeID = pipeName + "_" + creationTime;
    taskID = pipeName + "_" + dataRegionId + "_" + creationTime;
    tsFileDedupScopeID = taskID + "_" + Integer.toHexString(System.identityHashCode(environment));

    treePattern = TreePattern.parsePipePatternFromSourceParameters(parameters);
    dataTablePattern = TablePattern.parsePipePatternFromSourceParameters(parameters);
    tsFileParser =
        parameters.getStringByKeys(EXTRACTOR_TSFILE_PARSER_KEY, SOURCE_TSFILE_PARSER_KEY);
    tsFileParserPreAllocatedMemorySizeInBytes =
        Math.max(
            0,
            parameters.getLongOrDefault(
                Arrays.asList(
                    EXTRACTOR_TSFILE_PARSER_PRE_ALLOCATED_MEMORY_KEY,
                    SOURCE_TSFILE_PARSER_PRE_ALLOCATED_MEMORY_KEY),
                TSFILE_PARSER_PRE_ALLOCATED_MEMORY_DEFAULT_VALUE));

    final DataRegion dataRegion =
        StorageEngine.getInstance().getDataRegion(new DataRegionId(environment.getRegionId()));
    if (dataRegion != null) {
      final String databaseName = dataRegion.getDatabaseName();
      if (databaseName != null) {
        if (PathUtils.isTableModelDatabase(databaseName)) {
          isDbNameCoveredByPattern = dataTablePattern.coversDb(databaseName);
        } else {
          isDbNameCoveredByPattern = treePattern.coversDb(databaseName);
        }
      }
    }

    startTimePartitionIdLowerBound =
        TimePartitionUtils.isTimePartitionStartTime(realtimeDataExtractionStartTime)
            ? TimePartitionUtils.getTimePartitionId(realtimeDataExtractionStartTime)
            : TimePartitionUtils.getTimePartitionId(realtimeDataExtractionStartTime) + 1;
    endTimePartitionIdUpperBound =
        TimePartitionUtils.isTimePartitionStartTime(realtimeDataExtractionEndTime)
            ? TimePartitionUtils.getTimePartitionId(realtimeDataExtractionEndTime)
            : TimePartitionUtils.getTimePartitionId(realtimeDataExtractionEndTime) - 1;

    final boolean isDoubleLiving = PipeSourceConstant.isDoubleLiving(parameters);
    if (isDoubleLiving) {
      isForwardingPipeRequests = false;
    } else {
      isForwardingPipeRequests =
          parameters.getBooleanOrDefault(
              PipeSourceConstant.FORWARDING_PIPE_REQUESTS_KEYS,
              PipeSourceConstant.EXTRACTOR_FORWARDING_PIPE_REQUESTS_DEFAULT_VALUE);
    }

    if (parameters.hasAnyAttributes(EXTRACTOR_MODS_KEY, SOURCE_MODS_KEY)) {
      shouldTransferModFile =
          parameters.getBooleanOrDefault(
              Arrays.asList(EXTRACTOR_MODS_KEY, SOURCE_MODS_KEY),
              EXTRACTOR_MODS_DEFAULT_VALUE || shouldExtractDeletion);
    } else {
      shouldTransferModFile =
          parameters.getBooleanOrDefault(
              Arrays.asList(SOURCE_MODS_ENABLE_KEY, EXTRACTOR_MODS_ENABLE_KEY),
              EXTRACTOR_MODS_ENABLE_DEFAULT_VALUE || shouldExtractDeletion);
    }

    userId =
        parameters.getLongOrDefault(
            Arrays.asList(
                PipeSourceConstant.EXTRACTOR_IOTDB_USER_ID,
                PipeSourceConstant.SOURCE_IOTDB_USER_ID),
            -1);

    userName =
        parameters.getStringByKeys(
            PipeSourceConstant.EXTRACTOR_IOTDB_USER_KEY,
            PipeSourceConstant.SOURCE_IOTDB_USER_KEY,
            PipeSourceConstant.EXTRACTOR_IOTDB_USERNAME_KEY,
            PipeSourceConstant.SOURCE_IOTDB_USERNAME_KEY);

    cliHostname =
        parameters.getStringByKeys(
            PipeSourceConstant.EXTRACTOR_IOTDB_CLI_HOSTNAME,
            PipeSourceConstant.SOURCE_IOTDB_CLI_HOSTNAME);

    skipIfNoPrivileges = getSkipIfNoPrivileges(parameters);

    if (LOGGER.isInfoEnabled()) {
      LOGGER.info(
          DataNodePipeMessages.PIPE_REALTIME_DATA_REGION_SOURCE_IS_INITIALIZED,
          pipeName,
          dataRegionId,
          parameters);
    }
  }

  @Override
  public void start() throws Exception {
    PipeTimePartitionListener.getInstance().startListen(dataRegionId, this);
    PipeInsertionDataNodeListener.getInstance().startListenAndAssign(dataRegionId, this);
  }

  @Override
  public void close() throws Exception {
    if (dataRegionId >= 0) {
      PipeInsertionDataNodeListener.getInstance().stopListenAndAssign(dataRegionId, this);
      PipeTimePartitionListener.getInstance().stopListen(dataRegionId, this);
      PipeTsFileEpochProgressIndexAndFlushManager.getInstance()
          .clearProgressIndex(dataRegionId, tsFileDedupScopeID);
    }

    synchronized (isClosed) {
      clearPendingQueue();
      isClosed.set(true);
    }
  }

  private void clearPendingQueue() {
    final List<Event> eventsToDrop = new ArrayList<>(pendingQueue.size());

    // processor stage is closed later than extractor stage, {@link supply()} may be called after
    // processor stage is closed. To avoid concurrent issues, we should clear the pending queue
    // before clearing all the reference count of the events in the pending queue.
    pendingQueue.forEach(eventsToDrop::add);
    pendingQueue.clear();

    eventsToDrop.forEach(
        event -> {
          if (event instanceof EnrichedEvent) {
            ((EnrichedEvent) event)
                .clearReferenceCount(PipeRealtimeDataRegionSource.class.getName());
          }
        });
  }

  /**
   * @param event the {@link Event} from the {@link StorageEngine}
   */
  public final void extract(final PipeRealtimeEvent event) {
    // The progress report event shall be directly extracted
    if (event.getEvent() instanceof ProgressReportEvent) {
      extractProgressReportEvent(event);
      return;
    }

    if (isDbNameCoveredByPattern) {
      event.skipParsingPattern();
    }

    if (!disableCheckingDataRegionTimePartitionCovering
        && Objects.nonNull(dataRegionTimePartitionIdBound.get())) {
      if (isDataRegionTimePartitionCoveredByTimeRange()) {
        event.skipParsingTime();
      } else {
        // Since we only record the upper and lower bounds that time partition has ever reached, if
        // the time partition cannot be covered by the time range during query, it will not be
        // possible later.
        disableCheckingDataRegionTimePartitionCovering = true;
      }
    }

    // 1. Check if time parsing is necessary. If not, it means that the timestamps of the data
    // contained in this event are definitely within the time range [start time, end time].
    // 2. Check if the event's data timestamps may intersect with the time range. If not, it means
    // that the data timestamps of this event are definitely not within the time range.
    // 3. Check if pattern parsing is necessary. If not, it means that the paths of the data
    // contained in this event are definitely covered by the pattern.
    // 4. Check if the event's data paths may intersect with the pattern. If not, it means that the
    // data of this event is definitely not overlapped with the pattern.
    if ((!event.shouldParseTime() || event.getEvent().mayEventTimeOverlappedWithTimeRange())
        && (!event.shouldParsePattern() || event.getEvent().mayEventPathsOverlappedWithPattern())) {
      if (sloppyTimeRange) {
        // only skip parsing time for events whose data timestamps may intersect with the time range
        event.skipParsingTime();
      }
      if (sloppyPattern) {
        // only skip parsing pattern for events whose data paths may intersect with the pattern
        event.skipParsingPattern();
      }

      doExtract(event);
    } else {
      event.decreaseReferenceCount(PipeRealtimeDataRegionSource.class.getName(), false);
    }

    synchronized (isClosed) {
      if (isClosed.get()) {
        clearPendingQueue();
      }
    }
  }

  protected abstract void doExtract(final PipeRealtimeEvent event);

  protected static int compareTsFileEpochsByQueryPriority(
      final TsFileEpoch epoch1, final TsFileEpoch epoch2) {
    final TsFileResource resource1 = epoch1.getResource();
    final TsFileResource resource2 = epoch2.getResource();

    final int queryPriorityComparison =
        new MergeReaderPriority(
                resource1.getTsFileID().getTimestamp(),
                resource1.getVersion(),
                0,
                resource1.isSeq())
            .compareTo(
                new MergeReaderPriority(
                    resource2.getTsFileID().getTimestamp(),
                    resource2.getVersion(),
                    0,
                    resource2.isSeq()));
    if (queryPriorityComparison != 0) {
      return queryPriorityComparison;
    }

    // Equal query priority does not imply the same file: this file-level comparison omits
    // compaction versions and directories, and fixes the chunk offset at zero. Use deterministic
    // tie-breakers for distinct files with the same seq/unseq flag, version and timestamp.
    final int compactionVersionComparison =
        Long.compare(
            resource1.getTsFileID().compactionVersion, resource2.getTsFileID().compactionVersion);
    return compactionVersionComparison != 0
        ? compactionVersionComparison
        : resource1.getTsFilePath().compareTo(resource2.getTsFilePath());
  }

  protected void extractHeartbeat(final PipeRealtimeEvent event) {
    // Record the pending queue size before trying to put heartbeatEvent into queue
    final PipeHeartbeatEvent heartbeatEvent = (PipeHeartbeatEvent) event.getEvent();
    heartbeatEvent.recordExtractorQueueSize(pendingQueue);

    final Event lastEvent = pendingQueue.peekLast();
    if (!heartbeatEvent.isCompletionBarrier()
        && lastEvent instanceof PipeRealtimeEvent
        && ((PipeRealtimeEvent) lastEvent).getEvent() instanceof PipeHeartbeatEvent
        && !((PipeHeartbeatEvent) ((PipeRealtimeEvent) lastEvent).getEvent()).isCompletionBarrier()
        && (((PipeHeartbeatEvent) ((PipeRealtimeEvent) lastEvent).getEvent()).isShouldPrintMessage()
            || !heartbeatEvent.isShouldPrintMessage())) {
      // If the last event in the pending queue is a heartbeat event, we should not extract any more
      // heartbeat events to avoid OOM when the pipe is stopped.
      // Besides, the printable event has higher priority to stay in queue to enable metrics report.
      event.decreaseReferenceCount(PipeRealtimeDataRegionSource.class.getName(), false);
      return;
    }

    pendingQueue.offer(event);
  }

  protected void extractProgressReportEvent(final PipeRealtimeEvent event) {
    // Remove any heartbeat events in front of this event to avoid OOM
    // Since the batch and retry queue no longer need the heartbeat event to trigger
    // And the progress report event can trigger the processor calculation because it's not reported
    // yet
    while (true) {
      final PipeRealtimeEvent lastEvent = ((PipeRealtimeEvent) pendingQueue.peekLast());
      if (lastEvent == null
          || !(lastEvent.getEvent() instanceof PipeHeartbeatEvent)
          || ((PipeHeartbeatEvent) lastEvent.getEvent()).isCompletionBarrier()) {
        break;
      }
      final PipeRealtimeEvent droppedEvent = (PipeRealtimeEvent) pendingQueue.pollLast();
      if (droppedEvent != null) {
        droppedEvent.decreaseReferenceCount(PipeRealtimeDataRegionSource.class.getName(), false);
      }
    }
    final Event last = pendingQueue.peekLast();
    if (last instanceof PipeRealtimeEvent
        && ((PipeRealtimeEvent) last).getEvent() instanceof ProgressReportEvent) {
      final ProgressReportEvent oldEvent =
          (ProgressReportEvent) ((PipeRealtimeEvent) last).getEvent();
      // Supply takes the same monitor in increaseReferenceCount after polling. Never change a
      // report after the source has checked its progress against the pending files.
      synchronized (oldEvent) {
        if (pendingQueue.peekLast() == last) {
          oldEvent.bindProgressIndex(
              oldEvent
                  .getProgressIndex()
                  .updateToMinimumEqualOrIsAfterProgressIndex(event.getProgressIndex()));
          event.decreaseReferenceCount(PipeRealtimeDataRegionSource.class.getName(), false);
          return;
        }
      }
    }
    pendingQueue.offer(event);
  }

  protected void maySkipIndex4Event(final PipeRealtimeEvent event) {
    if (event.getEvent() instanceof PipeInsertionEvent
        || event.getEvent() instanceof PipeDeleteDataNodeEvent
        || event.getEvent() instanceof ProgressReportEvent) {
      maySkipProgressIndexForRealtimeEvent(event);
    }
  }

  protected Event assignReplicateIndexIfNeeded(
      final PipeRealtimeEvent realtimeEvent, final Event suppliedEvent) {
    if (!(suppliedEvent instanceof EnrichedEvent) || !shouldAssignReplicateIndex(suppliedEvent)) {
      return suppliedEvent;
    }

    final EnrichedEvent enrichedEvent = (EnrichedEvent) suppliedEvent;
    if (enrichedEvent.getReplicateIndexForIoTV2() != EnrichedEvent.NO_COMMIT_ID) {
      return suppliedEvent;
    }

    enrichedEvent.setReplicateIndexForIoTV2(assignReplicateIndexForRealtimeEvent());
    LOGGER.debug(
        DataNodePipeMessages.SET_FOR_REALTIME_EVENT,
        pipeName,
        enrichedEvent.getReplicateIndexForIoTV2(),
        realtimeEvent.coreReportMessage());
    return suppliedEvent;
  }

  protected boolean shouldAssignReplicateIndex(final Event suppliedEvent) {
    return !(suppliedEvent instanceof ProgressReportEvent)
        && DataRegionConsensusImpl.getInstance() instanceof IoTConsensusV2
        && IoTConsensusV2Processor.isShouldReplicate((EnrichedEvent) suppliedEvent);
  }

  protected long assignReplicateIndexForRealtimeEvent() {
    return ReplicateProgressDataNodeManager.assignReplicateIndexForIoTV2(pipeName);
  }

  protected Event supplyHeartbeat(final PipeRealtimeEvent event) {
    if (event.increaseReferenceCount(PipeRealtimeDataRegionSource.class.getName())) {
      return event.getEvent();
    } else {
      // This would not happen, but just in case.
      LOGGER.error(
          DataNodePipeMessages.HEARTBEAT_EVENT_CAN_NOT_BE_SUPPLIED_BECAUSE, event.getEvent());

      // Do not report exception since the PipeHeartbeatEvent doesn't affect
      // the correction of pipe progress.

      return null;
    }
  }

  protected Event supplyDirectly(final PipeRealtimeEvent event) {
    if (event.increaseReferenceCount(PipeRealtimeDataRegionSource.class.getName())) {
      return event.getEvent();
    } else {
      // If the event's reference count can not be increased, it means the data represented by
      // this event is not reliable anymore. the data has been lost. we simply discard this
      // event and report the exception to PipeRuntimeAgent.
      final String errorMessage =
          String.format(
              DataNodePipeMessages.EVENT_CAN_NOT_BE_SUPPLIED_BECAUSE_DATA_IS_LOST,
              event.getEvent());
      LOGGER.error(errorMessage);
      markDataRegionCompletionInvalid();
      PipeDataNodeAgent.runtime()
          .report(pipeTaskMeta, new PipeRuntimeNonCriticalException(errorMessage));
      return null;
    }
  }

  public final String getPipeName() {
    return pipeName;
  }

  public final long getCreationTime() {
    return creationTime;
  }

  public final PipeTaskMeta getPipeTaskMeta() {
    return pipeTaskMeta;
  }

  public final boolean shouldExtractInsertion() {
    return shouldExtractInsertion;
  }

  public final boolean shouldExtractDeletion() {
    return shouldExtractDeletion;
  }

  public final TreePattern getTreePattern() {
    return treePattern;
  }

  public final TablePattern getDataTablePattern() {
    return dataTablePattern;
  }

  public long getUserId() {
    return userId;
  }

  public String getUserName() {
    return userName;
  }

  public String getCliHostname() {
    return cliHostname;
  }

  public boolean isSkipIfNoPrivileges() {
    return skipIfNoPrivileges;
  }

  public final int getDataRegionId() {
    return dataRegionId;
  }

  public final long getSourceId() {
    return sourceId;
  }

  public final long getCompletionStateVersion() {
    return completionStateVersion.get();
  }

  protected final void markCompletionStateChanged() {
    completionStateVersion.incrementAndGet();
  }

  protected final void markDataRegionCompletionInvalid() {
    PipeDataNodeSinglePipeMetrics.getInstance()
        .markDataRegionCompletionInvalid(
            pipeName, creationTime, dataRegionId, pipeTaskMeta, sourceId);
  }

  /** Whether this source is waiting for a TsFile to recover discarded tablet events. */
  public boolean isTsFileEpochDegraded() {
    return false;
  }

  public final long getRealtimeDataExtractionStartTime() {
    return realtimeDataExtractionStartTime;
  }

  public final long getRealtimeDataExtractionEndTime() {
    return realtimeDataExtractionEndTime;
  }

  public void setDataRegionTimePartitionIdBound(final Pair<Long, Long> timePartitionIdBound) {
    LOGGER.info(
        DataNodePipeMessages
            .PIPEREALTIMEDATAREGIONEXTRACTOR_OBSERVED_DATA_REGION_TIME_PARTITION_GROWT,
        taskID,
        dataRegionId,
        timePartitionIdBound);
    dataRegionTimePartitionIdBound.set(timePartitionIdBound);
  }

  private boolean isDataRegionTimePartitionCoveredByTimeRange() {
    final Pair<Long, Long> timePartitionIdBound = dataRegionTimePartitionIdBound.get();
    return startTimePartitionIdLowerBound <= timePartitionIdBound.left
        && timePartitionIdBound.right <= endTimePartitionIdUpperBound;
  }

  public final boolean isForwardingPipeRequests() {
    return isForwardingPipeRequests;
  }

  public abstract boolean isNeedListenToTsFile();

  public abstract boolean isNeedListenToInsertNode();

  public final boolean isShouldTransferModFile() {
    return shouldTransferModFile;
  }

  public final String getTsFileParser() {
    return tsFileParser;
  }

  public final long getTsFileParserPreAllocatedMemorySizeInBytes() {
    return tsFileParserPreAllocatedMemorySizeInBytes;
  }

  private void maySkipProgressIndexForRealtimeEvent(final PipeRealtimeEvent event) {
    final TsFileEpoch epoch = event.getTsFileEpoch();
    final Event innerEvent = event.getEvent();
    final boolean isTsFileEvent = innerEvent instanceof PipeTsFileInsertionEvent;
    final boolean isConsensusPipe = pipeName.startsWith(PipeStaticMeta.CONSENSUS_PIPE_PREFIX);

    // All guarded event types must keep their progress reportable after the older pending
    // TsFiles retire. Decide at commit time instead of permanently skipping at supply time so
    // the resolver can merge progress into a later commit while preserving commit-id order.
    if (isTsFileEvent
        || innerEvent instanceof PipeInsertionEvent
        || innerEvent instanceof PipeDeleteDataNodeEvent
        || innerEvent instanceof ProgressReportEvent) {
      final EnrichedEvent enrichedEvent = (EnrichedEvent) innerEvent;
      final String filePath =
          isTsFileEvent ? ((PipeTsFileInsertionEvent) innerEvent).getTsFileResourcePath() : null;
      enrichedEvent.setProgressIndexResolver(
          e ->
              !e.isShouldReportOnCommit()
                  ? MinimumProgressIndex.INSTANCE
                  : PipeTsFileEpochProgressIndexAndFlushManager.getInstance()
                      .resolveProgressIndexForCommit(
                          dataRegionId, tsFileDedupScopeID, filePath, e.getProgressIndex()));
      if (isTsFileEvent) {
        final PipeTsFileInsertionEvent file = (PipeTsFileInsertionEvent) innerEvent;
        file.addOnTransferredHook(file::eliminateProgressIndex);
      }
    }

    // A split TsFile still lets its generated tablets inherit the guard policy. Keep the
    // supply-time guard for non-consensus TsFile events so generated tablets cannot bypass an
    // older pending TsFile. Consensus TsFiles are not split before transmission.
    if (!isTsFileEvent || isConsensusPipe) {
      return;
    }

    // A filtered delete can commit its original index just like a standalone report.
    // Neither has an epoch, so both must be checked against every pending TsFile.
    final ProgressIndex progressIndex = getProgressIndex4RealtimeEvent(event);
    if (PipeTsFileEpochProgressIndexAndFlushManager.getInstance()
        .isProgressIndexAfterOrEquals(
            dataRegionId,
            tsFileDedupScopeID,
            epoch == null ? null : epoch.getFilePath(),
            progressIndex)) {
      // Keep the parent itself reportable so its commit-time resolver can still record or merge
      // progress. Only generated tablets must inherit the blocked state.
      ((PipeInsertionEvent) innerEvent).skipReportGeneratedEventsOnCommit();
      // The parent event may be split into generated tablets and never enter the commit queue.
      // Remember its progress once the whole TsFile (including generated tablets) is transferred,
      // so a later commit can merge it instead of losing it permanently.
      final PipeTsFileInsertionEvent file = (PipeTsFileInsertionEvent) innerEvent;
      file.addOnTransferredHook(
          () ->
              PipeTsFileEpochProgressIndexAndFlushManager.getInstance()
                  .registerDeferredProgress(
                      dataRegionId, tsFileDedupScopeID, file.getProgressIndex()));
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(
            DataNodePipeMessages.PIPE_ON_DATA_REGION_SKIP_COMMIT_OF,
            pipeName,
            dataRegionId,
            event.coreReportMessage());
      }
    }
  }

  private ProgressIndex getProgressIndex4RealtimeEvent(final PipeRealtimeEvent event) {
    return event.getEvent() instanceof PipeTsFileInsertionEvent
        ? ((PipeTsFileInsertionEvent) event.getEvent()).forceGetProgressIndex()
        : event.getProgressIndex();
  }

  @Override
  public String toString() {
    return toStringHelper(this)
        .add("pipeName", pipeName)
        .add("creationTime", creationTime)
        .add("dataRegionId", dataRegionId)
        .add("pipeTaskMeta", pipeTaskMeta)
        .add("shouldExtractInsertion", shouldExtractInsertion)
        .add("shouldExtractDeletion", shouldExtractDeletion)
        .add("treePattern", treePattern)
        .add("tablePattern", dataTablePattern)
        .add("isDbNameCoveredByPattern", isDbNameCoveredByPattern)
        .add("realtimeDataExtractionStartTime", realtimeDataExtractionStartTime)
        .add("realtimeDataExtractionEndTime", realtimeDataExtractionEndTime)
        .add(
            "disableCheckingDataRegionTimePartitionCovering",
            disableCheckingDataRegionTimePartitionCovering)
        .add("startTimePartitionIdLowerBound", startTimePartitionIdLowerBound)
        .add("endTimePartitionIdUpperBound", endTimePartitionIdUpperBound)
        .add("dataRegionTimePartitionIdBound", dataRegionTimePartitionIdBound)
        .add("isForwardingPipeRequests", isForwardingPipeRequests)
        .add("shouldTransferModFile", shouldTransferModFile)
        .add("sloppyTimeRange", sloppyTimeRange)
        .add("sloppyPattern", sloppyPattern)
        .add("pendingQueue", pendingQueue)
        .add("isClosed", isClosed)
        .add("taskID", taskID)
        .toString();
  }

  //////////////////////////// APIs provided for metric framework ////////////////////////////

  public int getTabletInsertionEventCount() {
    return pendingQueue.getTabletInsertionEventCount();
  }

  public int getTsFileInsertionEventCount() {
    return pendingQueue.getTsFileInsertionEventCount();
  }

  public int getPipeHeartbeatEventCount() {
    return pendingQueue.getPipeHeartbeatEventCount();
  }

  public int getEventCount() {
    return pendingQueue.size();
  }

  public String getTaskID() {
    return taskID;
  }

  public final String getTsFileDedupScopeID() {
    return tsFileDedupScopeID;
  }

  public void increaseExtractEpochSize() {
    extractEpochSize.incrementAndGet();
  }

  public void decreaseExtractEpochSize() {
    extractEpochSize.decrementAndGet();
  }

  public boolean extractEpochSizeIsEmpty() {
    return extractEpochSize.get() == 0;
  }
}
