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

package org.apache.iotdb.db.pipe.source.dataregion.historical;

import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.consensus.index.ProgressIndexType;
import org.apache.iotdb.commons.consensus.index.impl.HybridProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.RecoverProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.StateProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.TimePartitionProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.TimeWindowStateProgressIndex;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.pipe.agent.task.PipeTaskAgent;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.pipe.config.plugin.env.PipeTaskSourceRuntimeEnvironment;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TablePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TreePattern;
import org.apache.iotdb.commons.pipe.datastructure.resource.PersistentResource;
import org.apache.iotdb.commons.pipe.event.EnrichedEvent;
import org.apache.iotdb.commons.pipe.event.ProgressReportEvent;
import org.apache.iotdb.commons.queryengine.utils.DateTimeUtils;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.consensus.pipe.IoTConsensusV2;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.consensus.DataRegionConsensusImpl;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.consensus.ReplicateProgressDataNodeManager;
import org.apache.iotdb.db.pipe.consensus.deletion.DeletionResource;
import org.apache.iotdb.db.pipe.consensus.deletion.DeletionResourceManager;
import org.apache.iotdb.db.pipe.event.common.deletion.PipeDeleteDataNodeEvent;
import org.apache.iotdb.db.pipe.event.common.terminate.PipeTerminateEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.processor.iotconsensusv2.IoTConsensusV2Processor;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.tsfile.PipeTsFileResourceManager;
import org.apache.iotdb.db.pipe.source.dataregion.DataRegionListeningFilter;
import org.apache.iotdb.db.pipe.source.dataregion.realtime.assigner.PipeTsFileEpochProgressIndexKeeper;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.memtable.TsFileProcessor;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.common.MergeReaderPriority;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.pipe.api.customizer.configuration.PipeExtractorRuntimeConfiguration;
import org.apache.iotdb.pipe.api.customizer.configuration.PipeRuntimeEnvironment;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.pipe.api.exception.PipeParameterNotValidException;

import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.helpers.MessageFormatter;

import java.io.File;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_END_TIME_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_ENABLE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_END_TIME_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_LOOSE_RANGE_ALL_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_LOOSE_RANGE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_LOOSE_RANGE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_LOOSE_RANGE_PATH_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_LOOSE_RANGE_TIME_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_START_TIME_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_LOOSE_RANGE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODE_STRICT_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODE_STRICT_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODS_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODS_ENABLE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODS_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_MODS_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_START_TIME_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_TSFILE_PARSER_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.EXTRACTOR_TSFILE_PARSER_PRE_ALLOCATED_MEMORY_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_END_TIME_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_HISTORY_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_HISTORY_END_TIME_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_HISTORY_LOOSE_RANGE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_HISTORY_START_TIME_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_LOOSE_RANGE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_MODE_STRICT_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_MODS_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_MODS_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_START_TIME_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_TSFILE_PARSER_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.SOURCE_TSFILE_PARSER_PRE_ALLOCATED_MEMORY_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.TSFILE_PARSER_PRE_ALLOCATED_MEMORY_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.source.IoTDBSource.getSkipIfNoPrivileges;

public class PipeHistoricalDataRegionTsFileAndDeletionSource
    implements PipeHistoricalDataRegionSource {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(PipeHistoricalDataRegionTsFileAndDeletionSource.class);

  private String pipeName;
  private long creationTime;
  private String pipeNameWithCreationTime;
  private String tsFileDedupScopeID;

  private PipeTaskMeta pipeTaskMeta;
  private ProgressIndex startIndex;

  private int dataRegionId;

  private TreePattern treePattern;
  private TablePattern tablePattern;

  private boolean isModelDetected = false;
  private boolean isTableModel;
  private boolean isDbNameCoveredByPattern = false;

  private boolean isHistoricalSourceEnabled = false;
  private long historicalDataExtractionStartTime = Long.MIN_VALUE; // Event time
  private long historicalDataExtractionEndTime = Long.MAX_VALUE; // Event time

  private boolean sloppyTimeRange; // true to disable time range filter after extraction
  private boolean sloppyPattern; // true to disable pattern filter after extraction
  private boolean shouldOrderHistoricalTsFileByQueryPriority =
      EXTRACTOR_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_DEFAULT_VALUE;

  private Pair<Boolean, Boolean> listeningOptionPair;
  private boolean shouldExtractInsertion;
  private boolean shouldExtractDeletion;
  private boolean shouldTransferModFile; // Whether to transfer mods
  private String tsFileParser;
  // The parser memory that every event of this pipe carries, see
  // source.tsfile.parser.pre-allocated-memory
  private long tsFileParserPreAllocatedMemorySizeInBytes;
  protected String userId;
  protected String userName;
  protected String cliHostname;
  protected boolean skipIfNoPrivileges = true;
  private boolean shouldTerminatePipeOnAllHistoricalEventsConsumed;
  private boolean isTerminateSignalSent = false;

  private boolean isForwardingPipeRequests;

  private volatile boolean hasBeenStarted = false;

  private Queue<PersistentResource> pendingQueue;
  private int pendingTsFileInsertionEventCount;
  private final Map<TsFileResource, Set<String>> filteredTsFileResources2TableNames =
      new HashMap<>();
  private final Set<TsFileResource> resourcesWithPinnedTsFile = new HashSet<>();
  private final Set<TsFileResource> resourcesWithPinnedModFile = new HashSet<>();
  private final Map<PersistentResource, Long> pendingResource2ReplicateIndexForIoTV2 =
      new HashMap<>();
  private final Set<PersistentResource> historicalProgressReportResources = new HashSet<>();
  private ProgressIndex maxHistoricalProgressIndex = MinimumProgressIndex.INSTANCE;
  private ProgressIndex maxSuppliedHistoricalProgressReportIndex = MinimumProgressIndex.INSTANCE;
  private ProgressIndex pendingHistoricalProgressIndexToReport;
  private boolean shouldReportMaxHistoricalProgressIndex = false;
  private int extractedHistoricalTsFileCount = 0;
  private int extractedHistoricalDeletionCount = 0;

  @Override
  public void validate(final PipeParameterValidator validator) {
    final PipeParameters parameters = validator.getParameters();

    try {
      listeningOptionPair =
          DataRegionListeningFilter.parseInsertionDeletionListeningOptionPair(parameters);
    } catch (final Exception e) {
      // compatible with the current validation framework
      throw new PipeParameterNotValidException(e.getMessage());
    }

    shouldOrderHistoricalTsFileByQueryPriority =
        parameters.getBooleanOrDefault(
            Arrays.asList(
                EXTRACTOR_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_KEY,
                SOURCE_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_KEY),
            EXTRACTOR_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_DEFAULT_VALUE);

    if (parameters.hasAnyAttributes(EXTRACTOR_MODE_STRICT_KEY, SOURCE_MODE_STRICT_KEY)) {
      final boolean isStrictMode =
          parameters.getBooleanOrDefault(
              Arrays.asList(EXTRACTOR_MODE_STRICT_KEY, SOURCE_MODE_STRICT_KEY),
              EXTRACTOR_MODE_STRICT_DEFAULT_VALUE);
      sloppyTimeRange = !isStrictMode;
      sloppyPattern = !isStrictMode;
    } else {
      final String extractorHistoryLooseRangeValue =
          parameters
              .getStringOrDefault(
                  Arrays.asList(
                      EXTRACTOR_HISTORY_LOOSE_RANGE_KEY,
                      SOURCE_HISTORY_LOOSE_RANGE_KEY,
                      EXTRACTOR_LOOSE_RANGE_KEY,
                      SOURCE_LOOSE_RANGE_KEY),
                  EXTRACTOR_HISTORY_LOOSE_RANGE_DEFAULT_VALUE)
              .trim();
      if (EXTRACTOR_HISTORY_LOOSE_RANGE_ALL_VALUE.equalsIgnoreCase(extractorHistoryLooseRangeValue)
          || Boolean.parseBoolean(extractorHistoryLooseRangeValue)) {
        sloppyTimeRange = true;
        sloppyPattern = true;
      } else {
        final Set<String> sloppyOptionSet =
            Arrays.stream(extractorHistoryLooseRangeValue.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .map(String::toLowerCase)
                .collect(Collectors.toSet());
        sloppyTimeRange = sloppyOptionSet.remove(EXTRACTOR_HISTORY_LOOSE_RANGE_TIME_VALUE);
        sloppyPattern = sloppyOptionSet.remove(EXTRACTOR_HISTORY_LOOSE_RANGE_PATH_VALUE);
        if (!sloppyOptionSet.isEmpty()) {
          throw new PipeParameterNotValidException(
              String.format(
                  DataNodePipeMessages
                      .PIPE_EXCEPTION_PARAMETERS_IN_SET_S_ARE_NOT_ALLOWED_IN_HISTORY_LOOSE_RANGE_0F685D5C,
                  sloppyOptionSet));
        }
      }
    }

    // Historical data extraction is enabled in the following cases:
    // 1. System restarts the pipe. If the pipe is restarted but historical data extraction is not
    // enabled, the pipe will lose some historical data.
    // 2. Historical extraction is enabled by the user or by default.
    isHistoricalSourceEnabled =
        parameters.getBooleanOrDefault(
                SystemConstant.RESTART_OR_NEWLY_ADDED_KEY,
                SystemConstant.RESTART_OR_NEWLY_ADDED_DEFAULT_VALUE)
            || parameters.getBooleanOrDefault(
                Arrays.asList(EXTRACTOR_HISTORY_ENABLE_KEY, SOURCE_HISTORY_ENABLE_KEY),
                EXTRACTOR_HISTORY_ENABLE_DEFAULT_VALUE);

    if (parameters.hasAnyAttributes(
        SOURCE_START_TIME_KEY,
        EXTRACTOR_START_TIME_KEY,
        SOURCE_END_TIME_KEY,
        EXTRACTOR_END_TIME_KEY)) {
      try {
        historicalDataExtractionStartTime =
            parameters.hasAnyAttributes(SOURCE_START_TIME_KEY, EXTRACTOR_START_TIME_KEY)
                ? DateTimeUtils.convertTimestampOrDatetimeStrToLongWithDefaultZone(
                    parameters.getStringByKeys(SOURCE_START_TIME_KEY, EXTRACTOR_START_TIME_KEY))
                : Long.MIN_VALUE;
        historicalDataExtractionEndTime =
            parameters.hasAnyAttributes(SOURCE_END_TIME_KEY, EXTRACTOR_END_TIME_KEY)
                ? DateTimeUtils.convertTimestampOrDatetimeStrToLongWithDefaultZone(
                    parameters.getStringByKeys(SOURCE_END_TIME_KEY, EXTRACTOR_END_TIME_KEY))
                : Long.MAX_VALUE;
        if (historicalDataExtractionStartTime > historicalDataExtractionEndTime) {
          throw new PipeParameterNotValidException(
              String.format(
                  DataNodePipeMessages
                      .PIPE_EXCEPTION_S_S_S_SHOULD_BE_LESS_THAN_OR_EQUAL_TO_S_S_S_0B9726E1,
                  SOURCE_START_TIME_KEY,
                  EXTRACTOR_START_TIME_KEY,
                  historicalDataExtractionStartTime,
                  SOURCE_END_TIME_KEY,
                  EXTRACTOR_END_TIME_KEY,
                  historicalDataExtractionEndTime));
        }
      } catch (final PipeParameterNotValidException e) {
        throw e;
      } catch (final Exception e) {
        // compatible with the current validation framework
        throw new PipeParameterNotValidException(e.getMessage());
      }

      // return here
      return;
    }

    try {
      historicalDataExtractionStartTime =
          parameters.hasAnyAttributes(
                  EXTRACTOR_HISTORY_START_TIME_KEY, SOURCE_HISTORY_START_TIME_KEY)
              ? DateTimeUtils.convertTimestampOrDatetimeStrToLongWithDefaultZone(
                  parameters.getStringByKeys(
                      EXTRACTOR_HISTORY_START_TIME_KEY, SOURCE_HISTORY_START_TIME_KEY))
              : Long.MIN_VALUE;
      historicalDataExtractionEndTime =
          parameters.hasAnyAttributes(EXTRACTOR_HISTORY_END_TIME_KEY, SOURCE_HISTORY_END_TIME_KEY)
              ? DateTimeUtils.convertTimestampOrDatetimeStrToLongWithDefaultZone(
                  parameters.getStringByKeys(
                      EXTRACTOR_HISTORY_END_TIME_KEY, SOURCE_HISTORY_END_TIME_KEY))
              : Long.MAX_VALUE;
      if (historicalDataExtractionStartTime > historicalDataExtractionEndTime) {
        throw new PipeParameterNotValidException(
            String.format(
                DataNodePipeMessages
                    .PIPE_EXCEPTION_S_S_S_SHOULD_BE_LESS_THAN_OR_EQUAL_TO_S_S_S_0B9726E1,
                EXTRACTOR_HISTORY_START_TIME_KEY,
                SOURCE_HISTORY_START_TIME_KEY,
                historicalDataExtractionStartTime,
                EXTRACTOR_HISTORY_END_TIME_KEY,
                SOURCE_HISTORY_END_TIME_KEY,
                historicalDataExtractionEndTime));
      }
    } catch (final Exception e) {
      // Compatible with the current validation framework
      throw new PipeParameterNotValidException(e.getMessage());
    }
  }

  @Override
  public void customize(
      final PipeParameters parameters, final PipeExtractorRuntimeConfiguration configuration)
      throws IllegalPathException {
    shouldExtractInsertion = listeningOptionPair.getLeft();
    shouldExtractDeletion = listeningOptionPair.getRight();
    shouldOrderHistoricalTsFileByQueryPriority =
        parameters.getBooleanOrDefault(
            Arrays.asList(
                EXTRACTOR_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_KEY,
                SOURCE_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_KEY),
            EXTRACTOR_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_DEFAULT_VALUE);

    final PipeRuntimeEnvironment environment = configuration.getRuntimeEnvironment();

    pipeName = environment.getPipeName();
    creationTime = environment.getCreationTime();
    pipeNameWithCreationTime =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, creationTime);
    if (environment instanceof PipeTaskSourceRuntimeEnvironment) {
      pipeTaskMeta = ((PipeTaskSourceRuntimeEnvironment) environment).getPipeTaskMeta();
      if (pipeName.startsWith(PipeStaticMeta.CONSENSUS_PIPE_PREFIX)) {
        startIndex = tryToExtractLocalProgressIndexForIoTV2(pipeTaskMeta.getProgressIndex());
      } else {
        startIndex = pipeTaskMeta.getProgressIndex();
      }
    }

    dataRegionId = environment.getRegionId();
    tsFileDedupScopeID =
        pipeName
            + "_"
            + dataRegionId
            + "_"
            + creationTime
            + "_"
            + Integer.toHexString(System.identityHashCode(environment));

    treePattern = TreePattern.parsePipePatternFromSourceParameters(parameters);
    tablePattern = TablePattern.parsePipePatternFromSourceParameters(parameters);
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
    if (Objects.nonNull(dataRegion)) {
      final String databaseName = dataRegion.getDatabaseName();
      if (Objects.nonNull(databaseName)) {
        isTableModel = PathUtils.isTableModelDatabase(databaseName);
        isModelDetected = true;
        if (isTableModel) {
          isDbNameCoveredByPattern = tablePattern.coversDb(databaseName);
        } else {
          isDbNameCoveredByPattern = treePattern.coversDb(databaseName);
        }
      }
    }

    if (parameters.hasAnyAttributes(EXTRACTOR_MODS_KEY, SOURCE_MODS_KEY)) {
      shouldTransferModFile =
          parameters.getBooleanOrDefault(
              Arrays.asList(EXTRACTOR_MODS_KEY, SOURCE_MODS_KEY),
              EXTRACTOR_MODS_DEFAULT_VALUE
                  || // Should extract deletion
                  listeningOptionPair.getRight());
    } else {
      shouldTransferModFile =
          parameters.getBooleanOrDefault(
              Arrays.asList(SOURCE_MODS_ENABLE_KEY, EXTRACTOR_MODS_ENABLE_KEY),
              EXTRACTOR_MODS_ENABLE_DEFAULT_VALUE
                  || // Should extract deletion
                  listeningOptionPair.getRight());
    }

    shouldTerminatePipeOnAllHistoricalEventsConsumed = PipeTaskAgent.isSnapshotMode(parameters);

    userId =
        parameters.getStringOrDefault(
            Arrays.asList(
                PipeSourceConstant.EXTRACTOR_IOTDB_USER_ID,
                PipeSourceConstant.SOURCE_IOTDB_USER_ID),
            "-1");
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

    final boolean isDoubleLiving = PipeSourceConstant.isDoubleLiving(parameters);
    if (isDoubleLiving) {
      isForwardingPipeRequests = false;
    } else {
      isForwardingPipeRequests =
          parameters.getBooleanOrDefault(
              PipeSourceConstant.FORWARDING_PIPE_REQUESTS_KEYS,
              PipeSourceConstant.EXTRACTOR_FORWARDING_PIPE_REQUESTS_DEFAULT_VALUE);
    }

    if (LOGGER.isInfoEnabled()) {
      LOGGER.info(
          DataNodePipeMessages.PIPE_HISTORICAL_DATA_EXTRACTION_TIME_RANGE_START,
          pipeName,
          dataRegionId,
          DateTimeUtils.convertLongToDate(historicalDataExtractionStartTime),
          historicalDataExtractionStartTime,
          DateTimeUtils.convertLongToDate(historicalDataExtractionEndTime),
          historicalDataExtractionEndTime,
          sloppyPattern,
          sloppyTimeRange,
          shouldTransferModFile,
          userName,
          skipIfNoPrivileges,
          isForwardingPipeRequests);
    }
  }

  /**
   * IoTV2 will only resend event that contains un-replicated local write data. So we only extract
   * ProgressIndex containing local writes for comparison to prevent misjudgment on whether
   * high-level tsFiles with mixed progressIndexes need to be retransmitted
   *
   * @return recoverProgressIndex dedicated in local DataNodeId or origin for fallback.
   */
  private ProgressIndex tryToExtractLocalProgressIndexForIoTV2(final ProgressIndex origin) {
    return tryToExtractLocalProgressIndexForIoTV2(origin, true);
  }

  private ProgressIndex tryToExtractLocalProgressIndexForIoTV2(
      final ProgressIndex origin, final boolean shouldWarnUnexpectedType) {
    if (Objects.isNull(origin)) {
      return MinimumProgressIndex.INSTANCE;
    }

    if (origin instanceof StateProgressIndex) {
      final StateProgressIndex stateProgressIndex = (StateProgressIndex) origin;
      return new StateProgressIndex(
          stateProgressIndex.getVersion(),
          stateProgressIndex.getState(),
          tryToExtractLocalProgressIndexForIoTV2(
              stateProgressIndex.getInnerProgressIndex(), shouldWarnUnexpectedType));
    }

    if (origin instanceof RecoverProgressIndex) {
      return extractRecoverProgressIndex((RecoverProgressIndex) origin);
    }

    if (origin instanceof TimePartitionProgressIndex) {
      return new TimePartitionProgressIndex(
          ((TimePartitionProgressIndex) origin)
              .getTimePartitionId2ProgressIndex().entrySet().stream()
                  .collect(
                      Collectors.toMap(
                          Map.Entry::getKey,
                          entry ->
                              tryToExtractLocalProgressIndexForIoTV2(entry.getValue(), false))));
    }

    if (origin instanceof HybridProgressIndex) {
      final Map<Short, ProgressIndex> type2Index = ((HybridProgressIndex) origin).getType2Index();
      ProgressIndex result = null;
      if (type2Index.containsKey(ProgressIndexType.RECOVER_PROGRESS_INDEX.getType())) {
        result =
            extractRecoverProgressIndex(
                (RecoverProgressIndex)
                    type2Index.get(ProgressIndexType.RECOVER_PROGRESS_INDEX.getType()));
      }
      if (type2Index.containsKey(ProgressIndexType.TIME_PARTITION_PROGRESS_INDEX.getType())) {
        final ProgressIndex timePartitionProgressIndex =
            tryToExtractLocalProgressIndexForIoTV2(
                type2Index.get(ProgressIndexType.TIME_PARTITION_PROGRESS_INDEX.getType()), false);
        result =
            Objects.isNull(result)
                ? timePartitionProgressIndex
                : result.updateToMinimumEqualOrIsAfterProgressIndex(timePartitionProgressIndex);
      }
      if (Objects.nonNull(result)) {
        return result;
      }
    }

    if (shouldWarnUnexpectedType) {
      LOGGER.warn(
          DataNodePipeMessages.PIPE_UNEXPECTED_PROGRESSINDEX_TYPE_FALLBACK_TO_ORIGIN,
          pipeName,
          dataRegionId,
          origin.getType(),
          origin);
    }
    return origin;
  }

  private ProgressIndex extractRecoverProgressIndex(RecoverProgressIndex toBeTransformed) {
    return new RecoverProgressIndex(
        toBeTransformed.getDataNodeId2LocalIndex().entrySet().stream()
            .filter(
                entry ->
                    entry
                        .getKey()
                        .equals(IoTDBDescriptor.getInstance().getConfig().getDataNodeId()))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue)));
  }

  @Override
  public synchronized void start() {
    if (!shouldExtractInsertion && !shouldExtractDeletion) {
      hasBeenStarted = true;
      return;
    }
    if (!StorageEngine.getInstance().isReadyForNonReadWriteFunctions()) {
      LOGGER.info(
          DataNodePipeMessages.PIPE_FAILED_TO_START_TO_EXTRACT_HISTORICAL, pipeName, dataRegionId);
      return;
    }
    hasBeenStarted = true;
    extractedHistoricalTsFileCount = 0;
    extractedHistoricalDeletionCount = 0;
    maxHistoricalProgressIndex = MinimumProgressIndex.INSTANCE;
    maxSuppliedHistoricalProgressReportIndex = MinimumProgressIndex.INSTANCE;
    pendingHistoricalProgressIndexToReport = null;
    shouldReportMaxHistoricalProgressIndex = false;
    historicalProgressReportResources.clear();
    pendingTsFileInsertionEventCount = 0;

    final DataRegion dataRegion =
        StorageEngine.getInstance().getDataRegion(new DataRegionId(dataRegionId));
    if (Objects.isNull(dataRegion)) {
      pendingQueue = new ArrayDeque<>();
      return;
    }

    final long startHistoricalExtractionTime = System.currentTimeMillis();
    final TsFileManager tsFileManager = dataRegion.getTsFileManager();
    List<TsFileResource> sequenceTsFileResourceSnapshot = Collections.emptyList();
    List<TsFileResource> unsequenceTsFileResourceSnapshot = Collections.emptyList();
    List<DeletionResource> deletionResourceSnapshot = Collections.emptyList();
    dataRegion.writeLock(
        DataNodePipeMessages
            .MESSAGE_PIPE_START_TO_EXTRACT_HISTORICAL_TSFILE_AND_DELETION_IF_USES_IOTCONSENSUSV2_C1603968);
    try {
      if (dataRegion.isDeleted()) {
        pendingQueue = new ArrayDeque<>();
        return;
      }
      if (shouldExtractInsertion) {
        flushTsFilesForExtraction(dataRegion);
        tsFileManager.readLock();
        try {
          final Pair<List<TsFileResource>, List<TsFileResource>> snapshot =
              tsFileManager.getAllTsFileListForQuery(null, null);
          sequenceTsFileResourceSnapshot = snapshot.left;
          unsequenceTsFileResourceSnapshot = snapshot.right;
        } finally {
          tsFileManager.readUnlock();
        }
      }
      if (shouldExtractDeletion) {
        deletionResourceSnapshot =
            Optional.ofNullable(DeletionResourceManager.getInstance(dataRegionId))
                .map(DeletionResourceManager::getAllDeletionResources)
                .orElse(Collections.emptyList());
      }
    } finally {
      dataRegion.writeUnlock();
    }

    final List<PersistentResource> originalResourceList = new ArrayList<>();
    if (shouldExtractInsertion) {
      extractTsFiles(
          dataRegion,
          tsFileManager,
          sequenceTsFileResourceSnapshot,
          unsequenceTsFileResourceSnapshot,
          startHistoricalExtractionTime,
          originalResourceList);
    }
    if (shouldExtractDeletion) {
      extractDeletions(deletionResourceSnapshot, originalResourceList);
    }

    // Sort tsFileResource and deletionResource
    long startTime = System.currentTimeMillis();
    LOGGER.info(
        DataNodePipeMessages.PIPE_START_TO_SORT_ALL_EXTRACTED_RESOURCES, pipeName, dataRegionId);
    if (shouldUseHistoricalTsFileQueryPriorityOrder()) {
      prepareResourcesForHistoricalTsFileQueryPriorityOrder(originalResourceList);
    }
    sortExtractedResources(originalResourceList);
    if (shouldUseHistoricalTsFileQueryPriorityOrder()) {
      prepareProgressReportResourcesForHistoricalTsFileQueryPriorityOrder(originalResourceList);
    }
    pendingQueue = new ArrayDeque<>(originalResourceList);
    pendingTsFileInsertionEventCount =
        countPendingTsFileInsertionEvents(
            originalResourceList, filteredTsFileResources2TableNames.keySet());
    PipeTerminateEvent.initializeHistoricalTransferSummary(
        pipeName,
        creationTime,
        dataRegionId,
        extractedHistoricalTsFileCount,
        extractedHistoricalDeletionCount);

    LOGGER.info(
        DataNodePipeMessages.PIPE_FINISH_TO_SORT_ALL_EXTRACTED_RESOURCES,
        pipeName,
        dataRegionId,
        System.currentTimeMillis() - startTime);
  }

  private boolean shouldUseHistoricalTsFileQueryPriorityOrder() {
    // Deletion resources only carry progressIndex. Keep the old progressIndex order when deletions
    // are extracted together with TsFiles so insertion/deletion ordering semantics are unchanged.
    return shouldOrderHistoricalTsFileByQueryPriority
        && shouldExtractInsertion
        && !shouldExtractDeletion;
  }

  private void prepareResourcesForHistoricalTsFileQueryPriorityOrder(
      final List<PersistentResource> resourceList) {
    // Query-priority order is intentionally not compatible with progressIndex order, so only
    // selected historical TsFiles should participate in query-order progress reports.
    resourceList.removeIf(
        resource ->
            resource instanceof TsFileResource
                && !filteredTsFileResources2TableNames.containsKey(resource));
    updateMaxHistoricalProgressIndex(resourceList);
    shouldReportMaxHistoricalProgressIndex = !resourceList.isEmpty();
  }

  private void prepareProgressReportResourcesForHistoricalTsFileQueryPriorityOrder(
      final List<PersistentResource> resourceList) {
    historicalProgressReportResources.clear();
    final Map<Long, List<ProgressIndex>> timePartitionId2RemainingMinimalProgressIndexes =
        new HashMap<>();
    for (int i = resourceList.size() - 1; i >= 0; --i) {
      final PersistentResource resource = resourceList.get(i);
      if (!(resource instanceof TsFileResource)) {
        continue;
      }

      final ProgressIndex progressIndex = resource.getProgressIndex();
      if (Objects.isNull(progressIndex)) {
        continue;
      }

      final List<ProgressIndex> remainingMinimalProgressIndexes =
          timePartitionId2RemainingMinimalProgressIndexes.computeIfAbsent(
              ((TsFileResource) resource).getTimePartition(), ignored -> new ArrayList<>());
      // A query-priority report is persisted as a time-partition-scoped progress index. Recovery
      // only uses it to cover TsFiles from the same partition, so it does not rely on any global
      // ordering guarantee between partitions. A numerically larger progress in partition A cannot
      // skip an untransferred resource in partition B.
      if (remainingMinimalProgressIndexes.stream().noneMatch(progressIndex::isEqualOrAfter)) {
        historicalProgressReportResources.add(resource);
      }
      updateRemainingMinimalProgressIndexes(remainingMinimalProgressIndexes, progressIndex);
    }
  }

  private void updateRemainingMinimalProgressIndexes(
      final List<ProgressIndex> remainingMinimalProgressIndexes,
      final ProgressIndex progressIndex) {
    if (remainingMinimalProgressIndexes.stream().anyMatch(progressIndex::isEqualOrAfter)) {
      return;
    }

    // Keep only suffix minimal progress indexes. They are sufficient to test whether a new
    // progress index covers any remaining resource.
    remainingMinimalProgressIndexes.removeIf(
        minimalProgressIndex -> minimalProgressIndex.isEqualOrAfter(progressIndex));
    remainingMinimalProgressIndexes.add(progressIndex);
  }

  private void updateMaxHistoricalProgressIndex(final List<PersistentResource> resourceList) {
    for (final PersistentResource resource : resourceList) {
      final ProgressIndex progressIndex = resource.getProgressIndex();
      if (Objects.nonNull(progressIndex)) {
        maxHistoricalProgressIndex =
            maxHistoricalProgressIndex.updateToMinimumEqualOrIsAfterProgressIndex(progressIndex);
      }
    }
  }

  private void sortExtractedResources(final List<PersistentResource> resourceList) {
    if (shouldUseHistoricalTsFileQueryPriorityOrder()) {
      // Send TsFiles from lower query/compaction priority to higher priority. For duplicated
      // points, covered files are loaded first on the receiver and covering files are loaded later
      // to preserve overwrite semantics.
      resourceList.sort(
          (o1, o2) ->
              o1 instanceof TsFileResource && o2 instanceof TsFileResource
                  ? compareTsFileResourcesByQueryPriority((TsFileResource) o1, (TsFileResource) o2)
                  : comparePersistentResourcesByProgressIndex(o1, o2));
      return;
    }

    resourceList.sort(
        (o1, o2) ->
            Objects.nonNull(getTimeWindowStateProgressIndex(startIndex))
                ? Long.compare(o1.getFileStartTime(), o2.getFileStartTime())
                : comparePersistentResourcesByProgressIndex(o1, o2));
  }

  private int comparePersistentResourcesByProgressIndex(
      final PersistentResource resource1, final PersistentResource resource2) {
    return resource1.getProgressIndex().topologicalCompareTo(resource2.getProgressIndex());
  }

  private int compareTsFileResourcesByQueryPriority(
      final TsFileResource resource1, final TsFileResource resource2) {
    int result =
        new MergeReaderPriority(
                resource1.getTsFileID().timestamp, resource1.getVersion(), 0, resource1.isSeq())
            .compareTo(
                new MergeReaderPriority(
                    resource2.getTsFileID().timestamp,
                    resource2.getVersion(),
                    0,
                    resource2.isSeq()));
    if (result != 0) {
      return result;
    }

    result =
        Long.compare(
            resource1.getTsFileID().compactionVersion, resource2.getTsFileID().compactionVersion);
    if (result != 0) {
      return result;
    }

    return resource1.getTsFilePath().compareTo(resource2.getTsFilePath());
  }

  private void flushTsFilesForExtraction(DataRegion dataRegion) {
    LOGGER.info(DataNodePipeMessages.PIPE_START_TO_FLUSH_DATA_REGION, pipeName, dataRegionId);

    // Consider the scenario: a consensus pipe comes to the same region, followed by another pipe
    // **immediately**, the latter pipe will skip the flush operation.
    // Since a large number of consensus pipes are not created at the same time, resulting in no
    // serious waiting for locks. Therefore, the flush operation is always performed for the
    // consensus pipe, and the lastFlushed timestamp is not updated here.
    if (pipeName.startsWith(PipeStaticMeta.CONSENSUS_PIPE_PREFIX)
        || shouldUseHistoricalTsFileQueryPriorityOrder()) {
      dataRegion.syncCloseAllWorkingTsFileProcessors();
    } else {
      dataRegion.asyncCloseAllWorkingTsFileProcessors();
    }
  }

  private void extractTsFiles(
      final DataRegion dataRegion,
      final TsFileManager tsFileManager,
      final List<TsFileResource> sequenceTsFileResourceSnapshot,
      final List<TsFileResource> unsequenceTsFileResourceSnapshot,
      final long startHistoricalExtractionTime,
      final List<PersistentResource> originalResourceList) {
    final int originalSequenceTsFileCount = sequenceTsFileResourceSnapshot.size();
    final int originalUnSequenceTsFileCount = unsequenceTsFileResourceSnapshot.size();
    LOGGER.info(
        DataNodePipeMessages.PIPE_START_TO_EXTRACT_HISTORICAL_TSFILE_ORIGINAL,
        pipeName,
        dataRegionId,
        originalSequenceTsFileCount,
        originalUnSequenceTsFileCount,
        startIndex);

    final Map<Long, TsFileResourcesByPartition> snapshotsByPartition = new TreeMap<>();
    sequenceTsFileResourceSnapshot.forEach(
        resource ->
            snapshotsByPartition
                .computeIfAbsent(
                    resource.getTimePartition(), ignored -> new TsFileResourcesByPartition())
                .sequenceResources
                .add(resource));
    unsequenceTsFileResourceSnapshot.forEach(
        resource ->
            snapshotsByPartition
                .computeIfAbsent(
                    resource.getTimePartition(), ignored -> new TsFileResourcesByPartition())
                .unsequenceResources
                .add(resource));

    final Map<Long, TsFilePartitionExtractionResult> resultsByPartition = new TreeMap<>();
    TsFilePartitionExtractionResult currentResult = null;
    try {
      for (Map.Entry<Long, TsFileResourcesByPartition> entry : snapshotsByPartition.entrySet()) {
        final long timePartition = entry.getKey();
        currentResult = extractTsFilesInPartition(entry.getValue());

        if (currentResult.statistics.pinFailedCount > 0) {
          final TsFileResourcesByPartition refreshedResources = new TsFileResourcesByPartition();
          tsFileManager.readLock();
          try {
            final Pair<List<TsFileResource>, List<TsFileResource>> refreshedSnapshot =
                tsFileManager.getAllTsFileListForQuery(
                    Collections.singletonList(timePartition), null);
            refreshedResources.sequenceResources.addAll(refreshedSnapshot.left);
            refreshedResources.unsequenceResources.addAll(refreshedSnapshot.right);
          } finally {
            tsFileManager.readUnlock();
          }

          final List<Future<?>> closeFutures =
              requestCloseOfUnclosedTsFilesOnSnapshotRefresh(dataRegion, refreshedResources);
          waitForTsFileCloseFuturesOnSnapshotRefresh(closeFutures);

          final TsFilePartitionExtractionResult previousResult = currentResult;
          currentResult = extractTsFilesInPartition(refreshedResources);
          final Exception refreshUnpinException =
              unpinTsFilesNotInPartition(previousResult, currentResult);
          if (refreshUnpinException != null) {
            throw new PipeException(refreshUnpinException.getMessage(), refreshUnpinException);
          }
          if (currentResult.statistics.pinFailedCount > 0) {
            final String snapshotChangedMessage =
                MessageFormatter.arrayFormat(
                        DataNodePipeMessages
                            .EXCEPTION_PIPE_ARG_ARG_TIME_PARTITION_ARG_CHANGED_DURING_HISTORICAL_TSFILE_EXTRACTION_AFTER_ONE_REFRESH_AF060BD3,
                        new Object[] {pipeName, creationTime, timePartition})
                    .getMessage();
            LOGGER.warn(snapshotChangedMessage);
            final TsFilePartitionExtractionResult previousResultBeforeFallback = currentResult;
            currentResult =
                extractTsFilesInPartitionWithTsFileManagerReadLock(
                    dataRegion, tsFileManager, timePartition, snapshotChangedMessage);
            final Exception fallbackRefreshUnpinException =
                unpinTsFilesNotInPartition(previousResultBeforeFallback, currentResult);
            if (fallbackRefreshUnpinException != null) {
              throw new PipeException(
                  fallbackRefreshUnpinException.getMessage(), fallbackRefreshUnpinException);
            }
            if (currentResult.statistics.pinFailedCount > 0) {
              final Exception fallbackUnpinException = unpinTsFilesInPartition(currentResult);
              if (fallbackUnpinException != null) {
                throw new PipeException(
                    fallbackUnpinException.getMessage(), fallbackUnpinException);
              }
              currentResult = null;
              throw new PipeException(snapshotChangedMessage);
            }
          }
        }
        resultsByPartition.put(timePartition, currentResult);
        currentResult = null;
      }
    } catch (final RuntimeException | Error e) {
      if (currentResult != null) {
        final Exception unpinException = unpinTsFilesInPartition(currentResult);
        if (unpinException != null) {
          e.addSuppressed(unpinException);
        }
      }
      for (TsFilePartitionExtractionResult result : resultsByPartition.values()) {
        final Exception unpinException = unpinTsFilesInPartition(result);
        if (unpinException != null) {
          e.addSuppressed(unpinException);
        }
      }
      throw e;
    }

    final List<TsFileResource> extractedSequenceResources = new ArrayList<>();
    final List<TsFileResource> extractedUnsequenceResources = new ArrayList<>();
    final HistoricalTsFileExtractionStatistics statistics =
        new HistoricalTsFileExtractionStatistics();
    int selectedSequenceTsFileCount = 0;
    int selectedUnSequenceTsFileCount = 0;
    for (TsFilePartitionExtractionResult result : resultsByPartition.values()) {
      extractedSequenceResources.addAll(result.resources.sequenceResources);
      extractedUnsequenceResources.addAll(result.resources.unsequenceResources);
      filteredTsFileResources2TableNames.putAll(result.filteredResources2TableNames);
      selectedSequenceTsFileCount += result.selectedSequenceTsFileCount;
      selectedUnSequenceTsFileCount += result.selectedUnsequenceTsFileCount;
      statistics.add(result.statistics);
    }
    originalResourceList.addAll(extractedSequenceResources);
    originalResourceList.addAll(extractedUnsequenceResources);
    extractedHistoricalTsFileCount = filteredTsFileResources2TableNames.size();

    LOGGER.info(
        DataNodePipeMessages.PIPE_FINISH_TO_EXTRACT_HISTORICAL_TSFILE_EXTRACTED,
        pipeName,
        dataRegionId,
        selectedSequenceTsFileCount,
        originalSequenceTsFileCount,
        selectedUnSequenceTsFileCount,
        originalUnSequenceTsFileCount,
        filteredTsFileResources2TableNames.size(),
        originalSequenceTsFileCount + originalUnSequenceTsFileCount,
        System.currentTimeMillis() - startHistoricalExtractionTime);
    LOGGER.info(
        DataNodePipeMessages
            .MESSAGE_PIPE_ARG_ARG_HISTORICAL_TSFILE_SELECTION_SUMMARY_SELECTED_BY_PROGRESS_UNCOVERED_ARG_7B74E18D,
        pipeName,
        dataRegionId,
        statistics.selectedByProgressUncoveredCount,
        statistics.selectedByUnclosedOrClosingCount,
        statistics.filteredByTimeOrPathCount,
        statistics.filteredByTimeCount,
        statistics.filteredByPathCount,
        statistics.skippedCoveredCount,
        statistics.skippedDeletedCount,
        statistics.skippedGeneratedByPipeCount,
        statistics.pinFailedCount);
  }

  private TsFilePartitionExtractionResult extractTsFilesInPartition(
      final TsFileResourcesByPartition resources) {
    final TsFilePartitionExtractionResult result = new TsFilePartitionExtractionResult(resources);
    try {
      for (TsFileResource resource : resources.sequenceResources) {
        extractTsFileResource(resource, true, result);
      }
      for (TsFileResource resource : resources.unsequenceResources) {
        extractTsFileResource(resource, false, result);
      }
      return result;
    } catch (final RuntimeException | Error e) {
      final Exception unpinException = unpinTsFilesInPartition(result);
      if (unpinException != null) {
        e.addSuppressed(unpinException);
      }
      throw e;
    }
  }

  private TsFilePartitionExtractionResult extractTsFilesInPartitionWithTsFileManagerReadLock(
      final DataRegion dataRegion,
      final TsFileManager tsFileManager,
      final long timePartition,
      final String snapshotChangedMessage) {
    final TsFileResourcesByPartition resources = new TsFileResourcesByPartition();
    tsFileManager.readLock();
    try {
      final Pair<List<TsFileResource>, List<TsFileResource>> snapshot =
          tsFileManager.getAllTsFileListForQuery(Collections.singletonList(timePartition), null);
      resources.sequenceResources.addAll(snapshot.left);
      resources.unsequenceResources.addAll(snapshot.right);
    } finally {
      tsFileManager.readUnlock();
    }

    final List<Future<?>> closeFutures =
        requestCloseOfUnclosedTsFilesOnSnapshotRefresh(dataRegion, resources);
    waitForTsFileCloseFuturesOnSnapshotRefresh(closeFutures);

    tsFileManager.readLock();
    try {
      final Pair<List<TsFileResource>, List<TsFileResource>> currentSnapshot =
          tsFileManager.getAllTsFileListForQuery(Collections.singletonList(timePartition), null);
      if (!areSameTsFileResources(resources.sequenceResources, currentSnapshot.left)
          || !areSameTsFileResources(resources.unsequenceResources, currentSnapshot.right)) {
        throw new PipeException(snapshotChangedMessage);
      }
      return extractTsFilesInPartition(resources);
    } finally {
      tsFileManager.readUnlock();
    }
  }

  private List<Future<?>> requestCloseOfUnclosedTsFilesOnSnapshotRefresh(
      final DataRegion dataRegion, final TsFileResourcesByPartition resources) {
    if (dataRegion == null) {
      return Collections.emptyList();
    }

    final List<Future<?>> closeFutures = new ArrayList<>();
    for (final TsFileResource resource : resources.sequenceResources) {
      final Future<?> closeFuture =
          requestCloseOfUnclosedTsFileOnSnapshotRefresh(dataRegion, resource);
      if (closeFuture != null) {
        closeFutures.add(closeFuture);
      }
    }
    for (final TsFileResource resource : resources.unsequenceResources) {
      final Future<?> closeFuture =
          requestCloseOfUnclosedTsFileOnSnapshotRefresh(dataRegion, resource);
      if (closeFuture != null) {
        closeFutures.add(closeFuture);
      }
    }

    return closeFutures;
  }

  private void waitForTsFileCloseFuturesOnSnapshotRefresh(final List<Future<?>> closeFutures) {
    // Pipe waits for the close before syncing anyway. When hard links are unavailable (e.g.,
    // across file systems), pinning copies the TsFile; waiting prevents copying an incomplete file
    // and stalling synchronization.
    for (final Future<?> closeFuture : closeFutures) {
      try {
        closeFuture.get();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new PipeException(e.getMessage(), e);
      } catch (final ExecutionException e) {
        throw new PipeException(e.getMessage(), e);
      }
    }
  }

  private Future<?> requestCloseOfUnclosedTsFileOnSnapshotRefresh(
      final DataRegion dataRegion, final TsFileResource resource) {
    if (resource.isClosed()) {
      return null;
    }

    final TsFileProcessor processor = resource.getProcessor();
    if (processor == null) {
      return null;
    }

    try {
      Future<?> closeFuture = dataRegion.asyncCloseOneTsFileProcessorForFullFlush(processor);
      if (closeFuture == null) {
        closeFuture = processor.getCloseFuture();
      }
      if (closeFuture == null) {
        throw new PipeException(
            String.format(
                "Failed to get the close future for TsFile %s", resource.getTsFilePath()));
      }
      return closeFuture;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new PipeException(e.getMessage(), e);
    } catch (final ExecutionException e) {
      throw new PipeException(e.getMessage(), e);
    }
  }

  private void extractTsFileResource(
      final TsFileResource resource,
      final boolean isSequence,
      final TsFilePartitionExtractionResult result) {
    boolean resourceReadLockAcquired = false;
    try {
      resource.readLock();
      resourceReadLockAcquired = true;

      final boolean wasUnclosed = !resource.isClosed();
      if (!shouldExtractTsFileResource(resource, result.statistics)) {
        return;
      }

      final Set<String> tableNames =
          wasUnclosed
              ? null
              : isModelDetected && isTableModel
                  ? resource.getDevices().stream()
                      .map(IDeviceID::getTableName)
                      .collect(Collectors.toSet())
                  : Collections.emptySet();
      if (isSequence) {
        ++result.selectedSequenceTsFileCount;
      } else {
        ++result.selectedUnsequenceTsFileCount;
      }

      try {
        final PipeTsFileResourceManager manager = PipeDataNodeResourceManager.tsfile();
        if (resourcesWithPinnedTsFile.contains(resource)) {
          if (shouldTransferModFile
              && !resourcesWithPinnedModFile.contains(resource)
              && resource.getExclusiveModFile().exists()) {
            manager.increaseFileReference(
                resource.getExclusiveModFile().getFile(), false, pipeNameWithCreationTime);
            resourcesWithPinnedModFile.add(resource);
          }
        } else {
          final boolean modFilePinned =
              manager.pinTsFileResource(
                  resource,
                  shouldTransferModFile && !resourcesWithPinnedModFile.contains(resource),
                  pipeNameWithCreationTime);
          resourcesWithPinnedTsFile.add(resource);
          if (modFilePinned) {
            resourcesWithPinnedModFile.add(resource);
          }
        }
        result.filteredResources2TableNames.put(resource, tableNames);
      } catch (final IOException e) {
        ++result.statistics.pinFailedCount;
        LOGGER.warn(
            DataNodePipeMessages.PIPE_FAILED_TO_PIN_TSFILERESOURCE, resource.getTsFilePath(), e);
        if (wasUnclosed || resourcesWithPinnedTsFile.contains(resource)) {
          result.filteredResources2TableNames.put(resource, tableNames);
        }
      }
    } finally {
      if (resourceReadLockAcquired) {
        resource.readUnlock();
      }
    }
  }

  private boolean isTsFilePartitionSnapshotCurrent(
      final TsFileManager tsFileManager,
      final long timePartition,
      final TsFileResourcesByPartition snapshot) {
    tsFileManager.readLock();
    try {
      final Pair<List<TsFileResource>, List<TsFileResource>> currentSnapshot =
          tsFileManager.getAllTsFileListForQuery(Collections.singletonList(timePartition), null);
      return areSameTsFileResources(snapshot.sequenceResources, currentSnapshot.left)
          && areSameTsFileResources(snapshot.unsequenceResources, currentSnapshot.right);
    } finally {
      tsFileManager.readUnlock();
    }
  }

  private boolean areSameTsFileResources(
      final List<TsFileResource> first, final List<TsFileResource> second) {
    if (first.size() != second.size()) {
      return false;
    }
    for (int i = 0; i < first.size(); ++i) {
      if (first.get(i) != second.get(i)) {
        return false;
      }
    }
    return true;
  }

  private Exception unpinTsFilesInPartition(final TsFilePartitionExtractionResult result) {
    Exception firstException = null;
    final Set<TsFileResource> resourcesToUnpin =
        new HashSet<>(result.filteredResources2TableNames.keySet());
    resourcesToUnpin.addAll(result.resourcesToUnpin);
    for (TsFileResource resource : resourcesToUnpin) {
      try {
        unpinHistoricalTsFileResource(resource);
      } catch (final IOException | RuntimeException e) {
        LOGGER.warn(
            DataNodePipeMessages.PIPE_FAILED_TO_UNPIN_TSFILERESOURCE_AFTER_DROPPING,
            pipeName,
            dataRegionId,
            resource.getTsFilePath(),
            e);
        if (firstException == null) {
          firstException = e;
        } else {
          firstException.addSuppressed(e);
        }
      }
      if (!resourcesWithPinnedTsFile.contains(resource)
          && !resourcesWithPinnedModFile.contains(resource)) {
        result.filteredResources2TableNames.remove(resource);
        result.resourcesToUnpin.remove(resource);
      }
    }
    return firstException;
  }

  private Exception unpinTsFilesNotInPartition(
      final TsFilePartitionExtractionResult previousResult,
      final TsFilePartitionExtractionResult currentResult) {
    Exception firstException = null;
    final Set<TsFileResource> previousResources =
        new HashSet<>(previousResult.filteredResources2TableNames.keySet());
    previousResources.addAll(previousResult.resourcesToUnpin);
    for (TsFileResource resource : previousResources) {
      if (currentResult.filteredResources2TableNames.containsKey(resource)) {
        continue;
      }
      try {
        unpinHistoricalTsFileResource(resource);
      } catch (final IOException | RuntimeException e) {
        LOGGER.warn(
            DataNodePipeMessages.PIPE_FAILED_TO_UNPIN_TSFILERESOURCE_AFTER_DROPPING,
            pipeName,
            dataRegionId,
            resource.getTsFilePath(),
            e);
        currentResult.resourcesToUnpin.add(resource);
        if (firstException == null) {
          firstException = e;
        } else {
          firstException.addSuppressed(e);
        }
      }
    }
    return firstException;
  }

  private void unpinHistoricalTsFileResource(final TsFileResource resource) throws IOException {
    final PipeTsFileResourceManager manager = PipeDataNodeResourceManager.tsfile();
    Exception firstException = null;
    if (resourcesWithPinnedTsFile.contains(resource)) {
      try {
        final File pinnedTsFile =
            PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
                resource.getTsFile(), pipeNameWithCreationTime);
        manager.decreaseFileReference(pinnedTsFile, pipeNameWithCreationTime);
        resourcesWithPinnedTsFile.remove(resource);
      } catch (final IOException | RuntimeException e) {
        firstException = e;
      }
    }
    if (resourcesWithPinnedModFile.contains(resource)) {
      try {
        final File pinnedModFile =
            PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
                resource.getExclusiveModFile().getFile(), pipeNameWithCreationTime);
        manager.decreaseFileReference(pinnedModFile, pipeNameWithCreationTime);
        resourcesWithPinnedModFile.remove(resource);
      } catch (final IOException | RuntimeException e) {
        if (firstException == null) {
          firstException = e;
        } else {
          firstException.addSuppressed(e);
        }
      }
    }
    if (firstException instanceof IOException) {
      throw (IOException) firstException;
    }
    if (firstException != null) {
      throw (RuntimeException) firstException;
    }
  }

  private boolean shouldExtractTsFileResource(
      final TsFileResource resource, final HistoricalTsFileExtractionStatistics statistics) {
    if (!isHistoricalSourceEnabled) {
      return false;
    }

    // Some resource is marked as deleted but not removed from the list.
    if (resource.isDeleted()) {
      ++statistics.skippedDeletedCount;
      return false;
    }

    // Some resource is generated by pipe. We ignore them if the pipe should not transfer pipe
    // requests.
    if (resource.isGeneratedByPipe() && !isForwardingPipeRequests) {
      ++statistics.skippedGeneratedByPipeCount;
      return false;
    }

    // Unclosed files may still have incomplete progress and time metadata. Select them
    // conservatively; the event waits for the file to close before parsing or transfer.
    if (!resource.isClosed()) {
      ++statistics.selectedByUnclosedOrClosingCount;
      return true;
    }

    if (!mayTsFileContainUnprocessedData(resource)) {
      ++statistics.skippedCoveredCount;
      return false;
    }

    if (!isTsFileResourceOverlappedWithTimeRange(resource)) {
      ++statistics.filteredByTimeOrPathCount;
      ++statistics.filteredByTimeCount;
      return false;
    }

    if (!mayTsFileResourceOverlappedWithPattern(resource)) {
      ++statistics.filteredByTimeOrPathCount;
      ++statistics.filteredByPathCount;
      return false;
    }

    ++statistics.selectedByProgressUncoveredCount;
    return true;
  }

  private boolean mayTsFileContainUnprocessedData(final TsFileResource resource) {
    final TimeWindowStateProgressIndex timeWindowStateProgressIndex =
        getTimeWindowStateProgressIndex(startIndex);
    if (Objects.nonNull(timeWindowStateProgressIndex)) {
      // The resource is closed thus the TsFileResource#getFileEndTime() is safe to use
      return timeWindowStateProgressIndex.getMinTime() <= resource.getFileEndTime();
    }

    if (pipeName.startsWith(PipeStaticMeta.CONSENSUS_PIPE_PREFIX)) {
      // For consensus pipe, we only focus on the progressIndex that is generated from local write
      // instead of replication or something else.
      ProgressIndex dedicatedProgressIndex =
          tryToExtractLocalProgressIndexForIoTV2(resource.getMaxProgressIndexAfterClose());
      return isProgressIndexNotCoveredByStartIndex(resource, dedicatedProgressIndex);
    }
    return isProgressIndexNotCoveredByStartIndex(
        resource, resource.getMaxProgressIndexAfterClose());
  }

  private boolean isProgressIndexNotCoveredByStartIndex(
      PersistentResource resource, ProgressIndex progressIndex) {
    // Ratis writes do not carry Pipe progress indexes. Minimum therefore means unknown here,
    // rather than an empty file already covered by the initial checkpoint. Replay conservatively
    // after a leader change, or successful writes can disappear from the subscription backlog.
    if (progressIndex instanceof MinimumProgressIndex
        && ConsensusFactory.RATIS_CONSENSUS.equals(
            IoTDBDescriptor.getInstance().getConfig().getDataRegionConsensusProtocolClass())) {
      return true;
    }
    final ProgressIndex innerStartIndex = getInnerProgressIndex(startIndex);
    if (innerStartIndex.isEqualOrAfter(progressIndex)
        || isProgressIndexCoveredByTimePartitionProgressIndex(
            resource, progressIndex, innerStartIndex)) {
      return false;
    }

    LOGGER.info(
        DataNodePipeMessages.PIPE_RESOURCE_MEETS_MAYTSFILECONTAINUNPROCESSEDDATA_CONDITION_EXTRACT,
        pipeName,
        dataRegionId,
        resource,
        innerStartIndex,
        progressIndex);
    return true;
  }

  private ProgressIndex getInnerProgressIndex(final ProgressIndex progressIndex) {
    return progressIndex instanceof StateProgressIndex
        ? ((StateProgressIndex) progressIndex).getInnerProgressIndex()
        : Objects.isNull(progressIndex) ? MinimumProgressIndex.INSTANCE : progressIndex;
  }

  private TimeWindowStateProgressIndex getTimeWindowStateProgressIndex(
      final ProgressIndex progressIndex) {
    return Objects.isNull(progressIndex)
        ? null
        : progressIndex.getProgressIndexByType(TimeWindowStateProgressIndex.class).orElse(null);
  }

  private boolean isProgressIndexCoveredByTimePartitionProgressIndex(
      final PersistentResource resource,
      final ProgressIndex progressIndex,
      final ProgressIndex startIndex) {
    if (!(resource instanceof TsFileResource)) {
      return false;
    }

    final TimePartitionProgressIndex timePartitionProgressIndex =
        getTimePartitionProgressIndex(startIndex);
    // Keep this check strictly partition-local, matching the reporting side. This is what makes
    // query-priority historical transfer restart-safe even when different partitions are sent in an
    // order that conflicts with the global ProgressIndex order.
    return Objects.nonNull(timePartitionProgressIndex)
        && timePartitionProgressIndex.isProgressIndexEqualOrAfter(
            ((TsFileResource) resource).getTimePartition(), progressIndex);
  }

  private TimePartitionProgressIndex getTimePartitionProgressIndex(
      final ProgressIndex progressIndex) {
    final ProgressIndex innerProgressIndex = getInnerProgressIndex(progressIndex);
    if (innerProgressIndex instanceof TimePartitionProgressIndex) {
      return (TimePartitionProgressIndex) innerProgressIndex;
    }

    if (innerProgressIndex instanceof HybridProgressIndex) {
      final ProgressIndex timePartitionProgressIndex =
          ((HybridProgressIndex) innerProgressIndex)
              .getType2Index()
              .get(ProgressIndexType.TIME_PARTITION_PROGRESS_INDEX.getType());
      if (timePartitionProgressIndex instanceof TimePartitionProgressIndex) {
        return (TimePartitionProgressIndex) timePartitionProgressIndex;
      }
    }
    return null;
  }

  private static class TsFileResourcesByPartition {

    private final List<TsFileResource> sequenceResources = new ArrayList<>();
    private final List<TsFileResource> unsequenceResources = new ArrayList<>();
  }

  private static class TsFilePartitionExtractionResult {

    private final TsFileResourcesByPartition resources;
    private final Map<TsFileResource, Set<String>> filteredResources2TableNames = new HashMap<>();
    private final Set<TsFileResource> resourcesToUnpin = new HashSet<>();
    private final HistoricalTsFileExtractionStatistics statistics =
        new HistoricalTsFileExtractionStatistics();
    private int selectedSequenceTsFileCount;
    private int selectedUnsequenceTsFileCount;

    private TsFilePartitionExtractionResult(final TsFileResourcesByPartition resources) {
      this.resources = resources;
    }
  }

  private static class HistoricalTsFileExtractionStatistics {

    private int selectedByProgressUncoveredCount;
    private int selectedByUnclosedOrClosingCount;
    private int filteredByTimeOrPathCount;
    private int filteredByTimeCount;
    private int filteredByPathCount;
    private int skippedCoveredCount;
    private int skippedDeletedCount;
    private int skippedGeneratedByPipeCount;
    private int pinFailedCount;

    private void add(final HistoricalTsFileExtractionStatistics statistics) {
      selectedByProgressUncoveredCount += statistics.selectedByProgressUncoveredCount;
      selectedByUnclosedOrClosingCount += statistics.selectedByUnclosedOrClosingCount;
      filteredByTimeOrPathCount += statistics.filteredByTimeOrPathCount;
      filteredByTimeCount += statistics.filteredByTimeCount;
      filteredByPathCount += statistics.filteredByPathCount;
      skippedCoveredCount += statistics.skippedCoveredCount;
      skippedDeletedCount += statistics.skippedDeletedCount;
      skippedGeneratedByPipeCount += statistics.skippedGeneratedByPipeCount;
      pinFailedCount += statistics.pinFailedCount;
    }
  }

  private boolean mayTsFileResourceOverlappedWithPattern(final TsFileResource resource) {
    // Trimming to avoid unnecessary file device getter
    if (isDbNameCoveredByPattern) {
      return true;
    }
    final Set<IDeviceID> deviceSet;
    try {
      final Map<IDeviceID, Boolean> deviceIsAlignedMap =
          PipeDataNodeResourceManager.tsfile()
              .getDeviceIsAlignedMapFromCache(resource.getTsFile(), false);
      deviceSet =
          Objects.nonNull(deviceIsAlignedMap) ? deviceIsAlignedMap.keySet() : resource.getDevices();
    } catch (final IOException | RuntimeException e) {
      LOGGER.warn(
          DataNodePipeMessages.PIPE_FAILED_TO_GET_DEVICES_FROM_TSFILE_1,
          pipeName,
          dataRegionId,
          resource.getTsFilePath(),
          e);
      return true;
    }

    return deviceSet.stream()
        .anyMatch(
            deviceID -> {
              if (!isModelDetected) {
                detectModel(resource);
                isModelDetected = true;
              }

              return isTableModel
                  ? (tablePattern.isTableModelDataAllowedToBeCaptured()
                      && tablePattern.matchesDatabase(resource.getDatabaseName())
                      && tablePattern.matchesTable(deviceID.getTableName()))
                  : (treePattern.isTreeModelDataAllowedToBeCaptured()
                      && treePattern.mayOverlapWithDevice(deviceID));
            });
  }

  private void detectModel(final TsFileResource resource) {
    // One source serves one data region, so the data model is decided by its database.
    final String databaseName = resource.getDatabaseName();
    this.isTableModel = PathUtils.isTableModelDatabase(databaseName);
    isDbNameCoveredByPattern =
        isTableModel
            ? tablePattern.isTableModelDataAllowedToBeCaptured()
                && tablePattern.coversDb(databaseName)
            : treePattern.isTreeModelDataAllowedToBeCaptured()
                && treePattern.coversDb(databaseName);
  }

  private boolean isTsFileResourceOverlappedWithTimeRange(final TsFileResource resource) {
    return !(resource.getFileEndTime() < historicalDataExtractionStartTime
        || historicalDataExtractionEndTime < resource.getFileStartTime());
  }

  private boolean isTsFileResourceCoveredByTimeRange(final TsFileResource resource) {
    // In particular, a sequence file's end time is not final until it is closed. Do not disable
    // row-level filtering based on the bounds observed while an asynchronous close is in flight.
    return resource.isClosed()
        && historicalDataExtractionStartTime <= resource.getFileStartTime()
        && historicalDataExtractionEndTime >= resource.getFileEndTime();
  }

  private void extractDeletions(
      List<DeletionResource> allDeletionResources, final List<PersistentResource> resourceList) {
    LOGGER.info(DataNodePipeMessages.PIPE_START_TO_EXTRACT_DELETIONS, pipeName, dataRegionId);
    long startTime = System.currentTimeMillis();
    final int originalDeletionCount = allDeletionResources.size();
    // For deletions that are filtered and will not be sent, we should manually decrease its
    // reference count. Because the initial value of referenceCount is `ReplicaNum - 1`
    allDeletionResources.stream()
        .filter(
            resource -> {
              ProgressIndex toBeCompared = resource.getProgressIndex();
              if (pipeName.startsWith(PipeStaticMeta.CONSENSUS_PIPE_PREFIX)) {
                toBeCompared = tryToExtractLocalProgressIndexForIoTV2(toBeCompared);
              }
              return !isProgressIndexNotCoveredByStartIndex(resource, toBeCompared);
            })
        .forEach(DeletionResource::decreaseReference);
    // Get deletions that should be sent.
    allDeletionResources =
        allDeletionResources.stream()
            .filter(
                resource -> {
                  ProgressIndex toBeCompared = resource.getProgressIndex();
                  if (pipeName.startsWith(PipeStaticMeta.CONSENSUS_PIPE_PREFIX)) {
                    toBeCompared = tryToExtractLocalProgressIndexForIoTV2(toBeCompared);
                  }
                  return isProgressIndexNotCoveredByStartIndex(resource, toBeCompared);
                })
            .collect(Collectors.toList());
    resourceList.addAll(allDeletionResources);
    extractedHistoricalDeletionCount = allDeletionResources.size();
    LOGGER.info(
        DataNodePipeMessages.PIPE_FINISH_TO_EXTRACT_DELETIONS_EXTRACT_DELETIONS,
        pipeName,
        dataRegionId,
        allDeletionResources.size(),
        originalDeletionCount,
        System.currentTimeMillis() - startTime);
  }

  @Override
  public synchronized Event supply() {
    if (!hasBeenStarted && StorageEngine.getInstance().isReadyForNonReadWriteFunctions()) {
      start();
    }

    if (Objects.nonNull(pendingHistoricalProgressIndexToReport)) {
      final ProgressIndex progressIndex = pendingHistoricalProgressIndexToReport;
      pendingHistoricalProgressIndexToReport = null;
      return supplyHistoricalProgressReportEvent(progressIndex);
    }

    if (Objects.isNull(pendingQueue)) {
      return null;
    }

    while (true) {
      final PersistentResource resource = pendingQueue.peek();
      if (resource == null) {
        if (shouldReportMaxHistoricalProgressIndex) {
          shouldReportMaxHistoricalProgressIndex = false;
          if (!maxSuppliedHistoricalProgressReportIndex.isEqualOrAfter(
              maxHistoricalProgressIndex)) {
            return supplyHistoricalProgressReportEvent(maxHistoricalProgressIndex);
          }
        }
        return supplyTerminateEvent();
      }

      if (resource instanceof TsFileResource) {
        final TsFileResource tsFileResource = (TsFileResource) resource;
        final boolean wasPendingTsFileInsertionCandidate =
            filteredTsFileResources2TableNames.containsKey(tsFileResource);
        if (consumeSkippedHistoricalTsFileEventIfNecessary(tsFileResource)) {
          clearReplicateIndexForResource(tsFileResource);
          pollPendingResource(wasPendingTsFileInsertionCandidate);
          if (shouldUseHistoricalTsFileQueryPriorityOrder()) {
            if (shouldReportHistoricalProgressAfterResource(tsFileResource)) {
              return supplyHistoricalProgressReportEvent(
                  getHistoricalProgressIndexAfterResource(tsFileResource));
            }
            continue;
          }
          return supplyProgressReportEvent(tsFileResource.getMaxProgressIndex());
        }

        final Event event = supplyTsFileEvent(tsFileResource);
        pollPendingResource(wasPendingTsFileInsertionCandidate);
        if (Objects.nonNull(event) && shouldReportHistoricalProgressAfterResource(tsFileResource)) {
          pendingHistoricalProgressIndexToReport =
              getHistoricalProgressIndexAfterResource(tsFileResource);
        }
        return event;
      }

      final Event event = supplyDeletionEvent((DeletionResource) resource);
      pollPendingResource(false);
      return event;
    }
  }

  private boolean shouldReportHistoricalProgressAfterResource(final PersistentResource resource) {
    return shouldUseHistoricalTsFileQueryPriorityOrder()
        && historicalProgressReportResources.remove(resource);
  }

  private ProgressIndex getHistoricalProgressIndexAfterResource(final TsFileResource resource) {
    return new TimePartitionProgressIndex(
        resource.getTimePartition(), resource.getMaxProgressIndex());
  }

  static int countPendingTsFileInsertionEvents(
      final List<PersistentResource> pendingResources,
      final Set<TsFileResource> tsFileInsertionCandidates) {
    return (int)
        pendingResources.stream()
            .filter(TsFileResource.class::isInstance)
            .map(TsFileResource.class::cast)
            .filter(tsFileInsertionCandidates::contains)
            .count();
  }

  private PersistentResource pollPendingResource(final boolean wasPendingTsFileInsertionCandidate) {
    final PersistentResource resource = pendingQueue.poll();
    if (resource != null && wasPendingTsFileInsertionCandidate) {
      pendingTsFileInsertionEventCount--;
    }
    return resource;
  }

  private Event supplyTerminateEvent() {
    final PipeTerminateEvent.HistoricalTransferSummary historicalTransferSummary =
        PipeTerminateEvent.snapshotHistoricalTransferSummary(pipeName, creationTime, dataRegionId);
    if (Objects.nonNull(historicalTransferSummary)) {
      LOGGER.info(
          DataNodePipeMessages
              .PIPE_LOG_PIPE_HISTORICAL_SOURCE_HAS_SUPPLIED_ALL_EVENTS_EMITTING_8B58DE19,
          pipeName,
          dataRegionId,
          historicalTransferSummary.toReportMessage());
    }

    final PipeTerminateEvent terminateEvent =
        new PipeTerminateEvent(
            pipeName,
            creationTime,
            pipeTaskMeta,
            dataRegionId,
            shouldTerminatePipeOnAllHistoricalEventsConsumed);
    if (!terminateEvent.increaseReferenceCount(
        PipeHistoricalDataRegionTsFileAndDeletionSource.class.getName())) {
      LOGGER.warn(
          DataNodePipeMessages.PIPE_FAILED_TO_INCREASE_REFERENCE_COUNT_FOR_2,
          pipeName,
          dataRegionId);
      return null;
    }
    isTerminateSignalSent = true;
    return terminateEvent;
  }

  protected boolean consumeSkippedHistoricalTsFileEventIfNecessary(final TsFileResource resource) {
    if (!filteredTsFileResources2TableNames.containsKey(resource)
        || !shouldSkipHistoricalTsFileEvent(resource)) {
      return false;
    }

    filteredTsFileResources2TableNames.remove(resource);
    PipeTerminateEvent.markHistoricalTsFileSkipped(pipeName, creationTime, dataRegionId);
    LOGGER.info(
        DataNodePipeMessages.PIPE_SKIP_HISTORICAL_TSFILE_BECAUSE_REALTIME_SOURCE,
        pipeName,
        dataRegionId,
        resource.getTsFilePath(),
        tsFileDedupScopeID);
    try {
      return true;
    } finally {
      try {
        unpinHistoricalTsFileResource(resource);
      } catch (final IOException | RuntimeException e) {
        LOGGER.warn(
            DataNodePipeMessages.PIPE_FAILED_TO_UNPIN_SKIPPED_HISTORICAL_TSFILERESOURCE,
            pipeName,
            dataRegionId,
            resource.getTsFilePath(),
            e);
      }
    }
  }

  protected Event supplyProgressReportEvent(final ProgressIndex progressIndex) {
    final ProgressReportEvent progressReportEvent =
        new ProgressReportEvent(pipeName, creationTime, pipeTaskMeta);
    progressReportEvent.bindProgressIndex(progressIndex);
    final boolean isReferenceCountIncreased =
        progressReportEvent.increaseReferenceCount(
            PipeHistoricalDataRegionTsFileAndDeletionSource.class.getName());
    if (!isReferenceCountIncreased) {
      LOGGER.warn(
          DataNodePipeMessages.THE_REFERENCE_COUNT_OF_THE_EVENT_CANNOT, progressReportEvent);
    }
    return isReferenceCountIncreased ? progressReportEvent : null;
  }

  private Event supplyHistoricalProgressReportEvent(final ProgressIndex progressIndex) {
    maxSuppliedHistoricalProgressReportIndex =
        maxSuppliedHistoricalProgressReportIndex.updateToMinimumEqualOrIsAfterProgressIndex(
            progressIndex);
    return supplyProgressReportEvent(progressIndex);
  }

  protected Event supplyTsFileEvent(final TsFileResource resource) {
    if (!filteredTsFileResources2TableNames.containsKey(resource)) {
      clearReplicateIndexForResource(resource);
      return shouldUseHistoricalTsFileQueryPriorityOrder()
          ? null
          : supplyProgressReportEvent(resource.getMaxProgressIndex());
    }

    if (!resourcesWithPinnedTsFile.contains(resource)) {
      boolean resourceReadLockAcquired = false;
      try {
        resource.readLock();
        resourceReadLockAcquired = true;
        if (!resourcesWithPinnedTsFile.contains(resource)) {
          final boolean modFilePinned =
              PipeDataNodeResourceManager.tsfile()
                  .pinTsFileResource(
                      resource,
                      shouldTransferModFile && !resourcesWithPinnedModFile.contains(resource),
                      pipeNameWithCreationTime);
          resourcesWithPinnedTsFile.add(resource);
          if (modFilePinned) {
            resourcesWithPinnedModFile.add(resource);
          }
        }
      } catch (final IOException e) {
        throw new PipeException(e.getMessage(), e);
      } finally {
        if (resourceReadLockAcquired) {
          resource.readUnlock();
        }
      }
    }

    boolean shouldUnpinResource = false;
    boolean shouldClearReplicateIndex = false;
    boolean isEventReferenceAcquired = false;
    PipeTsFileInsertionEvent event = null;
    try {
      event = createTsFileInsertionEvent(resource);

      if (shouldUseHistoricalTsFileQueryPriorityOrder()) {
        event.skipReportOnCommitAndGeneratedEvents();
      }

      // if using IoTV2, assign a replicateIndex for this event
      if (shouldAssignReplicateIndexForIoTV2(event)) {
        event.setReplicateIndexForIoTV2(assignReplicateIndexForResource(resource));
        LOGGER.debug(
            DataNodePipeMessages.SET_FOR_HISTORICAL_EVENT,
            pipeName,
            event.getReplicateIndexForIoTV2(),
            event);
      }

      if (sloppyPattern
          || isDbNameCoveredByPattern
          || isTsFileResourceCoveredByTablePattern(
              resource, filteredTsFileResources2TableNames.get(resource))) {
        event.skipParsingPattern();
      }
      if (sloppyTimeRange || isTsFileResourceCoveredByTimeRange(resource)) {
        event.skipParsingTime();
      }

      final boolean isReferenceCountIncreased =
          event.increaseReferenceCount(
              PipeHistoricalDataRegionTsFileAndDeletionSource.class.getName());
      if (!isReferenceCountIncreased) {
        // Unlike realtime supply, which already holds a queued event reference, this is the
        // event's first reference acquisition. The source's pin keeps the file available for retry.
        // Keep the queue entry, pin, and replicate index until an event owns the resource. A
        // failed reference acquisition must not advance historical progress past this file.
        throw new PipeException(
            String.format(
                DataNodePipeMessages.INCREASE_REFERENCE_COUNT_ERROR_HOLDER_FMT,
                event.coreReportMessage()));
      }
      isEventReferenceAcquired = true;
      filteredTsFileResources2TableNames.remove(resource);
      shouldUnpinResource = true;
      shouldClearReplicateIndex = true;
      return event;
    } finally {
      if (event != null && !isEventReferenceAcquired) {
        event.close();
      }
      if (shouldClearReplicateIndex) {
        clearReplicateIndexForResource(resource);
      }
      if (shouldUnpinResource) {
        try {
          unpinHistoricalTsFileResource(resource);
        } catch (final IOException | RuntimeException e) {
          LOGGER.warn(
              DataNodePipeMessages.PIPE_FAILED_TO_UNPIN_TSFILERESOURCE_AFTER_CREATING,
              pipeName,
              dataRegionId,
              resource.getTsFilePath());
        }
      }
    }
  }

  PipeTsFileInsertionEvent createTsFileInsertionEvent(final TsFileResource resource) {
    final PipeTsFileInsertionEvent event =
        new PipeTsFileInsertionEvent(
            isModelDetected ? isTableModel : null,
            resource.getDatabaseName(),
            resource,
            null,
            shouldTransferModFile,
            false,
            true,
            filteredTsFileResources2TableNames.get(resource),
            pipeName,
            creationTime,
            pipeTaskMeta,
            treePattern,
            tablePattern,
            userId,
            userName,
            cliHostname,
            skipIfNoPrivileges,
            historicalDataExtractionStartTime,
            historicalDataExtractionEndTime);
    event.setTsFileParser(tsFileParser);
    event.setTsFileParserPreAllocatedMemorySizeInBytes(tsFileParserPreAllocatedMemorySizeInBytes);
    return event;
  }

  private boolean shouldSkipHistoricalTsFileEvent(final TsFileResource resource) {
    return pipeName.startsWith(PipeStaticMeta.CONSENSUS_PIPE_PREFIX)
        && DataRegionConsensusImpl.getInstance() instanceof IoTConsensusV2
        && PipeTsFileEpochProgressIndexKeeper.getInstance()
            .containsTsFile(dataRegionId, tsFileDedupScopeID, resource.getTsFilePath());
  }

  private boolean isTsFileResourceCoveredByTablePattern(
      final TsFileResource resource, final Set<String> tableNames) {
    return isModelDetected
        && isTableModel
        && tablePattern.isTableModelDataAllowedToBeCaptured()
        && Objects.nonNull(resource)
        && Objects.nonNull(tableNames)
        && !tableNames.isEmpty()
        && tableNames.stream()
            .allMatch(
                tableName ->
                    tablePattern.matchesDatabase(resource.getDatabaseName())
                        && tablePattern.matchesTable(tableName));
  }

  private Event supplyDeletionEvent(final DeletionResource deletionResource) {
    final PipeDeleteDataNodeEvent event =
        new PipeDeleteDataNodeEvent(
            deletionResource.getDeleteDataNode(),
            pipeName,
            creationTime,
            pipeTaskMeta,
            treePattern,
            tablePattern,
            userId,
            userName,
            cliHostname,
            skipIfNoPrivileges,
            false);
    // if using IoTV2, assign a replicateIndex for this historical deletion event
    if (shouldAssignReplicateIndexForIoTV2(event)) {
      event.setReplicateIndexForIoTV2(assignReplicateIndexForResource(deletionResource));
      LOGGER.debug(
          DataNodePipeMessages.SET_FOR_HISTORICAL_DELETION_EVENT,
          pipeName,
          event.getReplicateIndexForIoTV2(),
          event);
    }

    if (sloppyPattern || isDbNameCoveredByPattern) {
      event.skipParsingPattern();
    }
    if (sloppyTimeRange) {
      event.skipParsingTime();
    }

    final boolean isReferenceCountIncreased =
        event.increaseReferenceCount(
            PipeHistoricalDataRegionTsFileAndDeletionSource.class.getName());
    if (!isReferenceCountIncreased) {
      LOGGER.warn(
          DataNodePipeMessages.PIPE_FAILED_TO_INCREASE_REFERENCE_COUNT_FOR,
          pipeName,
          dataRegionId,
          event);
    } else {
      Optional.ofNullable(DeletionResourceManager.getInstanceIfPresent(dataRegionId))
          .ifPresent(
              manager ->
                  event.setDeletionResource(
                      manager.getDeletionResource(event.getDeleteDataNode())));
    }
    clearReplicateIndexForResource(deletionResource);
    return isReferenceCountIncreased ? event : null;
  }

  protected boolean shouldAssignReplicateIndexForIoTV2(final EnrichedEvent event) {
    return DataRegionConsensusImpl.getInstance() instanceof IoTConsensusV2
        && IoTConsensusV2Processor.isShouldReplicate(event);
  }

  protected long assignReplicateIndexForResource(final PersistentResource resource) {
    return pendingResource2ReplicateIndexForIoTV2.computeIfAbsent(
        resource,
        ignored -> ReplicateProgressDataNodeManager.assignReplicateIndexForIoTV2(pipeName));
  }

  protected void clearReplicateIndexForResource(final PersistentResource resource) {
    pendingResource2ReplicateIndexForIoTV2.remove(resource);
  }

  @Override
  public synchronized boolean hasConsumedAll() {
    // If the pendingQueue is null when the function is called, it implies that the extractor only
    // extracts deletion thus the historical event has nothing to consume.
    return hasBeenStarted
        && (Objects.isNull(pendingQueue) || pendingQueue.isEmpty() && isTerminateSignalSent);
  }

  @Override
  public synchronized int getPendingQueueSize() {
    return Objects.nonNull(pendingQueue) ? pendingQueue.size() : 0;
  }

  @Override
  public synchronized int getPendingTsFileInsertionEventCount() {
    return pendingTsFileInsertionEventCount;
  }

  @Override
  public synchronized void close() {
    if (!isTerminateSignalSent) {
      PipeTerminateEvent.clearHistoricalTransferSummary(pipeName, creationTime, dataRegionId);
    }
    final Set<TsFileResource> pinnedResources = new HashSet<>(resourcesWithPinnedTsFile);
    pinnedResources.addAll(resourcesWithPinnedModFile);
    for (TsFileResource resource : pinnedResources) {
      try {
        unpinHistoricalTsFileResource(resource);
      } catch (final IOException | RuntimeException e) {
        LOGGER.warn(
            DataNodePipeMessages.PIPE_FAILED_TO_UNPIN_TSFILERESOURCE_AFTER_DROPPING,
            pipeName,
            dataRegionId,
            resource.getTsFilePath(),
            e);
      }
    }
    if (Objects.nonNull(pendingQueue)) {
      pendingQueue.clear();
      pendingQueue = null;
    }
    pendingTsFileInsertionEventCount = 0;
    pendingResource2ReplicateIndexForIoTV2.clear();
    historicalProgressReportResources.clear();
    pendingHistoricalProgressIndexToReport = null;
  }
}
