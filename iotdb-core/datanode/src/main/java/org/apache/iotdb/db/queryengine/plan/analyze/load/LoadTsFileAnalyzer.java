/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.queryengine.plan.analyze.load;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.auth.AuthException;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferIntegrityUtils;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.common.SqlDialect;
import org.apache.iotdb.commons.queryengine.utils.TimestampPrecisionUtils;
import org.apache.iotdb.commons.utils.RetryUtils;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.load.LoadAnalyzeException;
import org.apache.iotdb.db.exception.load.LoadAnalyzeInvalidPathException;
import org.apache.iotdb.db.exception.load.LoadAnalyzeMissingDatabaseException;
import org.apache.iotdb.db.exception.load.LoadAnalyzeMissingSchemaException;
import org.apache.iotdb.db.exception.load.LoadAnalyzeTypeMismatchException;
import org.apache.iotdb.db.exception.load.LoadEmptyFileException;
import org.apache.iotdb.db.exception.load.LoadFileException;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.plan.analyze.ClusterPartitionFetcher;
import org.apache.iotdb.db.queryengine.plan.analyze.IAnalysis;
import org.apache.iotdb.db.queryengine.plan.analyze.IPartitionFetcher;
import org.apache.iotdb.db.queryengine.plan.analyze.schema.ClusterSchemaFetcher;
import org.apache.iotdb.db.queryengine.plan.analyze.schema.ISchemaFetcher;
import org.apache.iotdb.db.queryengine.plan.planner.LocalExecutionPlanner;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.LoadTsFile;
import org.apache.iotdb.db.queryengine.plan.statement.crud.LoadTsFileStatement;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.utils.TsFileResourceUtils;
import org.apache.iotdb.db.storageengine.dataregion.utils.TsFileTableSchemaRegistrationUtils;
import org.apache.iotdb.db.storageengine.load.TsFileStructureCorruptionUtils;
import org.apache.iotdb.db.storageengine.load.active.ActiveLoadPathHelper;
import org.apache.iotdb.db.storageengine.load.converter.LoadTsFileDataTypeConverter;
import org.apache.iotdb.db.storageengine.load.converter.PipeTsFileConversionTaskManager;
import org.apache.iotdb.db.storageengine.load.metrics.LoadTsFileCostMetricsSet;
import org.apache.iotdb.db.storageengine.load.util.LoadProgressLog;
import org.apache.iotdb.db.storageengine.load.util.LoadUtil;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.TsFileSequenceReaderTimeseriesMetadataIterator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.apache.iotdb.db.queryengine.plan.execution.config.TableConfigTaskVisitor.DATABASE_NOT_SPECIFIED;
import static org.apache.iotdb.db.storageengine.load.config.LoadTsFileConfigurator.AUTO_CREATE_SCHEMA_KEY;
import static org.apache.iotdb.db.storageengine.load.metrics.LoadTsFileCostMetricsSet.ANALYSIS;
import static org.apache.iotdb.db.storageengine.load.metrics.LoadTsFileCostMetricsSet.ANALYSIS_ASYNC_MOVE;

public class LoadTsFileAnalyzer implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(LoadTsFileAnalyzer.class);

  private static final LoadTsFileCostMetricsSet LOAD_TSFILE_COST_METRICS_SET =
      LoadTsFileCostMetricsSet.getInstance();

  final IPartitionFetcher partitionFetcher = ClusterPartitionFetcher.getInstance();
  final ISchemaFetcher schemaFetcher = ClusterSchemaFetcher.getInstance();
  private final Metadata metadata = LocalExecutionPlanner.getInstance().metadata;

  final MPPQueryContext context;

  // Statement related
  private final LoadTsFileStatement
      loadTsFileTreeStatement; // only used when constructed from tree model SQL
  private final LoadTsFile
      loadTsFileTableStatement; // only used when constructed from table model SQL
  private final boolean
      isTableModelStatement; // Whether the statement itself is table model or not (not the TsFiles)
  private final String statementString;
  private final boolean isGeneratedByPipe;

  private final List<File> tsFiles;
  private final List<Boolean> isMiniTsFile;
  private boolean isMiniTsFileConverted = false;
  private final List<Boolean> isTableModelTsFile;
  private int isTableModelTsFileReliableIndex = -1;

  // Progress of the analysis of the whole file list: the per-file detail is debug, the progress of
  // the stage itself is info for a user LOAD and debug for one generated by a pipe.
  private long totalTsFileBytes;
  private long analyzedTsFileBytes;
  private long analysisStartNanos;
  private int lastAnalyzeProgressBucket = -1;
  private long lastAnalyzeProgressLogNanos;

  // User specified configs
  private final int databaseLevel;
  private String databaseForTableData;
  private final boolean isAsyncLoad;
  private final boolean isVerifySchema;
  private final boolean isAutoCreateSchemaRequested;
  private final boolean isAutoCreateSchemaEnabled;
  private final boolean isAutoCreateDatabase;
  private final boolean isDeleteAfterLoad;
  private final boolean isConvertOnTypeMismatch;
  private final long tabletConversionThresholdBytes;

  // Schema creators for tree and table
  private TreeSchemaAutoCreatorAndVerifier treeSchemaAutoCreatorAndVerifier;
  private LoadTsFileTableSchemaCache tableSchemaCache;

  public LoadTsFileAnalyzer(
      LoadTsFileStatement loadTsFileStatement, boolean isGeneratedByPipe, MPPQueryContext context) {
    this.context = context;

    this.loadTsFileTreeStatement = loadTsFileStatement;
    this.loadTsFileTableStatement = null;
    this.isTableModelStatement = false;
    this.statementString = loadTsFileStatement.toString();
    this.isGeneratedByPipe = isGeneratedByPipe;

    this.tsFiles = loadTsFileStatement.getTsFiles();
    this.isMiniTsFile = new ArrayList<>(Collections.nCopies(this.tsFiles.size(), false));
    this.isTableModelTsFile = new ArrayList<>(Collections.nCopies(this.tsFiles.size(), false));

    this.databaseLevel = loadTsFileStatement.getDatabaseLevel();
    this.databaseForTableData = loadTsFileStatement.getDatabase();
    this.isAsyncLoad = loadTsFileStatement.isAsyncLoad();
    this.isVerifySchema = loadTsFileStatement.isVerifySchema();
    this.isAutoCreateSchemaRequested = loadTsFileStatement.isAutoCreateSchema();
    this.isAutoCreateSchemaEnabled =
        IoTDBDescriptor.getInstance().getConfig().isAutoCreateSchemaEnabled()
            && isAutoCreateSchemaRequested
            && (context == null
                || context.getSession() == null
                || context.getSession().isEnableAutoCreateSchema());
    this.isAutoCreateDatabase = loadTsFileStatement.isAutoCreateDatabase();
    this.isDeleteAfterLoad = loadTsFileStatement.isDeleteAfterLoad();
    this.isConvertOnTypeMismatch = loadTsFileStatement.isConvertOnTypeMismatch();
    this.tabletConversionThresholdBytes = loadTsFileStatement.getTabletConversionThresholdBytes();
  }

  public LoadTsFileAnalyzer(
      LoadTsFile loadTsFileTableStatement, boolean isGeneratedByPipe, MPPQueryContext context) {
    this.context = context;

    this.loadTsFileTreeStatement = null;
    this.loadTsFileTableStatement = loadTsFileTableStatement;
    this.isTableModelStatement = true;
    this.statementString = loadTsFileTableStatement.toString();
    this.isGeneratedByPipe = isGeneratedByPipe;

    this.tsFiles = loadTsFileTableStatement.getTsFiles();
    this.isMiniTsFile = new ArrayList<>(Collections.nCopies(this.tsFiles.size(), false));
    this.isTableModelTsFile = new ArrayList<>(Collections.nCopies(this.tsFiles.size(), false));

    this.databaseLevel = loadTsFileTableStatement.getDatabaseLevel();
    this.databaseForTableData = loadTsFileTableStatement.getDatabase();
    this.isAsyncLoad = loadTsFileTableStatement.isAsyncLoad();
    this.isVerifySchema = loadTsFileTableStatement.isVerifySchema();
    this.isAutoCreateSchemaRequested = loadTsFileTableStatement.isAutoCreateSchema();
    this.isAutoCreateSchemaEnabled =
        IoTDBDescriptor.getInstance().getConfig().isAutoCreateSchemaEnabled()
            && isAutoCreateSchemaRequested
            && (context == null
                || context.getSession() == null
                || context.getSession().isEnableAutoCreateSchema());
    this.isAutoCreateDatabase = loadTsFileTableStatement.isAutoCreateDatabase();
    this.isDeleteAfterLoad = loadTsFileTableStatement.isDeleteAfterLoad();
    this.isConvertOnTypeMismatch = loadTsFileTableStatement.isConvertOnTypeMismatch();
    this.tabletConversionThresholdBytes =
        loadTsFileTableStatement.getTabletConversionThresholdBytes();
  }

  protected String getStatementString() {
    return statementString;
  }

  protected int getDatabaseLevel() {
    return databaseLevel;
  }

  protected boolean isVerifySchema() {
    return isVerifySchema;
  }

  protected boolean isAutoCreateDatabase() {
    return isAutoCreateDatabase;
  }

  protected boolean isAutoCreateSchemaEnabled() {
    return isAutoCreateSchemaEnabled;
  }

  protected boolean isAutoCreateSchemaRequested() {
    return isAutoCreateSchemaRequested;
  }

  protected boolean isConvertOnTypeMismatch() {
    return isConvertOnTypeMismatch;
  }

  public IAnalysis analyzeFileByFile(IAnalysis analysis) {
    if (!checkBeforeAnalyzeFileByFile(analysis)) {
      return analysis;
    }

    if (isAsyncLoad && doAsyncLoad(analysis)) {
      return analysis;
    }

    logAnalysisStart();

    try {
      if (!doAnalyzeFileByFile(analysis)) {
        return analysis;
      }

      final long startTime = System.nanoTime();
      try {
        // flush remaining metadata of tree-model, currently no need for table-model
        if (treeSchemaAutoCreatorAndVerifier != null) {
          treeSchemaAutoCreatorAndVerifier.flush();
        }
      } finally {
        LoadTsFileCostMetricsSet.getInstance()
            .recordPhaseTimeCost(ANALYSIS, System.nanoTime() - startTime);
      }
    } catch (AuthException e) {
      setFailAnalysisForAuthException(analysis, e);
      return analysis;
    } catch (LoadAnalyzeException e) {
      executeTabletConversionOnException(analysis, e);
      return analysis;
    } catch (Exception e) {
      if (setTemporaryUnavailableStatusIfNecessary(analysis, e)) {
        return analysis;
      }
      final String exceptionMessage =
          String.format(
              DataNodeQueryMessages
                  .EXCEPTION_AUTO_CREATE_OR_VERIFY_SCHEMA_ERROR_WHEN_EXECUTING_STATEMENT_ARG_DETAIL_ARG_B6C9E02E,
              getStatementString(),
              e.getMessage() == null ? e.getClass().getName() : e.getMessage());
      LOGGER.warn(exceptionMessage, e);
      analysis.setFinishQueryAfterAnalyze(true);
      analysis.setFailStatus(RpcUtils.getStatus(TSStatusCode.LOAD_FILE_ERROR, exceptionMessage));
      return analysis;
    }

    logAnalysisFinished();

    setTsFileModelInfoToStatement();
    if (reconstructStatementIfMiniFileConverted()) {
      // All mini tsfiles are converted to tablets, so the analysis is finished.
      analysis.setFinishQueryAfterAnalyze(true);
      analysis.setFailStatus(RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS));
      return analysis;
    }

    // Still some tsfiles are not converted to tablets, so the load process should continue.
    setRealStatement(analysis);
    return analysis;
  }

  private boolean checkBeforeAnalyzeFileByFile(IAnalysis analysis) {
    if (!Objects.equals(TSFileDescriptor.getInstance().getConfig().getEncryptType(), "UNENCRYPTED")
        && !Objects.equals(
            TSFileDescriptor.getInstance().getConfig().getEncryptType(),
            "org.apache.tsfile.encrypt.UNENCRYPTED")) {
      analysis.setFinishQueryAfterAnalyze(true);
      analysis.setFailStatus(
          RpcUtils.getStatus(
              TSStatusCode.LOAD_FILE_ERROR,
              DataNodeQueryMessages
                  .MESSAGE_TSFILE_ENCRYPTION_IS_ENABLED_AND_THE_LOAD_TSFILE_FUNCTION_IS_DISABLED_7CB357EE));
      return false;
    }

    // check if the system is read only
    if (CommonDescriptor.getInstance().getConfig().isReadOnly()) {
      LOGGER.info(
          DataNodeQueryMessages
              .LOADTSFILEANALYZER_CURRENT_DATANODE_IS_READ_ONLY_WILL_TRY_TO_CONVERT_TO_TABLETS_AND);
    }

    return true;
  }

  private boolean doAsyncLoad(final IAnalysis analysis) {
    final long startTime = System.nanoTime();
    try {
      final String databaseName;
      if (Objects.nonNull(databaseForTableData)
          || (Objects.nonNull(context) && context.getDatabaseName().isPresent())) {
        databaseName =
            Objects.nonNull(databaseForTableData)
                ? databaseForTableData
                : context.getDatabaseName().get();
      } else {
        databaseName = null;
      }
      // The active loader uses a new session, so carry the effective policy with it.
      final Map<String, String> activeLoadAttributes =
          ActiveLoadPathHelper.buildAttributes(
              databaseName,
              databaseLevel,
              isConvertOnTypeMismatch,
              isVerifySchema,
              isAutoCreateSchemaEnabled,
              tabletConversionThresholdBytes,
              isGeneratedByPipe,
              Objects.nonNull(context) && Objects.nonNull(context.getSession())
                  ? context.getUsername()
                  : null);

      if (LoadUtil.loadTsFileAsyncToActiveDir(tsFiles, activeLoadAttributes, isDeleteAfterLoad)) {
        analysis.setFinishQueryAfterAnalyze(true);
        setRealStatement(analysis);
        return true;
      }
      LOGGER.info(DataNodeQueryMessages.ASYNC_LOAD_HAS_FAILED_AND_IS_NOW_TRYING);
      return false;
    } finally {
      LoadTsFileCostMetricsSet.getInstance()
          .recordPhaseTimeCost(ANALYSIS_ASYNC_MOVE, System.nanoTime() - startTime);
    }
  }

  private boolean doAnalyzeFileByFile(IAnalysis analysis) {
    // analyze tsfile metadata file by file
    for (int i = 0, tsfileNum = tsFiles.size(); i < tsfileNum; i++) {
      final File tsFile = tsFiles.get(i);
      // The analyzer may delete the source file on the ON_SUCCESS DELETE path, so its size must be
      // captured before the analysis to keep the byte progress of the stage accurate.
      final long tsFileLength = tsFile.length();

      if (tsFileLength == 0L) {
        if (LOGGER.isWarnEnabled()) {
          LOGGER.warn(DataNodeQueryMessages.TSFILE_IS_EMPTY, tsFile.getPath());
        }
        logAnalyzeProgress(tsFile, tsFileLength, i + 1, tsfileNum, 0L);
        continue;
      }

      final long startTime = System.nanoTime();
      try {
        analyzeSingleTsFile(tsFile, i);
        logAnalyzeProgress(tsFile, tsFileLength, i + 1, tsfileNum, System.nanoTime() - startTime);
      } catch (AuthException e) {
        setFailAnalysisForAuthException(analysis, e);
        return false;
      } catch (LoadAnalyzeException e) {
        executeTabletConversionOnException(analysis, e);
        // just return false to STOP the analysis process,
        // the real result on the conversion will be set in the analysis.
        return false;
      } catch (BufferUnderflowException e) {
        LOGGER.warn(
            DataNodeQueryMessages.THE_FILE_ARG_IS_NOT_A_VALID_TSFILE_PLEASE_CHECK_THE_INPUT_FILE,
            tsFile.getPath(),
            e);
        throw new SemanticException(
            String.format(
                DataNodeQueryMessages.THE_FILE_S_IS_NOT_A_VALID_TSFILE_PLEASE_CHECK_THE_INPUT_FILE,
                tsFile.getPath()));
      } catch (Exception e) {
        if (setTemporaryUnavailableStatusIfNecessary(analysis, e)) {
          return false;
        }
        final String exceptionMessage =
            String.format(
                DataNodeQueryMessages.EXCEPTION_LOADING_FILE_ARG_FAILED_DETAIL_ARG_C161A17F,
                tsFile.getPath(),
                e.getMessage() == null ? e.getClass().getName() : e.getMessage());
        LOGGER.warn(exceptionMessage, e);
        analysis.setFinishQueryAfterAnalyze(true);
        analysis.setFailStatus(RpcUtils.getStatus(TSStatusCode.LOAD_FILE_ERROR, exceptionMessage));
        return false;
      } finally {
        LoadTsFileCostMetricsSet.getInstance()
            .recordPhaseTimeCost(ANALYSIS, System.nanoTime() - startTime);
      }
    }

    return true;
  }

  /**
   * Logs the analysis of one TsFile at debug, and the progress of the whole file list at info
   * (debug for a pipe-generated LOAD): the first file, every ten percent, and at least every {@link
   * LoadProgressLog#DEFAULT_LOG_INTERVAL_NANOS} within one bucket.
   */
  private void logAnalyzeProgress(
      final File tsFile,
      final long tsFileLength,
      final int analyzedTsFileNum,
      final int totalTsFileNum,
      final long costNanos) {
    analyzedTsFileBytes += tsFileLength;

    final boolean debugEnabled = LOGGER.isDebugEnabled();
    final boolean infoEnabled = !isGeneratedByPipe && LOGGER.isInfoEnabled();
    if (!debugEnabled && !infoEnabled) {
      return;
    }

    if (debugEnabled) {
      LOGGER.debug(
          DataNodeQueryMessages
              .LOG_LOAD_ANALYSIS_STAGE_TSFILE_ARG_ARG_ARG_ANALYZED_IN_ARG_MS_PROGRESS_ARG_PERCENT_318700FB,
          analyzedTsFileNum,
          totalTsFileNum,
          tsFile.getPath(),
          TimeUnit.NANOSECONDS.toMillis(costNanos),
          LoadProgressLog.formatPercent(totalTsFileNum, analyzedTsFileNum));
    }

    final long nowNanos = System.nanoTime();
    if (!LoadProgressLog.shouldLogProgress(
        totalTsFileBytes,
        analyzedTsFileBytes,
        lastAnalyzeProgressBucket,
        lastAnalyzeProgressLogNanos,
        nowNanos)) {
      return;
    }
    lastAnalyzeProgressBucket =
        LoadProgressLog.progressBucket(totalTsFileBytes, analyzedTsFileBytes);
    lastAnalyzeProgressLogNanos = nowNanos;

    final long elapsedNanos = nowNanos - analysisStartNanos;
    final String progress = LoadProgressLog.formatPercent(totalTsFileBytes, analyzedTsFileBytes);
    final String rate = LoadProgressLog.formatMegaBytesPerSecond(analyzedTsFileBytes, elapsedNanos);
    final long remainingSeconds =
        LoadProgressLog.estimateRemainingSeconds(
            totalTsFileBytes, analyzedTsFileBytes, elapsedNanos);
    if (isGeneratedByPipe) {
      LOGGER.debug(
          DataNodeQueryMessages
              .LOAD_ANALYSIS_STAGE_ARG_ARG_TSFILES_HAVE_BEEN_ANALYZED_PROGRESS_ARG_PERCENT,
          analyzedTsFileNum,
          totalTsFileNum,
          progress,
          rate,
          remainingSeconds);
    } else {
      LOGGER.info(
          DataNodeQueryMessages
              .LOAD_ANALYSIS_STAGE_ARG_ARG_TSFILES_HAVE_BEEN_ANALYZED_PROGRESS_ARG_PERCENT,
          analyzedTsFileNum,
          totalTsFileNum,
          progress,
          rate,
          remainingSeconds);
    }
  }

  private void logAnalysisStart() {
    totalTsFileBytes = 0L;
    analyzedTsFileBytes = 0L;
    for (final File tsFile : tsFiles) {
      totalTsFileBytes += tsFile.length();
    }
    analysisStartNanos = System.nanoTime();
    lastAnalyzeProgressBucket = -1;
    lastAnalyzeProgressLogNanos = analysisStartNanos;

    if (isGeneratedByPipe) {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(
            DataNodeQueryMessages
                .LOG_LOAD_ANALYSIS_STAGE_ANALYZING_ARG_TSFILES_ARG_BYTES_IN_TOTAL_066251CF,
            tsFiles.size(),
            totalTsFileBytes);
      }
    } else {
      LOGGER.info(
          DataNodeQueryMessages
              .LOG_LOAD_ANALYSIS_STAGE_ANALYZING_ARG_TSFILES_ARG_BYTES_IN_TOTAL_066251CF,
          tsFiles.size(),
          totalTsFileBytes);
    }
  }

  private void logAnalysisFinished() {
    final long elapsedNanos = System.nanoTime() - analysisStartNanos;
    final long costMillis = TimeUnit.NANOSECONDS.toMillis(elapsedNanos);
    final String rate = LoadProgressLog.formatMegaBytesPerSecond(analyzedTsFileBytes, elapsedNanos);
    if (isGeneratedByPipe) {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(
            DataNodeQueryMessages
                .LOG_LOAD_ANALYSIS_STAGE_FINISHED_ARG_TSFILES_ARG_BYTES_ANALYZED_IN_ARG_MS_ARG_MB_S_0DF2E133,
            tsFiles.size(),
            totalTsFileBytes,
            costMillis,
            rate);
      }
    } else {
      LOGGER.info(
          DataNodeQueryMessages
              .LOG_LOAD_ANALYSIS_STAGE_FINISHED_ARG_TSFILES_ARG_BYTES_ANALYZED_IN_ARG_MS_ARG_MB_S_0DF2E133,
          tsFiles.size(),
          totalTsFileBytes,
          costMillis,
          rate);
    }
  }

  private void analyzeSingleTsFile(final File tsFile, int i) throws Exception {
    final SessionInfo sessionInfo = context.getSession();
    try {
      final TsFileSequenceReader reader;
      try {
        reader = new TsFileSequenceReader(tsFile.getAbsolutePath());
      } catch (final Exception e) {
        if (TsFileStructureCorruptionUtils.isStructureCorruption(e)) {
          throw new LoadFileException(
              TsFileStructureCorruptionUtils.createDiagnosticMessage(tsFile, -1, e), e);
        }
        throw e;
      }
      try (reader) {
        try {
          // check whether the tsfile is tree-model or not
          final Map<String, TableSchema> tableSchemaMap = reader.getTableSchemaMap();
          final boolean isTableModelFile = detectTableModelTsFile(reader, tableSchemaMap);
          if (LOGGER.isDebugEnabled()) {
            LOGGER.debug(
                DataNodeQueryMessages.TSFILE_ARG_IS_A_ARG_MODEL_FILE,
                tsFile.getPath(),
                isTableModelFile ? "table" : "tree");
          }

          // can be reused when constructing tsfile resource
          final TsFileSequenceReaderTimeseriesMetadataIterator timeseriesMetadataIterator =
              new TsFileSequenceReaderTimeseriesMetadataIterator(
                  reader,
                  !isTableModelFile, // currently we only need chunk metadata for tree model files
                  IoTDBDescriptor.getInstance()
                      .getConfig()
                      .getLoadTsFileAnalyzeSchemaBatchReadTimeSeriesMetadataCount());

          // check if the tsfile is empty
          if (!timeseriesMetadataIterator.hasNext()) {
            throw new LoadEmptyFileException(tsFile.getAbsolutePath());
          }

          // check whether the encrypt type of the tsfile is supported
          final EncryptParameter param = reader.getEncryptParam();
          if (!Objects.equals(param.getType(), EncryptUtils.getEncryptParameter().getType())
              || !Arrays.equals(param.getKey(), EncryptUtils.getEncryptParameter().getKey())) {
            throw new SemanticException(
                DataNodeQueryMessages.THE_ENCRYPTION_WAY_OF_THE_TSFILE_IS_NOT);
          }

          this.isTableModelTsFile.set(i, isTableModelFile);
          this.isTableModelTsFileReliableIndex = i;

          if (0 <= tabletConversionThresholdBytes
              && tsFile.length() <= tabletConversionThresholdBytes) {
            if (!isTableModelFile
                && !isConvertOnTypeMismatch
                && treeSchemaAutoCreatorAndVerifier != null) {
              treeSchemaAutoCreatorAndVerifier.flush();
            }
            final long startTime = System.nanoTime();
            try {
              if (!isTableModelFile) {
                checkMiniFileTreeWritePermission(tsFile, reader);
              }
              if (handleSingleMiniFile(i)) {
                return;
              }
            } finally {
              LOAD_TSFILE_COST_METRICS_SET.recordPhaseTimeCost(
                  LoadTsFileCostMetricsSet.ANALYSIS_CAST_TABLETS, System.nanoTime() - startTime);
            }
          }

          if (isTableModelFile) {
            final SessionInfo newSessionInfo =
                new SessionInfo(sessionInfo, sessionInfo.getZoneId(), SqlDialect.TABLE);
            context.setSession(newSessionInfo);
            doAnalyzeSingleTableFile(tsFile, reader, timeseriesMetadataIterator, tableSchemaMap);
          } else {
            final SessionInfo newSessionInfo =
                new SessionInfo(sessionInfo, sessionInfo.getZoneId(), SqlDialect.TREE);
            context.setSession(newSessionInfo);
            doAnalyzeSingleTreeFile(tsFile, reader, timeseriesMetadataIterator);
          }
        } catch (final Exception e) {
          if (TsFileStructureCorruptionUtils.isStructureCorruption(e)
              && !TsFileStructureCorruptionUtils.hasDiagnosticMessage(e)) {
            long corruptionOffset = -1;
            try {
              corruptionOffset = reader.position();
            } catch (final IOException ignored) {
            }
            throw new LoadFileException(
                TsFileStructureCorruptionUtils.createDiagnosticMessage(tsFile, corruptionOffset, e),
                e);
          }
          throw e;
        }
      }
    } catch (final LoadEmptyFileException loadEmptyFileException) {
      LOGGER.warn(
          DataNodeQueryMessages.EMPTY_FILE_DETECTED_WILL_SKIP_LOADING_THIS_FILE,
          tsFile.getAbsolutePath());
      if (isDeleteAfterLoad) {
        deleteFile(tsFile);
        deleteFile(new File(LoadUtil.getTsFileResourcePath(tsFile.getAbsolutePath())));
        deleteFile(ModificationFile.getExclusiveMods(tsFile));
        deleteFile(new File(LoadUtil.getTsFileModsV1Path(tsFile.getAbsolutePath())));
      }
    } finally {
      // reset the session info to the original one
      context.setSession(sessionInfo);
    }
  }

  /**
   * Whether the TsFile is a table-model file. The explicit file property is authoritative, so a
   * table-model file whose TableSchema map is empty is not mistaken for a tree-model file. Files
   * written before the property existed fall back to the non-empty TableSchema map.
   */
  static boolean detectTableModelTsFile(
      final TsFileSequenceReader reader, final Map<String, TableSchema> tableSchemaMap)
      throws IOException {
    // Keep the cheap map check first so that a normal file never reads the metadata again.
    return (Objects.nonNull(tableSchemaMap) && !tableSchemaMap.isEmpty())
        || TsFileTableSchemaRegistrationUtils.isTableModel(reader.readFileMetadata());
  }

  private void deleteFile(final File file) {
    try {
      RetryUtils.retryOnException(
          () -> {
            Files.deleteIfExists(file.toPath());
            return null;
          });
    } catch (final Exception e) {
      LOGGER.warn(DataNodeQueryMessages.DELETE_AFTER_LOADING_ERROR, file, e);
    }
  }

  private boolean handleSingleMiniFile(final int i)
      throws FileNotFoundException, LoadFileException {
    final LoadTsFileDataTypeConverter loadTsFileDataTypeConverter =
        new LoadTsFileDataTypeConverter(context, isGeneratedByPipe);

    final TSStatus status =
        isTableModelTsFile.get(i)
            ? loadTsFileDataTypeConverter
                .convertForTableModel(createTableConversionStatement(tsFiles.get(i)))
                .orElse(null)
            : loadTsFileDataTypeConverter
                .convertForTreeModel(createTreeConversionStatement(tsFiles.get(i)))
                .orElse(null);

    if (status == null || !loadTsFileDataTypeConverter.isSuccessful(status)) {
      LOGGER.warn(
          DataNodeQueryMessages
              .LOAD_FAILED_TO_CONVERT_MINI_TSFILE_ARG_TO_TABLETS_FROM_STATEMENT_ARG_STATUS_ARG,
          tsFiles.get(i).getPath(),
          isTableModelStatement ? loadTsFileTableStatement : loadTsFileTreeStatement,
          status);
      if (status != null && PipeTransferIntegrityUtils.isStructureCorruption(status.getMessage())) {
        throw new LoadFileException(status.getMessage());
      }
      return false;
    }

    // A mark of successful conversion
    isMiniTsFile.set(i, Boolean.TRUE);
    isMiniTsFileConverted = true;

    addTsFileResource(null);
    addWritePointCount(0);
    return true;
  }

  private void checkMiniFileTreeWritePermission(
      final File tsFile, final TsFileSequenceReader reader)
      throws IOException, LoadAnalyzeException, AuthException {
    final TsFileResource tsFileResource = constructTsFileResource(reader, tsFile);
    final TreeSchemaAutoCreatorAndVerifier verifier = getOrCreateTreeSchemaVerifier();
    verifier.setCurrentModificationsAndTimeIndex(tsFileResource, reader);

    final TsFileSequenceReaderTimeseriesMetadataIterator timeseriesMetadataIterator =
        new TsFileSequenceReaderTimeseriesMetadataIterator(
            reader,
            true,
            IoTDBDescriptor.getInstance()
                .getConfig()
                .getLoadTsFileAnalyzeSchemaBatchReadTimeSeriesMetadataCount());
    while (timeseriesMetadataIterator.hasNext()) {
      final Map<IDeviceID, List<TimeseriesMetadata>> device2TimeseriesMetadata =
          timeseriesMetadataIterator.next();
      TsFileResourceUtils.updateTsFileResource(
          device2TimeseriesMetadata,
          tsFileResource,
          IoTDBDescriptor.getInstance().getConfig().isCacheLastValuesForLoad());
      verifier.setCurrentTimeIndex(tsFileResource.getTimeIndex());
      for (final Map.Entry<IDeviceID, List<TimeseriesMetadata>> entry :
          device2TimeseriesMetadata.entrySet()) {
        try {
          verifier.checkWritePermission(Collections.singletonMap(entry.getKey(), entry.getValue()));
        } catch (LoadAnalyzeInvalidPathException ignored) {
          // Let conversion report invalid paths in file order, after processing earlier tablets.
        }
      }
    }
  }

  private void doAnalyzeSingleTreeFile(
      final File tsFile,
      final TsFileSequenceReader reader,
      final TsFileSequenceReaderTimeseriesMetadataIterator timeseriesMetadataIterator)
      throws IOException, LoadAnalyzeException, AuthException {
    // construct tsfile resource
    final TsFileResource tsFileResource = constructTsFileResource(reader, tsFile);

    long writePointCount = 0;

    getOrCreateTreeSchemaVerifier().setCurrentModificationsAndTimeIndex(tsFileResource, reader);

    final boolean isAutoCreateSchemaOrVerifySchemaEnabled =
        isAutoCreateSchemaEnabled || isVerifySchema();
    while (timeseriesMetadataIterator.hasNext()) {
      final Map<IDeviceID, List<TimeseriesMetadata>> device2TimeseriesMetadata =
          timeseriesMetadataIterator.next();

      // Update time index no matter if resource file exists or not, because resource file may be
      // untrusted
      TsFileResourceUtils.updateTsFileResource(
          device2TimeseriesMetadata,
          tsFileResource,
          IoTDBDescriptor.getInstance().getConfig().isCacheLastValuesForLoad());
      getOrCreateTreeSchemaVerifier().setCurrentTimeIndex(tsFileResource.getTimeIndex());

      if (isAutoCreateSchemaOrVerifySchemaEnabled) {
        getOrCreateTreeSchemaVerifier().autoCreateAndVerify(reader, device2TimeseriesMetadata);
      } else {
        getOrCreateTreeSchemaVerifier().checkWritePermission(device2TimeseriesMetadata);
      }

      // TODO: how to get the correct write point count when
      //  !isAutoCreateSchemaOrVerifySchemaEnabled
      writePointCount += getWritePointCount(device2TimeseriesMetadata);
    }
    if (isAutoCreateSchemaOrVerifySchemaEnabled) {
      getOrCreateTreeSchemaVerifier().flushAndClearDeviceIsAlignedCacheIfNecessary();
    }

    TimestampPrecisionUtils.checkTimestampPrecision(tsFileResource.getFileEndTime());
    tsFileResource.toNormalStatus();

    addTsFileResource(tsFileResource);
    addWritePointCount(writePointCount);
  }

  private void doAnalyzeSingleTableFile(
      final File tsFile,
      final TsFileSequenceReader reader,
      final TsFileSequenceReaderTimeseriesMetadataIterator timeseriesMetadataIterator,
      final Map<String, TableSchema> tableSchemaMap)
      throws IOException, LoadAnalyzeException {
    // construct tsfile resource
    final TsFileResource tsFileResource = constructTsFileResource(reader, tsFile);

    long writePointCount = 0;

    if (Objects.isNull(databaseForTableData)) {
      // If database is not specified, use the database from current session.
      // If still not specified, throw an exception.
      final Optional<String> dbName = context.getDatabaseName();
      if (dbName.isPresent()) {
        databaseForTableData = dbName.get();
        if (isTableModelStatement) {
          loadTsFileTableStatement.setDatabase(dbName.get());
        } else {
          loadTsFileTreeStatement.setDatabase(dbName.get());
        }
      } else {
        throw new SemanticException(DATABASE_NOT_SPECIFIED);
      }
    }

    getOrCreateTableSchemaCache().setDatabase(databaseForTableData);
    getOrCreateTableSchemaCache().setTableSchemaMap(tableSchemaMap);
    getOrCreateTableSchemaCache().setCurrentModificationsAndTimeIndex(tsFileResource, reader);

    while (timeseriesMetadataIterator.hasNext()) {
      final Map<IDeviceID, List<TimeseriesMetadata>> device2TimeseriesMetadata =
          timeseriesMetadataIterator.next();

      // Update time index no matter if resource file exists or not, because resource file may be
      // untrusted
      TsFileResourceUtils.updateTsFileResource(
          device2TimeseriesMetadata,
          tsFileResource,
          IoTDBDescriptor.getInstance().getConfig().isCacheLastValuesForLoad());
      getOrCreateTableSchemaCache().setCurrentTimeIndex(tsFileResource.getTimeIndex());

      for (IDeviceID deviceId : device2TimeseriesMetadata.keySet()) {
        getOrCreateTableSchemaCache()
            .autoCreateAndVerify(
                deviceId,
                variantColumns ->
                    getDeviceVariantColumnTypes(
                        device2TimeseriesMetadata.get(deviceId), variantColumns));
      }

      writePointCount += getWritePointCount(device2TimeseriesMetadata);
    }

    getOrCreateTableSchemaCache().flush();
    if (getOrCreateTableSchemaCache().isNeedDecode4DifferentTimeColumn()) {
      if (isTableModelStatement) {
        loadTsFileTableStatement.enableNeedDecode4TimeColumn();
      } else {
        loadTsFileTreeStatement.enableNeedDecode4TimeColumn();
      }
    }
    getOrCreateTableSchemaCache().clearTagColumnMapper();

    TimestampPrecisionUtils.checkTimestampPrecision(tsFileResource.getFileEndTime());
    tsFileResource.toNormalStatus();

    addTsFileResource(tsFileResource);
    addWritePointCount(writePointCount);
  }

  private TsFileResource constructTsFileResource(
      final TsFileSequenceReader reader, final File tsFile) throws IOException {
    final TsFileResource tsFileResource = new TsFileResource(tsFile);
    if (!tsFileResource.resourceFileExists()) {
      // it will be serialized in LoadSingleTsFileNode
      tsFileResource.updatePlanIndexes(reader.getMinPlanIndex());
      tsFileResource.updatePlanIndexes(reader.getMaxPlanIndex());
    } else {
      tsFileResource.deserialize();
      // Reset tsfileResource's isGeneratedByPipe mark to prevent deserializing the wrong mark.
      // If this tsfile is loaded by a pipe receiver, the correct mark will be added in
      // `listenToTsFile`
      tsFileResource.setGeneratedByPipe(isGeneratedByPipe);
    }
    return tsFileResource;
  }

  private TreeSchemaAutoCreatorAndVerifier getOrCreateTreeSchemaVerifier() {
    if (treeSchemaAutoCreatorAndVerifier == null) {
      treeSchemaAutoCreatorAndVerifier = new TreeSchemaAutoCreatorAndVerifier(this);
    }
    return treeSchemaAutoCreatorAndVerifier;
  }

  private LoadTsFileTableSchemaCache getOrCreateTableSchemaCache() {
    if (tableSchemaCache == null) {
      tableSchemaCache =
          new LoadTsFileTableSchemaCache(
              metadata, context, isAutoCreateDatabase, isVerifySchema, isAutoCreateSchemaEnabled);
    }
    return tableSchemaCache;
  }

  private void addTsFileResource(TsFileResource tsFileResource) {
    if (isTableModelStatement) {
      loadTsFileTableStatement.addTsFileResource(tsFileResource);
    } else {
      loadTsFileTreeStatement.addTsFileResource(tsFileResource);
    }
  }

  private static long getWritePointCount(
      Map<IDeviceID, List<TimeseriesMetadata>> device2TimeseriesMetadata) {
    return device2TimeseriesMetadata.values().stream()
        .flatMap(List::stream)
        .filter(timeseriesMetadata -> !timeseriesMetadata.getMeasurementId().isEmpty())
        .mapToLong(t -> t.getStatistics().getCount())
        .sum();
  }

  private static Map<String, TSDataType> getDeviceVariantColumnTypes(
      final List<TimeseriesMetadata> timeseriesMetadataList, final List<String> variantColumns) {
    final Set<String> variantColumnSet = new HashSet<>(variantColumns);
    final Map<String, TSDataType> columnTypes = new HashMap<>();
    for (final TimeseriesMetadata metadata : timeseriesMetadataList) {
      final String columnName = metadata.getMeasurementId();
      if (!variantColumnSet.contains(columnName)) {
        continue;
      }
      TSDataType dataType = metadata.getTsDataType();
      if (dataType == TSDataType.VARIANT) {
        dataType =
            metadata.getChunkMetadataList().stream()
                .map(IChunkMetadata::getDataType)
                .filter(type -> type != null && type != TSDataType.VARIANT)
                .findFirst()
                .orElse(TSDataType.UNKNOWN);
      }
      columnTypes.put(columnName, dataType);
    }
    return columnTypes;
  }

  private void addWritePointCount(long writePointCount) {
    if (isTableModelStatement) {
      loadTsFileTableStatement.addWritePointCount(writePointCount);
    } else {
      loadTsFileTreeStatement.addWritePointCount(writePointCount);
    }
  }

  private void setTsFileModelInfoToStatement() {
    if (isTableModelStatement) {
      this.loadTsFileTableStatement.setIsTableModel(this.isTableModelTsFile);
    } else {
      this.loadTsFileTreeStatement.setIsTableModel(this.isTableModelTsFile);
    }
  }

  private boolean reconstructStatementIfMiniFileConverted() {
    if (!isMiniTsFileConverted) {
      return false;
    }

    return isTableModelStatement
        ? loadTsFileTableStatement.reconstructStatementIfMiniFileConverted(isMiniTsFile)
        : loadTsFileTreeStatement.reconstructStatementIfMiniFileConverted(isMiniTsFile);
  }

  private void setRealStatement(IAnalysis analysis) {
    if (isTableModelStatement) {
      // Do nothing by now.
    } else {
      analysis.setRealStatement(loadTsFileTreeStatement);
    }
  }

  private void setFailAnalysisForAuthException(IAnalysis analysis, AuthException e) {
    analysis.setFinishQueryAfterAnalyze(true);
    analysis.setFailStatus(RpcUtils.getStatus(e.getCode(), e.getMessage()));
  }

  private void setFailAnalysisForTemporaryUnavailablePipeSchema(
      final IAnalysis analysis, final Throwable throwable) {
    final String exceptionMessage =
        String.format(
            DataNodeQueryMessages.PIPE_GENERATED_LOAD_TSFILE_WAITING_FOR_SCHEMA_METADATA,
            throwable.getMessage() == null
                ? throwable.getClass().getName()
                : throwable.getMessage());
    analysis.setFinishQueryAfterAnalyze(true);
    analysis.setFailStatus(
        RpcUtils.getStatus(TSStatusCode.LOAD_TEMPORARY_UNAVAILABLE_EXCEPTION, exceptionMessage));
    setRealStatement(analysis);
  }

  private void executeTabletConversionOnException(
      final IAnalysis analysis, final LoadAnalyzeException e) {
    if (e instanceof LoadAnalyzeTypeMismatchException) {
      PipeTsFileConversionTaskManager.markTypeMismatchDetected();
    }
    if (setTemporaryUnavailableStatusIfNecessary(analysis, e)) {
      return;
    }

    if (shouldSkipConversion(e)) {
      analysis.setFailStatus(
          new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode()).setMessage(e.getMessage()));
      analysis.setFinishQueryAfterAnalyze(true);
      setRealStatement(analysis);
      return;
    }

    executeTabletConversion(analysis);
  }

  private void executeTabletConversion(final IAnalysis analysis) {
    if (isTableModelTsFileReliableIndex < tsFiles.size() - 1) {
      try {
        getFileModelInfoBeforeTabletConversion();
      } catch (Exception e1) {
        final String message =
            String.format(
                DataNodeQueryMessages
                    .EXCEPTION_FAILED_TO_READ_TSFILE_MODEL_INFORMATION_BEFORE_TABLET_CONVERSION_FOR_STATEMENT_ARG_ARG_F05C852A,
                isTableModelStatement ? loadTsFileTableStatement : loadTsFileTreeStatement,
                e1);
        LOGGER.warn(message, e1);
        analysis.setFailStatus(
            new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode()).setMessage(message));
        analysis.setFinishQueryAfterAnalyze(true);
        setRealStatement(analysis);
        return;
      }
    }

    final LoadTsFileDataTypeConverter loadTsFileDataTypeConverter =
        new LoadTsFileDataTypeConverter(context, isGeneratedByPipe);

    for (int i = 0; i < tsFiles.size(); i++) {
      final long startTime = System.nanoTime();
      final String filePath = tsFiles.get(i).getPath();
      try {
        final TSStatus status =
            isTableModelTsFile.get(i)
                ? loadTsFileDataTypeConverter
                    .convertForTableModel(createTableConversionStatement(tsFiles.get(i)))
                    .orElse(null)
                : loadTsFileDataTypeConverter
                    .convertForTreeModel(createTreeConversionStatement(tsFiles.get(i)))
                    .orElse(null);

        if (status == null) {
          final String message =
              String.format(
                  DataNodeQueryMessages
                      .EXCEPTION_FAILED_TO_CONVERT_TSFILE_ARG_TO_TABLETS_ARG_96358FDD,
                  filePath,
                  DataNodeQueryMessages.MESSAGE_TABLET_CONVERSION_RETURNED_NO_STATUS_88BAB5D3);
          LOGGER.warn(message);
          analysis.setFailStatus(
              new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode()).setMessage(message));
          break;
        } else if (!loadTsFileDataTypeConverter.isSuccessful(status)) {
          final String message =
              String.format(
                  DataNodeQueryMessages
                      .EXCEPTION_FAILED_TO_CONVERT_TSFILE_ARG_TO_TABLETS_STATUS_ARG_E7C9F477,
                  filePath,
                  status);
          LOGGER.warn(message);
          analysis.setFailStatus(status.deepCopy().setMessage(message));
          break;
        }
      } catch (final Exception e2) {
        final String message =
            String.format(
                DataNodeQueryMessages
                    .EXCEPTION_FAILED_TO_CONVERT_TSFILE_ARG_TO_TABLETS_ARG_96358FDD,
                filePath,
                e2);
        LOGGER.warn(message, e2);
        analysis.setFailStatus(
            new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode()).setMessage(message));
        break;
      } finally {
        LOAD_TSFILE_COST_METRICS_SET.recordPhaseTimeCost(
            LoadTsFileCostMetricsSet.ANALYSIS_CAST_TABLETS, System.nanoTime() - startTime);
      }
    }

    analysis.setFinishQueryAfterAnalyze(true);
    setRealStatement(analysis);
  }

  private LoadTsFileStatement createTreeConversionStatement(final File tsFile)
      throws FileNotFoundException {
    final LoadTsFileStatement statement =
        (isGeneratedByPipe
                ? LoadTsFileStatement.createForPipe(tsFile.getPath())
                : LoadTsFileStatement.createUnchecked(tsFile.getPath()))
            .setDeleteAfterLoad(isDeleteAfterLoad)
            .setConvertOnTypeMismatch(isConvertOnTypeMismatch);
    statement.setAutoCreateSchema(isAutoCreateSchemaRequested);
    return statement;
  }

  private LoadTsFile createTableConversionStatement(final File tsFile) {
    final Map<String, String> attributes =
        Collections.singletonMap(
            AUTO_CREATE_SCHEMA_KEY, String.valueOf(isAutoCreateSchemaRequested));
    return (isGeneratedByPipe
            ? LoadTsFile.createForPipe(null, tsFile.getPath(), attributes)
            : LoadTsFile.createUnchecked(null, tsFile.getPath(), attributes))
        .setDatabase(databaseForTableData)
        .setDeleteAfterLoad(isDeleteAfterLoad)
        .setConvertOnTypeMismatch(isConvertOnTypeMismatch);
  }

  private boolean setTemporaryUnavailableStatusIfNecessary(
      final IAnalysis analysis, final Throwable throwable) {
    // Region unavailability can persist beyond recovery. Retain the file for retry; permanent
    // region loss still requires operator intervention.
    if (throwable instanceof IoTDBRuntimeException
        && ((IoTDBRuntimeException) throwable).getErrorCode()
            == TSStatusCode.NO_AVAILABLE_REGION_GROUP.getStatusCode()) {
      analysis.setFinishQueryAfterAnalyze(true);
      analysis.setFailStatus(
          RpcUtils.getStatus(
              TSStatusCode.LOAD_TEMPORARY_UNAVAILABLE_EXCEPTION, throwable.getMessage()));
      setRealStatement(analysis);
      return true;
    }
    if (isTemporaryUnavailableDueToPipeSchemaNotReady(throwable)) {
      setFailAnalysisForTemporaryUnavailablePipeSchema(analysis, throwable);
      return true;
    }
    if (isGeneratedByPipe && LoadTsFileDataTypeConverter.isMemoryPressureException(throwable)) {
      analysis.setFinishQueryAfterAnalyze(true);
      analysis.setFailStatus(LoadTsFileDataTypeConverter.getMemoryPressureStatus(throwable));
      setRealStatement(analysis);
      return true;
    }
    return false;
  }

  boolean isTemporaryUnavailableDueToPipeSchemaNotReady(final Throwable throwable) {
    if (!isGeneratedByPipe || !isVerifySchema || isAutoCreateSchemaEnabled) {
      return false;
    }

    Throwable current = throwable;
    while (current != null) {
      if (current instanceof LoadAnalyzeMissingSchemaException) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  private boolean shouldSkipConversion(LoadAnalyzeException e) {
    return e instanceof LoadAnalyzeInvalidPathException
        || e instanceof LoadAnalyzeMissingDatabaseException
        || (e instanceof LoadAnalyzeTypeMismatchException) && !isConvertOnTypeMismatch;
  }

  private void getFileModelInfoBeforeTabletConversion() throws IOException {
    for (int i = isTableModelTsFileReliableIndex + 1; i < tsFiles.size(); i++) {
      try (final TsFileSequenceReader reader =
          new TsFileSequenceReader(tsFiles.get(i).getAbsolutePath(), true)) {
        final Map<String, TableSchema> tableSchemaMap = reader.getTableSchemaMap();
        isTableModelTsFile.set(i, detectTableModelTsFile(reader, tableSchemaMap));
        isTableModelTsFileReliableIndex = i;
      }
    }
  }

  @Override
  public void close() throws Exception {
    if (treeSchemaAutoCreatorAndVerifier != null) {
      treeSchemaAutoCreatorAndVerifier.close();
    }
    if (tableSchemaCache != null) {
      tableSchemaCache.close();
    }
  }
}
