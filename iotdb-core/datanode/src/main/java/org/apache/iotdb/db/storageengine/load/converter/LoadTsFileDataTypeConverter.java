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

package org.apache.iotdb.db.storageengine.load.converter;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.load.LoadRuntimeOutOfMemoryException;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.InternalClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.SessionInfo;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.analyze.ClusterPartitionFetcher;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.DataNodeSchemaLockManager;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.SchemaLockType;
import org.apache.iotdb.db.queryengine.plan.analyze.schema.ClusterSchemaFetcher;
import org.apache.iotdb.db.queryengine.plan.statement.Statement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.LoadTsFileStatement;
import org.apache.iotdb.db.queryengine.plan.statement.pipe.PipeEnrichedStatement;
import org.apache.iotdb.rpc.TSStatusCode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.ZoneId;
import java.util.Optional;
import java.util.concurrent.Semaphore;

public class LoadTsFileDataTypeConverter {

  private static final Logger LOGGER = LoggerFactory.getLogger(LoadTsFileDataTypeConverter.class);

  private static final SessionManager SESSION_MANAGER = SessionManager.getInstance();

  private static Semaphore getTabletConversionSemaphore() {
    return TabletConversionSemaphoreHolder.INSTANCE;
  }

  static int getTabletConversionPermitCount() {
    final int configuredThreadCount =
        Math.max(
            1,
            IoTDBDescriptor.getInstance().getConfig().getLoadTsFileTabletConversionThreadCount());
    if (!PipeConfig.getInstance().getPipeMemoryManagementEnabled()) {
      return configuredThreadCount;
    }
    final long memorySafePermitCount =
        getAllowedPipeTabletMemorySizeInBytes() / estimatePipeTabletMemorySizePerConversion();
    return (int) Math.max(1, Math.min((long) configuredThreadCount, memorySafePermitCount));
  }

  private static long estimatePipeTabletMemorySizePerConversion() {
    final PipeConfig pipeConfig = PipeConfig.getInstance();
    final long tabletSize =
        Math.max(
            1L, IoTDBDescriptor.getInstance().getConfig().getPipeDataStructureTabletSizeInBytes());
    final long maxReaderChunkSize = Math.max(0L, pipeConfig.getPipeMaxReaderChunkSize());
    final long tableSize =
        Math.max(
            1L,
            Math.min(tabletSize, IoTDBDescriptor.getInstance().getConfig().getTargetChunkSize()));

    final long treeParserMemorySize = 2L * tabletSize + maxReaderChunkSize;
    final long tableParserMemorySize = 2L * tabletSize + 2L * tableSize + maxReaderChunkSize;
    return Math.max(1L, Math.max(treeParserMemorySize, tableParserMemorySize));
  }

  private static long getAllowedPipeTabletMemorySizeInBytes() {
    final PipeConfig pipeConfig = PipeConfig.getInstance();
    return (long)
        ((pipeConfig.getPipeDataStructureTabletMemoryBlockAllocationRejectThreshold()
                + pipeConfig.getPipeDataStructureTsFileMemoryBlockAllocationRejectThreshold() / 2)
            * PipeDataNodeResourceManager.memory().getTotalNonFloatingMemorySizeInBytes());
  }

  private static Optional<TSStatus> getInterruptedConversionStatus(final InterruptedException e) {
    Thread.currentThread().interrupt();
    return Optional.of(
        new TSStatus(TSStatusCode.LOAD_TEMPORARY_UNAVAILABLE_EXCEPTION.getStatusCode())
            .setMessage("Interrupted while waiting for tablet conversion slot: " + e.getMessage()));
  }

  public static boolean isMemoryPressureException(final Throwable throwable) {
    Throwable current = throwable;
    while (current != null) {
      if (current instanceof LoadRuntimeOutOfMemoryException
          || current instanceof PipeRuntimeOutOfMemoryCriticalException) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  public static TSStatus getMemoryPressureStatus(final Throwable throwable) {
    Throwable current = throwable;
    while (current != null) {
      if (current instanceof LoadRuntimeOutOfMemoryException
          || current instanceof PipeRuntimeOutOfMemoryCriticalException) {
        return new TSStatus(TSStatusCode.LOAD_TEMPORARY_UNAVAILABLE_EXCEPTION.getStatusCode())
            .setMessage(current.getMessage());
      }
      current = current.getCause();
    }

    return new TSStatus(TSStatusCode.LOAD_TEMPORARY_UNAVAILABLE_EXCEPTION.getStatusCode())
        .setMessage(throwable == null ? null : throwable.getMessage());
  }

  private static class TabletConversionSemaphoreHolder {
    private static final Semaphore INSTANCE = new Semaphore(getTabletConversionPermitCount());
  }

  public static final LoadConvertedInsertTabletStatementTSStatusVisitor STATEMENT_STATUS_VISITOR =
      new LoadConvertedInsertTabletStatementTSStatusVisitor();
  public static final LoadConvertedInsertTabletStatementExceptionVisitor
      STATEMENT_EXCEPTION_VISITOR = new LoadConvertedInsertTabletStatementExceptionVisitor();

  private final boolean isGeneratedByPipe;
  private final MPPQueryContext context;

  public LoadTsFileDataTypeConverter(
      final MPPQueryContext context, final boolean isGeneratedByPipe) {
    this.context = context;
    this.isGeneratedByPipe = isGeneratedByPipe;
  }

  public Optional<TSStatus> convertForTreeModel(final LoadTsFileStatement loadTsFileTreeStatement) {
    DataNodeSchemaLockManager.getInstance().releaseReadLock(context);
    boolean isPermitAcquired = false;
    try {
      getTabletConversionSemaphore().acquire();
      isPermitAcquired = true;
      return loadTsFileTreeStatement.accept(
          new LoadTreeStatementDataTypeConvertExecutionVisitor(
              statement ->
                  executeForTreeModel(statement, loadTsFileTreeStatement.isAutoCreateSchema())),
          null);
    } catch (final InterruptedException e) {
      return getInterruptedConversionStatus(e);
    } catch (Exception e) {
      if (isMemoryPressureException(e)) {
        return Optional.of(getMemoryPressureStatus(e));
      }
      LOGGER.warn(
          "Failed to convert data types for load statement {}.", loadTsFileTreeStatement, e);
      return Optional.of(
          new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode()).setMessage(e.getMessage()));
    } finally {
      if (isPermitAcquired) {
        getTabletConversionSemaphore().release();
      }
      DataNodeSchemaLockManager.getInstance()
          .takeReadLock(context, SchemaLockType.VALIDATE_VS_DELETION);
    }
  }

  private TSStatus executeForTreeModel(
      final Statement statement, final boolean allowAutoCreateSchema) {
    final IClientSession session;
    final IClientSession currentSession = SESSION_MANAGER.getCurrSession();
    final boolean needToCreateSession = currentSession == null;
    final SessionInfo loadSessionInfo = context == null ? null : context.getSession();
    final String loadUsername = loadSessionInfo == null ? null : loadSessionInfo.getUserName();
    if (isGeneratedByPipe && (loadUsername == null || loadUsername.isEmpty())) {
      return new TSStatus(TSStatusCode.NOT_LOGIN.getStatusCode())
          .setMessage(
              StorageEngineMessages
                  .MESSAGE_THE_AUTHENTICATED_USER_FOR_PIPE_LOAD_COULD_NOT_BE_RESOLVED_33BBF615);
    }
    if (isGeneratedByPipe && !needToCreateSession) {
      if (!currentSession.isLogin()) {
        return new TSStatus(TSStatusCode.NOT_LOGIN.getStatusCode())
            .setMessage(
                StorageEngineMessages
                    .MESSAGE_THE_CURRENT_SESSION_FOR_PIPE_LOAD_IS_NOT_AUTHENTICATED_FE2CA5ED);
      }
      if (!loadUsername.equals(currentSession.getUsername())) {
        return new TSStatus(TSStatusCode.NO_PERMISSION.getStatusCode())
            .setMessage(
                StorageEngineMessages
                    .MESSAGE_THE_AUTHENTICATED_USER_FOR_PIPE_LOAD_DOES_NOT_MATCH_THE_CURRENT_SESSION_398FDA94);
      }
    }
    if (needToCreateSession) {
      session =
          new InternalClientSession(
              String.format(
                  "%s_%s",
                  LoadTsFileDataTypeConverter.class.getSimpleName(),
                  Thread.currentThread().getName()));
      session.setUsername(
          loadSessionInfo == null ? AuthorityChecker.SUPER_USER : loadSessionInfo.getUserName());
      session.setClientVersion(IoTDBConstant.ClientVersion.V_1_0);
      session.setZoneId(ZoneId.systemDefault());

      SESSION_MANAGER.registerSession(session);
    }

    try {
      final SessionInfo sessionInfo =
          SESSION_MANAGER.getSessionInfo(SESSION_MANAGER.getCurrSession());
      return Coordinator.getInstance()
          .executeForTreeModel(
              isGeneratedByPipe ? new PipeEnrichedStatement(statement) : statement,
              SESSION_MANAGER.requestQueryId(),
              new SessionInfo(
                  sessionInfo.getSessionId(),
                  sessionInfo.getUserName(),
                  sessionInfo.getZoneId(),
                  sessionInfo.getVersion(),
                  sessionInfo.getCliHostname(),
                  allowAutoCreateSchema
                      && sessionInfo.isEnableAutoCreateSchema()
                      && (context == null
                          || context.getSession() == null
                          || context.getSession().isEnableAutoCreateSchema())),
              "",
              ClusterPartitionFetcher.getInstance(),
              ClusterSchemaFetcher.getInstance(),
              IoTDBDescriptor.getInstance().getConfig().getQueryTimeoutThreshold(),
              false,
              false)
          .status;
    } finally {
      if (needToCreateSession) {
        SESSION_MANAGER.removeCurrSession();
      }
    }
  }

  public boolean isSuccessful(final TSStatus status) {
    return status != null
        && (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
            || status.getCode() == TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()
            || status.getCode() == TSStatusCode.LOAD_IDEMPOTENT_CONFLICT_EXCEPTION.getStatusCode());
  }
}
