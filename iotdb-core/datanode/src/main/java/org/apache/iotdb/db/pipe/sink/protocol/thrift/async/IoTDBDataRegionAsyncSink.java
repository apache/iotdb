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

package org.apache.iotdb.db.pipe.sink.protocol.thrift.async;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.audit.UserEntity;
import org.apache.iotdb.commons.client.ThriftClient;
import org.apache.iotdb.commons.client.async.AsyncPipeDataTransferServiceClient;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeSinkCriticalException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeSinkNonReportTimeConfigurableException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeSinkResourceException;
import org.apache.iotdb.commons.pipe.agent.task.progress.CommitterKey;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.event.EnrichedEvent;
import org.apache.iotdb.commons.pipe.resource.PipeResourceFailureType;
import org.apache.iotdb.commons.pipe.resource.PipeStopStrategy;
import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.commons.pipe.sink.protocol.IoTDBSink;
import org.apache.iotdb.commons.pipe.sink.protocol.PipeSinkWithSchedulingDelay;
import org.apache.iotdb.commons.utils.ErrorHandlingCommonUtils;
import org.apache.iotdb.commons.utils.FileUtils;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.agent.task.subtask.sink.PipeRealtimePriorityBlockingQueue;
import org.apache.iotdb.db.pipe.event.common.deletion.PipeDeleteDataNodeEvent;
import org.apache.iotdb.db.pipe.event.common.heartbeat.PipeHeartbeatEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeInsertNodeTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.terminate.PipeTerminateEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.metric.sink.PipeDataRegionSinkMetrics;
import org.apache.iotdb.db.pipe.metric.source.PipeDataRegionEventCounter;
import org.apache.iotdb.db.pipe.sink.client.IoTDBDataNodeAsyncClientManager;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.batch.PipeTabletEventBatch;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.batch.PipeTabletEventPlainBatch;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.batch.PipeTabletEventTsFileBatch;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.batch.PipeTransferBatchReqBuilder;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletInsertNodeReqV2;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletRawReqV2;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.handler.PipeTransferTabletBatchEventHandler;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.handler.PipeTransferTabletInsertNodeEventHandler;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.handler.PipeTransferTabletRawEventHandler;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.handler.PipeTransferTrackableHandler;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.handler.PipeTransferTsFileHandler;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.sync.IoTDBDataRegionSyncSink;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertNode;
import org.apache.iotdb.metrics.type.Histogram;
import org.apache.iotdb.pipe.api.PipeConnector;
import org.apache.iotdb.pipe.api.annotation.TableModel;
import org.apache.iotdb.pipe.api.annotation.TreeModel;
import org.apache.iotdb.pipe.api.customizer.configuration.PipeConnectorRuntimeConfiguration;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;
import org.apache.iotdb.pipe.api.event.dml.insertion.TsFileInsertionEvent;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.RpcSslUtils;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.UrlUtils;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableSet;
import org.apache.tsfile.exception.write.WriteProcessException;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.helpers.MessageFormatter;

import javax.net.ssl.SSLContext;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_ENABLE_SEND_TSFILE_LIMIT;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_ENABLE_SEND_TSFILE_LIMIT_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_IOTDB_SSL_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_IOTDB_SSL_KEY_STORE_PATH_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_IOTDB_SSL_KEY_STORE_PWD_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_IOTDB_SSL_TRUST_STORE_PATH_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_IOTDB_SSL_TRUST_STORE_PWD_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_LEADER_CACHE_ENABLE_DEFAULT_VALUE;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.CONNECTOR_LEADER_CACHE_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_ENABLE_SEND_TSFILE_LIMIT;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_IOTDB_SSL_ENABLE_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_IOTDB_SSL_KEY_STORE_PATH_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_IOTDB_SSL_KEY_STORE_PWD_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_IOTDB_SSL_TRUST_STORE_PATH_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_IOTDB_SSL_TRUST_STORE_PWD_KEY;
import static org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant.SINK_LEADER_CACHE_ENABLE_KEY;

@TreeModel
@TableModel
public class IoTDBDataRegionAsyncSink extends IoTDBSink implements PipeSinkWithSchedulingDelay {

  private static final Logger LOGGER = LoggerFactory.getLogger(IoTDBDataRegionAsyncSink.class);

  private static final String THRIFT_ERROR_FORMATTER_WITHOUT_ENDPOINT =
      DataNodePipeMessages
          .MESSAGE_FAILED_TO_BORROW_CLIENT_FROM_CLIENT_POOL_WHEN_SENDING_TO_RECEIVER_99167DD0;
  private static final String THRIFT_ERROR_FORMATTER_WITH_ENDPOINT =
      DataNodePipeMessages.MESSAGE_EXCEPTION_OCCURRED_WHILE_SENDING_TO_RECEIVER_ARG_ARG_4085B890;

  private static final boolean isSplitTSFileBatchModeEnabled = true;
  private static final int MAX_FILE_NOT_FOUND_RETRY_TIMES = 5;

  private final IoTDBDataRegionSyncSink syncSink = new IoTDBDataRegionSyncSink();
  private SSLContext sslContext;
  private String sslResourceKey = "plain";

  private final BlockingQueue<Event> retryEventQueue = new LinkedBlockingQueue<>();
  private final BlockingQueue<TsFileInsertionEvent> retryTsFileQueue = new LinkedBlockingQueue<>();
  private final PipeDataRegionEventCounter retryEventQueueEventCounter =
      new PipeDataRegionEventCounter();
  // Guarded by this. The map is also the retry-queue membership index. Events need identity
  // semantics because the same payload may compare equal.
  private final Map<Event, PipeResourceFailureType> retryEvent2ResourceFailureType =
      new IdentityHashMap<>();
  // File disappearance is permanent for a given TsFile event. Keep its retry count separate from
  // transient receiver failures so one missing file cannot retry forever in the async queue.
  private final Map<Event, Integer> missingFileRetryTimes = new IdentityHashMap<>();
  private volatile PipeRuntimeSinkCriticalException missingFileRetryLimitException;
  // Keep only the latest text to avoid retaining the complete exception chain for every event.
  private volatile String lastRetryFailureMessage;
  // Events removed from the retry queue remain in this map while their next transfer is being
  // started. The set contains handlers created by that attempt. A callback from an older handler
  // is ignored instead of creating a second queue entry.
  private final Map<Event, Set<PipeTransferTrackableHandler>> retryingEvent2Handlers =
      new IdentityHashMap<>();

  private IoTDBDataNodeAsyncClientManager clientManager;
  private IoTDBDataNodeAsyncClientManager transferTsFileClientManager;

  // It is necessary to ensure that other classes that inherit Async Connector will not have NPE
  public AtomicInteger transferTsFileCounter = new AtomicInteger(0);

  private volatile PipeRealtimePriorityBlockingQueue transferTsFileStartupReservationQueue;

  private PipeTransferBatchReqBuilder tabletBatchBuilder;

  // use these variables to prevent reference count leaks under some corner cases when closing
  private final AtomicBoolean isClosed = new AtomicBoolean(false);
  private int consecutiveHandshakeFailureCount = 0;
  private final AtomicLong schedulingDelayMs = new AtomicLong(0);
  private final Map<PipeTransferTrackableHandler, PipeTransferTrackableHandler> pendingHandlers =
      new ConcurrentHashMap<>();

  private final Set<CommitterKey> droppedPipeTaskKeys = ConcurrentHashMap.newKeySet();
  private final Map<String, ReceiverRetryBackoff> receiverBackoffMap = new ConcurrentHashMap<>();

  private boolean enableSendTsFileLimit;
  private volatile boolean isConnectionException;

  @Override
  public void validate(final PipeParameterValidator validator) throws Exception {
    super.validate(validator);
    syncSink.validate(validator);
  }

  @Override
  public void customize(
      final PipeParameters parameters, final PipeConnectorRuntimeConfiguration configuration)
      throws Exception {
    super.customize(parameters, configuration);
    syncSink.customize(parameters, configuration);

    final boolean useSSL =
        parameters.getBooleanOrDefault(
            Arrays.asList(CONNECTOR_IOTDB_SSL_ENABLE_KEY, SINK_IOTDB_SSL_ENABLE_KEY), false);
    final String trustStorePath =
        parameters.getStringByKeys(
            CONNECTOR_IOTDB_SSL_TRUST_STORE_PATH_KEY, SINK_IOTDB_SSL_TRUST_STORE_PATH_KEY);
    final String trustStorePwd =
        parameters.getStringByKeys(
            CONNECTOR_IOTDB_SSL_TRUST_STORE_PWD_KEY, SINK_IOTDB_SSL_TRUST_STORE_PWD_KEY);
    final String keyStorePath =
        parameters.getStringByKeys(
            CONNECTOR_IOTDB_SSL_KEY_STORE_PATH_KEY, SINK_IOTDB_SSL_KEY_STORE_PATH_KEY);
    final String keyStorePwd =
        parameters.getStringByKeys(
            CONNECTOR_IOTDB_SSL_KEY_STORE_PWD_KEY, SINK_IOTDB_SSL_KEY_STORE_PWD_KEY);
    final String resolvedTrustStorePath =
        Objects.nonNull(trustStorePath) ? IoTDBConfig.addDataHomeDir(trustStorePath) : null;
    final String resolvedKeyStorePath =
        Objects.nonNull(keyStorePath) ? IoTDBConfig.addDataHomeDir(keyStorePath) : null;
    sslContext =
        useSSL
            ? RpcSslUtils.createSSLContext(
                resolvedKeyStorePath, keyStorePwd, resolvedTrustStorePath, trustStorePwd)
            : null;
    sslResourceKey =
        createSslResourceKey(
            useSSL,
            resolvedKeyStorePath,
            keyStorePwd,
            resolvedTrustStorePath,
            trustStorePwd,
            RpcSslUtils.getProtocol());

    clientManager =
        new IoTDBDataNodeAsyncClientManager(
            nodeUrls,
            parameters.getBooleanOrDefault(
                Arrays.asList(SINK_LEADER_CACHE_ENABLE_KEY, CONNECTOR_LEADER_CACHE_ENABLE_KEY),
                CONNECTOR_LEADER_CACHE_ENABLE_DEFAULT_VALUE),
            loadBalanceStrategy,
            new UserEntity(Long.parseLong(userId), username, cliHostname),
            password,
            shouldReceiverConvertOnTypeMismatch,
            loadTsFileStrategy,
            loadTsFileValidation,
            shouldMarkAsPipeRequest,
            false,
            skipIfNoPrivileges,
            sslContext,
            sslResourceKey);
    clientManager.setPipeInfo(pipeName, creationTime);

    transferTsFileClientManager =
        new IoTDBDataNodeAsyncClientManager(
            nodeUrls,
            parameters.getBooleanOrDefault(
                Arrays.asList(SINK_LEADER_CACHE_ENABLE_KEY, CONNECTOR_LEADER_CACHE_ENABLE_KEY),
                CONNECTOR_LEADER_CACHE_ENABLE_DEFAULT_VALUE),
            loadBalanceStrategy,
            new UserEntity(Long.parseLong(userId), username, cliHostname),
            password,
            shouldReceiverConvertOnTypeMismatch,
            loadTsFileStrategy,
            loadTsFileValidation,
            shouldMarkAsPipeRequest,
            isSplitTSFileBatchModeEnabled,
            skipIfNoPrivileges,
            sslContext,
            sslResourceKey);
    transferTsFileClientManager.setPipeInfo(pipeName, creationTime);

    if (isTabletBatchModeEnabled) {
      tabletBatchBuilder =
          new PipeTransferBatchReqBuilder(parameters, clientManager::getLeaderEndPoint);
    }

    enableSendTsFileLimit =
        parameters.getBooleanOrDefault(
            Arrays.asList(SINK_ENABLE_SEND_TSFILE_LIMIT, CONNECTOR_ENABLE_SEND_TSFILE_LIMIT),
            CONNECTOR_ENABLE_SEND_TSFILE_LIMIT_DEFAULT_VALUE);
  }

  private static String createSslResourceKey(
      final boolean useSSL,
      final String keyStorePath,
      final String keyStorePwd,
      final String trustStorePath,
      final String trustStorePwd,
      final String sslProtocol) {
    if (!useSSL) {
      return "plain";
    }

    try {
      final MessageDigest digest = MessageDigest.getInstance("SHA-256");
      for (final String value :
          Arrays.asList(keyStorePath, keyStorePwd, trustStorePath, trustStorePwd, sslProtocol)) {
        final byte[] bytes = value == null ? null : value.getBytes(StandardCharsets.UTF_8);
        digest.update(
            ByteBuffer.allocate(Integer.BYTES).putInt(bytes == null ? -1 : bytes.length).array());
        if (bytes != null) {
          digest.update(bytes);
        }
      }
      return HexFormat.of().formatHex(digest.digest());
    } catch (final NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  // Synchronized to avoid close connector when transfer event
  public synchronized void handshake() throws Exception {
    syncSink.handshake();
  }

  @Override
  public void heartbeat() throws Exception {
    if (!isClosed()) {
      syncSink.heartbeat();
    }
  }

  @Override
  public void transfer(final TabletInsertionEvent tabletInsertionEvent) throws Exception {
    transferQueuedEventsIfNecessary(false);

    if (!(tabletInsertionEvent instanceof PipeInsertNodeTabletInsertionEvent)
        && !(tabletInsertionEvent instanceof PipeRawTabletInsertionEvent)) {
      LOGGER.warn(
          DataNodePipeMessages
              .IOTDBTHRIFTASYNCCONNECTOR_ONLY_SUPPORT_PIPEINSERTNODETABLETINSERTIONEVENT_AND_PI,
          tabletInsertionEvent);
      return;
    }

    if (isTabletBatchModeEnabled) {
      addTabletEventToBatchAndTransferIfNecessary(tabletInsertionEvent);
    } else {
      transferInEventWithoutCheck(tabletInsertionEvent);
    }
  }

  private void addTabletEventToBatchAndTransferIfNecessary(
      final TabletInsertionEvent tabletInsertionEvent) throws Exception {
    try {
      tabletBatchBuilder.onEvent(tabletInsertionEvent);
    } catch (final PipeRuntimeOutOfMemoryCriticalException memoryException) {
      // The current event was not retained. Flush the already buffered events, whose batch was
      // marked ready by the failed non-blocking resize, then retry the current event once after
      // that memory has been released.
      try {
        transferBatchedEventsIfNecessary();
      } catch (final Exception transferException) {
        transferException.addSuppressed(memoryException);
        throw transferException;
      }
      tabletBatchBuilder.onEvent(tabletInsertionEvent);
    }
    transferBatchedEventsIfNecessary();
  }

  private void transferInBatchWithoutCheck(
      final Pair<TEndPoint, PipeTabletEventBatch> endPointAndBatch)
      throws IOException, WriteProcessException {
    if (Objects.isNull(endPointAndBatch)) {
      return;
    }

    final PipeTabletEventBatch batch = endPointAndBatch.getRight();
    if (batch instanceof PipeTabletEventPlainBatch) {
      transferInPlainBatchWithoutCheck(
          endPointAndBatch.getLeft(), (PipeTabletEventPlainBatch) batch);
    } else if (batch instanceof PipeTabletEventTsFileBatch) {
      transferInTsFileBatchWithoutCheck((PipeTabletEventTsFileBatch) batch);
    } else {
      final Exception exception =
          new PipeException(
              String.format(
                  DataNodePipeMessages
                      .EXCEPTION_UNSUPPORTED_BATCH_TYPE_ARG_WHEN_TRANSFERRING_TABLET_INSERTION_EVENT_66153E12,
                  batch.getClass()));
      addFailureEventsToRetryQueue(batch.deepCopyEvents(), exception);
      batch.closeAfterEventTransfer();
    }
  }

  private void transferInPlainBatchWithoutCheck(
      final TEndPoint endPoint, final PipeTabletEventPlainBatch batch) {
    final List<EnrichedEvent> events = batch.deepCopyEvents();
    boolean isBatchClosed = false;
    try {
      final PipeTransferTabletBatchEventHandler handler =
          new PipeTransferTabletBatchEventHandler(batch, this);
      trackRetryHandler(handler, events);
      // The handler now owns a request snapshot and the event references. Free the detached batch
      // before borrowing a client so it cannot occupy memory needed by downstream transfer.
      isBatchClosed = true;
      batch.closeAfterEventTransfer();
      transfer(endPoint, handler);
    } catch (final Exception e) {
      addFailureEventsToRetryQueue(events, e);
      PipeLogger.log(
          LOGGER::warn,
          e,
          DataNodePipeMessages.FAILED_TO_TRANSFER_TABLETINSERTIONEVENT_BATCH,
          events.size(),
          events.stream().map(EnrichedEvent::getPipeName).collect(Collectors.toSet()));
    } finally {
      if (!isBatchClosed) {
        batch.closeAfterEventTransfer();
      }
    }
  }

  private void transferInTsFileBatchWithoutCheck(final PipeTabletEventTsFileBatch batch) {
    final List<EnrichedEvent> events = batch.deepCopyEvents();
    final AtomicBoolean eventsHadBeenAddedToRetryQueue = new AtomicBoolean(false);
    List<Pair<String, File>> dbTsFilePairs = Collections.emptyList();
    int transferredFileCount = 0;
    boolean isBatchClosed = false;
    try {
      dbTsFilePairs = batch.sealTsFiles();
      if (dbTsFilePairs.isEmpty()) {
        throw new PipeException(
            String.format(
                DataNodePipeMessages
                    .EXCEPTION_FAILED_TO_TRANSFER_TSFILE_BATCH_BECAUSE_NO_TSFILE_WAS_GENERATED_FOR_ARG_CC60CCEB,
                batch));
      }
      final Map<Pair<String, Long>, Double> pipe2WeightMap = batch.deepCopyPipe2WeightMap();
      final AtomicInteger eventsReferenceCount = new AtomicInteger(dbTsFilePairs.size());

      // Conversion has produced self-contained files. Release all tablet-batch memory before the
      // handlers reserve their read buffers.
      isBatchClosed = true;
      batch.closeAfterEventTransfer();

      for (int outputIndex = 0; outputIndex < dbTsFilePairs.size(); outputIndex++) {
        final Pair<String, File> sealedFile = dbTsFilePairs.get(outputIndex);
        final PipeTransferTsFileHandler handler =
            new PipeTransferTsFileHandler(
                this,
                pipe2WeightMap,
                events,
                eventsReferenceCount,
                eventsHadBeenAddedToRetryQueue,
                sealedFile.right,
                null,
                false,
                sealedFile.left,
                outputIndex);
        trackRetryHandler(handler, events);
        transfer(handler);
        transferredFileCount++;
      }
    } catch (final Exception e) {
      deleteUntransferredBatchFiles(dbTsFilePairs, transferredFileCount);
      if (eventsHadBeenAddedToRetryQueue.compareAndSet(false, true)) {
        addFailureEventsToRetryQueue(events, e);
      }
      final List<Pair<String, File>> filesForLogging = dbTsFilePairs;
      PipeLogger.log(
          ignored ->
              LOGGER.warn(DataNodePipeMessages.FAILED_TO_TRANSFER_TSFILE_BATCH, filesForLogging, e),
          e,
          DataNodePipeMessages.FAILED_TO_TRANSFER_TSFILE_BATCH,
          filesForLogging);
    } finally {
      if (!isBatchClosed) {
        batch.closeAfterEventTransfer();
      }
    }
  }

  private void deleteUntransferredBatchFiles(
      final List<Pair<String, File>> dbTsFilePairs, final int transferredFileCount) {
    for (int i = transferredFileCount; i < dbTsFilePairs.size(); i++) {
      final Pair<String, File> untransferredFile = dbTsFilePairs.get(i);
      if (!FileUtils.deleteFileIfExist(untransferredFile.right)) {
        LOGGER.warn(DataNodePipeMessages.FAILED_TO_DELETE_BATCH_FILE_THIS_FILE, untransferredFile);
      }
    }
  }

  private boolean transferInEventWithoutCheck(final TabletInsertionEvent tabletInsertionEvent)
      throws Exception {
    if (tabletInsertionEvent instanceof PipeInsertNodeTabletInsertionEvent) {
      final PipeInsertNodeTabletInsertionEvent pipeInsertNodeTabletInsertionEvent =
          (PipeInsertNodeTabletInsertionEvent) tabletInsertionEvent;
      // We increase the reference count for this event to determine if the event may be released.
      if (!pipeInsertNodeTabletInsertionEvent.increaseReferenceCount(
          IoTDBDataRegionAsyncSink.class.getName())) {
        return false;
      }
      boolean handedToHandler = false;
      try {
        final InsertNode insertNode = pipeInsertNodeTabletInsertionEvent.getInsertNode();
        final String databaseName =
            pipeInsertNodeTabletInsertionEvent.isTableModelEvent()
                ? pipeInsertNodeTabletInsertionEvent.getTableModelDatabaseName()
                : pipeInsertNodeTabletInsertionEvent.getTreeModelDatabaseName();
        final TPipeTransferReq pipeTransferReq =
            compressIfNeeded(
                PipeTransferTabletInsertNodeReqV2.toTPipeTransferReq(insertNode, databaseName));
        final PipeTransferTabletInsertNodeEventHandler pipeTransferInsertNodeReqHandler =
            new PipeTransferTabletInsertNodeEventHandler(
                pipeInsertNodeTabletInsertionEvent, pipeTransferReq, this);
        trackRetryHandler(
            pipeTransferInsertNodeReqHandler,
            Collections.singletonList(pipeInsertNodeTabletInsertionEvent));
        handedToHandler = true;

        transfer(
            // getDeviceId() may return null for InsertRowsNode
            pipeInsertNodeTabletInsertionEvent.getDeviceId(), pipeTransferInsertNodeReqHandler);
      } finally {
        if (!handedToHandler) {
          pipeInsertNodeTabletInsertionEvent.decreaseReferenceCount(
              IoTDBDataRegionAsyncSink.class.getName(), false);
        }
      }
    } else { // tabletInsertionEvent instanceof PipeRawTabletInsertionEvent
      final PipeRawTabletInsertionEvent pipeRawTabletInsertionEvent =
          (PipeRawTabletInsertionEvent) tabletInsertionEvent;
      // We increase the reference count for this event to determine if the event may be released.
      if (!pipeRawTabletInsertionEvent.increaseReferenceCount(
          IoTDBDataRegionAsyncSink.class.getName())) {
        return false;
      }
      boolean handedToHandler = false;
      try {
        final TPipeTransferReq pipeTransferTabletRawReq =
            compressIfNeeded(
                PipeTransferTabletRawReqV2.toTPipeTransferReq(
                    pipeRawTabletInsertionEvent.convertToTablet(),
                    pipeRawTabletInsertionEvent.isAligned(),
                    pipeRawTabletInsertionEvent.isTableModelEvent()
                        ? pipeRawTabletInsertionEvent.getTableModelDatabaseName()
                        : pipeRawTabletInsertionEvent.getTreeModelDatabaseName()));
        final PipeTransferTabletRawEventHandler pipeTransferTabletReqHandler =
            new PipeTransferTabletRawEventHandler(
                pipeRawTabletInsertionEvent, pipeTransferTabletRawReq, this);
        trackRetryHandler(
            pipeTransferTabletReqHandler, Collections.singletonList(pipeRawTabletInsertionEvent));
        handedToHandler = true;

        transfer(pipeRawTabletInsertionEvent.getDeviceId(), pipeTransferTabletReqHandler);
      } finally {
        if (!handedToHandler) {
          pipeRawTabletInsertionEvent.decreaseReferenceCount(
              IoTDBDataRegionAsyncSink.class.getName(), false);
        }
      }
    }

    return true;
  }

  private void transfer(
      final TEndPoint endPoint,
      final PipeTransferTabletBatchEventHandler pipeTransferTabletBatchEventHandler) {
    AsyncPipeDataTransferServiceClient client = null;
    try {
      client = clientManager.borrowClient(endPoint);
      markHandshakeSucceeded();
      pipeTransferTabletBatchEventHandler.transfer(client);
    } catch (final Exception ex) {
      markSchedulingDelayIfHandshakeFailed(client);
      logOnClientException(client, ex);
      pipeTransferTabletBatchEventHandler.onError(ex);
    }
  }

  private void transfer(
      final String deviceId,
      final PipeTransferTabletInsertNodeEventHandler pipeTransferInsertNodeReqHandler) {
    AsyncPipeDataTransferServiceClient client = null;
    try {
      client = clientManager.borrowClient(deviceId);
      markHandshakeSucceeded();
      pipeTransferInsertNodeReqHandler.transfer(client);
    } catch (final Exception ex) {
      markSchedulingDelayIfHandshakeFailed(client);
      logOnClientException(client, ex);
      pipeTransferInsertNodeReqHandler.onError(ex);
    }
  }

  private void transfer(
      final String deviceId, final PipeTransferTabletRawEventHandler pipeTransferTabletReqHandler) {
    AsyncPipeDataTransferServiceClient client = null;
    try {
      client = clientManager.borrowClient(deviceId);
      markHandshakeSucceeded();
      pipeTransferTabletReqHandler.transfer(client);
    } catch (final Exception ex) {
      markSchedulingDelayIfHandshakeFailed(client);
      logOnClientException(client, ex);
      pipeTransferTabletReqHandler.onError(ex);
    }
  }

  @Override
  public void transfer(final TsFileInsertionEvent tsFileInsertionEvent) throws Exception {
    transferQueuedEventsIfNecessary(false);
    transferBatchedEventsIfNecessary();

    if (!(tsFileInsertionEvent instanceof PipeTsFileInsertionEvent)) {
      if (transferTsFileStartupReservationQueue != null) {
        transferTsFileStartupReservationQueue.cancelTsFileStartupReservation(tsFileInsertionEvent);
      }
      LOGGER.warn(
          DataNodePipeMessages
              .IOTDBTHRIFTASYNCCONNECTOR_ONLY_SUPPORT_PIPETSFILEINSERTIONEVENT_CURRENT_EVENT,
          tsFileInsertionEvent);
      return;
    }

    transferWithoutCheck(tsFileInsertionEvent);
  }

  private boolean transferWithoutCheck(final TsFileInsertionEvent tsFileInsertionEvent)
      throws Exception {
    return transferWithoutCheck(tsFileInsertionEvent, false);
  }

  private boolean transferWithoutCheck(
      final TsFileInsertionEvent tsFileInsertionEvent, final boolean startupCountReserved)
      throws Exception {
    final PipeTsFileInsertionEvent pipeTsFileInsertionEvent =
        (PipeTsFileInsertionEvent) tsFileInsertionEvent;
    try {
      if (!pipeTsFileInsertionEvent.waitForTsFileClose()) {
        LOGGER.warn(
            DataNodePipeMessages.PIPE_SKIPPING_TEMPORARY_TSFILE_WHICH_SHOULDN_T,
            pipeTsFileInsertionEvent.getTsFile());
        // Treat an empty file as completed so retries do not enqueue it again.
        if (startupCountReserved) {
          decreaseTransferTsFileCounter();
        } else if (transferTsFileStartupReservationQueue != null) {
          transferTsFileStartupReservationQueue.cancelTsFileStartupReservation(
              pipeTsFileInsertionEvent);
        }
        return true;
      }
    } catch (final InterruptedException e) {
      if (startupCountReserved) {
        decreaseTransferTsFileCounter();
      }
      Thread.currentThread().interrupt();
      throw e;
    }

    // We increase the reference count for this event to determine if the event may be released.
    if (!pipeTsFileInsertionEvent.increaseReferenceCount(
        IoTDBDataRegionAsyncSink.class.getName())) {
      if (startupCountReserved) {
        decreaseTransferTsFileCounter();
      } else if (transferTsFileStartupReservationQueue != null) {
        transferTsFileStartupReservationQueue.cancelTsFileStartupReservation(
            pipeTsFileInsertionEvent);
      }
      return false;
    }

    PipeTransferTsFileHandler pipeTransferTsFileHandler = null;
    boolean startupCountHandedToTransfer = false;
    try {
      // Just in case. To avoid the case that exception occurred when constructing the handler.
      if (!pipeTsFileInsertionEvent.getTsFile().exists()) {
        throw new FileNotFoundException(pipeTsFileInsertionEvent.getTsFile().getAbsolutePath());
      }

      final boolean transferMod =
          pipeTsFileInsertionEvent.isWithMod()
              && clientManager.supportModsIfIsDataNodeReceiver()
              && pipeTsFileInsertionEvent.getModFile() != null
              && pipeTsFileInsertionEvent.getModFile().exists();
      if (pipeTsFileInsertionEvent.isWithMod()
          && clientManager.supportModsIfIsDataNodeReceiver()
          && pipeTsFileInsertionEvent.getModFile() != null
          && !pipeTsFileInsertionEvent.getModFile().exists()) {
        LOGGER.warn(
            DataNodePipeMessages
                .LOG_TSFILE_ARG_MODIFICATION_FILE_ARG_IS_MISSING_TRANSFER_THE_TSFILE_WITHOUT_MODIFICATIONS_8588D1E9,
            pipeTsFileInsertionEvent.getTsFile(),
            pipeTsFileInsertionEvent.getModFile());
      }

      pipeTransferTsFileHandler =
          new PipeTransferTsFileHandler(
              this,
              Collections.singletonMap(
                  new Pair<>(
                      pipeTsFileInsertionEvent.getPipeName(),
                      pipeTsFileInsertionEvent.getCreationTime()),
                  1.0),
              Collections.singletonList(pipeTsFileInsertionEvent),
              new AtomicInteger(1),
              new AtomicBoolean(false),
              pipeTsFileInsertionEvent.getTsFile(),
              pipeTsFileInsertionEvent.getModFile(),
              transferMod,
              pipeTsFileInsertionEvent.isTableModelEvent()
                  ? pipeTsFileInsertionEvent.getTableModelDatabaseName()
                  : pipeTsFileInsertionEvent.getTreeModelDatabaseName());
      trackRetryHandler(
          pipeTransferTsFileHandler, Collections.singletonList(pipeTsFileInsertionEvent));

      final boolean hasQueueReservation =
          !startupCountReserved
              && transferTsFileStartupReservationQueue != null
              && transferTsFileStartupReservationQueue.consumeTsFileStartupReservation(
                  pipeTsFileInsertionEvent);
      startupCountHandedToTransfer = true;
      transfer(pipeTransferTsFileHandler, startupCountReserved || hasQueueReservation);
      return true;
    } catch (final Exception e) {
      if (pipeTransferTsFileHandler != null) {
        try {
          pipeTransferTsFileHandler.close();
        } catch (final RuntimeException closeException) {
          e.addSuppressed(closeException);
        }
      }
      // Just in case. To avoid the case that exception occurred when constructing the handler.
      pipeTsFileInsertionEvent.decreaseReferenceCount(
          IoTDBDataRegionAsyncSink.class.getName(), false);
      throw e;
    } finally {
      if (startupCountReserved && !startupCountHandedToTransfer) {
        decreaseTransferTsFileCounter();
      }
    }
  }

  private void transfer(final PipeTransferTsFileHandler pipeTransferTsFileHandler) {
    transfer(pipeTransferTsFileHandler, false);
  }

  private void transfer(
      final PipeTransferTsFileHandler pipeTransferTsFileHandler,
      final boolean startupCountAlreadyReserved) {
    if (!startupCountAlreadyReserved) {
      synchronized (transferTsFileCounter) {
        transferTsFileCounter.incrementAndGet();
      }
    }
    final CompletableFuture<Void> completableFuture;
    try {
      completableFuture =
          CompletableFuture.supplyAsync(
              () -> {
                AsyncPipeDataTransferServiceClient client = null;
                try {
                  client = transferTsFileClientManager.borrowClient();
                  markHandshakeSucceeded();
                  pipeTransferTsFileHandler.transfer(transferTsFileClientManager, client);
                } catch (final Exception ex) {
                  markSchedulingDelayIfHandshakeFailed(client);
                  logOnClientException(client, ex);
                  pipeTransferTsFileHandler.onError(ex);
                } finally {
                  decreaseTransferTsFileCounter();
                }
                return null;
              },
              transferTsFileClientManager.getExecutor());
    } catch (final RuntimeException e) {
      decreaseTransferTsFileCounter();
      markSchedulingDelayIfHandshakeFailed(null);
      logOnClientException(null, e);
      pipeTransferTsFileHandler.onError(e);
      return;
    }

    if (PipeConfig.getInstance().isTransferTsFileSync()) {
      try {
        completableFuture.get();
      } catch (final Exception e) {
        if (e instanceof InterruptedException) {
          Thread.currentThread().interrupt();
          PipeLogger.log(
              ignored ->
                  LOGGER.warn(
                      DataNodePipeMessages.TRANSFER_TSFILE_EVENT_ASYNCHRONOUSLY_WAS_INTERRUPTED,
                      pipeTransferTsFileHandler.getTsFile(),
                      e),
              e,
              DataNodePipeMessages.TRANSFER_TSFILE_EVENT_ASYNCHRONOUSLY_WAS_INTERRUPTED,
              pipeTransferTsFileHandler.getTsFile());
        }

        pipeTransferTsFileHandler.onError(e);
        PipeLogger.log(
            ignored ->
                LOGGER.warn(
                    DataNodePipeMessages.FAILED_TO_TRANSFER_TSFILE_EVENT_ASYNCHRONOUSLY,
                    pipeTransferTsFileHandler.getTsFile(),
                    e),
            e,
            DataNodePipeMessages.FAILED_TO_TRANSFER_TSFILE_EVENT_ASYNCHRONOUSLY,
            pipeTransferTsFileHandler.getTsFile());
      }
    }
  }

  private void decreaseTransferTsFileCounter() {
    synchronized (transferTsFileCounter) {
      transferTsFileCounter.decrementAndGet();
      transferTsFileCounter.notifyAll();
    }
  }

  @Override
  public void transfer(final Event event) throws Exception {
    transferQueuedEventsIfNecessary(true);
    transferBatchedEventsIfNecessary();

    if (!(event instanceof PipeHeartbeatEvent
        || event instanceof PipeDeleteDataNodeEvent
        || event instanceof PipeTerminateEvent)) {
      LOGGER.warn(
          DataNodePipeMessages
              .IOTDBTHRIFTASYNCCONNECTOR_DOES_NOT_SUPPORT_TRANSFERRING_GENERIC_EVENT,
          event);
      return;
    }

    syncSink.transfer(event);
  }

  /** Try its best to commit data in order. Flush can also be a trigger to transfer batched data. */
  private void transferBatchedEventsIfNecessary() throws IOException, WriteProcessException {
    if (!isTabletBatchModeEnabled || tabletBatchBuilder.isEmpty()) {
      return;
    }

    for (final Pair<TEndPoint, PipeTabletEventBatch> endPointAndBatch :
        tabletBatchBuilder.getAllNonEmptyAndShouldEmitBatchesAndDetach()) {
      transferInBatchWithoutCheck(endPointAndBatch);
    }
  }

  @Override
  public TPipeTransferReq compressIfNeeded(final TPipeTransferReq req) throws IOException {
    if (Objects.nonNull(sinkTaskId)) {
      // Do not cache the timer, the metric service replaces it when it restarts
      compressionTimer = PipeDataRegionSinkMetrics.getInstance().getCompressionTimer(sinkTaskId);
    }
    return super.compressIfNeeded(req);
  }

  //////////////////////////// Leader cache update ////////////////////////////

  public void updateLeaderCache(final String deviceId, final TEndPoint endPoint) {
    clientManager.updateLeaderCache(deviceId, endPoint);
  }

  //////////////////////////// Exception handlers ////////////////////////////

  private void logOnClientException(
      final AsyncPipeDataTransferServiceClient client, final Exception e) {
    if (client == null) {
      PipeLogger.log(LOGGER::warn, THRIFT_ERROR_FORMATTER_WITHOUT_ENDPOINT);
    } else {
      client.resetMethodStateIfStopped();
      PipeLogger.log(
          LOGGER::warn,
          e,
          String.format(THRIFT_ERROR_FORMATTER_WITH_ENDPOINT, client.getIp(), client.getPort()));
    }
  }

  private void markHandshakeSucceeded() {
    consecutiveHandshakeFailureCount = 0;
  }

  private void markSchedulingDelayIfHandshakeFailed(
      final AsyncPipeDataTransferServiceClient client) {
    if (client != null) {
      return;
    }

    if (++consecutiveHandshakeFailureCount < getSchedulingDelayFailureThreshold()) {
      return;
    }

    schedulingDelayMs.accumulateAndGet(
        PipeConfig.getInstance().getPipeSinkRetryIntervalMs(), Math::max);
  }

  private int getSchedulingDelayFailureThreshold() {
    return Math.max(1, nodeUrls.size() << 1);
  }

  @Override
  public long peekSchedulingDelayMs() {
    return schedulingDelayMs.get();
  }

  @Override
  public long consumeSchedulingDelayMs() {
    return schedulingDelayMs.getAndSet(0);
  }

  /**
   * Transfer queued {@link Event}s which are waiting for retry.
   *
   * @see PipeConnector#transfer(Event) for more details.
   * @see PipeConnector#transfer(TabletInsertionEvent) for more details.
   * @see PipeConnector#transfer(TsFileInsertionEvent) for more details.
   */
  private void transferQueuedEventsIfNecessary(final boolean forced) throws InterruptedException {
    throwIfMissingFileRetryLimitExceeded();
    throwIfReceiverProbeIsDelayed();

    if ((retryEventQueue.isEmpty() && retryTsFileQueue.isEmpty())
        || (!forced
            && retryEventQueueEventCounter.getTabletInsertionEventCount()
                < PipeConfig.getInstance().getPipeAsyncSinkForcedRetryTabletEventQueueSize()
            && retryEventQueueEventCounter.getTsFileInsertionEventCount()
                < PipeConfig.getInstance().getPipeAsyncSinkForcedRetryTsFileEventQueueSize()
            && retryEventQueue.size() + retryTsFileQueue.size()
                < PipeConfig.getInstance().getPipeAsyncSinkForcedRetryTotalEventQueueSize())) {
      return;
    }

    final long retryStartTime = System.currentTimeMillis();
    final int remainingEvents = retryEventQueue.size() + retryTsFileQueue.size();
    while (!retryEventQueue.isEmpty() || !retryTsFileQueue.isEmpty()) {
      final Event retryEvent;
      boolean startupCountReserved = false;
      final PipeResourceFailureType retryEventResourceFailureType;
      synchronized (this) {
        if (isClosed.get()) {
          return;
        }
        if (retryEventQueue.isEmpty() && retryTsFileQueue.isEmpty()) {
          break;
        }

        if (!retryEventQueue.isEmpty()) {
          retryEvent = retryEventQueue.poll();
        } else {
          synchronized (transferTsFileCounter) {
            if (transferTsFileCounter.get()
                >= PipeConfig.getInstance().getPipeRealTimeQueueMaxWaitingTsFileSize()) {
              return;
            }
            retryEvent = retryTsFileQueue.poll();
            if (retryEvent != null) {
              transferTsFileCounter.incrementAndGet();
              startupCountReserved = true;
            }
          }
        }

        if (retryEvent == null) {
          break;
        }
        // Remove membership before retrying. A failed retry can then re-enqueue the event without
        // being mistaken for a duplicate. The queue's reference ownership stays with the event
        // throughout the retry call, and retryingEvent2Handlers records the in-flight state.
        retryEventResourceFailureType = retryEvent2ResourceFailureType.remove(retryEvent);
        retryEventQueueEventCounter.decreaseEventCount(retryEvent);
        retryingEvent2Handlers.put(retryEvent, Collections.newSetFromMap(new IdentityHashMap<>()));
      }

      if (retryEvent instanceof PipeInsertNodeTabletInsertionEvent) {
        retryTransfer((PipeInsertNodeTabletInsertionEvent) retryEvent);
      } else if (retryEvent instanceof PipeRawTabletInsertionEvent) {
        retryTransfer((PipeRawTabletInsertionEvent) retryEvent);
      } else if (retryEvent instanceof PipeTsFileInsertionEvent) {
        try {
          retryTransfer((PipeTsFileInsertionEvent) retryEvent, startupCountReserved);
        } catch (final InterruptedException e) {
          requeueInterruptedTsFileEvent(
              (PipeTsFileInsertionEvent) retryEvent, retryEventResourceFailureType);
          Thread.currentThread().interrupt();
          throw e;
        }
      } else {
        if (startupCountReserved) {
          decreaseTransferTsFileCounter();
        }
        LOGGER.warn(
            DataNodePipeMessages.IOTDBTHRIFTASYNCCONNECTOR_DOES_NOT_SUPPORT_TRANSFER_GENERIC_EVENT,
            retryEvent);
        retryingEvent2Handlers.remove(retryEvent);
        if (retryEvent instanceof EnrichedEvent) {
          ((EnrichedEvent) retryEvent)
              .clearReferenceCount(IoTDBDataRegionAsyncSink.class.getName());
        }
      }

      throwIfMissingFileRetryLimitExceeded();
      throwIfReceiverProbeIsDelayed();

      // Stop retrying if the execution time exceeds the threshold for better realtime performance
      if (System.currentTimeMillis() - retryStartTime
          > PipeConfig.getInstance().getPipeAsyncSinkMaxRetryExecutionTimeMsPerCall()) {
        if (retryEventQueueEventCounter.getTabletInsertionEventCount()
                < PipeConfig.getInstance().getPipeAsyncSinkForcedRetryTabletEventQueueSize()
            && retryEventQueueEventCounter.getTsFileInsertionEventCount()
                < PipeConfig.getInstance().getPipeAsyncSinkForcedRetryTsFileEventQueueSize()
            && retryEventQueue.size() + retryTsFileQueue.size()
                < PipeConfig.getInstance().getPipeAsyncSinkForcedRetryTotalEventQueueSize()) {
          return;
        }

        if (remainingEvents <= retryEventQueue.size() + retryTsFileQueue.size()) {
          final String message =
              formatRetryQueueFailureMessage(
                  retryEventQueue.size() + retryTsFileQueue.size(),
                  retryEventQueueEventCounter.getTabletInsertionEventCount(),
                  retryEventQueueEventCounter.getTsFileInsertionEventCount(),
                  lastRetryFailureMessage);
          final PipeResourceFailureType retryQueueResourceFailureType =
              getRetryQueueResourceFailureType();
          if (retryQueueResourceFailureType != null) {
            throw new PipeRuntimeSinkResourceException(
                message, retryQueueResourceFailureType, true);
          }
          throw isConnectionException
              ? new PipeConnectionException(message)
              : new PipeException(message);
        }
      }
    }

    synchronized (this) {
      if (retryEventQueue.isEmpty() && retryTsFileQueue.isEmpty()) {
        lastRetryFailureMessage = null;
      }
    }
  }

  private void retryTransfer(final TabletInsertionEvent tabletInsertionEvent) {
    if (isTabletBatchModeEnabled) {
      // A failed batch detachment may leave the event in the builder while the event is also
      // present in the retry queue. Do not append it again (or rely on the last-element-only batch
      // deduplication); relinquish the retry-queue ownership and let the existing batch transfer
      // it once.
      if (tabletBatchBuilder != null && tabletBatchBuilder.containsEvent(tabletInsertionEvent)) {
        if (tabletInsertionEvent instanceof EnrichedEvent) {
          ((EnrichedEvent) tabletInsertionEvent)
              .decreaseReferenceCount(IoTDBDataRegionAsyncSink.class.getName(), false);
          clearRetryingEventIfNoHandler((EnrichedEvent) tabletInsertionEvent);
        }
        return;
      }
      try {
        addTabletEventToBatchAndTransferIfNecessary(tabletInsertionEvent);
        if (tabletInsertionEvent instanceof EnrichedEvent) {
          ((EnrichedEvent) tabletInsertionEvent)
              .decreaseReferenceCount(IoTDBDataRegionAsyncSink.class.getName(), false);
          clearRetryingEventIfNoHandler((EnrichedEvent) tabletInsertionEvent);
        }
      } catch (final Exception e) {
        addFailureEventToRetryQueue(tabletInsertionEvent, e);
      }
      return;
    }

    // Tablet batch mode is not enabled, so we need to transfer the event directly.
    try {
      if (transferInEventWithoutCheck(tabletInsertionEvent)) {
        if (tabletInsertionEvent instanceof EnrichedEvent) {
          ((EnrichedEvent) tabletInsertionEvent)
              .decreaseReferenceCount(IoTDBDataRegionAsyncSink.class.getName(), false);
        }
      } else {
        addFailureEventToRetryQueue(tabletInsertionEvent, null);
      }
    } catch (final Exception e) {
      addFailureEventToRetryQueue(tabletInsertionEvent, e);
    }
  }

  private void retryTransfer(
      final PipeTsFileInsertionEvent tsFileInsertionEvent, final boolean startupCountReserved)
      throws InterruptedException {
    try {
      if (transferWithoutCheck(tsFileInsertionEvent, startupCountReserved)) {
        tsFileInsertionEvent.decreaseReferenceCount(
            IoTDBDataRegionAsyncSink.class.getName(), false);
        clearRetryingEventIfNoHandler(tsFileInsertionEvent);
      } else {
        addFailureEventToRetryQueue(tsFileInsertionEvent, null);
      }
    } catch (final InterruptedException e) {
      throw e;
    } catch (final Exception e) {
      addFailureEventToRetryQueue(tsFileInsertionEvent, e);
    }
  }

  private synchronized void requeueInterruptedTsFileEvent(
      final PipeTsFileInsertionEvent tsFileInsertionEvent,
      final PipeResourceFailureType resourceFailureType) {
    retryingEvent2Handlers.remove(tsFileInsertionEvent);
    if (isClosed.get()) {
      tsFileInsertionEvent.clearReferenceCount(IoTDBDataRegionAsyncSink.class.getName());
      return;
    }

    retryEvent2ResourceFailureType.put(tsFileInsertionEvent, resourceFailureType);
    retryTsFileQueue.offer(tsFileInsertionEvent);
    retryEventQueueEventCounter.increaseEventCount(tsFileInsertionEvent);
  }

  private synchronized void clearRetryingEventIfNoHandler(final EnrichedEvent event) {
    if (tabletBatchBuilder != null && tabletBatchBuilder.containsEvent(event)) {
      return;
    }
    final Set<PipeTransferTrackableHandler> handlers = retryingEvent2Handlers.get(event);
    if (handlers == null || handlers.isEmpty()) {
      retryingEvent2Handlers.remove(event);
    }
  }

  /**
   * Add failure {@link Event} to retry queue.
   *
   * @param event {@link Event} to retry
   */
  @SuppressWarnings("java:S899")
  public void addFailureEventToRetryQueue(final Event event, final Exception e) {
    addFailureEventToRetryQueue(event, e, null, null);
  }

  /**
   * Reports a failure from a specific transfer handler. The handler identity is used to reject a
   * late callback from an older retry attempt after the event has been polled again.
   */
  public void addFailureEventToRetryQueue(
      final Event event, final Exception e, final PipeTransferTrackableHandler sourceHandler) {
    addFailureEventToRetryQueue(event, e, null, sourceHandler);
  }

  private synchronized void addFailureEventToRetryQueue(
      final Event event, final Exception e, final Set<Pair<String, Long>> failureRecordedPipes) {
    addFailureEventToRetryQueue(event, e, failureRecordedPipes, null);
  }

  private synchronized void addFailureEventToRetryQueue(
      final Event event,
      final Exception e,
      final Set<Pair<String, Long>> failureRecordedPipes,
      final PipeTransferTrackableHandler sourceHandler) {
    if (event == null) {
      return;
    }

    final PipeResourceFailureType resourceFailureType =
        PipeStopStrategy.getResourceFailureType(e, null);
    isConnectionException =
        e instanceof PipeConnectionException || ThriftClient.isConnectionBroken(e);
    if (event instanceof EnrichedEvent) {
      final EnrichedEvent enrichedEvent = (EnrichedEvent) event;
      if (enrichedEvent.isReleased()) {
        retryingEvent2Handlers.remove(event);
        missingFileRetryTimes.remove(event);
        return;
      }
      if (isDroppedPipe(enrichedEvent)) {
        retryingEvent2Handlers.remove(event);
        missingFileRetryTimes.remove(event);
        enrichedEvent.clearReferenceCount(IoTDBDataRegionAsyncSink.class.getName());
        return;
      }
    }

    if (isClosed.get()) {
      retryingEvent2Handlers.remove(event);
      missingFileRetryTimes.remove(event);
      if (event instanceof EnrichedEvent) {
        ((EnrichedEvent) event).clearReferenceCount(IoTDBDataRegionAsyncSink.class.getName());
      }
      return;
    }

    if (retryEventQueue.isEmpty() && retryTsFileQueue.isEmpty()) {
      lastRetryFailureMessage = null;
    }

    if (e != null) {
      lastRetryFailureMessage = getRetryFailureMessage(e);
    }

    final Set<PipeTransferTrackableHandler> retryingHandlers = retryingEvent2Handlers.get(event);
    if (retryingHandlers != null) {
      if (sourceHandler == null) {
        // A synchronous failure before a retry handler was created. The queue still owns the
        // original reference, so this attempt may be re-enqueued.
        retryingEvent2Handlers.remove(event);
      } else if (!retryingHandlers.remove(sourceHandler)) {
        // A callback from a handler that belongs to an older attempt is stale.
        return;
      } else {
        // The first current handler failure transfers its reference to the retry queue. Any later
        // handler callback for the same event is deduplicated by retryEvent2ResourceFailureType.
        retryingEvent2Handlers.remove(event);
      }
    }

    final boolean alreadyInRetryQueue = retryEvent2ResourceFailureType.containsKey(event);
    final PipeResourceFailureType previousResourceFailureType =
        retryEvent2ResourceFailureType.get(event);

    if (!alreadyInRetryQueue && isMissingFileFailure(event, e)) {
      final int failureCount = missingFileRetryTimes.merge(event, 1, Integer::sum);
      if (failureCount > MAX_FILE_NOT_FOUND_RETRY_TIMES) {
        reportMissingFileEventAfterRetryLimit(event, e, failureCount - 1);
        return;
      }
    }

    if (resourceFailureType != null
        && event instanceof EnrichedEvent
        && (!alreadyInRetryQueue || previousResourceFailureType != resourceFailureType)) {
      final EnrichedEvent enrichedEvent = (EnrichedEvent) event;
      final Pair<String, Long> pipeKey =
          new Pair<>(enrichedEvent.getPipeName(), enrichedEvent.getCreationTime());
      if (failureRecordedPipes == null || failureRecordedPipes.add(pipeKey)) {
        PipeDataNodeAgent.task()
            .recordPipeResourceFailure(
                enrichedEvent.getPipeName(), enrichedEvent.getCreationTime(), resourceFailureType);
      }
    }

    // A handler and the outer transfer wrapper can both report the same failure. Only the first
    // report may transfer ownership to the retry queue; otherwise the queue counter and eventual
    // reference release drift apart.
    if (alreadyInRetryQueue) {
      if (resourceFailureType != null) {
        retryEvent2ResourceFailureType.put(event, resourceFailureType);
      }
      return;
    }

    {
      retryEvent2ResourceFailureType.put(event, resourceFailureType);
    }

    if (event instanceof PipeTsFileInsertionEvent) {
      retryTsFileQueue.offer((PipeTsFileInsertionEvent) event);
      retryEventQueueEventCounter.increaseEventCount(event);
    } else {
      retryEventQueue.offer(event);
      retryEventQueueEventCounter.increaseEventCount(event);
    }

    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(DataNodePipeMessages.ADDED_EVENT_TO_RETRY_QUEUE, event);
    }
  }

  private static boolean isMissingFileFailure(final Event event, final Exception exception) {
    if (!(event instanceof PipeTsFileInsertionEvent) || exception == null) {
      return false;
    }
    return ErrorHandlingCommonUtils.getRootCause(exception) instanceof FileNotFoundException;
  }

  private void reportMissingFileEventAfterRetryLimit(
      final Event event, final Exception cause, final int retryTimes) {
    final String missingFile = getMissingFile(cause);
    final File tsFile = ((PipeTsFileInsertionEvent) event).getTsFile();
    final String message =
        MessageFormatter.arrayFormat(
                DataNodePipeMessages
                    .EXCEPTION_FAILED_TO_TRANSFER_TSFILE_ARG_BECAUSE_FILE_ARG_IS_MISSING_AFTER_ARG_RETRIES_B656E84E,
                new Object[] {tsFile, missingFile, retryTimes})
            .getMessage();
    final PipeRuntimeSinkCriticalException criticalException =
        new PipeRuntimeSinkCriticalException(message, cause);

    retryingEvent2Handlers.remove(event);
    retryEvent2ResourceFailureType.put(event, null);
    missingFileRetryTimes.remove(event);
    lastRetryFailureMessage = message;
    missingFileRetryLimitException = criticalException;
    retryTsFileQueue.offer((PipeTsFileInsertionEvent) event);
    retryEventQueueEventCounter.increaseEventCount(event);
    if (event instanceof EnrichedEvent) {
      final EnrichedEvent enrichedEvent = (EnrichedEvent) event;
      PipeLogger.log(
          LOGGER::error,
          criticalException,
          DataNodePipeMessages
              .EXCEPTION_FAILED_TO_TRANSFER_TSFILE_ARG_BECAUSE_FILE_ARG_IS_MISSING_AFTER_ARG_RETRIES_B656E84E,
          tsFile,
          missingFile,
          retryTimes);
      PipeDataNodeAgent.runtime().report(enrichedEvent, criticalException);
    } else {
      LOGGER.error(message, cause);
    }
  }

  private void throwIfMissingFileRetryLimitExceeded() {
    final PipeRuntimeSinkCriticalException exception = missingFileRetryLimitException;
    if (exception != null) {
      throw exception;
    }
  }

  private static String getMissingFile(final Exception exception) {
    final Throwable rootCause = ErrorHandlingCommonUtils.getRootCause(exception);
    return hasText(rootCause.getMessage()) ? rootCause.getMessage() : rootCause.toString();
  }

  /**
   * Add failure {@link EnrichedEvent}s to retry queue.
   *
   * @param events {@link EnrichedEvent}s to retry
   */
  public void addFailureEventsToRetryQueue(
      final Iterable<EnrichedEvent> events, final Exception e) {
    final Set<Pair<String, Long>> failureRecordedPipes = new HashSet<>();
    events.forEach(event -> addFailureEventToRetryQueue(event, e, failureRecordedPipes));
  }

  static String formatRetryQueueFailureMessage(
      final int remainingEvents,
      final int tabletEventCount,
      final int tsFileEventCount,
      final String lastFailureMessage) {
    if (!hasText(lastFailureMessage)) {
      return String.format(
          DataNodePipeMessages
              .EXCEPTION_FAILED_TO_RETRY_TRANSFERRING_EVENTS_IN_THE_RETRY_QUEUE_REMAINING_EVENTS_ARG_TABLET_EVENTS_ARG_TSFILE_EVENTS_ARG_5B4B2E7C,
          remainingEvents,
          tabletEventCount,
          tsFileEventCount);
    }
    return String.format(
        DataNodePipeMessages
            .EXCEPTION_FAILED_TO_RETRY_TRANSFERRING_EVENTS_IN_THE_RETRY_QUEUE_REMAINING_EVENTS_ARG_TABLET_EVENTS_ARG_TSFILE_EVENTS_ARG_LAST_FAILURE_ARG_EB8F9DCD,
        remainingEvents,
        tabletEventCount,
        tsFileEventCount,
        lastFailureMessage);
  }

  private static String getRetryFailureMessage(final Exception exception) {
    final Throwable rootCause = ErrorHandlingCommonUtils.getRootCause(exception);
    if (hasText(rootCause.getMessage())) {
      return rootCause.getMessage();
    }
    // Throwable#getMessage() is null for exceptions such as a bare NPE. Keep the type in the
    // reported sink error instead of falling back to a generic transfer wrapper.
    return rootCause.toString();
  }

  private static boolean hasText(final String message) {
    return message != null && !message.trim().isEmpty();
  }

  synchronized String getLastRetryFailureMessage() {
    return lastRetryFailureMessage;
  }

  public synchronized void clearFileNotFoundRetryTimes(final Iterable<? extends Event> events) {
    for (final Event event : events) {
      missingFileRetryTimes.remove(event);
    }
  }

  public void addFailureEventsToRetryQueue(
      final Iterable<EnrichedEvent> events,
      final Exception e,
      final PipeTransferTrackableHandler sourceHandler) {
    final Set<Pair<String, Long>> failureRecordedPipes = new HashSet<>();
    events.forEach(
        event -> addFailureEventToRetryQueue(event, e, failureRecordedPipes, sourceHandler));
  }

  private synchronized PipeResourceFailureType getRetryQueueResourceFailureType() {
    for (final PipeResourceFailureType failureType : PipeResourceFailureType.values()) {
      if (retryEvent2ResourceFailureType.containsValue(failureType)) {
        return failureType;
      }
    }
    return null;
  }

  public boolean isEnableSendTsFileLimit() {
    return enableSendTsFileLimit;
  }

  public void waitIfReceiverRetryIsBackedOff(final TEndPoint endPoint) {
    final String endPointKey = format(endPoint);
    if (Objects.isNull(endPointKey)) {
      return;
    }

    final ReceiverRetryBackoff backoff = receiverBackoffMap.get(endPointKey);
    if (Objects.isNull(backoff)) {
      return;
    }

    while (!isClosed.get() && backoff.isActive()) {
      if (backoff.isRetryMaxDurationExceeded()) {
        final long probeDelayInMs = backoff.tryAcquireProbeAndGetDelayInMs();
        if (probeDelayInMs <= 0) {
          return;
        }
        schedulingDelayMs.accumulateAndGet(probeDelayInMs, Math::max);
        throw createReceiverProbeDelayException(endPointKey, backoff);
      }

      final long retryTimeInMs = backoff.reserveNextRetryTimeInMs();
      while (!isClosed.get() && backoff.isActive()) {
        if (backoff.isRetryMaxDurationExceeded()) {
          break;
        }

        final long waitTimeInMs = retryTimeInMs - System.currentTimeMillis();
        if (waitTimeInMs <= 0) {
          return;
        }

        try {
          Thread.sleep(Math.min(waitTimeInMs, 1000L));
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
      }
    }
  }

  private void throwIfReceiverProbeIsDelayed() {
    for (final Map.Entry<String, ReceiverRetryBackoff> entry : receiverBackoffMap.entrySet()) {
      final long probeDelayInMs = entry.getValue().getRemainingProbeDelayInMs();
      if (probeDelayInMs <= 0) {
        continue;
      }

      schedulingDelayMs.accumulateAndGet(probeDelayInMs, Math::max);
      throw createReceiverProbeDelayException(entry.getKey(), entry.getValue());
    }
  }

  private static PipeRuntimeSinkNonReportTimeConfigurableException
      createReceiverProbeDelayException(
          final String endPointKey, final ReceiverRetryBackoff backoff) {
    return new PipeRuntimeSinkNonReportTimeConfigurableException(
        String.format(
            DataNodePipeMessages
                .EXCEPTION_RECEIVER_ARG_HAS_REQUIRED_RETRIES_FOR_MORE_THAN_ARG_MS_PAUSE_REGULAR_RETRIES_AND_PROBE_EVERY_ARG_MS_550475C2,
            endPointKey,
            backoff.getRetryMaxDurationInMs(),
            backoff.getRetryProbeIntervalInMs()),
        Long.MAX_VALUE);
  }

  public void recordReceiverStatus(final TEndPoint endPoint, final TSStatus status) {
    final String endPointKey = format(endPoint);
    if (Objects.isNull(endPointKey) || Objects.isNull(status)) {
      return;
    }

    if (isReceiverRetryNeeded(status)) {
      final long backoffTimeInMs =
          receiverBackoffMap
              .computeIfAbsent(endPointKey, key -> new ReceiverRetryBackoff())
              .markRetryNeeded();
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug(
            DataNodePipeMessages
                .MESSAGE_RECEIVER_ARG_REQUIRES_A_RETRY_THROTTLE_REQUESTS_FOR_ARG_MS_STATUS_ARG_0B3B14F6,
            endPointKey,
            backoffTimeInMs,
            status);
      }
    } else if (isSuccess(status)) {
      receiverBackoffMap.computeIfPresent(
          endPointKey,
          (key, backoff) -> {
            if (!backoff.shouldResetOnSuccess()) {
              return backoff;
            }
            backoff.markAvailable();
            return null;
          });
      if (receiverBackoffMap.isEmpty()) {
        schedulingDelayMs.set(0);
      }
    }
  }

  private static boolean isReceiverRetryNeeded(final TSStatus status) {
    if (Objects.isNull(status)) {
      return false;
    }

    if (!isSuccess(status)) {
      return true;
    }

    return status.isSetSubStatus()
        && status.getSubStatus().stream().anyMatch(IoTDBDataRegionAsyncSink::isReceiverRetryNeeded);
  }

  private static boolean isSuccess(final TSStatus status) {
    return status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()
        || status.getCode() == TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode();
  }

  private static String format(final TEndPoint endPoint) {
    return Objects.isNull(endPoint) ? null : UrlUtils.convertTEndPointIpv4AndIpv6Url(endPoint);
  }

  //////////////////////////// Operations for close ////////////////////////////

  @Override
  public synchronized void discardEventsOfPipe(
      final String pipeNameToDrop, final long creationTimeToDrop, final int regionId) {
    super.discardEventsOfPipe(pipeNameToDrop, creationTimeToDrop, regionId);
    discardEventsOfPipe(new CommitterKey(pipeNameToDrop, creationTimeToDrop, regionId, -1));
  }

  @Override
  public synchronized void discardEventsOfPipe(final CommitterKey committerKey) {
    droppedPipeTaskKeys.add(committerKey);

    if (isTabletBatchModeEnabled && Objects.nonNull(tabletBatchBuilder)) {
      tabletBatchBuilder.discardEventsOfPipe(committerKey);
    }
    retryEventQueue.removeIf(
        event -> {
          if (event instanceof EnrichedEvent
              && isDroppedPipe((EnrichedEvent) event, committerKey)) {
            ((EnrichedEvent) event).clearReferenceCount(IoTDBDataRegionAsyncSink.class.getName());
            retryEventQueueEventCounter.decreaseEventCount(event);
            retryEvent2ResourceFailureType.remove(event);
            missingFileRetryTimes.remove(event);
            retryingEvent2Handlers.remove(event);
            return true;
          }
          return false;
        });

    retryTsFileQueue.removeIf(
        event -> {
          if (event instanceof EnrichedEvent
              && isDroppedPipe((EnrichedEvent) event, committerKey)) {
            ((EnrichedEvent) event).clearReferenceCount(IoTDBDataRegionAsyncSink.class.getName());
            retryEventQueueEventCounter.decreaseEventCount(event);
            retryEvent2ResourceFailureType.remove(event);
            missingFileRetryTimes.remove(event);
            retryingEvent2Handlers.remove(event);
            return true;
          }
          return false;
        });
    retryingEvent2Handlers
        .keySet()
        .removeIf(
            event ->
                event instanceof EnrichedEvent
                    && isDroppedPipe((EnrichedEvent) event, committerKey));
    if (retryEventQueue.isEmpty() && retryTsFileQueue.isEmpty()) {
      lastRetryFailureMessage = null;
      missingFileRetryLimitException = null;
    }
  }

  @Override
  public void abortTransfers() {
    syncSink.abortTransfers();
    if (clientManager != null) {
      clientManager.abortTransfers();
    }
    if (transferTsFileClientManager != null) {
      transferTsFileClientManager.abortTransfers();
    }
  }

  @Override
  public void close() {
    final Set<PipeTransferTrackableHandler> handlersToClose;
    synchronized (this) {
      if (!isClosed.compareAndSet(false, true)) {
        return;
      }
      // Do not invoke handler callbacks while holding the sink monitor. A callback may already
      // hold its handler monitor and call back into this sink during elimination.
      handlersToClose = ImmutableSet.copyOf(pendingHandlers.keySet());
    }

    syncSink.close();

    if (tabletBatchBuilder != null) {
      tabletBatchBuilder.close();
    }

    // Ensure all on-the-fly handlers have been cleared outside the sink monitor. This avoids the
    // sink -> handler -> sink lock cycle between close and an asynchronous callback.
    handlersToClose.forEach(
        handler -> {
          handler.clearEventsReferenceCount();
          eliminateHandler(handler, true);
        });

    try {
      if (clientManager != null) {
        clientManager.close();
      }

      if (transferTsFileClientManager != null) {
        transferTsFileClientManager.close();
      }
    } catch (final Exception e) {
      LOGGER.warn(DataNodePipeMessages.FAILED_TO_CLOSE_CLIENT_MANAGER, e);
    }
    sslContext = null;
    sslResourceKey = "plain";

    // clear reference count of events in retry queue after closing async client
    clearRetryEventsReferenceCount();
    droppedPipeTaskKeys.clear();
    receiverBackoffMap.clear();

    super.close();
  }

  @Override
  public synchronized void discardReceiverRuntimeSessions() {
    syncSink.discardReceiverRuntimeSessions();

    if (clientManager != null) {
      clientManager.discardReceiverRuntimeSessions();
    }

    if (transferTsFileClientManager != null) {
      transferTsFileClientManager.discardReceiverRuntimeSessions();
    }
  }

  @Override
  public synchronized void discardReceiverRuntimeSessions(
      final String pipeName, final long creationTime) {
    // The synchronous sink provides the lifecycle handshake. The pipe-aware cleanup applies to all
    // receiver sessions without closing connections still shared by other pipes.
    syncSink.discardReceiverRuntimeSessions(pipeName, creationTime);
  }

  @Override
  public synchronized void registerReceiverRuntimeSessions(
      final String pipeName, final long creationTime) {
    syncSink.registerReceiverRuntimeSessions(pipeName, creationTime);
  }

  public synchronized void clearRetryEventsReferenceCount() {
    while (!retryEventQueue.isEmpty() || !retryTsFileQueue.isEmpty()) {
      final Event event =
          retryTsFileQueue.isEmpty() ? retryEventQueue.poll() : retryTsFileQueue.poll();
      retryEventQueueEventCounter.decreaseEventCount(event);
      retryEvent2ResourceFailureType.remove(event);
      missingFileRetryTimes.remove(event);
      retryingEvent2Handlers.remove(event);
      if (event instanceof EnrichedEvent) {
        ((EnrichedEvent) event).clearReferenceCount(IoTDBDataRegionAsyncSink.class.getName());
      }
    }
    retryEvent2ResourceFailureType.clear();
    missingFileRetryTimes.clear();
    missingFileRetryLimitException = null;
    lastRetryFailureMessage = null;
    retryingEvent2Handlers.clear();
  }

  //////////////////////// APIs provided for metric framework ////////////////////////

  public int getRetryEventQueueSize() {
    return retryEventQueue.size() + retryTsFileQueue.size();
  }

  public int getBatchSize() {
    return Objects.nonNull(tabletBatchBuilder) ? tabletBatchBuilder.size() : 0;
  }

  public int getPendingHandlersSize() {
    return pendingHandlers.size();
  }

  //////////////////////// APIs provided for PipeTransferTrackableHandler ////////////////////////

  public boolean isClosed() {
    return isClosed.get();
  }

  public void trackHandler(final PipeTransferTrackableHandler handler) {
    boolean closeImmediately = false;
    synchronized (this) {
      if (isClosed.get()) {
        closeImmediately = true;
      } else {
        pendingHandlers.put(handler, handler);
      }
    }

    if (closeImmediately) {
      // The close snapshot has already been taken. Complete this late registration outside the
      // sink monitor so a handler callback cannot deadlock against close().
      handler.clearEventsReferenceCount();
      eliminateHandler(handler, true);
    }
  }

  /** Registers a newly created handler with any retry attempt currently owning the events. */
  public synchronized void trackRetryHandler(
      final PipeTransferTrackableHandler handler, final Iterable<? extends Event> events) {
    for (final Event event : events) {
      final Set<PipeTransferTrackableHandler> handlers = retryingEvent2Handlers.get(event);
      if (handlers != null) {
        handlers.add(handler);
      }
    }
  }

  private synchronized void untrackRetryHandler(final PipeTransferTrackableHandler handler) {
    retryingEvent2Handlers
        .entrySet()
        .removeIf(
            entry -> {
              entry.getValue().remove(handler);
              return entry.getValue().isEmpty();
            });
  }

  public void eliminateHandler(
      final PipeTransferTrackableHandler handler, final boolean closeClient) {
    if (closeClient) {
      handler.closeClient();
    }
    handler.close();
    pendingHandlers.remove(handler);
    untrackRetryHandler(handler);
  }

  public boolean hasPendingHandlers() {
    return !pendingHandlers.isEmpty();
  }

  public void setTransferTsFileCounter(AtomicInteger transferTsFileCounter) {
    this.transferTsFileCounter = transferTsFileCounter;
  }

  public void setTransferTsFileStartupReservationQueue(
      final PipeRealtimePriorityBlockingQueue transferTsFileStartupReservationQueue) {
    this.transferTsFileStartupReservationQueue = transferTsFileStartupReservationQueue;
  }

  private boolean isDroppedPipe(final EnrichedEvent event) {
    return droppedPipeTaskKeys.stream().anyMatch(key -> isDroppedPipe(event, key));
  }

  private static boolean isDroppedPipe(final EnrichedEvent event, final CommitterKey committerKey) {
    return committerKey.getPipeName().equals(event.getPipeName())
        && committerKey.getCreationTime() == event.getCreationTime()
        && committerKey.getRegionId() == event.getRegionId()
        && (committerKey.getRestartTimes() < 0 || committerKey.equals(event.getCommitterKey()));
  }

  @Override
  public void setTabletBatchSizeHistogram(Histogram tabletBatchSizeHistogram) {
    if (tabletBatchBuilder != null) {
      tabletBatchBuilder.setTabletBatchSizeHistogram(tabletBatchSizeHistogram);
    }
  }

  @Override
  public void setTsFileBatchSizeHistogram(Histogram tsFileBatchSizeHistogram) {
    if (tabletBatchBuilder != null) {
      tabletBatchBuilder.setTsFileBatchSizeHistogram(tsFileBatchSizeHistogram);
    }
  }

  @Override
  public void setTabletBatchTimeIntervalHistogram(Histogram tabletBatchTimeIntervalHistogram) {
    if (tabletBatchBuilder != null) {
      tabletBatchBuilder.setTabletBatchTimeIntervalHistogram(tabletBatchTimeIntervalHistogram);
    }
  }

  @Override
  public void setTsFileBatchTimeIntervalHistogram(Histogram tsFileBatchTimeIntervalHistogram) {
    if (tabletBatchBuilder != null) {
      tabletBatchBuilder.setTsFileBatchTimeIntervalHistogram(tsFileBatchTimeIntervalHistogram);
    }
  }

  @Override
  public void setBatchEventSizeHistogram(Histogram eventSizeHistogram) {
    if (tabletBatchBuilder != null) {
      tabletBatchBuilder.setEventSizeHistogram(eventSizeHistogram);
    }
  }

  private static class ReceiverRetryBackoff {

    private final long maxBackoffTimeInMs =
        Math.max(0, PipeConfig.getInstance().getPipeSinkSubtaskSleepIntervalMaxMs());
    private final long initialBackoffTimeInMs =
        Math.min(
            Math.max(1, PipeConfig.getInstance().getPipeSinkSubtaskSleepIntervalInitMs()),
            maxBackoffTimeInMs);
    private final long retryMaxDurationInMs =
        PipeConfig.getInstance().getPipeAsyncSinkRetryMaxDurationMs();
    private final long retryProbeIntervalInMs =
        Math.max(1, PipeConfig.getInstance().getPipeAsyncSinkRetryProbeIntervalMs());

    private boolean active = false;
    private long firstRetryTimeInMs = 0;
    private long currentBackoffTimeInMs = initialBackoffTimeInMs;
    private long failureBackoffUntilInMs = 0;
    private long nextReservedRetryTimeInMs = 0;
    private long nextProbeTimeInMs = 0;

    private synchronized long markRetryNeeded() {
      final long currentTimeInMs = System.currentTimeMillis();
      if (!active) {
        active = true;
        firstRetryTimeInMs = currentTimeInMs;
        currentBackoffTimeInMs = initialBackoffTimeInMs;
        failureBackoffUntilInMs = 0;
        nextReservedRetryTimeInMs = 0;
        nextProbeTimeInMs = 0;
      }

      final long backoffTimeInMs = currentBackoffTimeInMs;
      failureBackoffUntilInMs =
          Math.max(failureBackoffUntilInMs, safeAdd(currentTimeInMs, backoffTimeInMs));
      nextReservedRetryTimeInMs = Math.max(nextReservedRetryTimeInMs, failureBackoffUntilInMs);
      currentBackoffTimeInMs = getNextBackoffTimeInMs(currentBackoffTimeInMs);
      return backoffTimeInMs;
    }

    private synchronized boolean isActive() {
      return active;
    }

    private synchronized boolean isRetryMaxDurationExceeded() {
      return active
          && retryMaxDurationInMs >= 0
          && System.currentTimeMillis() - firstRetryTimeInMs >= retryMaxDurationInMs;
    }

    private synchronized long reserveNextRetryTimeInMs() {
      final long currentTimeInMs = System.currentTimeMillis();
      final long retryTimeInMs =
          Math.max(currentTimeInMs, Math.max(failureBackoffUntilInMs, nextReservedRetryTimeInMs));
      nextReservedRetryTimeInMs = safeAdd(retryTimeInMs, currentBackoffTimeInMs);
      return retryTimeInMs;
    }

    private synchronized long tryAcquireProbeAndGetDelayInMs() {
      final long currentTimeInMs = System.currentTimeMillis();
      if (currentTimeInMs >= nextProbeTimeInMs) {
        nextProbeTimeInMs = safeAdd(currentTimeInMs, retryProbeIntervalInMs);
        return 0;
      }
      return nextProbeTimeInMs - currentTimeInMs;
    }

    private synchronized long getRemainingProbeDelayInMs() {
      return isRetryMaxDurationExceeded()
          ? Math.max(0, nextProbeTimeInMs - System.currentTimeMillis())
          : 0;
    }

    private synchronized boolean shouldResetOnSuccess() {
      return active
          && (isRetryMaxDurationExceeded()
              || failureBackoffUntilInMs - System.currentTimeMillis() <= 0);
    }

    private synchronized void markAvailable() {
      active = false;
    }

    private long getRetryMaxDurationInMs() {
      return retryMaxDurationInMs;
    }

    private long getRetryProbeIntervalInMs() {
      return retryProbeIntervalInMs;
    }

    private long getNextBackoffTimeInMs(final long currentBackoffTimeInMs) {
      if (currentBackoffTimeInMs <= 0 || currentBackoffTimeInMs >= maxBackoffTimeInMs) {
        return maxBackoffTimeInMs;
      }
      return currentBackoffTimeInMs >= maxBackoffTimeInMs - currentBackoffTimeInMs
          ? maxBackoffTimeInMs
          : currentBackoffTimeInMs << 1;
    }

    private static long safeAdd(final long left, final long right) {
      return left >= Long.MAX_VALUE - right ? Long.MAX_VALUE : left + right;
    }
  }
}
