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

package org.apache.iotdb.consensus.iot.logdispatcher;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.concurrent.IoTDBThreadPoolFactory;
import org.apache.iotdb.commons.concurrent.ThreadName;
import org.apache.iotdb.commons.service.metric.MetricService;
import org.apache.iotdb.commons.subscription.config.SubscriptionConfig;
import org.apache.iotdb.consensus.common.Peer;
import org.apache.iotdb.consensus.common.request.IndexedConsensusRequest;
import org.apache.iotdb.consensus.config.IoTConsensusConfig;
import org.apache.iotdb.consensus.exception.ConsensusGroupModifyPeerException;
import org.apache.iotdb.consensus.i18n.IoTConsensusMessages;
import org.apache.iotdb.consensus.iot.IoTConsensusServerImpl;
import org.apache.iotdb.consensus.iot.client.AsyncIoTConsensusServiceClient;
import org.apache.iotdb.consensus.iot.client.DispatchLogHandler;
import org.apache.iotdb.consensus.iot.log.ConsensusReqReader;
import org.apache.iotdb.consensus.iot.log.GetConsensusReqReaderPlan;
import org.apache.iotdb.consensus.iot.thrift.TLogEntry;
import org.apache.iotdb.consensus.iot.thrift.TSyncLogEntriesReq;
import org.apache.iotdb.consensus.iot.thrift.TSyncLogEntriesRes;

import org.apache.thrift.async.AsyncMethodCallback;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/** Manage all asynchronous replication threads and corresponding async clients. */
public class LogDispatcher {

  private static final Logger logger = LoggerFactory.getLogger(LogDispatcher.class);
  private static final long DEFAULT_INITIAL_SYNC_INDEX = 0L;
  private final IoTConsensusServerImpl impl;
  private final List<LogDispatcherThread> threads;
  private final int selfPeerId;
  private final IClientManager<TEndPoint, AsyncIoTConsensusServiceClient> clientManager;
  private ExecutorService executorService;

  private final ConsensusReqReader reader;
  private boolean stopped = false;

  private final AtomicLong logEntriesFromWAL = new AtomicLong(0);
  private final AtomicLong logEntriesFromQueue = new AtomicLong(0);

  private static final AtomicLong senderMemSizeSum = new AtomicLong(0);
  private static final AtomicLong receiverMemSizeSum = new AtomicLong(0);

  public LogDispatcher(
      IoTConsensusServerImpl impl,
      IClientManager<TEndPoint, AsyncIoTConsensusServiceClient> clientManager) {
    this.impl = impl;
    this.reader = (ConsensusReqReader) impl.getStateMachine().read(new GetConsensusReqReaderPlan());
    this.selfPeerId = impl.getThisNode().getNodeId();
    this.clientManager = clientManager;
    this.threads =
        impl.getConfiguration().stream()
            .filter(x -> !Objects.equals(x, impl.getThisNode()))
            .map(x -> new LogDispatcherThread(x, impl.getConfig(), DEFAULT_INITIAL_SYNC_INDEX))
            .collect(Collectors.toList());
    if (!threads.isEmpty()) {
      initLogSyncThreadPool();
    }
  }

  private void initLogSyncThreadPool() {
    // We use cached thread pool here because each LogDispatcherThread will occupy one thread.
    // And every LogDispatcherThread won't release its thread in this pool because it won't stop
    // unless LogDispatcher stop.
    // Thus, the size of this threadPool will be the same as the count of LogDispatcherThread.
    this.executorService =
        IoTDBThreadPoolFactory.newCachedThreadPool(
            ThreadName.LOG_DISPATCHER.getName() + "-" + impl.getThisNode().getGroupId());
  }

  public synchronized void start() {
    if (!threads.isEmpty()) {
      threads.forEach(
          logDispatcherThread -> {
            logDispatcherThread.markSubmitted();
            executorService.submit(logDispatcherThread);
          });
    }
    onDispatcherStarted();
  }

  public synchronized void stop() {
    onDispatcherStopped();
    if (!threads.isEmpty()) {
      threads.forEach(LogDispatcherThread::setStopped);
      executorService.shutdownNow();
      threads.forEach(LogDispatcherThread::processStopped);
      int timeout = 10;
      try {
        if (!executorService.awaitTermination(timeout, TimeUnit.SECONDS)) {
          logger.error(IoTConsensusMessages.UNABLE_TO_SHUTDOWN_LOG_DISPATCHER, timeout);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        logger.error(IoTConsensusMessages.UNEXPECTED_INTERRUPTION_CLOSING_LOG_DISPATCHER);
      }
    }
    stopped = true;
  }

  public synchronized void addLogDispatcherThread(
      Peer peer, long initialSyncIndex, boolean startNow) {
    if (stopped) {
      return;
    }
    LogDispatcherThread thread = new LogDispatcherThread(peer, impl.getConfig(), initialSyncIndex);
    threads.add(thread);
    onPeersChanged();
    // If the initial replica is 1, the executorService won't be initialized. And when adding
    // dispatcher thread, the executorService should be initialized manually
    if (this.executorService == null) {
      initLogSyncThreadPool();
    }
    if (startNow) {
      thread.markSubmitted();
      executorService.submit(thread);
    }
  }

  public synchronized void removeLogDispatcherThread(Peer peer) throws IOException {
    if (stopped) {
      return;
    }
    int threadIndex = -1;
    for (int i = 0; i < threads.size(); i++) {
      if (threads.get(i).peer.equals(peer)) {
        threadIndex = i;
        break;
      }
    }
    if (threadIndex == -1) {
      return;
    }
    threads.get(threadIndex).stop();
    threads.get(threadIndex).cleanup();
    threads.remove(threadIndex);
    onPeersChanged();
  }

  /** Called under the dispatcher monitor after the initial workers are submitted. */
  private void onDispatcherStarted() {}

  /** Called under the dispatcher monitor before workers are stopped or awaited. */
  private void onDispatcherStopped() {}

  /** Called under the dispatcher monitor after the peer list changes. */
  private void onPeersChanged() {}

  public synchronized OptionalLong getMinSyncIndex() {
    return threads.stream().mapToLong(LogDispatcherThread::getCurrentSyncIndex).min();
  }

  public synchronized OptionalLong getMinFlushedSyncIndex() {
    return threads.stream().mapToLong(LogDispatcherThread::getLastFlushedSyncIndex).min();
  }

  /** Wait for a fixed frontier, rather than chasing concurrent writes indefinitely. */
  public void waitUntilSyncLogCompleted(Peer peer, long targetIndex, long timeoutMs)
      throws ConsensusGroupModifyPeerException {
    final LogDispatcherThread thread;
    synchronized (this) {
      thread =
          threads.stream()
              .filter(t -> t.getPeer().equals(peer))
              .findFirst()
              .orElseThrow(
                  () ->
                      new ConsensusGroupModifyPeerException(
                          String.format(
                              IoTConsensusMessages.EXCEPTION_NO_REPLICATION_CHANNEL_TO_ARG_F99CF90B,
                              peer)));
    }
    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    while (true) {
      if (thread.replicationFailure != null || thread.stopped) {
        throw new ConsensusGroupModifyPeerException(
            String.format(
                IoTConsensusMessages.EXCEPTION_REPLICATION_CHANNEL_TO_ARG_FAILED_402B2EC5, peer),
            thread.replicationFailure);
      }
      if (thread.getCurrentSyncIndex() >= targetIndex) {
        return;
      }
      if (System.nanoTime() >= deadline) {
        throw new ConsensusGroupModifyPeerException(
            String.format(
                IoTConsensusMessages
                    .EXCEPTION_TIMED_OUT_WAITING_FOR_ARG_TO_APPLY_INDEX_ARG_ECAC0A5A,
                peer,
                targetIndex));
      }
      try {
        TimeUnit.MILLISECONDS.sleep(100);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new ConsensusGroupModifyPeerException(
            String.format(
                IoTConsensusMessages.EXCEPTION_INTERRUPTED_WAITING_FOR_REPLICATION_TO_ARG_64450D09,
                peer),
            e);
      }
    }
  }

  public void checkAndFlushIndex() {
    synchronized (this) {
      if (!threads.isEmpty()) {
        threads.forEach(
            thread -> {
              IndexController controller = thread.getController();
              controller.update(controller.getCurrentIndex(), true);
            });
      }
    }
    // Single-replica regions do not have dispatcher threads, but still need periodic retention
    // recalculation for subscription-aware WAL cleanup.
    impl.checkAndUpdateSafeDeletedSearchIndex();
  }

  public void offer(IndexedConsensusRequest request) {
    offer(request, true);
  }

  public void offer(IndexedConsensusRequest request, boolean keepRequestsForSubscription) {
    // we don't need to serialize and offer request when replicaNum is 1.
    if (!threads.isEmpty()) {
      // A request that deferred its serialization keeps only its source objects, which stay small,
      // so that the entries waiting in the queues to be replicated do not retain their payloads.
      // Such requests materialize their bytes when a batch is built instead.
      final boolean serializationDeferred = request.hasDeferredRequests();
      if (!serializationDeferred) {
        request.buildSerializedRequests();
      }
      if (!keepRequestsForSubscription && !serializationDeferred) {
        request.clearRequests();
      }
      synchronized (this) {
        threads.forEach(
            thread -> {
              logger.debug(
                  IoTConsensusMessages.PUSH_LOG_TO_QUEUE,
                  impl.getThisNode().getGroupId(),
                  thread.getPeer().getEndpoint().getIp(),
                  thread.getPendingEntriesSize());
              if (!thread.offer(request)) {
                logger.debug(
                    IoTConsensusMessages.LOG_QUEUE_FULL,
                    impl.getThisNode().getGroupId(),
                    thread.getPeer(),
                    request.getSearchIndex());
              }
            });
      }
    } else if (!keepRequestsForSubscription) {
      // A single-replica region has no dispatcher thread, but still does not need the raw request
      // after the state machine has applied it when subscriptions are disabled.
      request.clearRequests();
    }
  }

  public long getLogEntriesFromWAL() {
    return logEntriesFromWAL.get();
  }

  public long getLogEntriesFromQueue() {
    return logEntriesFromQueue.get();
  }

  public class LogDispatcherThread implements Runnable {

    private static final long PENDING_REQUEST_TAKING_TIME_OUT_IN_MS = 10_000L;
    private static final long START_INDEX = 1;
    private final IoTConsensusConfig config;
    private final Peer peer;
    private volatile Exception replicationFailure;
    private final IndexController controller;
    // A sliding window class that manages asynchronous pendingBatches
    private final SyncStatus syncStatus;
    // A queue used to receive asynchronous replication requests
    private final BlockingQueue<IndexedConsensusRequest> pendingEntries;
    // A container used to cache requests, whose size changes dynamically
    private final List<IndexedConsensusRequest> bufferedEntries = new LinkedList<>();
    // A reader management class that gets requests from the DataRegion
    private final ConsensusReqReader reader =
        (ConsensusReqReader) impl.getStateMachine().read(new GetConsensusReqReaderPlan());
    private final IoTConsensusMemoryManager iotConsensusMemoryManager =
        IoTConsensusMemoryManager.getInstance();
    private volatile boolean stopped = false;

    private final ConsensusReqReader.ReqIterator walEntryIterator;

    private final LogDispatcherThreadMetrics logDispatcherThreadMetrics;

    private final CountDownLatch runFinished = new CountDownLatch(1);
    private volatile boolean submitted;
    private volatile long lastIdleWriterSafeTimeBarrierSentTimeMs = 0L;

    public LogDispatcherThread(Peer peer, IoTConsensusConfig config, long initialSyncIndex) {
      this.peer = peer;
      this.config = config;
      this.pendingEntries = new ArrayBlockingQueue<>(config.getReplication().getMaxQueueLength());
      this.controller =
          new IndexController(
              impl.getStorageDir(),
              peer,
              initialSyncIndex,
              config.getReplication().getCheckpointGap());
      this.syncStatus = new SyncStatus(controller, config);
      this.walEntryIterator = reader.getReqIterator(START_INDEX);
      this.logDispatcherThreadMetrics = new LogDispatcherThreadMetrics(this);
      MetricService.getInstance().addMetricSet(logDispatcherThreadMetrics);
    }

    public IndexController getController() {
      return controller;
    }

    public long getCurrentSyncIndex() {
      return controller.getCurrentIndex();
    }

    public long getLastFlushedSyncIndex() {
      return controller.getLastFlushedIndex();
    }

    public Peer getPeer() {
      return peer;
    }

    public IoTConsensusConfig getConfig() {
      return config;
    }

    public int getPendingEntriesSize() {
      return pendingEntries.size();
    }

    public int getBufferRequestSize() {
      return bufferedEntries.size();
    }

    /** try to offer a request into queue with memory control. */
    public boolean offer(IndexedConsensusRequest indexedConsensusRequest) {
      if (!iotConsensusMemoryManager.reserve(indexedConsensusRequest)) {
        return false;
      }
      boolean success;
      try {
        success = pendingEntries.offer(indexedConsensusRequest);
      } catch (Throwable t) {
        // If exception occurs during request offer, the reserved memory should be released
        iotConsensusMemoryManager.free(indexedConsensusRequest);
        throw t;
      }
      if (!success) {
        // If offer failed, the reserved memory should be released
        iotConsensusMemoryManager.free(indexedConsensusRequest);
      }
      return success;
    }

    /** try to remove a request from queue with memory control. */
    private void releaseReservedMemory(IndexedConsensusRequest indexedConsensusRequest) {
      iotConsensusMemoryManager.free(indexedConsensusRequest);
    }

    public void stop() {
      setStopped();
      processStopped();
    }

    private void markSubmitted() {
      submitted = true;
    }

    private void setStopped() {
      stopped = true;
      if (!submitted) {
        runFinished.countDown();
      }
    }

    private void processStopped() {
      try {
        if (!runFinished.await(30, TimeUnit.SECONDS)) {
          logger.info(IoTConsensusMessages.DISPATCHER_DID_NOT_STOP, impl.getThisNode(), peer);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      for (IndexedConsensusRequest indexedConsensusRequest : pendingEntries) {
        iotConsensusMemoryManager.free(indexedConsensusRequest);
      }
      pendingEntries.clear();
      for (IndexedConsensusRequest indexedConsensusRequest : bufferedEntries) {
        iotConsensusMemoryManager.free(indexedConsensusRequest);
      }
      syncStatus.free();
      MetricService.getInstance().removeMetricSet(logDispatcherThreadMetrics);
    }

    public void cleanup() throws IOException {
      this.controller.cleanupVersionFiles();
    }

    public boolean isStopped() {
      return stopped;
    }

    public IoTConsensusServerImpl getImpl() {
      return impl;
    }

    @Override
    public void run() {
      logger.info(IoTConsensusMessages.DISPATCHER_STARTS, impl.getThisNode(), peer);
      try {
        Batch batch;
        while (!Thread.interrupted() && !stopped) {
          long startTime = System.nanoTime();
          while ((batch = getBatch()).isEmpty()) {
            maybeSendIdleWriterSafeTimeBarrier();
            // we may block here if there is no requests in the queue
            IndexedConsensusRequest request =
                pendingEntries.poll(calculateIdlePollTimeoutInMs(), TimeUnit.MILLISECONDS);
            if (request != null) {
              bufferedEntries.add(request);
              // If write pressure is low, we simply sleep a little to reduce the number of RPC
              if (pendingEntries.size() <= config.getReplication().getMaxLogEntriesNumPerBatch()
                  && bufferedEntries.isEmpty()) {
                Thread.sleep(config.getReplication().getMaxWaitingTimeForAccumulatingBatchInMs());
              }
            } else {
              maybeSendIdleWriterSafeTimeBarrier();
            }
            // Immediately check for interrupts after poll and sleep
            if (Thread.interrupted() || stopped) {
              throw new InterruptedException(
                  IoTConsensusMessages.INTERRUPTED_AFTER_POLLING_AND_SLEEPING);
            }
          }
          // Immediately check for interrupts after a time-consuming getBatch() operation
          if (Thread.interrupted() || stopped) {
            throw new InterruptedException(IoTConsensusMessages.INTERRUPTED_AFTER_GETTING_A_BATCH);
          }
          logDispatcherThreadMetrics.recordConstructBatchTime(System.nanoTime() - startTime);
          // we may block here if the synchronization pipeline is full
          syncStatus.addNextBatch(batch);
          logEntriesFromWAL.addAndGet(batch.getLogEntriesNumFromWAL());
          logEntriesFromQueue.addAndGet(
              batch.getLogEntries().size() - batch.getLogEntriesNumFromWAL());
          // sends batch asynchronously and migrates the retry logic into the callback handler
          sendBatchAsync(batch, new DispatchLogHandler(this, logDispatcherThreadMetrics, batch));
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      } catch (Exception e) {
        replicationFailure = e;
        logger.error(IoTConsensusMessages.UNEXPECTED_ERROR_IN_LOG_DISPATCHER, peer, e);
      }
      runFinished.countDown();
      logger.info(IoTConsensusMessages.DISPATCHER_EXITS, impl.getThisNode(), peer);
    }

    public void updateSafelyDeletedSearchIndex() {
      // update safely deleted search index to delete outdated info,
      // indicating that insert nodes whose search index are before this value can be deleted
      // safely.
      //
      // Use subscription-aware safe-delete to avoid deleting WAL entries
      // still needed by subscription consumers.
      impl.checkAndUpdateSafeDeletedSearchIndex();
      // notify
      if (impl.unblockWrite()) {
        impl.signal();
      }
    }

    public Batch getBatch() {

      long startIndex = syncStatus.getNextSendingIndex();
      long maxIndex;
      synchronized (impl.getIndexObject()) {
        maxIndex = impl.getSearchIndex() + 1;
        logger.debug(
            IoTConsensusMessages.GET_BATCH_START_INDEX,
            impl.getThisNode().getGroupId(),
            startIndex,
            maxIndex,
            getPendingEntriesSize(),
            bufferedEntries.size());
        // Use drainTo instead of poll to reduce lock overhead
        pendingEntries.drainTo(
            bufferedEntries,
            config.getReplication().getMaxLogEntriesNumPerBatch() - bufferedEntries.size());
      }
      // remove all request that searchIndex < startIndex
      Iterator<IndexedConsensusRequest> iterator = bufferedEntries.iterator();
      while (iterator.hasNext()) {
        IndexedConsensusRequest request = iterator.next();
        if (request.getSearchIndex() < startIndex) {
          iterator.remove();
          releaseReservedMemory(request);
        } else {
          break;
        }
      }

      Batch batches = new Batch(config);
      // This condition will be executed in several scenarios:
      // 1. restart
      // 2. The getBatch() is invoked immediately at the moment the PendingEntries are consumed
      // up. To prevent inconsistency here, we use the synchronized logic when calculate value of
      // `maxIndex`
      if (bufferedEntries.isEmpty()) {
        constructBatchFromWAL(startIndex, maxIndex, batches);
        batches.buildIndex();
        logger.debug(
            IoTConsensusMessages.ACCUMULATED_FROM_WAL_WHEN_EMPTY,
            impl.getThisNode().getGroupId(),
            batches);
      } else {
        // Notice that prev searchIndex >= startIndex
        iterator = bufferedEntries.iterator();
        IndexedConsensusRequest prev = iterator.next();

        // Prevents gap between logs. For example, some requests are not written into the queue when
        // the queue is full. In this case, requests need to be loaded from the WAL
        if (startIndex != prev.getSearchIndex()) {
          constructBatchFromWAL(startIndex, prev.getSearchIndex(), batches);
          if (!batches.canAccumulate()) {
            batches.buildIndex();
            logger.debug(
                IoTConsensusMessages.ACCUMULATED_FROM_WAL,
                impl.getThisNode().getGroupId(),
                batches);
            return batches;
          }
        }

        constructBatchIndexedFromConsensusRequest(prev, batches);
        iterator.remove();
        releaseReservedMemory(prev);
        if (!batches.canAccumulate()) {
          batches.buildIndex();
          logger.debug(
              IoTConsensusMessages.ACCUMULATED_FROM_QUEUE,
              impl.getThisNode().getGroupId(),
              batches);
          return batches;
        }

        while (iterator.hasNext() && batches.canAccumulate()) {
          IndexedConsensusRequest current = iterator.next();
          // Prevents gap between logs. For example, some logs are not written into the queue when
          // the queue is full. In this case, requests need to be loaded from the WAL
          if (current.getSearchIndex() != prev.getSearchIndex() + 1) {
            constructBatchFromWAL(prev.getSearchIndex() + 1, current.getSearchIndex(), batches);
            if (!batches.canAccumulate()) {
              batches.buildIndex();
              logger.debug(
                  IoTConsensusMessages.ACCUMULATED_FROM_QUEUE_AND_WAL_GAP,
                  impl.getThisNode().getGroupId(),
                  batches);
              return batches;
            }
          }
          constructBatchIndexedFromConsensusRequest(current, batches);
          prev = current;
          // We might not be able to remove all the elements in the bufferedEntries in the
          // current function, but that's fine, we'll continue processing these elements in the
          // bufferedEntries the next time we go into the function, they're never lost
          iterator.remove();
          releaseReservedMemory(current);
        }
        batches.buildIndex();
        logger.debug(
            IoTConsensusMessages.ACCUMULATED_FROM_QUEUE_AND_WAL,
            impl.getThisNode().getGroupId(),
            batches);
      }
      return batches;
    }

    private void maybeSendIdleWriterSafeTimeBarrier() {
      if (!shouldSendIdleWriterSafeTimeBarrier()) {
        return;
      }
      final long now = System.currentTimeMillis();
      if (now - lastIdleWriterSafeTimeBarrierSentTimeMs
          < SubscriptionConfig.getInstance()
              .getSubscriptionConsensusIdleSafeTimeBarrierIntervalMs()) {
        return;
      }
      final TSStatus status = impl.syncIdleWriterSafeTimeBarrierToPeer(peer);
      if (status.getCode() == org.apache.iotdb.rpc.TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        lastIdleWriterSafeTimeBarrierSentTimeMs = now;
      } else {
        logger.debug(
            IoTConsensusMessages
                .LOG_ARG_FAILED_SEND_IDLE_WRITER_SAFE_TIME_BARRIER_ARG_STATUS_AE047EAD,
            impl.getThisNode().getGroupId(),
            peer,
            status);
      }
    }

    private long calculateIdlePollTimeoutInMs() {
      if (!shouldSendIdleWriterSafeTimeBarrier()) {
        return PENDING_REQUEST_TAKING_TIME_OUT_IN_MS;
      }
      final long elapsedSinceLastIdleWriterSafeTimeBarrierMs =
          System.currentTimeMillis() - lastIdleWriterSafeTimeBarrierSentTimeMs;
      final long untilNextIdleWriterSafeTimeBarrierMs =
          Math.max(
              1L,
              SubscriptionConfig.getInstance()
                      .getSubscriptionConsensusIdleSafeTimeBarrierIntervalMs()
                  - elapsedSinceLastIdleWriterSafeTimeBarrierMs);
      return Math.min(PENDING_REQUEST_TAKING_TIME_OUT_IN_MS, untilNextIdleWriterSafeTimeBarrierMs);
    }

    private boolean shouldSendIdleWriterSafeTimeBarrier() {
      return impl.hasSubscriptionConsumers()
          && pendingEntries.isEmpty()
          && bufferedEntries.isEmpty()
          && !syncStatus.hasPendingBatches()
          && syncStatus.getNextSendingIndex() > impl.getSearchIndex();
    }

    public void sendBatchAsync(Batch batch, DispatchLogHandler handler) {
      LogCompression.EncodedRequest encoded = null;
      try {
        TSyncLogEntriesReq req =
            new TSyncLogEntriesReq(
                selfPeerId, peer.getGroupId().convertToTConsensusGroupId(), batch.getLogEntries());
        logger.debug(
            IoTConsensusMessages.SEND_BATCH,
            batch.getStartIndex(),
            batch.getEndIndex(),
            peer.getGroupId().convertToTConsensusGroupId());
        if (config.getReplication().getLogCompressionType() == CompressionType.UNCOMPRESSED) {
          clientManager.borrowClient(peer.getEndpoint()).syncLogEntries(req, handler);
          return;
        }
        long compressionStart = System.nanoTime();
        encoded =
            LogCompression.compress(
                req,
                config.getReplication().getLogCompressionType(),
                LogCompression.MAX_DECODED_PAYLOAD_BYTES);
        logDispatcherThreadMetrics.recordCompressTime(System.nanoTime() - compressionStart);
        logDispatcherThreadMetrics.recordCompressionBytes(
            encoded.getRawBytes(), encoded.getEncodedBytes(), encoded.isMemoryLimited());
        if (encoded.getRequest() == req) {
          encoded.close();
          clientManager.borrowClient(peer.getEndpoint()).syncLogEntries(req, handler);
          return;
        }
        handler.markCompressedAttempt();
        final LogCompression.EncodedRequest attempt = encoded;
        clientManager
            .borrowClient(peer.getEndpoint())
            .syncLogEntries(
                attempt.getRequest(),
                new AsyncMethodCallback<TSyncLogEntriesRes>() {
                  @Override
                  public void onComplete(TSyncLogEntriesRes response) {
                    attempt.close();
                    handler.onComplete(response);
                  }

                  @Override
                  public void onError(Exception exception) {
                    attempt.close();
                    handler.onError(exception);
                  }
                });
      } catch (Exception e) {
        if (encoded != null) encoded.close();
        logger.error(IoTConsensusMessages.CANNOT_SYNC_LOGS_TO_PEER, peer, e);
        handler.onError(e);
      }
    }

    public SyncStatus getSyncStatus() {
      return syncStatus;
    }

    private void constructBatchFromWAL(long currentIndex, long maxIndex, Batch logBatches) {
      logger.debug(
          IoTConsensusMessages.DATA_REGION_CONSTRUCT_FROM_WAL,
          peer.getGroupId().getId(),
          peer.getEndpoint().getIp(),
          currentIndex,
          maxIndex);
      final boolean consensusGroupContainsUserData = impl.containsUserData();
      // targetIndex is the index of request that we need to find
      long targetIndex = currentIndex;
      // Even if there is no WAL files, these code won't produce error.
      walEntryIterator.skipTo(targetIndex);
      while (targetIndex < maxIndex && logBatches.canAccumulate()) {
        logger.debug(IoTConsensusMessages.CONSTRUCT_FROM_WAL, targetIndex);
        try {
          walEntryIterator.waitForNextReady();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          logger.warn(IoTConsensusMessages.WAIT_NEXT_WAL_INTERRUPTED);
        }
        IndexedConsensusRequest data = walEntryIterator.next();
        if (data.getSearchIndex() < targetIndex) {
          // if the index of request is smaller than currentIndex, then continue
          logger.warn(
              IoTConsensusMessages.SEARCH_ENTRY_FOUND_SMALLER, targetIndex, data.getSearchIndex());
          continue;
        } else if (data.getSearchIndex() > targetIndex) {
          logger.warn(
              IoTConsensusMessages.SEARCH_ENTRY_FOUND_LARGER, targetIndex, data.getSearchIndex());
          throw new IllegalStateException(
              String.format(
                  IoTConsensusMessages
                      .EXCEPTION_MISSING_WAL_ENTRIES_FOR_ARG_EXPECTED_ARG_FOUND_ARG_A9D194A5,
                  peer,
                  targetIndex,
                  data.getSearchIndex()));
        }
        targetIndex = data.getSearchIndex() + 1;
        // The WAL reader derives this bit directly from the entry type. Apply the group-level
        // exclusion here without deserializing the request solely for audit classification.
        data.setContainsUserData(consensusGroupContainsUserData && data.containsUserData());
        data.buildSerializedRequests();
        // construct request from wal
        TLogEntry logEntry =
            new TLogEntry(
                data.getSerializedRequests(), data.getSearchIndex(), true, data.getMemorySize());
        logEntry.setRoutingEpoch(data.getRoutingEpoch());
        logEntry.setPhysicalTime(data.getPhysicalTime());
        logBatches.addTLogEntry(logEntry, data.containsUserData());
      }
    }

    private void constructBatchIndexedFromConsensusRequest(
        IndexedConsensusRequest request, Batch logBatches) {
      // A request that deferred its serialization keeps only its source objects while it is queued,
      // so its bytes are materialized here, when the batch that carries them is built.
      request.buildSerializedRequests();
      TLogEntry logEntry =
          new TLogEntry(
              request.getSerializedRequests(),
              request.getSearchIndex(),
              false,
              request.getMemorySize());
      logEntry.setRoutingEpoch(request.getRoutingEpoch());
      logEntry.setPhysicalTime(request.getPhysicalTime());
      logBatches.addTLogEntry(logEntry, request.containsUserData());
    }
  }

  public static AtomicLong getReceiverMemSizeSum() {
    return receiverMemSizeSum;
  }

  public static AtomicLong getSenderMemSizeSum() {
    return senderMemSizeSum;
  }
}
