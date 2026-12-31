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

package org.apache.iotdb.db.pipe.sink.protocol.thrift.async.handler;

import org.apache.iotdb.commons.client.ThriftClient;
import org.apache.iotdb.commons.client.async.AsyncPipeDataTransferServiceClient;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeSinkNonReportTimeConfigurableException;
import org.apache.iotdb.commons.pipe.resource.log.PipeLogger;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferSliceReqBuilder;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.IoTDBDataRegionAsyncSink;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.apache.thrift.TException;
import org.apache.thrift.async.AsyncMethodCallback;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

public abstract class PipeTransferTrackableHandler
    implements AsyncMethodCallback<TPipeTransferResp>, AutoCloseable {
  private static final Logger LOGGER = LoggerFactory.getLogger(PipeTransferTsFileHandler.class);

  protected final IoTDBDataRegionAsyncSink sink;
  protected volatile AsyncPipeDataTransferServiceClient client;
  protected long clientBorrowId;
  // Transfer startup failures and asynchronous completion both terminate the handler. Sink closure
  // can race with either path, so references, retries, and handler removal must be handled once.
  private final AtomicBoolean terminal = new AtomicBoolean(false);

  public PipeTransferTrackableHandler(final IoTDBDataRegionAsyncSink sink) {
    this.sink = sink;
  }

  @Override
  public synchronized void onComplete(final TPipeTransferResp response) {
    if (terminal.get()) {
      return;
    }

    if (Objects.nonNull(client) && Objects.nonNull(response)) {
      sink.recordReceiverStatus(client.getEndPoint(), response.getStatus());
    }

    if (sink.isClosed()) {
      if (!terminal.compareAndSet(false, true)) {
        return;
      }
      clearEventsReferenceCount();
      sink.eliminateHandler(this, true);
      return;
    }

    final boolean completed;
    try {
      completed = onCompleteInternal(response);
    } catch (final Exception e) {
      onError(e);
      return;
    }
    if (completed) {
      if (!terminal.compareAndSet(false, true)) {
        return;
      }
      // eliminate handler only when all transmissions corresponding to the handler have been
      // completed
      // NOTE: We should not clear the reference count of events, as this would cause the
      // `org.apache.iotdb.pipe.it.dual.tablemodel.manual.basic.IoTDBPipeDataSinkIT#testSinkTsFileFormat3` test to fail.
      sink.eliminateHandler(this, false);
    }
  }

  @Override
  public synchronized void onError(final Exception exception) {
    if (!terminal.compareAndSet(false, true)) {
      return;
    }

    if (client != null) {
      try {
        ThriftClient.resolveException(exception, client);
      } catch (final Exception resolveException) {
        exception.addSuppressed(resolveException);
        LOGGER.warn(
            DataNodePipeMessages.LOG_FAILED_TO_RESOLVE_TRANSFER_EXCEPTION_A4F5397A,
            resolveException);
      } finally {
        client.setPrintLogWhenEncounterException(false);
      }
    }

    if (sink.isClosed()) {
      clearEventsReferenceCount();
      sink.eliminateHandler(this, true);
      return;
    }

    try {
      onErrorInternal(exception);
    } finally {
      sink.eliminateHandler(this, false);
    }
  }

  /**
   * Attempts to transfer data using the provided client and request.
   *
   * @param client the client used for data transfer
   * @param req the request containing transfer details
   * @return {@code true} if the transfer was initiated successfully, {@code false} if the connector
   *     is closed or the receiver probe is delayed
   * @throws TException if an error occurs during the transfer
   */
  protected synchronized boolean tryTransfer(
      final AsyncPipeDataTransferServiceClient client, final TPipeTransferReq req)
      throws TException {
    if (terminal.get()) {
      return false;
    }
    if (Objects.isNull(this.client)) {
      bindClient(client);
    }
    // track handler before checking if connector is closed
    sink.trackHandler(this);
    if (handleSinkClosed(client)) {
      return false;
    }
    try {
      sink.waitIfReceiverRetryIsBackedOff(client.getEndPoint());
    } catch (final PipeRuntimeSinkNonReportTimeConfigurableException e) {
      returnClientToPool(client);
      onError(e);
      return false;
    }
    if (handleSinkClosed(client)) {
      return false;
    }
    if (!arePipeGenerationsAlive()) {
      discardBeforeTransfer(client);
      return false;
    }
    doTransfer(client, req);
    return true;
  }

  protected boolean arePipeGenerationsAlive() {
    return true;
  }

  private synchronized boolean handleSinkClosed(final AsyncPipeDataTransferServiceClient client) {
    if (!sink.isClosed()) {
      return false;
    }

    if (!terminal.compareAndSet(false, true)) {
      return true;
    }
    clearEventsReferenceCount();
    sink.eliminateHandler(this, true);
    if (client != null) {
      client.setShouldReturnSelf(true);
      client.returnSelf(
          clientBorrowId,
          (e) -> {
            if (e instanceof IllegalStateException) {
              PipeLogger.log(
                  ignored ->
                      LOGGER.info(DataNodePipeMessages.ILLEGAL_STATE_WHEN_RETURN_THE_CLIENT_TO),
                  DataNodePipeMessages.ILLEGAL_STATE_WHEN_RETURN_THE_CLIENT_TO);
              return true;
            }
            return false;
          });
    }
    this.client = null;
    return true;
  }

  private void returnClientToPool(final AsyncPipeDataTransferServiceClient client) {
    client.setShouldReturnSelf(true);
    client.returnSelf(
        clientBorrowId,
        e -> {
          if (e instanceof IllegalStateException) {
            PipeLogger.log(
                ignored ->
                    LOGGER.info(DataNodePipeMessages.ILLEGAL_STATE_WHEN_RETURN_THE_CLIENT_TO),
                DataNodePipeMessages.ILLEGAL_STATE_WHEN_RETURN_THE_CLIENT_TO);
            return true;
          }
          return false;
        });
    this.client = null;
  }

  public synchronized void discardBeforeTransfer(final AsyncPipeDataTransferServiceClient client) {
    if (!terminal.compareAndSet(false, true)) {
      return;
    }

    bindClient(client);
    try {
      clearEventsReferenceCount();
    } finally {
      try {
        returnClientToPool(client);
      } finally {
        sink.eliminateHandler(this, false);
      }
    }
  }

  /**
   * @return {@code true} if all transmissions corresponding to the handler have been completed,
   *     {@code false} otherwise
   */
  protected abstract boolean onCompleteInternal(final TPipeTransferResp response);

  protected abstract void onErrorInternal(final Exception exception);

  protected abstract void doTransfer(
      final AsyncPipeDataTransferServiceClient client, final TPipeTransferReq req)
      throws TException;

  protected final void transferWithOptionalRequestSlicing(
      final AsyncPipeDataTransferServiceClient client, final TPipeTransferReq req)
      throws TException {
    final int bodySizeLimit = PipeTransferSliceReqBuilder.getBodySizeLimit();
    if (!PipeTransferSliceReqBuilder.shouldSlice(req, bodySizeLimit)) {
      client.pipeTransfer(req, this);
      return;
    }

    PipeLogger.log(
        LOGGER::warn,
        DataNodePipeMessages.TRANSFER_REQUEST_BODY_TOO_LARGE_WILL_BE_SLICED,
        req.getVersion(),
        req.getType(),
        req.body.limit(),
        bodySizeLimit);

    final int sliceCount = PipeTransferSliceReqBuilder.getSliceCount(req, bodySizeLimit);
    final boolean shouldReturnSelf = client.shouldReturnSelf();
    try {
      transferSlicedRequest(
          client,
          req,
          shouldReturnSelf,
          PipeTransferSliceReqBuilder.nextSliceOrderId(),
          0,
          sliceCount,
          bodySizeLimit);
    } catch (final Exception e) {
      fallbackToWholeRequest(client, req, shouldReturnSelf, e);
    }
  }

  public abstract void clearEventsReferenceCount();

  private void transferSlicedRequest(
      final AsyncPipeDataTransferServiceClient client,
      final TPipeTransferReq originalReq,
      final boolean shouldReturnSelf,
      final int sliceOrderId,
      final int sliceIndex,
      final int sliceCount,
      final int bodySizeLimit)
      throws Exception {
    client.setShouldReturnSelf(shouldReturnSelf && sliceIndex == sliceCount - 1);
    client.pipeTransfer(
        PipeTransferSliceReqBuilder.buildSliceReq(
            originalReq, sliceOrderId, sliceIndex, sliceCount, bodySizeLimit),
        new AsyncMethodCallback<TPipeTransferResp>() {
          @Override
          public void onComplete(final TPipeTransferResp response) {
            if (sink.isClosed() || sliceIndex == sliceCount - 1) {
              PipeTransferTrackableHandler.this.onComplete(response);
              return;
            }

            if (Objects.nonNull(response)) {
              sink.recordReceiverStatus(client.getEndPoint(), response.getStatus());
            }

            if (response == null) {
              fallbackToWholeRequest(
                  client,
                  originalReq,
                  shouldReturnSelf,
                  new PipeException(
                      DataNodePipeMessages.TPIPE_TRANSFER_RESP_IS_NULL_WHEN_TRANSFERRING_SLICE));
              return;
            }

            if (response.getStatus().getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
              fallbackToWholeRequest(
                  client,
                  originalReq,
                  shouldReturnSelf,
                  new PipeConnectionException(
                      String.format(
                          DataNodePipeMessages
                              .PIPE_EXCEPTION_FAILED_TO_TRANSFER_SLICE_ORIGIN_REQ_S_S_SLICE_INDEX_D_SLICE_44E1CF32,
                          originalReq.getVersion(),
                          originalReq.getType(),
                          sliceIndex,
                          sliceCount,
                          response.getStatus())));
              return;
            }

            try {
              transferSlicedRequest(
                  client,
                  originalReq,
                  shouldReturnSelf,
                  sliceOrderId,
                  sliceIndex + 1,
                  sliceCount,
                  bodySizeLimit);
            } catch (final Exception e) {
              fallbackToWholeRequest(client, originalReq, shouldReturnSelf, e);
            }
          }

          @Override
          public void onError(final Exception exception) {
            if (sink.isClosed() || sliceIndex == sliceCount - 1) {
              PipeTransferTrackableHandler.this.onError(exception);
              return;
            }
            fallbackToWholeRequest(client, originalReq, shouldReturnSelf, exception);
          }
        });
  }

  private void fallbackToWholeRequest(
      final AsyncPipeDataTransferServiceClient client,
      final TPipeTransferReq originalReq,
      final boolean shouldReturnSelf,
      final Exception exception) {
    PipeLogger.log(
        LOGGER::warn,
        exception,
        DataNodePipeMessages.FAILED_TO_TRANSFER_SLICE_RETRY_WHOLE_TRANSFER,
        originalReq.getVersion(),
        originalReq.getType());

    try {
      client.setShouldReturnSelf(shouldReturnSelf);
      sink.waitIfReceiverRetryIsBackedOff(client.getEndPoint());
      if (handleSinkClosed(client)) {
        return;
      }
      if (!arePipeGenerationsAlive()) {
        discardBeforeTransfer(client);
        return;
      }
      client.pipeTransfer(originalReq, this);
    } catch (final PipeRuntimeSinkNonReportTimeConfigurableException e) {
      returnClientToPool(client);
      PipeTransferTrackableHandler.this.onError(e);
    } catch (final Exception e) {
      PipeTransferTrackableHandler.this.onError(e);
    }
  }

  protected final synchronized void bindClient(final AsyncPipeDataTransferServiceClient client) {
    if (client != this.client) {
      this.client = client;
      clientBorrowId = client.getBorrowId();
    }
  }

  public synchronized void closeClient() {
    final AsyncPipeDataTransferServiceClient clientToClose = client;
    if (clientToClose == null) {
      return;
    }
    client = null;
    try {
      clientToClose.cancelBorrow(clientBorrowId);
    } catch (final Exception e) {
      LOGGER.warn(
          DataNodePipeMessages.FAILED_TO_CLOSE_OR_INVALIDATE_CLIENT_WHEN,
          clientToClose,
          e.getMessage(),
          e);
    }
  }

  @Override
  public void close() {
    terminal.set(true);
  }
}
