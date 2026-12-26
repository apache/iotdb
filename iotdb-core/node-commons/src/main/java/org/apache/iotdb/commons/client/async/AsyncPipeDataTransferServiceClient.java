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

package org.apache.iotdb.commons.client.async;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.commons.client.ClientManager;
import org.apache.iotdb.commons.client.ThriftClient;
import org.apache.iotdb.commons.client.factory.AsyncThriftClientFactory;
import org.apache.iotdb.commons.client.property.ThriftClientProperty;
import org.apache.iotdb.commons.i18n.ClientMessages;
import org.apache.iotdb.rpc.TNonblockingTransportWrapper;
import org.apache.iotdb.service.rpc.thrift.IClientRPCService;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.apache.thrift.TException;
import org.apache.thrift.async.AsyncMethodCallback;
import org.apache.thrift.async.TAsyncClientManager;
import org.apache.thrift.transport.TNonblockingSocket;
import org.apache.thrift.transport.TNonblockingTransport;
import org.apache.tsfile.external.commons.lang3.exception.ExceptionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLContext;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Function;

public class AsyncPipeDataTransferServiceClient extends IClientRPCService.AsyncClient
    implements ThriftClient {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(AsyncPipeDataTransferServiceClient.class);

  private static final AtomicInteger idGenerator = new AtomicInteger(0);
  private final int id = idGenerator.incrementAndGet();

  private boolean printLogWhenEncounterException;

  private final TEndPoint endpoint;
  private final ClientManager<TEndPoint, AsyncPipeDataTransferServiceClient> clientManager;

  private final AtomicBoolean shouldReturnSelf = new AtomicBoolean(true);

  private final AtomicBoolean isHandshakeFinished = new AtomicBoolean(false);

  private long activeRequestBorrowId = -1L;

  private BiConsumer<AsyncPipeDataTransferServiceClient, Long> borrowReleaseListener;

  public AsyncPipeDataTransferServiceClient(
      final ThriftClientProperty property,
      final TEndPoint endpoint,
      final TAsyncClientManager tClientManager,
      final ClientManager<TEndPoint, AsyncPipeDataTransferServiceClient> clientManager)
      throws IOException {
    this(property, endpoint, tClientManager, clientManager, null);
  }

  public AsyncPipeDataTransferServiceClient(
      final ThriftClientProperty property,
      final TEndPoint endpoint,
      final TAsyncClientManager tClientManager,
      final ClientManager<TEndPoint, AsyncPipeDataTransferServiceClient> clientManager,
      final SSLContext sslContext)
      throws IOException {
    super(
        property.getProtocolFactory(),
        tClientManager,
        createTransport(property, endpoint, sslContext));
    setTimeout(property.getConnectionTimeoutMs());
    this.printLogWhenEncounterException = property.isPrintLogWhenEncounterException();
    this.endpoint = endpoint;
    this.clientManager = clientManager;
  }

  private static TNonblockingTransport createTransport(
      final ThriftClientProperty property, final TEndPoint endpoint, final SSLContext sslContext)
      throws IOException {
    return sslContext == null
        ? TNonblockingTransportWrapper.wrap(
            endpoint.getIp(), endpoint.getPort(), property.getConnectionTimeoutMs())
        : TNonblockingTransportWrapper.wrap(
            endpoint.getIp(), endpoint.getPort(), property.getConnectionTimeoutMs(), sslContext);
  }

  @Override
  public void onComplete() {
    final long completedBorrowId = finishAsyncRequest();
    super.onComplete();
    returnSelf(completedBorrowId);
  }

  @Override
  public void onError(final Exception e) {
    final long failedBorrowId = finishAsyncRequest();
    super.onError(e);
    ThriftClient.resolveException(e, this);
    setPrintLogWhenEncounterException(false);
    returnSelf(
        failedBorrowId,
        (i) ->
            i instanceof IllegalStateException
                && ClientMessages.EXCEPTION_CLIENT_HAS_AN_ERROR_50E34F89.equals(i.getMessage()));
  }

  @Override
  public void pipeTransfer(
      final TPipeTransferReq req, final AsyncMethodCallback<TPipeTransferResp> callback)
      throws TException {
    final long requestBorrowId = beginAsyncRequest();
    try {
      super.pipeTransfer(req, callback);
    } catch (final TException | RuntimeException e) {
      finishAsyncRequest(requestBorrowId);
      throw e;
    }
  }

  public void invokePipeTransfer(
      final TPipeTransferReq req, final AsyncMethodCallback<TPipeTransferResp> callback)
      throws TException {
    pipeTransfer(req, callback);
  }

  @Override
  public void invalidate() {
    if (!hasError()) {
      super.onError(new Exception(String.format(ClientMessages.CLIENT_INVALIDATED_WITH_ID, id)));
    }
  }

  @Override
  public void invalidateAll() {
    clientManager.clear(endpoint);
  }

  @Override
  public boolean printLogWhenEncounterException() {
    return printLogWhenEncounterException;
  }

  public void setPrintLogWhenEncounterException(final boolean printLogWhenEncounterException) {
    this.printLogWhenEncounterException = printLogWhenEncounterException;
  }

  /**
   * return self, the method doesn't need to be called by the user and will be triggered after the
   * RPC is finished.
   */
  public void returnSelf() {
    returnSelf(getBorrowId());
  }

  public void returnSelf(final long expectedBorrowId) {
    returnSelf(expectedBorrowId, ignored -> false);
  }

  public void returnSelf(
      final long expectedBorrowId, final Function<Exception, Boolean> ignoreError) {
    if (shouldReturnSelf.get() && releaseBorrow(expectedBorrowId)) {
      notifyBorrowRelease(expectedBorrowId);
      clientManager.returnClient(endpoint, this, ignoreError);
    }
  }

  private synchronized long beginAsyncRequest() {
    activeRequestBorrowId = borrowId;
    return activeRequestBorrowId;
  }

  private synchronized long finishAsyncRequest() {
    final long completedBorrowId = activeRequestBorrowId;
    activeRequestBorrowId = -1L;
    return completedBorrowId;
  }

  private synchronized void finishAsyncRequest(final long expectedBorrowId) {
    if (activeRequestBorrowId == expectedBorrowId) {
      activeRequestBorrowId = -1L;
    }
  }

  /**
   * return self, the method doesn't need to be called by the user and will be triggered after the
   * RPC is finished.
   */
  public void returnSelf(Function<Exception, Boolean> ignoreError) {
    returnSelf(getBorrowId(), ignoreError);
  }

  private long borrowId;
  private boolean borrowed;

  private synchronized void startBorrow() {
    borrowed = true;
    ++borrowId;
    borrowReleaseListener = null;
  }

  public synchronized long getBorrowId() {
    return borrowId;
  }

  public synchronized boolean isBorrowed() {
    return borrowed;
  }

  private synchronized boolean releaseBorrow(final long expectedBorrowId) {
    if (!borrowed || borrowId != expectedBorrowId) {
      return false;
    }
    borrowed = false;
    return true;
  }

  /** Cancels the request only if its client has not been returned or borrowed again. */
  public void cancelBorrow(final long expectedBorrowId) throws Exception {
    if (releaseBorrow(expectedBorrowId)) {
      notifyBorrowRelease(expectedBorrowId);
      clientManager.invalidateClient(endpoint, this);
    }
  }

  private void notifyBorrowRelease(final long borrowId) {
    final BiConsumer<AsyncPipeDataTransferServiceClient, Long> listener;
    synchronized (this) {
      listener = borrowReleaseListener;
      borrowReleaseListener = null;
    }
    if (listener != null) {
      listener.accept(this, borrowId);
    }
  }

  public synchronized void setBorrowReleaseListener(
      final BiConsumer<AsyncPipeDataTransferServiceClient, Long> listener) {
    borrowReleaseListener = listener;
  }

  public void setShouldReturnSelf(final boolean shouldReturnSelf) {
    this.shouldReturnSelf.set(shouldReturnSelf);
  }

  public boolean shouldReturnSelf() {
    return shouldReturnSelf.get();
  }

  public void setTimeoutDynamically(final int timeout) {
    try {
      ((TNonblockingSocket) ___transport).setTimeout(timeout);
    } catch (Exception e) {
      setTimeout(timeout);
      LOGGER.error(ClientMessages.FAILED_TO_SET_TIMEOUT_DYNAMICALLY, e);
    }
  }

  public void close() {
    ___transport.close();
    ___currentMethod = null;
  }

  private boolean isReady() {
    try {
      checkReady();
      return true;
    } catch (Exception e) {
      if (printLogWhenEncounterException) {
        LOGGER.error(
            ClientMessages.UNEXPECTED_EXCEPTION_IN_CLIENT_WITH_MSG,
            this,
            ExceptionUtils.getRootCause(e).toString(),
            e);
      }
      return false;
    }
  }

  public boolean isHandshakeFinished() {
    return isHandshakeFinished.get();
  }

  public void markHandshakeFinished() {
    isHandshakeFinished.set(true);
    LOGGER.info(ClientMessages.HANDSHAKE_FINISHED, this);
  }

  // To ensure that the socket will be closed eventually, we need to manually close the socket here,
  // because the Client object may have thrown an exception before entering the asynchronous thread,
  // and the returnSelf method may not be called, resulting in resource leakage.
  public void resetMethodStateIfStopped() {
    if (!___manager.isRunning()) {
      if (___transport != null && ___transport.isOpen()) {
        ___transport.close();
        LOGGER.warn(ClientMessages.MANUALLY_CLOSING_TRANSPORT);
      }
      ___currentMethod = null;
      LOGGER.info(ClientMessages.METHOD_STATE_RESET);
    }
  }

  public String getIp() {
    return endpoint.getIp();
  }

  public int getPort() {
    return endpoint.getPort();
  }

  public TEndPoint getEndPoint() {
    return endpoint;
  }

  @Override
  public String toString() {
    return String.format("AsyncPipeDataTransferServiceClient{%s}, id = {%d}", endpoint, id);
  }

  public static class Factory
      extends AsyncThriftClientFactory<TEndPoint, AsyncPipeDataTransferServiceClient> {

    private final SSLContext sslContext;

    public Factory(
        final ClientManager<TEndPoint, AsyncPipeDataTransferServiceClient> clientManager,
        final ThriftClientProperty thriftClientProperty,
        final String threadName) {
      this(clientManager, thriftClientProperty, threadName, null);
    }

    public Factory(
        final ClientManager<TEndPoint, AsyncPipeDataTransferServiceClient> clientManager,
        final ThriftClientProperty thriftClientProperty,
        final String threadName,
        final SSLContext sslContext) {
      super(clientManager, thriftClientProperty, threadName);
      this.sslContext = sslContext;
    }

    @Override
    public void activateObject(
        final TEndPoint endPoint,
        final PooledObject<AsyncPipeDataTransferServiceClient> pooledObject) {
      pooledObject.getObject().startBorrow();
    }

    @Override
    public void destroyObject(
        final TEndPoint endPoint,
        final PooledObject<AsyncPipeDataTransferServiceClient> pooledObject) {
      pooledObject.getObject().close();
    }

    @Override
    public PooledObject<AsyncPipeDataTransferServiceClient> makeObject(final TEndPoint endPoint)
        throws Exception {
      return new DefaultPooledObject<>(
          new AsyncPipeDataTransferServiceClient(
              thriftClientProperty,
              endPoint,
              tManagers[Math.floorMod(clientCnt.incrementAndGet(), tManagers.length)],
              clientManager,
              sslContext));
    }

    @Override
    public boolean validateObject(
        final TEndPoint endPoint,
        final PooledObject<AsyncPipeDataTransferServiceClient> pooledObject) {
      return pooledObject.getObject().isReady();
    }
  }
}
