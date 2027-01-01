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

package org.apache.iotdb.commons.client.sync;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.ClientManager;
import org.apache.iotdb.commons.client.ThriftClient;
import org.apache.iotdb.commons.client.factory.ThriftClientFactory;
import org.apache.iotdb.commons.client.property.ThriftClientProperty;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.mpp.rpc.thrift.IDataNodeRPCService;
import org.apache.iotdb.mpp.rpc.thrift.TPinQueryReadReq;
import org.apache.iotdb.mpp.rpc.thrift.TUnpinQueryReadReq;
import org.apache.iotdb.rpc.DeepCopyRpcTransportFactory;
import org.apache.iotdb.rpc.TConfigurationConst;
import org.apache.iotdb.rpc.TimeoutChangeableTransport;

import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.apache.thrift.TBase;
import org.apache.thrift.TException;
import org.apache.thrift.transport.TSocket;
import org.apache.thrift.transport.TTransportException;

import java.net.SocketException;

import static org.apache.iotdb.commons.client.sync.SyncThriftClientWithErrorHandler.executeThriftCall;

public class SyncDataNodeInternalServiceClient extends IDataNodeRPCService.Client
    implements ThriftClient, AutoCloseable {

  private final boolean printLogWhenEncounterException;
  private final TEndPoint endpoint;
  private final ClientManager<TEndPoint, SyncDataNodeInternalServiceClient> clientManager;
  private static final CommonConfig commonConfig = CommonDescriptor.getInstance().getConfig();

  public SyncDataNodeInternalServiceClient(
      ThriftClientProperty property,
      TEndPoint endpoint,
      ClientManager<TEndPoint, SyncDataNodeInternalServiceClient> clientManager)
      throws TTransportException {
    super(
        property
            .getProtocolFactory()
            .getProtocol(
                commonConfig.isEnableInternalSSL()
                    ? DeepCopyRpcTransportFactory.INSTANCE.getTransport(
                        endpoint.getIp(),
                        endpoint.getPort(),
                        property.getConnectionTimeoutMs(),
                        commonConfig.getTrustStorePath(),
                        commonConfig.getTrustStorePwd(),
                        commonConfig.getKeyStorePath(),
                        commonConfig.getKeyStorePwd(),
                        commonConfig.getSslProtocol())
                    : DeepCopyRpcTransportFactory.INSTANCE.getTransport(
                        new TSocket(
                            TConfigurationConst.defaultTConfiguration,
                            endpoint.getIp(),
                            endpoint.getPort(),
                            property.getConnectionTimeoutMs()))));
    this.printLogWhenEncounterException = property.isPrintLogWhenEncounterException();
    this.endpoint = endpoint;
    this.clientManager = clientManager;
    if (!getInputProtocol().getTransport().isOpen()) {
      getInputProtocol().getTransport().open();
    }
  }

  public int getTimeout() throws SocketException {
    return ((TimeoutChangeableTransport) getInputProtocol().getTransport()).getTimeOut();
  }

  public void setTimeout(int timeout) {
    // the same transport is used in both input and output
    ((TimeoutChangeableTransport) (getInputProtocol().getTransport())).setTimeout(timeout);
  }

  public TSStatus pinQueryRead(TConsensusGroupId regionId, String pinId, long waitMs, long ttlMs)
      throws TException {
    int previousTimeout;
    try {
      previousTimeout = getTimeout();
    } catch (SocketException e) {
      throw new TException(e);
    }
    try {
      setTimeout(rpcTimeoutForWait(waitMs));
      return pinQueryRead(
              new TPinQueryReadReq()
                  .setRegionId(regionId)
                  .setPinId(pinId)
                  .setWaitMs(waitMs)
                  .setTtlMs(ttlMs))
          .getStatus();
    } finally {
      setTimeout(previousTimeout);
    }
  }

  public static final long RENEW_QUERY_READ_PIN = -1L;

  public TSStatus renewQueryRead(TConsensusGroupId regionId, String pinId, long ttlMs)
      throws TException {
    return pinQueryRead(regionId, pinId, RENEW_QUERY_READ_PIN, ttlMs);
  }

  public TSStatus unpinQueryRead(TConsensusGroupId regionId, String pinId) throws TException {
    return unpinQueryRead(new TUnpinQueryReadReq().setRegionId(regionId).setPinId(pinId))
        .getStatus();
  }

  private int rpcTimeoutForWait(long waitMs) {
    if (waitMs >= Integer.MAX_VALUE - 1_000L) {
      return Integer.MAX_VALUE;
    }
    return (int) Math.max(1_000, Math.max(0, waitMs) + 1_000);
  }

  @TestOnly
  public TEndPoint getTEndpoint() {
    return endpoint;
  }

  @TestOnly
  public ClientManager<TEndPoint, SyncDataNodeInternalServiceClient> getClientManager() {
    return clientManager;
  }

  @Override
  protected void sendBase(String method, TBase<?, ?> args) throws TException {
    executeThriftCall(this, method, () -> super.sendBase(method, args));
  }

  @Override
  protected void sendBaseOneway(String method, TBase<?, ?> args) throws TException {
    executeThriftCall(this, method, () -> super.sendBaseOneway(method, args));
  }

  @Override
  protected void receiveBase(TBase<?, ?> result, String method) throws TException {
    executeThriftCall(this, method, () -> super.receiveBase(result, method));
  }

  @Override
  public void close() {
    clientManager.returnClient(endpoint, this);
  }

  @Override
  public void invalidate() {
    getInputProtocol().getTransport().close();
  }

  @Override
  public void invalidateAll() {
    clientManager.clear(endpoint);
  }

  @Override
  public boolean printLogWhenEncounterException() {
    return printLogWhenEncounterException;
  }

  @Override
  public String toString() {
    return String.format("SyncDataNodeInternalServiceClient{%s}", endpoint);
  }

  public static class Factory
      extends ThriftClientFactory<TEndPoint, SyncDataNodeInternalServiceClient> {

    public Factory(
        ClientManager<TEndPoint, SyncDataNodeInternalServiceClient> clientManager,
        ThriftClientProperty thriftClientProperty) {
      super(clientManager, thriftClientProperty);
    }

    @Override
    public void destroyObject(
        TEndPoint endpoint, PooledObject<SyncDataNodeInternalServiceClient> pooledObject) {
      pooledObject.getObject().invalidate();
    }

    @Override
    public PooledObject<SyncDataNodeInternalServiceClient> makeObject(TEndPoint endpoint)
        throws Exception {
      return new DefaultPooledObject<>(
          new SyncDataNodeInternalServiceClient(thriftClientProperty, endpoint, clientManager));
    }

    @Override
    public boolean validateObject(
        TEndPoint endpoint, PooledObject<SyncDataNodeInternalServiceClient> pooledObject) {
      return pooledObject.getObject().getInputProtocol().getTransport().isOpen();
    }
  }
}
