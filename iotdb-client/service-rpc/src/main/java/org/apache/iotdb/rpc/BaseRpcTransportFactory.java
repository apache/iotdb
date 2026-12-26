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

package org.apache.iotdb.rpc;

import org.apache.thrift.transport.TMemoryInputTransport;
import org.apache.thrift.transport.TSSLTransportFactory;
import org.apache.thrift.transport.TSocket;
import org.apache.thrift.transport.TTransport;
import org.apache.thrift.transport.TTransportException;
import org.apache.thrift.transport.TTransportFactory;

@SuppressWarnings("java:S1135") // ignore todos
public class BaseRpcTransportFactory extends TTransportFactory {

  // TODO: make it a config
  public static boolean USE_SNAPPY = false;

  protected static int thriftDefaultBufferSize = RpcUtils.THRIFT_DEFAULT_BUF_CAPACITY;
  protected static int thriftMaxFrameSize = RpcUtils.THRIFT_FRAME_MAX_SIZE;

  protected final TTransportFactory inner;

  protected BaseRpcTransportFactory(TTransportFactory inner) {
    this.inner = inner;
  }

  @Override
  public TTransport getTransport(TTransport trans) throws TTransportException {
    updateConfigurationForAsyncServerIfNecessary(trans);
    return inner.getTransport(trans);
  }

  /**
   * The Thrift AsyncServer uses TMemoryInputTransport (<a
   * href="https://github.com/apache/thrift/blob/master/lib/java/src/main/java/org/apache/thrift/server/AbstractNonblockingServer.java#L291">...</a>),
   * which employs the default configuration and performs size checks during the read and write
   * processes. This behavior is not in line with our expectations of manually adjusting certain
   * parameters. Therefore, special handling is required for it in this function.
   *
   * @param trans TTransport
   */
  private void updateConfigurationForAsyncServerIfNecessary(TTransport trans) {
    if (trans instanceof TMemoryInputTransport) {
      trans
          .getConfiguration()
          .setRecursionLimit(TConfigurationConst.defaultTConfiguration.getRecursionLimit());
      trans
          .getConfiguration()
          .setMaxMessageSize(TConfigurationConst.defaultTConfiguration.getMaxMessageSize());
      trans
          .getConfiguration()
          .setMaxFrameSize(TConfigurationConst.defaultTConfiguration.getMaxFrameSize());
    }
  }

  public TTransport getTransportWithNoTimeout(String ip, int port) throws TTransportException {
    return inner.getTransport(new TSocket(TConfigurationConst.defaultTConfiguration, ip, port));
  }

  public TTransport getTransport(
      String ip, int port, int timeout, String trustStore, String trustStorePwd)
      throws TTransportException {
    return getTransportWithSSLConfig(ip, port, timeout, trustStore, trustStorePwd, null);
  }

  public TTransport getTransportWithSSLConfig(
      String ip, int port, int timeout, String trustStore, String trustStorePwd, String sslProtocol)
      throws TTransportException {
    TSSLTransportFactory.TSSLTransportParameters params =
        RpcSslUtils.createTSSLTransportParameters(sslProtocol);
    if (hasText(trustStore)) {
      RpcSslUtils.setTrustStore(params, trustStore, trustStorePwd, sslProtocol);
    }
    TTransport transport = TSSLTransportFactory.getClientSocket(ip, port, timeout, params);
    return inner.getTransport(transport);
  }

  public TTransport getTransport(
      String ip,
      int port,
      int timeout,
      String trustStore,
      String trustStorePwd,
      String keyStore,
      String keyStorePwd)
      throws TTransportException {
    return getTransport(ip, port, timeout, trustStore, trustStorePwd, keyStore, keyStorePwd, null);
  }

  public TTransport getTransport(
      String ip,
      int port,
      int timeout,
      String trustStore,
      String trustStorePwd,
      String keyStore,
      String keyStorePwd,
      String sslProtocol)
      throws TTransportException {
    TSSLTransportFactory.TSSLTransportParameters params =
        RpcSslUtils.createTSSLTransportParameters(sslProtocol);
    if (hasText(trustStore)) {
      RpcSslUtils.setTrustStore(params, trustStore, trustStorePwd, sslProtocol);
    }
    if (hasText(keyStore)) {
      RpcSslUtils.setKeyStore(params, keyStore, keyStorePwd, sslProtocol);
    }
    TTransport transport = TSSLTransportFactory.getClientSocket(ip, port, timeout, params);
    return inner.getTransport(transport);
  }

  public TTransport getTransport(
      String ip,
      int port,
      int socketTimeout,
      int connectTimeout,
      String trustStore,
      String trustStorePwd,
      String keyStore,
      String keyStorePwd,
      String sslProtocol)
      throws TTransportException {
    if (!hasText(trustStore) && !hasText(keyStore)) {
      throw new TTransportException(
          TTransportException.NOT_OPEN,
          "Either one of the KeyStore or TrustStore must be set for SSLTransportParameters");
    }
    return inner.getTransport(
        RpcSslUtils.createClientSocket(
            ip,
            port,
            socketTimeout,
            connectTimeout,
            keyStore,
            keyStorePwd,
            trustStore,
            trustStorePwd,
            sslProtocol));
  }

  public TTransport getTransport(String ip, int port, int timeout) throws TTransportException {
    return getTransport(ip, port, timeout, timeout);
  }

  public TTransport getTransport(String ip, int port, int socketTimeout, int connectTimeout)
      throws TTransportException {
    return inner.getTransport(
        new TSocket(
            TConfigurationConst.defaultTConfiguration, ip, port, socketTimeout, connectTimeout));
  }

  public static boolean isUseSnappy() {
    return USE_SNAPPY;
  }

  public static void setUseSnappy(boolean useSnappy) {
    USE_SNAPPY = useSnappy;
  }

  public static void setDefaultBufferCapacity(int thriftDefaultBufferSize) {
    BaseRpcTransportFactory.thriftDefaultBufferSize = thriftDefaultBufferSize;
  }

  public static void setThriftMaxFrameSize(int thriftMaxFrameSize) {
    BaseRpcTransportFactory.thriftMaxFrameSize = thriftMaxFrameSize;
  }

  private static boolean hasText(String value) {
    return value != null && !value.trim().isEmpty();
  }
}
