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

package org.apache.iotdb.session;

import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.rpc.IoTDBConnectionException;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;

import java.time.ZoneId;
import java.util.Collections;
import java.util.List;

import static org.apache.iotdb.session.Session.TABLE;

/**
 * A builder class for constructing instances of {@link ITableSession}.
 *
 * <p>This builder provides a fluent API for configuring various options such as connection
 * settings, query parameters, and security features.
 *
 * <p>All configurations have reasonable default values, which can be overridden as needed.
 */
public class TableSessionBuilder extends AbstractSessionBuilder {

  private boolean enableCompression = false;
  private int connectionTimeoutInMs = SessionConfig.DEFAULT_CONNECTION_TIMEOUT_MS;

  /**
   * Sets the list of node URLs for the IoTDB cluster.
   *
   * <p>Use the same host/IP form as each DataNode's dn_rpc_address. Recovery deduplicates literal
   * addresses, not DNS aliases.
   *
   * @param nodeUrls a list of node URLs.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue Collection.singletonList(" localhost : 6667 ")
   */
  public TableSessionBuilder nodeUrls(List<String> nodeUrls) {
    this.nodeUrls = nodeUrls;

    return this;
  }

  /**
   * Sets the username for the connection.
   *
   * @param username the username.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue "root"
   */
  public TableSessionBuilder username(String username) {
    this.username = username;
    return this;
  }

  /**
   * Sets the password for the connection.
   *
   * @param password the password.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue "root"
   */
  public TableSessionBuilder password(String password) {
    this.pw = password;
    return this;
  }

  /**
   * Sets the target database name.
   *
   * @param database the database name.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue null
   */
  public TableSessionBuilder database(String database) {
    this.database = database;
    return this;
  }

  /**
   * Sets the query timeout in milliseconds.
   *
   * @param queryTimeoutInMs the query timeout in milliseconds.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue 60000 (1 minute)
   */
  public TableSessionBuilder queryTimeoutInMs(long queryTimeoutInMs) {
    this.timeOut = queryTimeoutInMs;
    return this;
  }

  /**
   * Sets the fetch size for query results.
   *
   * @param fetchSize the fetch size.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue 5000
   */
  public TableSessionBuilder fetchSize(int fetchSize) {
    this.fetchSize = fetchSize;
    return this;
  }

  /**
   * Sets the {@link ZoneId} for timezone-related operations.
   *
   * @param zoneId the {@link ZoneId}.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue ZoneId.systemDefault()
   */
  public TableSessionBuilder zoneId(ZoneId zoneId) {
    this.zoneId = zoneId;
    return this;
  }

  /**
   * Sets the default init buffer size for the Thrift client.
   *
   * @param thriftDefaultBufferSize the buffer size in bytes.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue 1024 (1 KB)
   */
  public TableSessionBuilder thriftDefaultBufferSize(int thriftDefaultBufferSize) {
    this.thriftDefaultBufferSize = thriftDefaultBufferSize;
    return this;
  }

  /**
   * Sets the maximum frame size for the Thrift client.
   *
   * @param thriftMaxFrameSize the maximum frame size in bytes.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue 64 * 1024 * 1024 (64 MB)
   */
  public TableSessionBuilder thriftMaxFrameSize(int thriftMaxFrameSize) {
    this.thriftMaxFrameSize = thriftMaxFrameSize;
    return this;
  }

  /**
   * Buffer requests larger than this threshold use temporary arrays and reset reusable buffers to
   * {@code thriftDefaultBufferSize}. Applies to compressed and uncompressed transports. Zero makes
   * every nonempty buffer request use temporary storage.
   *
   * @param thriftMaxReusableBufferSize the buffer reuse threshold in bytes.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue Integer.MAX_VALUE (keeps the original reuse policy)
   */
  public TableSessionBuilder thriftMaxReusableBufferSize(int thriftMaxReusableBufferSize) {
    this.thriftMaxReusableBufferSize = thriftMaxReusableBufferSize;
    return this;
  }

  /**
   * Enables or disables redirection for cluster nodes.
   *
   * @param enableRedirection whether to enable redirection.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue true
   */
  public TableSessionBuilder enableRedirection(boolean enableRedirection) {
    this.enableRedirection = enableRedirection;
    return this;
  }

  /**
   * Enables or disables automatic fetching of available DataNodes.
   *
   * @param enableAutoFetch whether to enable automatic fetching.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue true
   */
  public TableSessionBuilder enableAutoFetch(boolean enableAutoFetch) {
    this.enableAutoFetch = enableAutoFetch;
    return this;
  }

  /**
   * Enables or disables schema auto-creation for this session's write requests.
   *
   * @param enableAutoCreateSchema whether to allow auto creating tables and columns.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue true
   */
  public TableSessionBuilder enableAutoCreateSchema(boolean enableAutoCreateSchema) {
    this.enableAutoCreateSchema = enableAutoCreateSchema;
    return this;
  }

  /**
   * Sets the maximum number of retries for connection attempts.
   *
   * @param maxRetryCount the maximum retry count.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue 60
   */
  public TableSessionBuilder maxRetryCount(int maxRetryCount) {
    this.maxRetryCount = maxRetryCount;
    return this;
  }

  /**
   * Sets the interval between retries in milliseconds.
   *
   * @param retryIntervalInMs the interval in milliseconds.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue 500 milliseconds
   */
  public TableSessionBuilder retryIntervalInMs(long retryIntervalInMs) {
    this.retryIntervalInMs = retryIntervalInMs;
    return this;
  }

  /**
   * Enables or disables SSL for secure connections.
   *
   * @param useSSL whether to enable SSL.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue false
   */
  public TableSessionBuilder useSSL(boolean useSSL) {
    this.useSSL = useSSL;
    return this;
  }

  /**
   * Sets the trust store path for SSL connections.
   *
   * @param trustStore the trust store path.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue null
   */
  public TableSessionBuilder trustStore(String trustStore) {
    this.trustStore = trustStore;
    return this;
  }

  /**
   * Sets the trust store password for SSL connections.
   *
   * @param trustStorePwd the trust store password.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue null
   */
  public TableSessionBuilder trustStorePwd(String trustStorePwd) {
    this.trustStorePwd = trustStorePwd;
    return this;
  }

  /**
   * Sets the key store path for mutual SSL connections.
   *
   * @param keyStore the key store path.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue null
   */
  public TableSessionBuilder keyStore(String keyStore) {
    this.keyStore = keyStore;
    return this;
  }

  /**
   * Sets the key store password for mutual SSL connections.
   *
   * @param keyStorePwd the key store password.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue null
   */
  public TableSessionBuilder keyStorePwd(String keyStorePwd) {
    this.keyStorePwd = keyStorePwd;
    return this;
  }

  /**
   * Sets the SSL protocol for secure connections.
   *
   * @param sslProtocol the SSL protocol.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue TLS
   */
  public TableSessionBuilder sslProtocol(String sslProtocol) {
    this.sslProtocol = sslProtocol;
    return this;
  }

  /**
   * Enables or disables rpc compression for the connection.
   *
   * @param enableCompression whether to enable compression.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue false
   */
  public TableSessionBuilder enableCompression(boolean enableCompression) {
    this.isIoTDBRpcCompressionEnabled = enableCompression;
    return this;
  }

  /**
   * Sets the timeout for establishing the TCP connection in milliseconds. This timeout does not
   * limit socket reads while executing queries; query timeouts are controlled by {@link
   * #queryTimeoutInMs(long)} and per-statement timeouts.
   *
   * @param connectionTimeoutInMs the TCP connection timeout in milliseconds; 0 disables the
   *     timeout.
   * @return the current {@link TableSessionBuilder} instance.
   * @defaultValue 0 (no timeout)
   */
  public TableSessionBuilder connectionTimeoutInMs(int connectionTimeoutInMs) {
    this.connectionTimeoutInMs = connectionTimeoutInMs;
    return this;
  }

  public TableSessionBuilder enableCompaction(boolean enableCompaction) {
    this.isThriftRpcCompactionEnabled = enableCompaction;
    return this;
  }

  /**
   * Setting the encoding type
   *
   * @param compressionType Compression type
   * @return the current {@link TableSessionBuilder} instance.
   */
  public TableSessionBuilder withCompressionType(CompressionType compressionType) {
    this.compressionType = compressionType;
    return this;
  }

  /**
   * @param tsEncoding Encoding type
   * @return the current {@link TableSessionBuilder} instance.
   */
  public TableSessionBuilder withTimeStampEncoding(TSEncoding tsEncoding) {
    this.columnEncodersMap.put(TSDataType.TIMESTAMP, tsEncoding);
    return this;
  }

  /**
   * @param tsEncoding Encoding type
   * @return the current {@link TableSessionBuilder} instance.
   */
  public TableSessionBuilder withBooleanEncoding(TSEncoding tsEncoding) {
    this.columnEncodersMap.put(TSDataType.BOOLEAN, tsEncoding);
    return this;
  }

  /**
   * @param tsEncoding Encoding type
   * @return the current {@link TableSessionBuilder} instance.
   */
  public TableSessionBuilder withInt32Encoding(TSEncoding tsEncoding) {
    this.columnEncodersMap.put(TSDataType.INT32, tsEncoding);
    return this;
  }

  /**
   * @param tsEncoding Encoding type
   * @return the current {@link TableSessionBuilder} instance.
   */
  public TableSessionBuilder withInt64Encoding(TSEncoding tsEncoding) {
    this.columnEncodersMap.put(TSDataType.INT64, tsEncoding);
    return this;
  }

  /**
   * @param tsEncoding Encoding type
   * @return the current {@link TableSessionBuilder} instance.
   */
  public TableSessionBuilder withFloatEncoding(TSEncoding tsEncoding) {
    this.columnEncodersMap.put(TSDataType.FLOAT, tsEncoding);
    return this;
  }

  /**
   * @param tsEncoding Encoding type
   * @return the current {@link TableSessionBuilder} instance.
   */
  public TableSessionBuilder withDoubleEncoding(TSEncoding tsEncoding) {
    this.columnEncodersMap.put(TSDataType.DOUBLE, tsEncoding);
    return this;
  }

  /**
   * @param tsEncoding Encoding type
   * @return the current {@link TableSessionBuilder} instance.
   */
  public TableSessionBuilder withStringEncoding(TSEncoding tsEncoding) {
    this.columnEncodersMap.put(TSDataType.STRING, tsEncoding);
    return this;
  }

  /**
   * @param tsEncoding Encoding type
   * @return the current {@link TableSessionBuilder} instance.
   */
  public TableSessionBuilder withTextEncoding(TSEncoding tsEncoding) {
    this.columnEncodersMap.put(TSDataType.TEXT, tsEncoding);
    return this;
  }

  /**
   * @param tsEncoding Encoding type
   * @return the current {@link TableSessionBuilder} instance.
   */
  public TableSessionBuilder withBlobEncoding(TSEncoding tsEncoding) {
    this.columnEncodersMap.put(TSDataType.BLOB, tsEncoding);
    return this;
  }

  /**
   * @param tsEncoding Encoding type
   * @return the current {@link TableSessionBuilder} instance.
   */
  public TableSessionBuilder withDateEncoding(TSEncoding tsEncoding) {
    this.columnEncodersMap.put(TSDataType.DATE, tsEncoding);
    return this;
  }

  public TableSessionBuilder tabletCompressionMinRowSize(int tabletCompressionMinRowSize) {
    this.tabletCompressionMinRowSize = tabletCompressionMinRowSize;
    return this;
  }

  /**
   * Builds and returns a configured {@link ITableSession} instance.
   *
   * @return a fully configured {@link ITableSession}.
   * @throws IoTDBConnectionException if an error occurs while establishing the connection.
   */
  public ITableSession build() throws IoTDBConnectionException {
    if (nodeUrls == null) {
      this.nodeUrls =
          Collections.singletonList(SessionConfig.DEFAULT_HOST + ":" + SessionConfig.DEFAULT_PORT);
    }
    this.sqlDialect = TABLE;
    Session newSession = createSession();
    newSession.enableIoTDBRpcCompression = isIoTDBRpcCompressionEnabled;
    newSession.tabletCompressionMinRowSize = tabletCompressionMinRowSize;

    try {
      newSession.open(isThriftRpcCompactionEnabled, connectionTimeoutInMs);
    } catch (IoTDBConnectionException e) {
      newSession.close();
      throw e;
    }
    return new TableSession(newSession);
  }

  protected Session createSession() {
    return new Session(this);
  }
}
