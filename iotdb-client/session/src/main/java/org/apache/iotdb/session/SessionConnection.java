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

import org.apache.iotdb.common.rpc.thrift.TAggregationType;
import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.isession.INodeSupplier;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.rpc.DeepCopyRpcTransportFactory;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.RedirectException;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.TimeoutChangeableTransport;
import org.apache.iotdb.rpc.UrlUtils;
import org.apache.iotdb.service.rpc.thrift.IClientRPCService;
import org.apache.iotdb.service.rpc.thrift.TCreateTimeseriesUsingSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSAggregationQueryReq;
import org.apache.iotdb.service.rpc.thrift.TSAppendSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSBackupConfigurationResp;
import org.apache.iotdb.service.rpc.thrift.TSCloseSessionReq;
import org.apache.iotdb.service.rpc.thrift.TSConnectionInfoResp;
import org.apache.iotdb.service.rpc.thrift.TSCreateAlignedTimeseriesReq;
import org.apache.iotdb.service.rpc.thrift.TSCreateMultiTimeseriesReq;
import org.apache.iotdb.service.rpc.thrift.TSCreateSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSCreateTimeseriesReq;
import org.apache.iotdb.service.rpc.thrift.TSDeleteDataReq;
import org.apache.iotdb.service.rpc.thrift.TSDropSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSExecuteStatementReq;
import org.apache.iotdb.service.rpc.thrift.TSExecuteStatementResp;
import org.apache.iotdb.service.rpc.thrift.TSFastLastDataQueryForOneDeviceReq;
import org.apache.iotdb.service.rpc.thrift.TSFastLastDataQueryForOnePrefixPathReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertRecordReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertRecordsOfOneDeviceReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertRecordsReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertStringRecordReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertStringRecordsOfOneDeviceReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertStringRecordsReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertTabletReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertTabletsReq;
import org.apache.iotdb.service.rpc.thrift.TSLastDataQueryReq;
import org.apache.iotdb.service.rpc.thrift.TSOpenSessionReq;
import org.apache.iotdb.service.rpc.thrift.TSOpenSessionResp;
import org.apache.iotdb.service.rpc.thrift.TSPruneSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSQueryTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSQueryTemplateResp;
import org.apache.iotdb.service.rpc.thrift.TSRawDataQueryReq;
import org.apache.iotdb.service.rpc.thrift.TSSetSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSSetTimeZoneReq;
import org.apache.iotdb.service.rpc.thrift.TSTestInsertReq;
import org.apache.iotdb.service.rpc.thrift.TSTestInsertResp;
import org.apache.iotdb.service.rpc.thrift.TSUnsetSchemaTemplateReq;
import org.apache.iotdb.session.i18n.SessionMessages;
import org.apache.iotdb.session.util.SessionUtils;

import org.apache.thrift.TApplicationException;
import org.apache.thrift.TException;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TCompactProtocol;
import org.apache.thrift.protocol.TMultiplexedProtocol;
import org.apache.thrift.protocol.TProtocol;
import org.apache.thrift.transport.TTransport;
import org.apache.thrift.transport.TTransportException;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.security.SecureRandom;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.apache.iotdb.session.Session.TABLE;
import static org.apache.iotdb.session.Session.TREE;

@SuppressWarnings("java:S2142")
public class SessionConnection {

  private static final Logger logger = LoggerFactory.getLogger(SessionConnection.class);
  private static final String USE_ENCRYPTED_PASSWORD_KEY = "use_encrypted_password";
  private static final String ENABLE_AUTO_CREATE_SCHEMA_KEY = "enable_auto_create_schema";
  private static final String ENABLE_RESULT_CHUNKING_KEY = "enable_result_chunking";
  public static final String MSG_RECONNECTION_FAIL =
      SessionMessages.EXCEPTION_FAIL_TO_RECONNECT_TO_SERVER_PLEASE_CHECK_SERVER_STATUS_D9A2790F;
  protected Session session;
  final Session.ConnectionState ownerState;
  private volatile TTransport transport;
  protected IClientRPCService.Iface client;
  private long sessionId;
  private long statementId;
  private volatile ZoneId zoneId;
  private volatile TEndPoint endPoint;
  private List<TEndPoint> endPointList = new ArrayList<>();
  // A newly created connection inherits the session setting, including while it is being cached.
  private volatile Boolean enableRedirect;

  private final Supplier<List<TEndPoint>> availableNodes;

  private final int maxRetryCount;

  private final long retryIntervalInMs;

  private String sqlDialect;

  private String database;

  // ms is 1_000, us is 1_000_000, ns is 1_000_000_000
  private int timeFactor = 1_000;

  private volatile boolean supportsDatabaseScopedTablet;
  private volatile boolean closed;

  // TestOnly
  public SessionConnection(String sqlDialect) {
    ownerState = null;
    availableNodes = Collections::emptyList;
    this.maxRetryCount = Math.max(0, SessionConfig.MAX_RETRY_COUNT);
    this.retryIntervalInMs = Math.max(0, SessionConfig.RETRY_INTERVAL_IN_MS);
    this.sqlDialect = sqlDialect;
    database = null;
  }

  public SessionConnection(
      Session session,
      TEndPoint endPoint,
      ZoneId zoneId,
      Supplier<List<TEndPoint>> availableNodes,
      int maxRetryCount,
      long retryIntervalInMs,
      String sqlDialect,
      String database)
      throws IoTDBConnectionException {
    this.session = session;
    this.ownerState = session.getConnectionState();
    this.endPoint = endPoint;
    endPointList.add(endPoint);
    this.zoneId = zoneId == null ? ZoneId.systemDefault() : zoneId;
    this.availableNodes = availableNodes;
    this.maxRetryCount = Math.max(0, maxRetryCount);
    this.retryIntervalInMs = Math.max(0, retryIntervalInMs);
    this.sqlDialect = sqlDialect;
    this.database = database;
    try {
      init(
          endPoint,
          session.useSSL,
          session.trustStore,
          session.trustStorePwd,
          session.keyStore,
          session.keyStorePwd,
          session.sslProtocol);
    } catch (StatementExecutionException e) {
      throw new IoTDBConnectionException(e.getMessage());
    } catch (IoTDBConnectionException e) {
      throw new IoTDBConnectionException(logForReconnectionFailure());
    }
  }

  public SessionConnection(
      Session session,
      ZoneId zoneId,
      Supplier<List<TEndPoint>> availableNodes,
      int maxRetryCount,
      long retryIntervalInMs,
      String sqlDialect,
      String database)
      throws IoTDBConnectionException {
    this.session = session;
    this.ownerState = session.getConnectionState();
    this.zoneId = zoneId == null ? ZoneId.systemDefault() : zoneId;
    this.endPointList = SessionUtils.parseSeedNodeUrls(session.nodeUrls);
    this.availableNodes = availableNodes;
    this.maxRetryCount = Math.max(0, maxRetryCount);
    this.retryIntervalInMs = Math.max(0, retryIntervalInMs);
    this.sqlDialect = sqlDialect;
    this.database = database;
    initClusterConn();
  }

  private void init(
      TEndPoint endPoint,
      boolean useSSL,
      String trustStore,
      String trustStorePwd,
      String keyStore,
      String keyStorePwd,
      String sslProtocol)
      throws IoTDBConnectionException, StatementExecutionException {
    DeepCopyRpcTransportFactory transportFactory =
        DeepCopyRpcTransportFactory.getInstance(
            session.thriftDefaultBufferSize,
            session.thriftMaxFrameSize,
            session.thriftMaxReusableBufferSize);
    try {
      closeSession();
      if (useSSL) {
        transport =
            transportFactory.getTransport(
                endPoint.getIp(),
                endPoint.getPort(),
                session.connectionTimeoutInMs,
                trustStore,
                trustStorePwd,
                keyStore,
                keyStorePwd,
                sslProtocol);
      } else {
        transport =
            transportFactory.getTransport(
                // as there is a try-catch already, we do not need to use TSocket.wrap
                endPoint.getIp(), endPoint.getPort(), session.connectionTimeoutInMs);
      }
      if (!transport.isOpen()) {
        transport.open();
      }
      // forceCloseTransport can run while a reconnect is opening the replacement socket.
      if (closed) {
        transport.close();
        throw new IoTDBConnectionException(SessionMessages.SESSION_NOT_OPEN);
      }
    } catch (TTransportException e) {
      throw new IoTDBConnectionException(e);
    }

    TProtocol protocol =
        session.enableThriftRpcCompaction
            ? new TCompactProtocol(transport)
            : new TBinaryProtocol(transport);
    final String rpcServiceName = session.getRpcServiceName();
    if (rpcServiceName != null) {
      protocol = new TMultiplexedProtocol(protocol, rpcServiceName);
    }
    client = new IClientRPCService.Client(protocol);
    client = RpcUtils.newSynchronizedClient(client);

    TSOpenSessionReq openReq = new TSOpenSessionReq();
    openReq.setUsername(session.username);
    openReq.setPassword(session.password);
    // Even a write can reconnect a cached connection before its next query synchronizes the zone.
    ZoneId configuredZone = session.zoneId;
    if (configuredZone != null) {
      zoneId = configuredZone;
    }
    openReq.setZoneId(zoneId.getId());
    openReq.putToConfiguration("version", session.version.toString());
    openReq.putToConfiguration("sql_dialect", sqlDialect);
    // this client can assemble fragmented query results, see TSFetchResultsReq#offset
    openReq.putToConfiguration(ENABLE_RESULT_CHUNKING_KEY, Boolean.TRUE.toString());
    if (session.useEncryptedPassword) {
      openReq.putToConfiguration(USE_ENCRYPTED_PASSWORD_KEY, Boolean.TRUE.toString());
    }
    if (!session.enableAutoCreateSchema) {
      openReq.putToConfiguration(ENABLE_AUTO_CREATE_SCHEMA_KEY, Boolean.FALSE.toString());
    }
    if (database != null) {
      openReq.putToConfiguration("db", database);
    }

    try {
      TSOpenSessionResp openResp = client.openSession(openReq);

      RpcUtils.verifySuccess(openResp.getStatus());
      supportsDatabaseScopedTablet =
          openResp.getConfiguration() != null
              && Boolean.parseBoolean(
                  openResp.getConfiguration().get(SessionConfig.SUPPORTS_DATABASE_SCOPED_TABLET));
      this.timeFactor = RpcUtils.getTimeFactor(openResp);
      if (Session.protocolVersion.getValue() != openResp.getServerProtocolVersion().getValue()) {
        logger.warn(
            SessionMessages.LOG_PROTOCOL_DIFFER_CLIENT_VERSION_ARG_BUT_SERVER_VERSION_ARG_9C8EC583,
            Session.protocolVersion.getValue(),
            openResp.getServerProtocolVersion().getValue());
        // less than 0.10
        if (openResp.getServerProtocolVersion().getValue() == 0) {
          throw new TException(
              String.format(
                  SessionMessages
                      .EXCEPTION_PROTOCOL_NOT_SUPPORTED_CLIENT_VERSION_ARG_BUT_SERVER_VERSION_ARG_53F892DC,
                  Session.protocolVersion.getValue(),
                  openResp.getServerProtocolVersion().getValue()));
        }
      }

      sessionId = openResp.getSessionId();
      statementId = client.requestStatementId(sessionId);

    } catch (StatementExecutionException e) {
      transport.close();
      throw e;
    } catch (Exception e) {
      transport.close();
      throw new IoTDBConnectionException(e);
    }
  }

  @SuppressWarnings({"squid:S1751"}) // Loops with at most one iteration should be refactored
  private void initClusterConn() throws IoTDBConnectionException {
    for (TEndPoint tEndPoint : endPointList) {
      try {
        endPoint = tEndPoint;
        session.defaultEndPoint = tEndPoint;
        init(
            tEndPoint,
            session.useSSL,
            session.trustStore,
            session.trustStorePwd,
            session.keyStore,
            session.keyStorePwd,
            session.sslProtocol);
      } catch (IoTDBConnectionException e) {
        if (!reconnect()) {
          logger.error(SessionMessages.CLUSTER_NO_NODES);
          throw new IoTDBConnectionException(logForReconnectionFailure());
        }
      } catch (StatementExecutionException e) {
        throw new IoTDBConnectionException(e.getMessage());
      }
      break;
    }
  }

  public synchronized void close() throws IoTDBConnectionException {
    if (!closed) {
      closed = true;
      closeSession();
    }
  }

  private void closeSession() throws IoTDBConnectionException {
    if (transport == null || !transport.isOpen()) {
      return;
    }

    TSCloseSessionReq req = new TSCloseSessionReq(sessionId);
    try {
      client.closeSession(req);
    } catch (TException e) {
      throw new IoTDBConnectionException(SessionMessages.CLOSE_SESSION_ERROR, e);
    } finally {
      transport.close();
    }
  }

  protected IClientRPCService.Iface getClient() {
    return client;
  }

  protected boolean setTransportTimeout(final int timeoutInMs) {
    if (!(transport instanceof TimeoutChangeableTransport)) {
      return false;
    }

    try {
      ((TimeoutChangeableTransport) transport).setTimeout(timeoutInMs);
      return true;
    } catch (final RuntimeException ignored) {
      return false;
    }
  }

  boolean isClosed() {
    return closed;
  }

  private boolean isClosing() {
    return closed
        || (ownerState != null ? ownerState.isClosing() : session != null && session.isClosing());
  }

  protected void forceCloseTransport() {
    closed = true;
    TTransport current = transport;
    if (current == null) {
      return;
    }

    try {
      current.close();
    } catch (final RuntimeException ignored) {
      // Best effort. The caller must still finish updating its lifecycle state.
    }
  }

  protected void setTimeZone(String zoneId)
      throws StatementExecutionException, IoTDBConnectionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  TSSetTimeZoneReq req = new TSSetTimeZoneReq(sessionId, zoneId);
                  return client.setTimeZone(req);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
    setTimeZoneOfSession(zoneId);
  }

  protected void setTimeZoneOfSession(String zoneId) {
    this.zoneId = ZoneId.of(zoneId);
  }

  protected String getTimeZone() {
    if (zoneId == null) {
      zoneId = ZoneId.systemDefault();
    }
    return zoneId.toString();
  }

  protected void setStorageGroup(String storageGroup)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(() -> client.setStorageGroup(sessionId, storageGroup))
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected void deleteStorageGroups(List<String> storageGroups)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(() -> client.deleteStorageGroups(sessionId, storageGroups))
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected void createTimeseries(TSCreateTimeseriesReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.createTimeseries(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected void createAlignedTimeseries(TSCreateAlignedTimeseriesReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.createAlignedTimeseries(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected void createMultiTimeseries(TSCreateMultiTimeseriesReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.createMultiTimeseries(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected void createMultiTimeseries(
      TSCreateMultiTimeseriesReq request, List<Boolean> isAlignedList)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.createMultiTimeseriesWithAlignment(request, isAlignedList);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected boolean checkTimeseriesExists(String path, long timeout)
      throws IoTDBConnectionException, StatementExecutionException {
    SessionDataSet dataSet = null;
    try {
      try {
        dataSet = executeQueryStatement(String.format("SHOW TIMESERIES %s", path), timeout);
      } catch (RedirectException e) {
        throw new StatementExecutionException(SessionMessages.REDIRECT_QUERY_ERROR, e);
      }
      return dataSet.hasNext();
    } finally {
      if (dataSet != null) {
        dataSet.closeOperationHandle();
      }
    }
  }

  // Cached connections may predate a time zone change. Both the server and the resulting
  // SessionDataSet use the zone of the connection that executes the query.
  private void syncSessionTimeZone() throws IoTDBConnectionException, StatementExecutionException {
    ZoneId targetZone = session.zoneId;
    if (targetZone != null && !targetZone.equals(zoneId)) {
      setTimeZone(targetZone.getId());
    }
  }

  protected SessionDataSet executeQueryStatement(String sql, long timeout)
      throws StatementExecutionException, IoTDBConnectionException, RedirectException {
    syncSessionTimeZone();
    TSExecuteStatementReq execReq = new TSExecuteStatementReq(sessionId, sql, statementId);
    execReq.setFetchSize(session.fetchSize);
    execReq.setTimeout(timeout);

    RetryResult<TSExecuteStatementResp> result =
        callWithRetryAndReconnect(
            () -> {
              execReq.setEnableRedirectQuery(isEnableRedirect());
              execReq.setSessionId(sessionId);
              execReq.setStatementId(statementId);
              return client.executeQueryStatementV2(execReq);
            },
            TSExecuteStatementResp::getStatus);
    TSExecuteStatementResp execResp = result.getResult();
    if (result.getRetryAttempts() == 0) {
      RpcUtils.verifySuccessWithRedirection(execResp.getStatus());
    } else {
      RpcUtils.verifySuccess(execResp.getStatus());
    }

    // TZ() of the query overrides the session time zone when rendering timestamp columns
    ZoneId resultTimeZone =
        execResp.isSetTimeZoneInSql() ? ZoneId.of(execResp.getTimeZoneInSql()) : zoneId;

    return new SessionDataSet(
        sql,
        execResp.getColumns(),
        execResp.getDataTypeList(),
        execResp.columnNameIndexMap,
        execResp.getQueryId(),
        statementId,
        client,
        sessionId,
        execResp.queryResult,
        execResp.isIgnoreTimeStamp(),
        timeout,
        execResp.moreData,
        session.fetchSize,
        resultTimeZone,
        timeFactor,
        execResp.isSetTableModel() && execResp.isTableModel(),
        execResp.getColumnIndex2TsBlockColumnIndexList(),
        execResp.isSetOffset(),
        execResp.offset,
        execResp.totalLength);
  }

  protected void executeNonQueryStatement(String sql)
      throws IoTDBConnectionException, StatementExecutionException {
    syncSessionTimeZone();
    TSExecuteStatementReq request = new TSExecuteStatementReq(sessionId, sql, statementId);
    callWithRetryAndVerify(() -> executeNonQueryStatementInternal(request));
  }

  private TSStatus executeNonQueryStatementInternal(TSExecuteStatementReq request)
      throws TException {
    request.setSessionId(sessionId);
    request.setStatementId(statementId);
    TSExecuteStatementResp resp = client.executeUpdateStatementV2(request);
    if (resp.isSetDatabase()) {
      String dbName = resp.getDatabase();
      session.changeDatabase(dbName);
      this.database = dbName;
    }
    if (resp.isSetTableModel()) {
      String sqlDialect = resp.tableModel ? TABLE : TREE;
      if (!sqlDialect.equalsIgnoreCase(this.sqlDialect)) {
        session.changeSqlDialect(sqlDialect);
        this.sqlDialect = sqlDialect;
      }
    }
    return resp.status;
  }

  protected SessionDataSet executeRawDataQuery(
      List<String> paths, long startTime, long endTime, long timeOut)
      throws StatementExecutionException, IoTDBConnectionException, RedirectException {
    syncSessionTimeZone();
    TSRawDataQueryReq execReq =
        new TSRawDataQueryReq(sessionId, paths, startTime, endTime, statementId);
    execReq.setFetchSize(session.fetchSize);
    execReq.setTimeout(timeOut);

    RetryResult<TSExecuteStatementResp> result =
        callWithRetryAndReconnect(
            () -> {
              execReq.setEnableRedirectQuery(isEnableRedirect());
              execReq.setSessionId(sessionId);
              execReq.setStatementId(statementId);
              return client.executeRawDataQueryV2(execReq);
            },
            TSExecuteStatementResp::getStatus);

    TSExecuteStatementResp execResp = result.getResult();
    if (result.getRetryAttempts() == 0) {
      RpcUtils.verifySuccessWithRedirection(execResp.getStatus());
    } else {
      RpcUtils.verifySuccess(execResp.getStatus());
    }

    return new SessionDataSet(
        "",
        execResp.getColumns(),
        execResp.getDataTypeList(),
        execResp.columnNameIndexMap,
        execResp.getQueryId(),
        statementId,
        client,
        sessionId,
        execResp.queryResult,
        execResp.isIgnoreTimeStamp(),
        execResp.moreData,
        zoneId,
        timeFactor,
        execResp.isSetTableModel() && execResp.isTableModel(),
        execResp.getColumnIndex2TsBlockColumnIndexList(),
        execResp.isSetOffset(),
        execResp.offset,
        execResp.totalLength);
  }

  protected SessionDataSet executeLastDataQueryForOnePrefixPath(final List<String> prefixes)
      throws StatementExecutionException, IoTDBConnectionException, RedirectException {
    syncSessionTimeZone();
    TSFastLastDataQueryForOnePrefixPathReq req =
        new TSFastLastDataQueryForOnePrefixPathReq(sessionId, prefixes, statementId);
    req.setFetchSize(session.fetchSize);

    RetryResult<TSExecuteStatementResp> result =
        callWithReconnect(
            () -> {
              req.setEnableRedirectQuery(isEnableRedirect());
              req.setSessionId(sessionId);
              req.setStatementId(statementId);
              return client.executeFastLastDataQueryForOnePrefixPath(req);
            });
    final TSExecuteStatementResp tsExecuteStatementResp = result.getResult();

    if (result.getRetryAttempts() == 0) {
      RpcUtils.verifySuccessWithRedirection(tsExecuteStatementResp.getStatus());
    } else {
      RpcUtils.verifySuccess(tsExecuteStatementResp.getStatus());
    }

    return new SessionDataSet(
        "",
        tsExecuteStatementResp.getColumns(),
        tsExecuteStatementResp.getDataTypeList(),
        tsExecuteStatementResp.columnNameIndexMap,
        tsExecuteStatementResp.getQueryId(),
        statementId,
        client,
        sessionId,
        tsExecuteStatementResp.queryResult,
        tsExecuteStatementResp.isIgnoreTimeStamp(),
        tsExecuteStatementResp.moreData,
        zoneId,
        timeFactor,
        false,
        tsExecuteStatementResp.getColumnIndex2TsBlockColumnIndexList(),
        tsExecuteStatementResp.isSetOffset(),
        tsExecuteStatementResp.offset,
        tsExecuteStatementResp.totalLength);
  }

  protected Pair<SessionDataSet, TEndPoint> executeLastDataQueryForOneDevice(
      String db, String device, List<String> sensors, boolean isLegalPathNodes, long timeOut)
      throws StatementExecutionException, IoTDBConnectionException {
    syncSessionTimeZone();
    TSFastLastDataQueryForOneDeviceReq req =
        new TSFastLastDataQueryForOneDeviceReq(sessionId, db, device, sensors, statementId);
    req.setFetchSize(session.fetchSize);
    req.setLegalPathNodes(isLegalPathNodes);
    req.setTimeout(timeOut);
    TEndPoint redirectedEndPoint = null;

    RetryResult<TSExecuteStatementResp> result =
        callWithRetryAndReconnect(
            () -> {
              req.setEnableRedirectQuery(isEnableRedirect());
              req.setSessionId(sessionId);
              req.setStatementId(statementId);
              return client.executeFastLastDataQueryForOneDeviceV2(req);
            },
            TSExecuteStatementResp::getStatus);

    TSExecuteStatementResp tsExecuteStatementResp = result.getResult();
    if (result.getRetryAttempts() == 0) {
      try {
        RpcUtils.verifySuccessWithRedirection(tsExecuteStatementResp.getStatus());
      } catch (RedirectException e) {
        redirectedEndPoint = e.getEndPoint();
      }
    } else {
      RpcUtils.verifySuccess(tsExecuteStatementResp.getStatus());
    }

    return new Pair<>(
        new SessionDataSet(
            "",
            tsExecuteStatementResp.getColumns(),
            tsExecuteStatementResp.getDataTypeList(),
            tsExecuteStatementResp.columnNameIndexMap,
            tsExecuteStatementResp.getQueryId(),
            statementId,
            client,
            sessionId,
            tsExecuteStatementResp.queryResult,
            tsExecuteStatementResp.isIgnoreTimeStamp(),
            tsExecuteStatementResp.moreData,
            zoneId,
            timeFactor,
            tsExecuteStatementResp.isSetTableModel() && tsExecuteStatementResp.isTableModel(),
            tsExecuteStatementResp.getColumnIndex2TsBlockColumnIndexList(),
            tsExecuteStatementResp.isSetOffset(),
            tsExecuteStatementResp.offset,
            tsExecuteStatementResp.totalLength),
        redirectedEndPoint);
  }

  protected SessionDataSet executeLastDataQuery(List<String> paths, long time, long timeOut)
      throws StatementExecutionException, IoTDBConnectionException, RedirectException {
    syncSessionTimeZone();
    TSLastDataQueryReq tsLastDataQueryReq =
        new TSLastDataQueryReq(sessionId, paths, time, statementId);
    tsLastDataQueryReq.setFetchSize(session.fetchSize);
    tsLastDataQueryReq.setTimeout(timeOut);

    RetryResult<TSExecuteStatementResp> result =
        callWithRetryAndReconnect(
            () -> {
              tsLastDataQueryReq.setEnableRedirectQuery(isEnableRedirect());
              tsLastDataQueryReq.setSessionId(sessionId);
              tsLastDataQueryReq.setStatementId(statementId);
              return client.executeLastDataQueryV2(tsLastDataQueryReq);
            },
            TSExecuteStatementResp::getStatus);
    final TSExecuteStatementResp tsExecuteStatementResp = result.getResult();

    if (result.getRetryAttempts() == 0) {
      RpcUtils.verifySuccessWithRedirection(tsExecuteStatementResp.getStatus());
    } else {
      RpcUtils.verifySuccess(tsExecuteStatementResp.getStatus());
    }

    return new SessionDataSet(
        "",
        tsExecuteStatementResp.getColumns(),
        tsExecuteStatementResp.getDataTypeList(),
        tsExecuteStatementResp.columnNameIndexMap,
        tsExecuteStatementResp.getQueryId(),
        statementId,
        client,
        sessionId,
        tsExecuteStatementResp.queryResult,
        tsExecuteStatementResp.isIgnoreTimeStamp(),
        tsExecuteStatementResp.moreData,
        zoneId,
        timeFactor,
        tsExecuteStatementResp.isSetTableModel() && tsExecuteStatementResp.isTableModel(),
        tsExecuteStatementResp.getColumnIndex2TsBlockColumnIndexList(),
        tsExecuteStatementResp.isSetOffset(),
        tsExecuteStatementResp.offset,
        tsExecuteStatementResp.totalLength);
  }

  protected SessionDataSet executeAggregationQuery(
      List<String> paths, List<TAggregationType> aggregations)
      throws StatementExecutionException, IoTDBConnectionException, RedirectException {
    TSAggregationQueryReq req = createAggregationQueryReq(paths, aggregations);
    return executeAggregationQuery(req);
  }

  protected SessionDataSet executeAggregationQuery(
      List<String> paths, List<TAggregationType> aggregations, long startTime, long endTime)
      throws StatementExecutionException, IoTDBConnectionException, RedirectException {
    TSAggregationQueryReq req = createAggregationQueryReq(paths, aggregations);
    req.setStartTime(startTime);
    req.setEndTime(endTime);
    return executeAggregationQuery(req);
  }

  protected SessionDataSet executeAggregationQuery(
      List<String> paths,
      List<TAggregationType> aggregations,
      long startTime,
      long endTime,
      long interval)
      throws StatementExecutionException, IoTDBConnectionException, RedirectException {
    TSAggregationQueryReq req = createAggregationQueryReq(paths, aggregations);
    req.setStartTime(startTime);
    req.setEndTime(endTime);
    req.setInterval(interval);
    return executeAggregationQuery(req);
  }

  protected SessionDataSet executeAggregationQuery(
      List<String> paths,
      List<TAggregationType> aggregations,
      long startTime,
      long endTime,
      long interval,
      long slidingStep)
      throws StatementExecutionException, IoTDBConnectionException, RedirectException {
    TSAggregationQueryReq req = createAggregationQueryReq(paths, aggregations);
    req.setStartTime(startTime);
    req.setEndTime(endTime);
    req.setInterval(interval);
    req.setSlidingStep(slidingStep);
    return executeAggregationQuery(req);
  }

  private SessionDataSet executeAggregationQuery(TSAggregationQueryReq tsAggregationQueryReq)
      throws StatementExecutionException, IoTDBConnectionException, RedirectException {
    syncSessionTimeZone();
    RetryResult<TSExecuteStatementResp> result =
        callWithRetryAndReconnect(
            () -> {
              tsAggregationQueryReq.setSessionId(sessionId);
              tsAggregationQueryReq.setStatementId(statementId);
              return client.executeAggregationQueryV2(tsAggregationQueryReq);
            },
            TSExecuteStatementResp::getStatus);

    TSExecuteStatementResp tsExecuteStatementResp = result.getResult();
    if (result.getRetryAttempts() == 0) {
      RpcUtils.verifySuccessWithRedirection(tsExecuteStatementResp.getStatus());
    } else {
      RpcUtils.verifySuccess(tsExecuteStatementResp.getStatus());
    }

    return new SessionDataSet(
        "",
        tsExecuteStatementResp.getColumns(),
        tsExecuteStatementResp.getDataTypeList(),
        tsExecuteStatementResp.columnNameIndexMap,
        tsExecuteStatementResp.getQueryId(),
        statementId,
        client,
        sessionId,
        tsExecuteStatementResp.queryResult,
        tsExecuteStatementResp.isIgnoreTimeStamp(),
        tsExecuteStatementResp.moreData,
        zoneId,
        timeFactor,
        tsExecuteStatementResp.isSetTableModel() && tsExecuteStatementResp.isTableModel(),
        tsExecuteStatementResp.getColumnIndex2TsBlockColumnIndexList(),
        tsExecuteStatementResp.isSetOffset(),
        tsExecuteStatementResp.offset,
        tsExecuteStatementResp.totalLength);
  }

  private TSAggregationQueryReq createAggregationQueryReq(
      List<String> paths, List<TAggregationType> aggregations) {
    TSAggregationQueryReq req =
        new TSAggregationQueryReq(sessionId, statementId, paths, aggregations);
    req.setFetchSize(session.getFetchSize());
    req.setTimeout(session.getQueryTimeout());
    return req;
  }

  protected void insertRecord(TSInsertRecordReq request)
      throws IoTDBConnectionException, StatementExecutionException, RedirectException {
    callWithRetryAndVerifyWithRedirection(() -> insertRecordInternal(request));
  }

  private TSStatus insertRecordInternal(TSInsertRecordReq request) throws TException {
    request.setSessionId(sessionId);
    return client.insertRecord(request);
  }

  protected void insertRecord(TSInsertStringRecordReq request)
      throws IoTDBConnectionException, StatementExecutionException, RedirectException {
    callWithRetryAndVerifyWithRedirection(() -> insertRecordInternal(request));
  }

  private TSStatus insertRecordInternal(TSInsertStringRecordReq request) throws TException {
    request.setSessionId(sessionId);
    return client.insertStringRecord(request);
  }

  protected void insertRecords(TSInsertRecordsReq request)
      throws IoTDBConnectionException, StatementExecutionException, RedirectException {
    callWithRetryAndVerifyWithRedirectionForMultipleDevices(
        () -> insertRecordsInternal(request), request::getPrefixPaths);
  }

  private TSStatus insertRecordsInternal(TSInsertRecordsReq request) throws TException {
    request.setSessionId(sessionId);
    return client.insertRecords(request);
  }

  protected void insertRecords(TSInsertStringRecordsReq request)
      throws IoTDBConnectionException, StatementExecutionException, RedirectException {
    callWithRetryAndVerifyWithRedirectionForMultipleDevices(
        () -> insertRecordsInternal(request), request::getPrefixPaths);
  }

  private TSStatus insertRecordsInternal(TSInsertStringRecordsReq request) throws TException {
    request.setSessionId(sessionId);
    return client.insertStringRecords(request);
  }

  protected void insertRecordsOfOneDevice(TSInsertRecordsOfOneDeviceReq request)
      throws IoTDBConnectionException, StatementExecutionException, RedirectException {
    callWithRetryAndVerifyWithRedirection(() -> insertRecordsOfOneDeviceInternal(request));
  }

  private TSStatus insertRecordsOfOneDeviceInternal(TSInsertRecordsOfOneDeviceReq request)
      throws TException {
    request.setSessionId(sessionId);
    return client.insertRecordsOfOneDevice(request);
  }

  protected void insertStringRecordsOfOneDevice(TSInsertStringRecordsOfOneDeviceReq request)
      throws IoTDBConnectionException, StatementExecutionException, RedirectException {
    callWithRetryAndVerifyWithRedirection(() -> insertStringRecordsOfOneDeviceInternal(request));
  }

  private TSStatus insertStringRecordsOfOneDeviceInternal(
      TSInsertStringRecordsOfOneDeviceReq request) throws TException {
    request.setSessionId(sessionId);
    return client.insertStringRecordsOfOneDevice(request);
  }

  private void callWithRetryAndVerifyWithRedirectionForMultipleDevices(
      TFunction<TSStatus> function, Supplier<List<String>> pathSupplier)
      throws StatementExecutionException, RedirectException, IoTDBConnectionException {
    RetryResult<TSStatus> result = callWithRetry(function);

    TSStatus status = result.getResult();
    if (status != null) {
      if (result.getRetryAttempts() == 0) {
        RpcUtils.verifySuccessWithRedirectionForMultiDevices(status, pathSupplier.get());
      } else {
        RpcUtils.verifySuccess(status);
      }
    } else if (result.getException() != null) {
      throw new IoTDBConnectionException(result.getException());
    } else {
      throw new IoTDBConnectionException(logForReconnectionFailure());
    }
  }

  private void callWithRetryAndVerifyWithRedirection(TFunction<TSStatus> function)
      throws StatementExecutionException, RedirectException, IoTDBConnectionException {
    RetryResult<TSStatus> result = callWithRetry(function);

    TSStatus status = result.getResult();
    if (status != null) {
      if (result.getRetryAttempts() == 0) {
        RpcUtils.verifySuccessWithRedirection(status);
      } else {
        RpcUtils.verifySuccess(status);
      }
    } else if (result.getException() != null) {
      throw new IoTDBConnectionException(result.getException());
    } else {
      throw new IoTDBConnectionException(logForReconnectionFailure());
    }
  }

  protected void insertTablet(TSInsertTabletReq request)
      throws IoTDBConnectionException, StatementExecutionException, RedirectException {
    callWithRetryAndVerifyWithRedirection(() -> insertTabletInternal(request));
  }

  private TSStatus insertTabletInternal(TSInsertTabletReq request) throws TException {
    if (request.isSetDatabase() && !supportsDatabaseScopedTablet) {
      return new TSStatus(TSStatusCode.UNSUPPORTED_OPERATION.getStatusCode())
          .setMessage(
              SessionMessages
                  .EXCEPTION_SERVER_DOES_NOT_SUPPORT_DATABASE_SCOPED_TABLET_INSERTION_01CFFAF8);
    }
    request.setSessionId(sessionId);
    return client.insertTablet(request);
  }

  protected void insertTablets(TSInsertTabletsReq request)
      throws IoTDBConnectionException, StatementExecutionException, RedirectException {
    callWithRetryAndVerifyWithRedirectionForMultipleDevices(
        () -> insertTabletsInternal(request), request::getPrefixPaths);
  }

  private TSStatus insertTabletsInternal(TSInsertTabletsReq request) throws TException {
    request.setSessionId(sessionId);
    return client.insertTablets(request);
  }

  protected void deleteTimeseries(List<String> paths)
      throws IoTDBConnectionException, StatementExecutionException {
    if (paths.isEmpty()) {
      return;
    }
    callWithRetryAndVerify(() -> client.deleteTimeseries(sessionId, paths));
  }

  public void deleteData(TSDeleteDataReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    callWithRetryAndVerify(() -> deleteDataInternal(request));
  }

  private void callWithRetryAndVerify(TFunction<TSStatus> rpc)
      throws IoTDBConnectionException, StatementExecutionException {
    RetryResult<TSStatus> result = callWithRetry(rpc);
    if (result.getResult() != null) {
      RpcUtils.verifySuccess(result.getResult());
    } else if (result.getException() != null) {
      throw new IoTDBConnectionException(result.getException());
    } else {
      throw new IoTDBConnectionException(logForReconnectionFailure());
    }
  }

  private RetryResult<TSStatus> callWithRetry(TFunction<TSStatus> rpc) {
    TException lastTException = null;
    TSStatus status = null;
    int i;
    for (i = 0; i <= maxRetryCount; i++) {
      if (isClosing()) {
        status = null;
        lastTException = new TException(SessionMessages.SESSION_NOT_OPEN);
        break;
      }
      if (i > 0) {
        // re-init the TException and TSStatus
        lastTException = null;
        status = null;
        // not first time, we need to sleep and then reconnect
        try {
          TimeUnit.MILLISECONDS.sleep(retryIntervalInMs);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          logger.warn(
              SessionMessages.THREAD_INTERRUPTED_DURING_RETRY,
              Thread.currentThread().getName(),
              i,
              retryIntervalInMs);
          break;
        }
        if (!reconnect()) {
          // reconnect failed, just continue to make another retry.
          continue;
        }
      }
      try {
        status = rpc.run();
        // need retry
        if (status.isSetNeedRetry() && status.isNeedRetry()) {
          continue;
        }
        break;
      } catch (TException e) {
        // all network exception need retry until reaching maxRetryCount
        lastTException = e;
      }
      if (isClosing()) {
        status = null;
        lastTException = new TException(SessionMessages.SESSION_NOT_OPEN);
        break;
      }
    }

    return new RetryResult<>(status, lastTException, i);
  }

  private RetryResult<TSStatus> callWithRetryAndReconnect(TFunction<TSStatus> rpc)
      throws IoTDBConnectionException {
    return callWithRetryAndReconnect(
        rpc,
        status -> status.isSetNeedRetry() && status.isNeedRetry(),
        status -> status.getCode() == TSStatusCode.PLAN_FAILED_NETWORK_PARTITION.getStatusCode());
  }

  private <T> RetryResult<T> callWithRetryAndReconnect(
      TFunction<T> rpc, Function<T, TSStatus> statusGetter) throws IoTDBConnectionException {
    return callWithRetryAndReconnect(
        rpc,
        t -> {
          final TSStatus status = statusGetter.apply(t);
          return status.isSetNeedRetry() && status.isNeedRetry();
        },
        t ->
            statusGetter.apply(t).getCode()
                == TSStatusCode.PLAN_FAILED_NETWORK_PARTITION.getStatusCode());
  }

  /**
   * reconnect if the remote datanode is unreachable retry if the status is set to needRetry
   *
   * @throws IoTDBConnectionException if no attempt produced a result, i.e. the last attempt failed
   *     with a TException. The TException is the cause.
   */
  private <T> RetryResult<T> callWithRetryAndReconnect(
      TFunction<T> rpc, Predicate<T> shouldRetry, Predicate<T> forceReconnect)
      throws IoTDBConnectionException {
    TException lastTException = null;
    T result = null;
    int retryAttempt;
    int maxRetryCountRead = 10;
    for (retryAttempt = 0; retryAttempt <= maxRetryCountRead; retryAttempt++) {
      if (isClosing()) {
        throw new IoTDBConnectionException(SessionMessages.SESSION_NOT_OPEN);
      }
      // 1. try to execute the rpc
      try {
        result = rpc.run();
        lastTException = null;
      } catch (TException e) {
        result = null;
        lastTException = e;
      }

      if (isClosing()) {
        throw new IoTDBConnectionException(SessionMessages.SESSION_NOT_OPEN);
      }

      // success, return immediately
      if (result != null && !shouldRetry.test(result)) {
        return new RetryResult<>(result, null, retryAttempt);
      }

      logger.debug(
          SessionMessages.LOG_RETRY_ATTEMPT_ARG_RESULT_ARG_EXCEPTION_ARG_20E5D9DA,
          retryAttempt,
          result,
          lastTException);
      // prepare for the next retry
      if (lastTException != null
          || !availableNodes.get().contains(this.endPoint)
          || (result != null && forceReconnect.test(result))) {
        // 1. the current datanode is unreachable (TException)
        // 2. the current datanode is partitioned with other nodes (not in availableNodes)
        // 3. asymmetric network partition
        logger.debug(SessionMessages.RETRY_RECONNECTING, retryAttempt);
        if (!reconnect() && isClosing()) {
          throw new IoTDBConnectionException(SessionMessages.SESSION_NOT_OPEN);
        }
      }
      try {
        TimeUnit.MILLISECONDS.sleep(retryIntervalInMs);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        logger.warn(
            SessionMessages.THREAD_INTERRUPTED_DURING_RETRY,
            Thread.currentThread().getName(),
            retryAttempt,
            retryIntervalInMs);
        break;
      }
    }

    if (result == null) {
      // all attempts failed with a TException, callers must not see a null result
      throw new IoTDBConnectionException(lastTException);
    }
    return new RetryResult<>(result, lastTException, retryAttempt);
  }

  private TSStatus deleteDataInternal(TSDeleteDataReq request) throws TException {
    request.setSessionId(sessionId);
    return client.deleteData(request);
  }

  protected void testInsert(TSTestInsertReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    RetryResult<TSTestInsertResp> result =
        callWithRetryAndReconnect(
            () -> {
              request.setSessionId(sessionId);
              try {
                return client.testInsert(request);
              } catch (TApplicationException e) {
                if (e.getType() != TApplicationException.UNKNOWN_METHOD) {
                  throw e;
                }
                return new TSTestInsertResp(
                    new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())
                        .setMessage(
                            SessionMessages
                                .MESSAGE_SERVER_DOES_NOT_SUPPORT_STAGED_TEST_INSERTION_0127CF25),
                    0);
              }
            },
            TSTestInsertResp::getStatus);
    if (result.getException() != null) {
      throw new IoTDBConnectionException(result.getException());
    }
    TSTestInsertResp response = result.getResult();
    RpcUtils.verifySuccess(response.getStatus());
    if (response.getCompletedStage() != request.getStage()) {
      throw new StatementExecutionException(
          SessionMessages
              .EXCEPTION_SERVER_DID_NOT_ACKNOWLEDGE_THE_REQUESTED_TEST_INSERTION_STAGE_41067D1C);
    }
  }

  protected void testInsertRecord(TSInsertStringRecordReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.testInsertStringRecord(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected void testInsertRecord(TSInsertRecordReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.testInsertRecord(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  public void testInsertRecords(TSInsertStringRecordsReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.testInsertStringRecords(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  public void testInsertRecords(TSInsertRecordsReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.testInsertRecords(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected void testInsertTablet(TSInsertTabletReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.testInsertTablet(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected void testInsertTablets(TSInsertTabletsReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.testInsertTablets(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  private boolean reconnect() {
    TEndPoint target = reopenTransport();
    if (target == null) {
      return false;
    }
    // Once registered, the transport belongs to the session's close snapshot.
    return session.registerReconnectedConnection(this, target) && !isClosing();
  }

  // Graceful close must see a complete handshake (client, sessionId and transport). Force-close
  // deliberately bypasses this monitor so it can interrupt a blocked network operation.
  private synchronized TEndPoint reopenTransport() {
    if (transport == null || isClosing()) {
      return null;
    }
    SecureRandom random = new SecureRandom();
    for (int i = 0; i < SessionConfig.RETRY_NUM && !isClosing(); i++) {
      transport.close();
      List<TEndPoint> discoveredNodes = availableNodes.get();
      endPointList = reconnectCandidates(discoveredNodes, random);
      for (TEndPoint candidate : endPointList) {
        if (isClosing()) {
          return null;
        }
        try {
          init(
              candidate,
              session.useSSL,
              session.trustStore,
              session.trustStorePwd,
              session.keyStore,
              session.keyStorePwd,
              session.sslProtocol);
          endPoint = candidate;
          if (!discoveredNodes.contains(candidate) && availableNodes instanceof INodeSupplier) {
            ((INodeSupplier) availableNodes).requestRefresh();
          }
          return candidate;
        } catch (IoTDBConnectionException e) {
          logger.warn(SessionMessages.NODE_DOWN_TRY_NEXT, candidate);
        } catch (StatementExecutionException e) {
          logger.warn(SessionMessages.LOGIN_FAILED, e.getMessage());
          break;
        }
      }
    }
    return null;
  }

  private List<TEndPoint> reconnectCandidates(
      List<TEndPoint> discoveredNodes, SecureRandom random) {
    List<TEndPoint> candidates = new ArrayList<>(discoveredNodes);
    if (!candidates.isEmpty()) {
      Collections.rotate(candidates, -random.nextInt(candidates.size()));
    }
    if (availableNodes instanceof INodeSupplier) {
      List<TEndPoint> seeds = new ArrayList<>(((INodeSupplier) availableNodes).getSeedNodes());
      if (!seeds.isEmpty()) {
        Collections.rotate(seeds, -random.nextInt(seeds.size()));
      }
      candidates.addAll(seeds);
    }
    // Try every discovered endpoint before falling back to seeds, once per endpoint per round.
    return new ArrayList<>(new LinkedHashSet<>(candidates));
  }

  protected void createSchemaTemplate(TSCreateSchemaTemplateReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.createSchemaTemplate(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected void appendSchemaTemplate(TSAppendSchemaTemplateReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.appendSchemaTemplate(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected void pruneSchemaTemplate(TSPruneSchemaTemplateReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.pruneSchemaTemplate(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected TSQueryTemplateResp querySchemaTemplate(TSQueryTemplateReq req)
      throws StatementExecutionException, IoTDBConnectionException {
    final TSQueryTemplateResp execResp =
        callWithRetryAndReconnect(
                () -> {
                  req.setSessionId(sessionId);
                  return client.querySchemaTemplate(req);
                },
                TSQueryTemplateResp::getStatus)
            .getResult();
    RpcUtils.verifySuccess(execResp.getStatus());
    return execResp;
  }

  protected void setSchemaTemplate(TSSetSchemaTemplateReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.setSchemaTemplate(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected void unsetSchemaTemplate(TSUnsetSchemaTemplateReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.unsetSchemaTemplate(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected void dropSchemaTemplate(TSDropSchemaTemplateReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.dropSchemaTemplate(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected void createTimeseriesUsingSchemaTemplate(
      TCreateTimeseriesUsingSchemaTemplateReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    final TSStatus status =
        callWithRetryAndReconnect(
                () -> {
                  request.setSessionId(sessionId);
                  return client.createTimeseriesUsingSchemaTemplate(request);
                })
            .getResult();
    RpcUtils.verifySuccess(status);
  }

  protected TSBackupConfigurationResp getBackupConfiguration()
      throws IoTDBConnectionException, StatementExecutionException {
    final TSBackupConfigurationResp execResp =
        callWithRetryAndReconnect(
                () -> client.getBackupConfiguration(), TSBackupConfigurationResp::getStatus)
            .getResult();
    RpcUtils.verifySuccess(execResp.getStatus());
    return execResp;
  }

  private <T> RetryResult<T> callWithReconnect(TFunction<T> supplier)
      throws IoTDBConnectionException {
    if (isClosing()) {
      throw new IoTDBConnectionException(SessionMessages.SESSION_NOT_OPEN);
    }
    T ret;
    try {
      ret = supplier.run();
      return new RetryResult<>(ret, null, 0);
    } catch (TException e) {
      if (reconnect()) {
        try {
          ret = supplier.run();
          return new RetryResult<>(ret, null, 1);
        } catch (TException tException) {
          throw new IoTDBConnectionException(tException);
        }
      } else {
        throw new IoTDBConnectionException(logForReconnectionFailure());
      }
    }
  }

  public TSConnectionInfoResp fetchAllConnections() throws IoTDBConnectionException {
    return callWithRetryAndReconnect(
            () -> client.fetchAllConnectionsInfo(), resp -> false, resp -> false)
        .getResult();
  }

  public boolean isEnableRedirect() {
    Boolean enabled = enableRedirect;
    return enabled != null ? enabled : session != null && session.isEnableQueryRedirection();
  }

  public void setEnableRedirect(boolean enableRedirect) {
    this.enableRedirect = enableRedirect;
  }

  public TEndPoint getEndPoint() {
    return endPoint;
  }

  public void setEndPoint(TEndPoint endPoint) {
    this.endPoint = endPoint;
  }

  // error log for connection failure
  private String logForReconnectionFailure() {
    if (endPointList == null) {
      return MSG_RECONNECTION_FAIL;
    }
    List<String> urls = new ArrayList<>(endPointList.size());
    for (TEndPoint end : endPointList) {
      urls.add(UrlUtils.convertTEndPointIpv4AndIpv6Url(end));
    }
    return MSG_RECONNECTION_FAIL.concat(String.join(",", urls));
  }

  @Override
  public String toString() {
    return "SessionConnection{" + " endPoint=" + endPoint + "}";
  }

  private interface TFunction<T> {
    T run() throws TException;
  }

  private static class RetryResult<T> {
    private final T result;
    private final TException exception;
    private final int retryAttempts;

    public RetryResult(T result, TException exception, int retryAttempts) {
      Preconditions.checkArgument(result == null || exception == null);
      this.result = result;
      this.exception = exception;
      this.retryAttempts = retryAttempts;
    }

    public int getRetryAttempts() {
      return retryAttempts;
    }

    public TException getException() {
      return exception;
    }

    public T getResult() {
      return result;
    }
  }
}
