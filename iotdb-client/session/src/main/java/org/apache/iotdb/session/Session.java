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
import org.apache.iotdb.isession.ISession;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.isession.template.Template;
import org.apache.iotdb.isession.util.TableModelDatabaseUtils;
import org.apache.iotdb.isession.util.Version;
import org.apache.iotdb.rpc.BatchExecutionException;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.NoValidValueException;
import org.apache.iotdb.rpc.RedirectException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.UrlUtils;
import org.apache.iotdb.service.rpc.thrift.TCreateTimeseriesUsingSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSAppendSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSBackupConfigurationResp;
import org.apache.iotdb.service.rpc.thrift.TSConnectionInfoResp;
import org.apache.iotdb.service.rpc.thrift.TSCreateAlignedTimeseriesReq;
import org.apache.iotdb.service.rpc.thrift.TSCreateMultiTimeseriesReq;
import org.apache.iotdb.service.rpc.thrift.TSCreateSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSCreateTimeseriesReq;
import org.apache.iotdb.service.rpc.thrift.TSDeleteDataReq;
import org.apache.iotdb.service.rpc.thrift.TSDropSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertRecordReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertRecordsOfOneDeviceReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertRecordsReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertStringRecordReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertStringRecordsOfOneDeviceReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertStringRecordsReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertTabletReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertTabletsReq;
import org.apache.iotdb.service.rpc.thrift.TSProtocolVersion;
import org.apache.iotdb.service.rpc.thrift.TSPruneSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSQueryTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSQueryTemplateResp;
import org.apache.iotdb.service.rpc.thrift.TSSetSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSTestInsertReq;
import org.apache.iotdb.service.rpc.thrift.TSUnsetSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TestInsertStage;
import org.apache.iotdb.session.i18n.SessionMessages;
import org.apache.iotdb.session.rpccompress.TabletEncoder;
import org.apache.iotdb.session.template.MeasurementNode;
import org.apache.iotdb.session.template.TemplateQueryType;
import org.apache.iotdb.session.util.SessionUtils;
import org.apache.iotdb.session.util.ThreadUtils;

import org.apache.thrift.TException;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.IntToLongFunction;
import java.util.stream.Collectors;

@SuppressWarnings({"java:S107", "java:S1135"}) // need enough parameters, ignore todos
public class Session implements ISession {

  private static final Logger logger = LoggerFactory.getLogger(Session.class);
  protected static final TSProtocolVersion protocolVersion =
      TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3;
  public static final String MSG_UNSUPPORTED_DATA_TYPE =
      SessionMessages.EXCEPTION_UNSUPPORTED_DATA_TYPE_07BE17C0;
  public static final String MSG_DONOT_ENABLE_REDIRECT =
      SessionMessages
          .EXCEPTION_QUERY_DO_NOT_ENABLE_REDIRECT_PLEASE_CONFIRM_THE_SESSION_AND_SERVER_CONF_AE321ADB;
  private static final ThreadPoolExecutor OPERATION_EXECUTOR =
      new ThreadPoolExecutor(
          SessionConfig.DEFAULT_SESSION_EXECUTOR_THREAD_NUM,
          SessionConfig.DEFAULT_SESSION_EXECUTOR_THREAD_NUM,
          0,
          TimeUnit.MILLISECONDS,
          new LinkedBlockingQueue<>(SessionConfig.DEFAULT_SESSION_EXECUTOR_TASK_NUM),
          ThreadUtils.createThreadFactory("SessionExecutor", true));
  protected List<String> nodeUrls;
  private final List<String> initialNodeUrls;
  protected String username;
  protected String password;
  protected boolean useEncryptedPassword;
  protected int fetchSize;
  protected boolean useSSL;
  protected String trustStore;
  protected String trustStorePwd;
  protected String keyStore;
  protected String keyStorePwd;
  protected String sslProtocol;

  /**
   * Timeout of query can be set by users. A negative number means using the default configuration
   * of server. And value 0 will disable the function of query timeout.
   */
  private long queryTimeoutInMs = -1;

  protected boolean enableThriftRpcCompaction;
  protected boolean enableIoTDBRpcCompression = true;
  protected int tabletCompressionMinRowSize = 10;
  protected int connectionTimeoutInMs;
  protected volatile ZoneId zoneId;
  protected int thriftDefaultBufferSize;
  protected int thriftMaxFrameSize;
  protected int thriftMaxReusableBufferSize = Integer.MAX_VALUE;
  protected TEndPoint defaultEndPoint;
  protected volatile SessionConnection defaultSessionConnection;
  private boolean isClosed = true;

  private enum CloseMode {
    GRACEFUL,
    FORCE
  }

  // Each open session owns its close state. An in-flight handshake can outlive a close and reopen.
  static final class ConnectionState {
    private volatile CloseMode closeMode;
    private Map<SessionConnection, CountDownLatch> closingConnections = Collections.emptyMap();

    boolean isClosing() {
      return closeMode != null;
    }
  }

  private final Object connectionStateLock = new Object();
  private volatile ConnectionState connectionState = new ConnectionState();

  // this field only take effect in write request, nothing to do with any other type requests,
  // like query, load and so on.
  // if set to true, it means that we may redirect the write request to its corresponding leader
  // if set to false, it means that we will only send write request to first available DataNode(it
  // may be changed while current DataNode is not available, for example, we may retry to connect
  // to another available DataNode)
  // so even if enableRedirection is set to false, we may also send write request to another
  // datanode while encountering retriable errors in current DataNode
  protected volatile boolean enableRedirection;
  protected boolean enableRecordsAutoConvertTablet =
      SessionConfig.DEFAULT_RECORDS_AUTO_CONVERT_TABLET;
  private static final double CONVERT_THRESHOLD = 0.5;
  private static final double SAMPLE_PROPORTION = 0.05;
  private static final int MIN_RECORDS_SIZE = 40;
  private static final String UNSPECIFIED_DATABASE_KEY = "";

  @SuppressWarnings("squid:S3077") // Non-primitive fields should not be "volatile"
  protected volatile Map<String, TEndPoint> deviceIdToEndpoint;

  @SuppressWarnings("squid:S3077") // Non-primitive fields should not be "volatile"
  protected volatile Map<String, Map<IDeviceID, TEndPoint>> tableModelDeviceIdToEndpoint;

  @SuppressWarnings("squid:S3077") // Non-primitive fields should not be "volatile"
  protected volatile Map<TEndPoint, SessionConnection> endPointToSessionConnection;

  // used to update datanodeList periodically
  @SuppressWarnings("squid:S3077") // Non-primitive fields should not be "volatile"
  protected volatile ScheduledExecutorService executorService;

  protected INodeSupplier availableNodes;

  protected volatile boolean enableQueryRedirection;

  // The version number of the client which used for compatibility in the server
  protected Version version;

  // set to true, means that we will start a background thread to fetch all available (Status is
  // not Removing) datanodes in cluster, and these available nodes will be used in retrying stage
  protected boolean enableAutoFetch = true;

  // max retry count, if set to 0, means that we won't do any retry
  // we can use any available DataNodes(fetched in background thread if enableAutoFetch is true,
  // or nodeUrls user specified) to retry, even if enableRedirection is false
  protected int maxRetryCount = SessionConfig.MAX_RETRY_COUNT;

  protected long retryIntervalInMs = SessionConfig.RETRY_INTERVAL_IN_MS;

  protected volatile String sqlDialect = SessionConfig.SQL_DIALECT;

  // may be null
  protected volatile String database;

  protected volatile boolean enableAutoCreateSchema = true;

  private static final String VALUES_SIZE_SHOULD_BE_EQUAL =
      SessionMessages
          .EXCEPTION_TIMES_MEASUREMENTSLIST_AND_VALUESLIST_S_SIZE_SHOULD_BE_EQUAL_626B0CD6;

  private static final String SESSION_CANNOT_CONNECT =
      SessionMessages.EXCEPTION_SESSION_CAN_NOT_CONNECT_TO_ARG_226FBA66;

  private static final String ALL_VALUES_ARE_NULL =
      SessionMessages
          .EXCEPTION_ALL_VALUES_ARE_NULL_AND_THIS_SUBMISSION_IS_IGNORED_DEVICEID_IS_ARG_TIME_IS_ARG_MEASUREMENTS_IS_ARG_5524221C;

  private static final String ALL_VALUES_ARE_NULL_WITH_TIME =
      SessionMessages
          .EXCEPTION_ALL_VALUES_ARE_NULL_AND_THIS_SUBMISSION_IS_IGNORED_DEVICEID_IS_ARG_TIMES_ARE_ARG_MEASUREMENTS_ARE_ARG_12C45858;
  private static final String ALL_VALUES_ARE_NULL_MULTI_DEVICES =
      SessionMessages
          .EXCEPTION_ALL_VALUES_ARE_NULL_AND_THIS_SUBMISSION_IS_IGNORED_DEVICEIDS_ARE_ARG_TIMES_ARE_ARG_MEASUREMENTS_ARE_ARG_6A993BCB;
  private static final String ALL_INSERT_DATA_IS_NULL = SessionMessages.ALL_INSERT_DATA_IS_NULL;

  protected static final String TABLE = "table";
  protected static final String TREE = "tree";

  private CompressionType compressionType =
      TSFileDescriptor.getInstance().getConfig().getCompressor();
  public Map<TSDataType, TSEncoding> columnEncodersMap = Collections.emptyMap();

  public Session(String host, int rpcPort) {
    this(
        host,
        rpcPort,
        SessionConfig.DEFAULT_USER,
        SessionConfig.DEFAULT_PASSWORD,
        SessionConfig.DEFAULT_FETCH_SIZE,
        null,
        SessionConfig.DEFAULT_INITIAL_BUFFER_CAPACITY,
        SessionConfig.DEFAULT_MAX_FRAME_SIZE,
        SessionConfig.DEFAULT_REDIRECTION_MODE,
        SessionConfig.DEFAULT_VERSION);
  }

  public Session(String host, String rpcPort, String username, String password) {
    this(
        host,
        Integer.parseInt(rpcPort),
        username,
        password,
        SessionConfig.DEFAULT_FETCH_SIZE,
        null,
        SessionConfig.DEFAULT_INITIAL_BUFFER_CAPACITY,
        SessionConfig.DEFAULT_MAX_FRAME_SIZE,
        SessionConfig.DEFAULT_REDIRECTION_MODE,
        SessionConfig.DEFAULT_VERSION);
  }

  public Session(String host, int rpcPort, String username, String password) {
    this(
        host,
        rpcPort,
        username,
        password,
        SessionConfig.DEFAULT_FETCH_SIZE,
        null,
        SessionConfig.DEFAULT_INITIAL_BUFFER_CAPACITY,
        SessionConfig.DEFAULT_MAX_FRAME_SIZE,
        SessionConfig.DEFAULT_REDIRECTION_MODE,
        SessionConfig.DEFAULT_VERSION);
  }

  public Session(String host, int rpcPort, String username, String password, int fetchSize) {
    this(
        host,
        rpcPort,
        username,
        password,
        fetchSize,
        null,
        SessionConfig.DEFAULT_INITIAL_BUFFER_CAPACITY,
        SessionConfig.DEFAULT_MAX_FRAME_SIZE,
        SessionConfig.DEFAULT_REDIRECTION_MODE,
        SessionConfig.DEFAULT_VERSION);
  }

  public Session(
      String host,
      int rpcPort,
      String username,
      String password,
      int fetchSize,
      long queryTimeoutInMs) {
    this(
        host,
        rpcPort,
        username,
        password,
        fetchSize,
        null,
        SessionConfig.DEFAULT_INITIAL_BUFFER_CAPACITY,
        SessionConfig.DEFAULT_MAX_FRAME_SIZE,
        SessionConfig.DEFAULT_REDIRECTION_MODE,
        SessionConfig.DEFAULT_VERSION);
    this.queryTimeoutInMs = queryTimeoutInMs;
  }

  public Session(String host, int rpcPort, String username, String password, ZoneId zoneId) {
    this(
        host,
        rpcPort,
        username,
        password,
        SessionConfig.DEFAULT_FETCH_SIZE,
        zoneId,
        SessionConfig.DEFAULT_INITIAL_BUFFER_CAPACITY,
        SessionConfig.DEFAULT_MAX_FRAME_SIZE,
        SessionConfig.DEFAULT_REDIRECTION_MODE,
        SessionConfig.DEFAULT_VERSION);
  }

  public Session(
      String host, int rpcPort, String username, String password, boolean enableRedirection) {
    this(
        host,
        rpcPort,
        username,
        password,
        SessionConfig.DEFAULT_FETCH_SIZE,
        null,
        SessionConfig.DEFAULT_INITIAL_BUFFER_CAPACITY,
        SessionConfig.DEFAULT_MAX_FRAME_SIZE,
        enableRedirection,
        SessionConfig.DEFAULT_VERSION);
  }

  public Session(
      String host,
      int rpcPort,
      String username,
      String password,
      int fetchSize,
      ZoneId zoneId,
      boolean enableRedirection) {
    this(
        host,
        rpcPort,
        username,
        password,
        fetchSize,
        zoneId,
        SessionConfig.DEFAULT_INITIAL_BUFFER_CAPACITY,
        SessionConfig.DEFAULT_MAX_FRAME_SIZE,
        enableRedirection,
        SessionConfig.DEFAULT_VERSION);
  }

  @SuppressWarnings("squid:S107")
  public Session(
      String host,
      int rpcPort,
      String username,
      String password,
      int fetchSize,
      ZoneId zoneId,
      int thriftDefaultBufferSize,
      int thriftMaxFrameSize,
      boolean enableRedirection,
      Version version) {
    this.defaultEndPoint = new TEndPoint(host, rpcPort);
    this.initialNodeUrls =
        Collections.singletonList(UrlUtils.convertTEndPointIpv4AndIpv6Url(defaultEndPoint));
    this.username = username;
    this.password = password;
    this.fetchSize = fetchSize;
    this.zoneId = zoneId;
    this.thriftDefaultBufferSize = thriftDefaultBufferSize;
    this.thriftMaxFrameSize = thriftMaxFrameSize;
    this.enableRedirection = enableRedirection;
    this.version = version;
  }

  public Session(List<String> nodeUrls, String username, String password) {
    this(
        nodeUrls,
        username,
        password,
        SessionConfig.DEFAULT_FETCH_SIZE,
        null,
        SessionConfig.DEFAULT_INITIAL_BUFFER_CAPACITY,
        SessionConfig.DEFAULT_MAX_FRAME_SIZE,
        SessionConfig.DEFAULT_REDIRECTION_MODE,
        SessionConfig.DEFAULT_VERSION);
  }

  /**
   * Multiple nodeUrl,If one node down, connect to the next one
   *
   * @param nodeUrls List<String> Multiple ip:rpcPort eg.127.0.0.1:9001
   */
  public Session(List<String> nodeUrls, String username, String password, int fetchSize) {
    this(
        nodeUrls,
        username,
        password,
        fetchSize,
        null,
        SessionConfig.DEFAULT_INITIAL_BUFFER_CAPACITY,
        SessionConfig.DEFAULT_MAX_FRAME_SIZE,
        SessionConfig.DEFAULT_REDIRECTION_MODE,
        SessionConfig.DEFAULT_VERSION);
  }

  public Session(List<String> nodeUrls, String username, String password, ZoneId zoneId) {
    this(
        nodeUrls,
        username,
        password,
        SessionConfig.DEFAULT_FETCH_SIZE,
        zoneId,
        SessionConfig.DEFAULT_INITIAL_BUFFER_CAPACITY,
        SessionConfig.DEFAULT_MAX_FRAME_SIZE,
        SessionConfig.DEFAULT_REDIRECTION_MODE,
        SessionConfig.DEFAULT_VERSION);
  }

  public Session(
      List<String> nodeUrls,
      String username,
      String password,
      int fetchSize,
      ZoneId zoneId,
      int thriftDefaultBufferSize,
      int thriftMaxFrameSize,
      boolean enableRedirection,
      Version version) {
    if (nodeUrls.isEmpty()) {
      throw new IllegalArgumentException(SessionMessages.NODE_URLS_EMPTY);
    }
    nodeUrls = shuffleNodeUrls(new ArrayList<>(nodeUrls));
    this.nodeUrls = nodeUrls;
    this.initialNodeUrls = Collections.unmodifiableList(new ArrayList<>(nodeUrls));
    this.username = username;
    this.password = password;
    this.fetchSize = fetchSize;
    this.zoneId = zoneId;
    this.thriftDefaultBufferSize = thriftDefaultBufferSize;
    this.thriftMaxFrameSize = thriftMaxFrameSize;
    this.enableRedirection = enableRedirection;
    this.version = version;
  }

  public Session(AbstractSessionBuilder builder) {
    if (builder.nodeUrls != null) {
      if (builder.nodeUrls.isEmpty()) {
        throw new IllegalArgumentException(SessionMessages.NODE_URLS_EMPTY);
      }
      this.nodeUrls = shuffleNodeUrls(new ArrayList<>(builder.nodeUrls));
      this.initialNodeUrls = Collections.unmodifiableList(new ArrayList<>(nodeUrls));
      this.enableQueryRedirection = true;
    } else {
      this.defaultEndPoint = new TEndPoint(builder.host, builder.rpcPort);
      this.initialNodeUrls =
          Collections.singletonList(UrlUtils.convertTEndPointIpv4AndIpv6Url(defaultEndPoint));
      this.enableQueryRedirection = builder.enableRedirection;
    }
    this.enableThriftRpcCompaction = builder.isThriftRpcCompactionEnabled;
    this.enableIoTDBRpcCompression = builder.isIoTDBRpcCompressionEnabled;
    this.tabletCompressionMinRowSize = builder.tabletCompressionMinRowSize;
    this.compressionType = builder.compressionType;
    this.columnEncodersMap = builder.columnEncodersMap;
    this.enableRedirection = builder.enableRedirection;
    this.enableRecordsAutoConvertTablet = builder.enableRecordsAutoConvertTablet;
    this.username = builder.username;
    this.password = builder.pw;
    this.useEncryptedPassword = builder.useEncryptedPassword;
    this.fetchSize = builder.fetchSize;
    this.zoneId = builder.zoneId;
    this.thriftDefaultBufferSize = builder.thriftDefaultBufferSize;
    this.thriftMaxFrameSize = builder.thriftMaxFrameSize;
    this.thriftMaxReusableBufferSize = builder.thriftMaxReusableBufferSize;
    this.connectionTimeoutInMs = builder.connectionTimeoutInMs;
    this.version = builder.version;
    this.useSSL = builder.useSSL;
    this.trustStore = builder.trustStore;
    this.trustStorePwd = builder.trustStorePwd;
    this.keyStore = builder.keyStore;
    this.keyStorePwd = builder.keyStorePwd;
    this.sslProtocol = builder.sslProtocol;
    this.enableAutoFetch = builder.enableAutoFetch;
    this.maxRetryCount = builder.maxRetryCount;
    this.retryIntervalInMs = builder.retryIntervalInMs;
    this.sqlDialect = builder.sqlDialect;
    this.queryTimeoutInMs = builder.timeOut;
    this.database = builder.database;
    this.enableAutoCreateSchema = builder.enableAutoCreateSchema;
  }

  @Override
  public void setFetchSize(int fetchSize) {
    this.fetchSize = fetchSize;
  }

  @Override
  public int getFetchSize() {
    return this.fetchSize;
  }

  @Override
  public Version getVersion() {
    return version;
  }

  @Override
  public void setVersion(Version version) {
    this.version = version;
  }

  @Override
  public synchronized void open() throws IoTDBConnectionException {
    open(false, SessionConfig.DEFAULT_CONNECTION_TIMEOUT_MS);
  }

  @Override
  public synchronized void open(boolean enableRPCCompaction) throws IoTDBConnectionException {
    open(enableRPCCompaction, SessionConfig.DEFAULT_CONNECTION_TIMEOUT_MS);
  }

  @Override
  public synchronized void open(boolean enableRPCCompaction, int connectionTimeoutInMs)
      throws IoTDBConnectionException {
    if (!isClosed) {
      return;
    }

    if (this.executorService != null) {
      this.executorService.shutdown();
      this.executorService = null;
    }
    if (this.availableNodes != null) {
      if (!this.availableNodes.isCallerManaged()) {
        this.availableNodes.close();
      }
      this.availableNodes = null;
    }

    if (enableAutoFetch) {
      initThreadPool();
      initAvailableNodes(enableRPCCompaction, connectionTimeoutInMs);
    } else {
      // A static supplier has no separate seed tier. Keep every configured address after reopen.
      Set<TEndPoint> staticNodes = new LinkedHashSet<>(getNodeUrls());
      staticNodes.addAll(SessionUtils.parseSeedNodeUrls(initialNodeUrls));
      this.availableNodes = new DummyNodesSupplier(new ArrayList<>(staticNodes));
    }

    this.connectionTimeoutInMs = connectionTimeoutInMs;
    openDefaultSessionConnection();
    if (enableRedirection || enableQueryRedirection) {
      deviceIdToEndpoint = new ConcurrentHashMap<>();
      tableModelDeviceIdToEndpoint = new ConcurrentHashMap<>();
    }
  }

  protected void initThreadPool() {
    this.executorService =
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread t =
                  new Thread(
                      Thread.currentThread().getThreadGroup(), r, "PeriodicalUpdateDNList", 0);
              if (!t.isDaemon()) {
                t.setDaemon(true);
              }
              if (t.getPriority() != Thread.NORM_PRIORITY) {
                t.setPriority(Thread.NORM_PRIORITY);
              }
              return t;
            });
  }

  protected void initAvailableNodes(
      final boolean enableRPCCompaction, final int connectionTimeoutInMs) {
    this.availableNodes =
        NodesSupplier.createNodeSupplier(
            getNodeUrls(),
            SessionUtils.parseSeedNodeUrls(initialNodeUrls),
            executorService,
            username,
            password,
            zoneId,
            thriftDefaultBufferSize,
            thriftMaxFrameSize,
            connectionTimeoutInMs,
            useSSL,
            trustStore,
            trustStorePwd,
            keyStore,
            keyStorePwd,
            sslProtocol,
            enableRPCCompaction,
            version.toString(),
            thriftMaxReusableBufferSize);
  }

  private static List<String> shuffleNodeUrls(List<String> endPoints) {
    try {
      Collections.shuffle(endPoints);
    } catch (UnsupportedOperationException e) {
      endPoints = new ArrayList<>(endPoints);
      Collections.shuffle(endPoints);
    }
    return endPoints;
  }

  private List<TEndPoint> getNodeUrls() {
    return defaultEndPoint == null
        ? SessionUtils.parseSeedNodeUrls(initialNodeUrls)
        : Collections.singletonList(defaultEndPoint.deepCopy());
  }

  @Override
  public synchronized void open(
      boolean enableThriftRpcCompaction,
      int connectionTimeoutInMs,
      Map<String, TEndPoint> deviceIdToEndpoint,
      INodeSupplier nodesSupplier)
      throws IoTDBConnectionException {
    if (!isClosed) {
      return;
    }

    this.availableNodes = nodesSupplier;
    this.enableThriftRpcCompaction = enableThriftRpcCompaction;
    this.connectionTimeoutInMs = connectionTimeoutInMs;
    openDefaultSessionConnection();
    if (enableRedirection || enableQueryRedirection) {
      this.deviceIdToEndpoint = deviceIdToEndpoint;
      this.tableModelDeviceIdToEndpoint = new ConcurrentHashMap<>();
    }
  }

  @Override
  public synchronized void open(
      boolean enableThriftRpcCompaction,
      int connectionTimeoutInMs,
      Map<String, TEndPoint> deviceIdToEndpoint,
      Map<IDeviceID, TEndPoint> tableModelDeviceIdToEndpoint,
      INodeSupplier nodesSupplier)
      throws IoTDBConnectionException {
    Map<String, Map<IDeviceID, TEndPoint>> databaseToDeviceIdToEndpoint = new ConcurrentHashMap<>();
    if (tableModelDeviceIdToEndpoint != null) {
      databaseToDeviceIdToEndpoint.put(
          resolveTableModelRouteDatabase(null), tableModelDeviceIdToEndpoint);
    }
    openWithTableModelDatabaseCache(
        enableThriftRpcCompaction,
        connectionTimeoutInMs,
        deviceIdToEndpoint,
        databaseToDeviceIdToEndpoint,
        nodesSupplier);
  }

  /** Opens this Session with a database-aware table-model route cache for internal callers. */
  @Override
  public synchronized void openWithTableModelDatabaseCache(
      boolean enableThriftRpcCompaction,
      int connectionTimeoutInMs,
      Map<String, TEndPoint> deviceIdToEndpoint,
      Map<String, Map<IDeviceID, TEndPoint>> tableModelDeviceIdToEndpoint,
      INodeSupplier nodesSupplier)
      throws IoTDBConnectionException {
    if (!isClosed) {
      return;
    }

    this.availableNodes = nodesSupplier;
    this.enableThriftRpcCompaction = enableThriftRpcCompaction;
    this.connectionTimeoutInMs = connectionTimeoutInMs;
    openDefaultSessionConnection();
    if (enableRedirection || enableQueryRedirection) {
      this.deviceIdToEndpoint = deviceIdToEndpoint;
      this.tableModelDeviceIdToEndpoint =
          tableModelDeviceIdToEndpoint == null
              ? new ConcurrentHashMap<>()
              : tableModelDeviceIdToEndpoint;
    }
  }

  private void openDefaultSessionConnection() throws IoTDBConnectionException {
    synchronized (connectionStateLock) {
      if (connectionState.isClosing()) {
        endPointToSessionConnection = null;
        connectionState = new ConnectionState();
      }
    }
    SessionConnection connection = constructSessionConnection(this, defaultEndPoint, zoneId);
    synchronized (connectionStateLock) {
      setDefaultSessionConnection(connection);
      connection.setEnableRedirect(enableQueryRedirection);
      if (enableRedirection || enableQueryRedirection) {
        initializeConnectionCache(connection);
      } else {
        endPointToSessionConnection = null;
      }
      isClosed = false;
    }
  }

  private void initializeConnectionCache(SessionConnection connection) {
    Map<TEndPoint, SessionConnection> connections = new ConcurrentHashMap<>();
    TEndPoint endpoint = connection.getEndPoint();
    if (endpoint == null) {
      endpoint = defaultEndPoint;
    }
    if (endpoint != null) {
      connections.put(endpoint, connection);
    }
    endPointToSessionConnection = connections;
  }

  @Override
  public synchronized void close() throws IoTDBConnectionException {
    Throwable closeException = null;
    try {
      List<SessionConnection> connectionsToClose;
      List<CountDownLatch> inProgressCloses;
      synchronized (connectionStateLock) {
        if (isClosed) {
          return;
        }
        connectionState.closeMode = CloseMode.GRACEFUL;
        connectionsToClose = getSessionConnections(false);
        inProgressCloses = new ArrayList<>(connectionState.closingConnections.values());
      }

      for (SessionConnection sessionConnection : connectionsToClose) {
        try {
          sessionConnection.close();
        } catch (IoTDBConnectionException | RuntimeException e) {
          if (closeException == null) {
            closeException = e;
          } else if (closeException != e) {
            closeException.addSuppressed(e);
          }
        }
      }
      for (CountDownLatch latch : inProgressCloses) {
        try {
          latch.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          break;
        }
      }
    } finally {
      finishClose();
    }

    if (closeException instanceof IoTDBConnectionException) {
      throw (IoTDBConnectionException) closeException;
    }
    if (closeException instanceof RuntimeException) {
      throw (RuntimeException) closeException;
    }
  }

  /** Closes the underlying transports without waiting for a close-session RPC. */
  public synchronized void forceClose() {
    List<SessionConnection> connectionsToClose;
    synchronized (connectionStateLock) {
      if (isClosed) {
        return;
      }
      connectionState.closeMode = CloseMode.FORCE;
      connectionsToClose = getSessionConnections(true);
    }
    try {
      for (SessionConnection sessionConnection : connectionsToClose) {
        sessionConnection.forceCloseTransport();
      }
    } finally {
      finishClose();
    }
  }

  private List<SessionConnection> getSessionConnections(boolean includeClosingConnections) {
    List<SessionConnection> connections = new ArrayList<>();
    Set<SessionConnection> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    seen.addAll(connectionState.closingConnections.keySet());
    if (endPointToSessionConnection != null) {
      for (SessionConnection sessionConnection : endPointToSessionConnection.values()) {
        if (sessionConnection != null && seen.add(sessionConnection)) {
          connections.add(sessionConnection);
        }
      }
    }
    if (defaultSessionConnection != null && seen.add(defaultSessionConnection)) {
      connections.add(defaultSessionConnection);
    }
    if (includeClosingConnections) {
      connections.addAll(connectionState.closingConnections.keySet());
    }
    return connections;
  }

  private void finishClose() {
    synchronized (connectionStateLock) {
      if (!isClosed) {
        if (endPointToSessionConnection != null) {
          // Do not wait for a concurrent computeIfAbsent that is still opening a connection.
          endPointToSessionConnection = new ConcurrentHashMap<>();
        }
        setDefaultSessionConnection(null);
      }
      isClosed = true;
    }
    // if executorService is null, it means that availableNodes is got from SessionPool and we
    // shouldn't clean that
    if (this.executorService != null) {
      this.executorService.shutdown();
      this.executorService = null;
      if (!this.availableNodes.isCallerManaged()) {
        this.availableNodes.close();
      }
      this.availableNodes = null;
    }
  }

  public SessionConnection constructSessionConnection(
      Session session, TEndPoint endpoint, ZoneId zoneId) throws IoTDBConnectionException {
    if (endpoint == null) {
      return new SessionConnection(
          session, zoneId, availableNodes, maxRetryCount, retryIntervalInMs, sqlDialect, database);
    }
    return new SessionConnection(
        session,
        endpoint,
        zoneId,
        availableNodes,
        maxRetryCount,
        retryIntervalInMs,
        sqlDialect,
        database);
  }

  /** Returns the configured time zone, or null when the connection uses the JVM default. */
  public ZoneId getConfiguredZoneId() {
    return zoneId;
  }

  @Override
  public synchronized String getTimeZone() throws IoTDBConnectionException {
    SessionConnection connection = getDefaultSessionConnection();
    // A newly promoted connection may still be waiting for its first query to sync the zone.
    ZoneId configuredZone = zoneId;
    return configuredZone == null ? connection.getTimeZone() : configuredZone.getId();
  }

  @Override
  public synchronized void setTimeZone(String zoneId)
      throws StatementExecutionException, IoTDBConnectionException {
    getDefaultSessionConnection().setTimeZone(zoneId);
    this.zoneId = ZoneId.of(zoneId);
  }

  /** Only changes the member variable of the Session object without sending it to server. */
  @Override
  public void setTimeZoneOfSession(String zoneId) throws IoTDBConnectionException {
    getDefaultSessionConnection().setTimeZoneOfSession(zoneId);
    this.zoneId = ZoneId.of(zoneId);
  }

  @Override
  public void setStorageGroup(String storageGroup)
      throws IoTDBConnectionException, StatementExecutionException {
    getDefaultSessionConnection().setStorageGroup(storageGroup);
  }

  @Override
  public void deleteStorageGroup(String storageGroup)
      throws IoTDBConnectionException, StatementExecutionException {
    getDefaultSessionConnection().deleteStorageGroups(Collections.singletonList(storageGroup));
  }

  @Override
  public void deleteStorageGroups(List<String> storageGroups)
      throws IoTDBConnectionException, StatementExecutionException {
    getDefaultSessionConnection().deleteStorageGroups(storageGroups);
  }

  @Override
  public void createDatabase(String database)
      throws IoTDBConnectionException, StatementExecutionException {
    getDefaultSessionConnection().setStorageGroup(database);
  }

  @Override
  public void deleteDatabase(String database)
      throws IoTDBConnectionException, StatementExecutionException {
    getDefaultSessionConnection().deleteStorageGroups(Collections.singletonList(database));
  }

  @Override
  public void deleteDatabases(List<String> databases)
      throws IoTDBConnectionException, StatementExecutionException {
    getDefaultSessionConnection().deleteStorageGroups(databases);
  }

  @Override
  public void createTimeseries(
      String path, TSDataType dataType, TSEncoding encoding, CompressionType compressor)
      throws IoTDBConnectionException, StatementExecutionException {
    TSCreateTimeseriesReq request =
        genTSCreateTimeseriesReq(path, dataType, encoding, compressor, null, null, null, null);
    getDefaultSessionConnection().createTimeseries(request);
  }

  @Override
  public void createTimeseries(
      String path,
      TSDataType dataType,
      TSEncoding encoding,
      CompressionType compressor,
      Map<String, String> props,
      Map<String, String> tags,
      Map<String, String> attributes,
      String measurementAlias)
      throws IoTDBConnectionException, StatementExecutionException {
    TSCreateTimeseriesReq request =
        genTSCreateTimeseriesReq(
            path, dataType, encoding, compressor, props, tags, attributes, measurementAlias);
    getDefaultSessionConnection().createTimeseries(request);
  }

  private TSCreateTimeseriesReq genTSCreateTimeseriesReq(
      String path,
      TSDataType dataType,
      TSEncoding encoding,
      CompressionType compressor,
      Map<String, String> props,
      Map<String, String> tags,
      Map<String, String> attributes,
      String measurementAlias) {
    TSCreateTimeseriesReq request = new TSCreateTimeseriesReq();
    request.setPath(path);
    request.setDataType(dataType.ordinal());
    request.setEncoding(encoding.ordinal());
    request.setCompressor(compressor.serialize());
    request.setProps(props);
    request.setTags(tags);
    request.setAttributes(attributes);
    request.setMeasurementAlias(measurementAlias);
    return request;
  }

  @Override
  public void createAlignedTimeseries(
      String deviceId,
      List<String> measurements,
      List<TSDataType> dataTypes,
      List<TSEncoding> encodings,
      List<CompressionType> compressors,
      List<String> measurementAliasList)
      throws IoTDBConnectionException, StatementExecutionException {
    TSCreateAlignedTimeseriesReq request =
        getTSCreateAlignedTimeseriesReq(
            deviceId,
            measurements,
            dataTypes,
            encodings,
            compressors,
            measurementAliasList,
            null,
            null);
    getDefaultSessionConnection().createAlignedTimeseries(request);
  }

  @Override
  public void createAlignedTimeseries(
      String deviceId,
      List<String> measurements,
      List<TSDataType> dataTypes,
      List<TSEncoding> encodings,
      List<CompressionType> compressors,
      List<String> measurementAliasList,
      List<Map<String, String>> tagsList,
      List<Map<String, String>> attributesList)
      throws IoTDBConnectionException, StatementExecutionException {
    TSCreateAlignedTimeseriesReq request =
        getTSCreateAlignedTimeseriesReq(
            deviceId,
            measurements,
            dataTypes,
            encodings,
            compressors,
            measurementAliasList,
            tagsList,
            attributesList);
    getDefaultSessionConnection().createAlignedTimeseries(request);
  }

  private TSCreateAlignedTimeseriesReq getTSCreateAlignedTimeseriesReq(
      String prefixPath,
      List<String> measurements,
      List<TSDataType> dataTypes,
      List<TSEncoding> encodings,
      List<CompressionType> compressors,
      List<String> measurementAliasList,
      List<Map<String, String>> tagsList,
      List<Map<String, String>> attributesList) {
    TSCreateAlignedTimeseriesReq request = new TSCreateAlignedTimeseriesReq();
    request.setPrefixPath(prefixPath);
    request.setMeasurements(measurements);
    request.setDataTypes(toDataTypeOrdinals(dataTypes));
    request.setEncodings(toEncodingOrdinals(encodings));
    request.setCompressors(toCompressionOrdinals(compressors));
    request.setMeasurementAlias(replaceNullStrings(measurementAliasList));
    request.setTagsList(replaceNullMaps(tagsList));
    request.setAttributesList(replaceNullMaps(attributesList));
    return request;
  }

  @Override
  public void createMultiTimeseries(
      List<String> paths,
      List<TSDataType> dataTypes,
      List<TSEncoding> encodings,
      List<CompressionType> compressors,
      List<Map<String, String>> propsList,
      List<Map<String, String>> tagsList,
      List<Map<String, String>> attributesList,
      List<String> measurementAliasList)
      throws IoTDBConnectionException, StatementExecutionException {
    TSCreateMultiTimeseriesReq request =
        genTSCreateMultiTimeseriesReq(
            paths,
            dataTypes,
            encodings,
            compressors,
            propsList,
            tagsList,
            attributesList,
            measurementAliasList);
    getDefaultSessionConnection().createMultiTimeseries(request);
  }

  private TSCreateMultiTimeseriesReq genTSCreateMultiTimeseriesReq(
      List<String> paths,
      List<TSDataType> dataTypes,
      List<TSEncoding> encodings,
      List<CompressionType> compressors,
      List<Map<String, String>> propsList,
      List<Map<String, String>> tagsList,
      List<Map<String, String>> attributesList,
      List<String> measurementAliasList) {
    TSCreateMultiTimeseriesReq request = new TSCreateMultiTimeseriesReq();

    request.setPaths(paths);
    request.setDataTypes(toDataTypeOrdinals(dataTypes));
    request.setEncodings(toEncodingOrdinals(encodings));
    request.setCompressors(toCompressionOrdinals(compressors));

    request.setPropsList(propsList);
    request.setTagsList(replaceNullMaps(tagsList));
    request.setAttributesList(replaceNullMaps(attributesList));
    request.setMeasurementAliasList(replaceNullStrings(measurementAliasList));

    return request;
  }

  @Override
  public boolean checkTimeseriesExists(String path)
      throws IoTDBConnectionException, StatementExecutionException {
    return getDefaultSessionConnection().checkTimeseriesExists(path, queryTimeoutInMs);
  }

  @Override
  public void setQueryTimeout(long timeoutInMs) {
    this.queryTimeoutInMs = timeoutInMs;
  }

  @Override
  public long getQueryTimeout() {
    return queryTimeoutInMs;
  }

  /**
   * execute query sql
   *
   * @param sql query statement
   * @return result set
   */
  @Override
  public SessionDataSet executeQueryStatement(String sql)
      throws StatementExecutionException, IoTDBConnectionException {
    return executeStatementMayRedirect(sql, queryTimeoutInMs);
  }

  /**
   * execute query sql with explicit timeout
   *
   * @param sql query statement
   * @param timeoutInMs the timeout of this query, in milliseconds
   * @return result set
   */
  @Override
  public SessionDataSet executeQueryStatement(String sql, long timeoutInMs)
      throws StatementExecutionException, IoTDBConnectionException {
    return executeStatementMayRedirect(sql, timeoutInMs);
  }

  /**
   * execute the query, may redirect query to other node.
   *
   * @param sql the query statement
   * @param timeoutInMs time in ms
   * @return data set
   * @throws StatementExecutionException statement is not right
   * @throws IoTDBConnectionException the network is not good
   */
  private SessionDataSet executeStatementMayRedirect(String sql, long timeoutInMs)
      throws StatementExecutionException, IoTDBConnectionException {
    try {
      return getQuerySessionConnection().executeQueryStatement(sql, timeoutInMs);
    } catch (RedirectException e) {
      handleQueryRedirection(e.getEndPoint());
      if (enableQueryRedirection) {
        // retry
        try {
          return getDefaultSessionConnection().executeQueryStatement(sql, queryTimeoutInMs);
        } catch (RedirectException redirectException) {
          logger.error(SessionMessages.REDIRECT_TWICE_LOG_WITH_SQL, sql, redirectException);
          throw new StatementExecutionException(
              String.format(SessionMessages.REDIRECT_TWICE_MSG_WITH_SQL, sql));
        }
      } else {
        throw new StatementExecutionException(MSG_DONOT_ENABLE_REDIRECT);
      }
    }
  }

  private SessionConnection getQuerySessionConnection() throws IoTDBConnectionException {
    if (isClosing()) {
      throw new IoTDBConnectionException(SessionMessages.SESSION_NOT_OPEN);
    }
    INodeSupplier nodes = availableNodes;
    if ((!enableQueryRedirection && !enableRedirection) || nodes == null) {
      return getDefaultSessionConnection();
    }
    Map<TEndPoint, SessionConnection> connections = endPointToSessionConnection;
    Optional<TEndPoint> endpoint = nodes.getQueryEndPoint();
    if (endpoint.isPresent() && connections != null) {
      try {
        return getOrCreateSessionConnection(connections, endpoint.get());
      } catch (IoTDBConnectionException e) {
        synchronized (connectionStateLock) {
          if (isClosing() || connections != endPointToSessionConnection) {
            throw e;
          }
          return getDefaultSessionConnection();
        }
      }
    }
    return getDefaultSessionConnection();
  }

  private SessionConnection getRedirectedConnectionOrNull(TEndPoint endpoint) {
    try {
      return getOrCreateSessionConnection(endPointToSessionConnection, endpoint);
    } catch (IoTDBConnectionException e) {
      return null;
    }
  }

  private SessionConnection getOrCreateSessionConnection(
      Map<TEndPoint, SessionConnection> connections, TEndPoint endpoint)
      throws IoTDBConnectionException {
    ConnectionState owner = connectionState;
    if (owner.isClosing() || connections == null || connections != endPointToSessionConnection) {
      throw new IoTDBConnectionException(SessionMessages.SESSION_NOT_OPEN);
    }
    SessionConnection connection = connections.get(endpoint);
    if (connection != null) {
      return connection;
    }
    try {
      connection =
          connections.computeIfAbsent(
              endpoint,
              key -> {
                if (owner.isClosing() || connections != endPointToSessionConnection) {
                  return null;
                }
                try {
                  return constructSessionConnection(this, key, zoneId);
                } catch (IoTDBConnectionException e) {
                  throw new CompletionException(e);
                }
              });
    } catch (CompletionException e) {
      if (e.getCause() instanceof IoTDBConnectionException) {
        throw (IoTDBConnectionException) e.getCause();
      }
      throw e;
    }
    if (owner.isClosing() || connections != endPointToSessionConnection || connection == null) {
      if (connection != null) {
        closeDiscardedConnection(connection, owner.closeMode);
      }
      throw new IoTDBConnectionException(SessionMessages.SESSION_NOT_OPEN);
    }
    return connection;
  }

  /**
   * execute non query statement
   *
   * @param sql non query statement
   */
  @Override
  public void executeNonQueryStatement(String sql)
      throws IoTDBConnectionException, StatementExecutionException {
    String previousDB = database;
    String previousDialect = sqlDialect;
    getDefaultSessionConnection().executeNonQueryStatement(sql);
    if ((!Objects.equals(previousDB, database) || !Objects.equals(previousDialect, sqlDialect))
        && endPointToSessionConnection != null) {
      Iterator<Map.Entry<TEndPoint, SessionConnection>> iterator =
          endPointToSessionConnection.entrySet().iterator();
      while (iterator.hasNext()) {
        Map.Entry<TEndPoint, SessionConnection> entry = iterator.next();
        SessionConnection sessionConnection = entry.getValue();
        if (sessionConnection != getDefaultSessionConnection()) {
          try {
            sessionConnection.executeNonQueryStatement(sql);
          } catch (Throwable t) {
            logger.warn(SessionMessages.FAILED_TO_EXECUTE_FOR_ENDPOINT, sql, entry.getKey());
            iterator.remove();
          }
        }
      }
    }
  }

  /**
   * query eg. select * from paths where time >= startTime and time < endTime time interval include
   * startTime and exclude endTime
   *
   * @param paths series path
   * @param startTime included
   * @param endTime excluded
   * @return data set
   * @throws StatementExecutionException statement is not right
   * @throws IoTDBConnectionException the network is not good
   */
  @Override
  public SessionDataSet executeRawDataQuery(
      List<String> paths, long startTime, long endTime, long timeOut)
      throws StatementExecutionException, IoTDBConnectionException {
    try {
      return getDefaultSessionConnection().executeRawDataQuery(paths, startTime, endTime, timeOut);
    } catch (RedirectException e) {
      handleQueryRedirection(e.getEndPoint());
      if (enableQueryRedirection) {
        // retry
        try {
          return getDefaultSessionConnection()
              .executeRawDataQuery(paths, startTime, endTime, timeOut);
        } catch (RedirectException redirectException) {
          logger.error(SessionMessages.REDIRECT_TWICE_LOG, redirectException);
          throw new StatementExecutionException(SessionMessages.REDIRECT_TWICE_MSG);
        }
      } else {
        throw new StatementExecutionException(MSG_DONOT_ENABLE_REDIRECT);
      }
    }
  }

  @Override
  public SessionDataSet executeRawDataQuery(List<String> paths, long startTime, long endTime)
      throws StatementExecutionException, IoTDBConnectionException {
    return executeRawDataQuery(paths, startTime, endTime, queryTimeoutInMs);
  }

  @Override
  public SessionDataSet executeLastDataQuery(List<String> paths, long lastTime)
      throws StatementExecutionException, IoTDBConnectionException {
    return executeLastDataQuery(paths, lastTime, queryTimeoutInMs);
  }

  /**
   * query e.g. select last data from paths where time >= lastTime
   *
   * @param paths timeSeries eg. root.ln.d1.s1,root.ln.d1.s2
   * @param lastTime get the last data, whose timestamp is greater than or equal lastTime e.g.
   *     1621326244168
   */
  @Override
  public SessionDataSet executeLastDataQuery(List<String> paths, long lastTime, long timeOut)
      throws StatementExecutionException, IoTDBConnectionException {
    try {
      return getDefaultSessionConnection().executeLastDataQuery(paths, lastTime, timeOut);
    } catch (RedirectException e) {
      handleQueryRedirection(e.getEndPoint());
      if (enableQueryRedirection) {
        // retry
        try {
          return getDefaultSessionConnection().executeLastDataQuery(paths, lastTime, timeOut);
        } catch (RedirectException redirectException) {
          logger.error(SessionMessages.REDIRECT_TWICE_LOG, redirectException);
          throw new StatementExecutionException(SessionMessages.REDIRECT_TWICE_MSG);
        }
      } else {
        throw new StatementExecutionException(MSG_DONOT_ENABLE_REDIRECT);
      }
    }
  }

  /**
   * query eg. select last status from root.ln.wf01.wt01; <PrefixPath> + <suffixPath> = <TimeSeries>
   *
   * @param paths timeSeries. eg.root.ln.d1.s1,root.ln.d1.s2
   */
  @Override
  public SessionDataSet executeLastDataQuery(List<String> paths)
      throws StatementExecutionException, IoTDBConnectionException {
    return executeLastDataQuery(paths, Long.MIN_VALUE, queryTimeoutInMs);
  }

  @Override
  public SessionDataSet executeFastLastDataQueryForOnePrefixPath(final List<String> prefixes)
      throws IoTDBConnectionException, StatementExecutionException, RedirectException {
    return getDefaultSessionConnection().executeLastDataQueryForOnePrefixPath(prefixes);
  }

  @Override
  public SessionDataSet executeLastDataQueryForOneDevice(
      String db, String device, List<String> sensors, boolean isLegalPathNodes)
      throws StatementExecutionException, IoTDBConnectionException {
    Pair<SessionDataSet, TEndPoint> pair;
    try {
      pair =
          getSessionConnection(device)
              .executeLastDataQueryForOneDevice(
                  db, device, sensors, isLegalPathNodes, queryTimeoutInMs);
      if (pair.right != null) {
        handleRedirection(device, pair.right);
      }
      return pair.left;
    } catch (IoTDBConnectionException e) {
      if (enableRedirection
          && deviceIdToEndpoint != null
          && !deviceIdToEndpoint.isEmpty()
          && deviceIdToEndpoint.get(device) != null) {
        logger.warn(SESSION_CANNOT_CONNECT, deviceIdToEndpoint.get(device));
        deviceIdToEndpoint.remove(device);

        // reconnect with default connection
        return getDefaultSessionConnection()
            .executeLastDataQueryForOneDevice(
                db, device, sensors, isLegalPathNodes, queryTimeoutInMs)
            .left;
      } else {
        throw e;
      }
    }
  }

  @Override
  public SessionDataSet executeAggregationQuery(
      List<String> paths, List<TAggregationType> aggregations)
      throws StatementExecutionException, IoTDBConnectionException {
    try {
      return getDefaultSessionConnection().executeAggregationQuery(paths, aggregations);
    } catch (RedirectException e) {
      handleQueryRedirection(e.getEndPoint());
      if (enableQueryRedirection) {
        // retry
        try {
          return getDefaultSessionConnection().executeAggregationQuery(paths, aggregations);
        } catch (RedirectException redirectException) {
          logger.error(SessionMessages.REDIRECT_TWICE_LOG, redirectException);
          throw new StatementExecutionException(SessionMessages.REDIRECT_TWICE_MSG);
        }
      } else {
        throw new StatementExecutionException(MSG_DONOT_ENABLE_REDIRECT);
      }
    }
  }

  @Override
  public SessionDataSet executeAggregationQuery(
      List<String> paths, List<TAggregationType> aggregations, long startTime, long endTime)
      throws StatementExecutionException, IoTDBConnectionException {
    try {
      return getDefaultSessionConnection()
          .executeAggregationQuery(paths, aggregations, startTime, endTime);
    } catch (RedirectException e) {
      handleQueryRedirection(e.getEndPoint());
      if (enableQueryRedirection) {
        // retry
        try {
          return getDefaultSessionConnection()
              .executeAggregationQuery(paths, aggregations, startTime, endTime);
        } catch (RedirectException redirectException) {
          logger.error(SessionMessages.REDIRECT_TWICE_LOG, redirectException);
          throw new StatementExecutionException(SessionMessages.REDIRECT_TWICE_MSG);
        }
      } else {
        throw new StatementExecutionException(MSG_DONOT_ENABLE_REDIRECT);
      }
    }
  }

  @Override
  public SessionDataSet executeAggregationQuery(
      List<String> paths,
      List<TAggregationType> aggregations,
      long startTime,
      long endTime,
      long interval)
      throws StatementExecutionException, IoTDBConnectionException {
    try {
      return getDefaultSessionConnection()
          .executeAggregationQuery(paths, aggregations, startTime, endTime, interval);
    } catch (RedirectException e) {
      handleQueryRedirection(e.getEndPoint());
      if (enableQueryRedirection) {
        // retry
        try {
          return getDefaultSessionConnection()
              .executeAggregationQuery(paths, aggregations, startTime, endTime, interval);
        } catch (RedirectException redirectException) {
          logger.error(SessionMessages.REDIRECT_TWICE_LOG, redirectException);
          throw new StatementExecutionException(SessionMessages.REDIRECT_TWICE_MSG);
        }
      } else {
        throw new StatementExecutionException(MSG_DONOT_ENABLE_REDIRECT);
      }
    }
  }

  @Override
  public SessionDataSet executeAggregationQuery(
      List<String> paths,
      List<TAggregationType> aggregations,
      long startTime,
      long endTime,
      long interval,
      long slidingStep)
      throws StatementExecutionException, IoTDBConnectionException {
    try {
      return getDefaultSessionConnection()
          .executeAggregationQuery(paths, aggregations, startTime, endTime, interval, slidingStep);
    } catch (RedirectException e) {
      handleQueryRedirection(e.getEndPoint());
      if (enableQueryRedirection) {
        // retry
        try {
          return getDefaultSessionConnection()
              .executeAggregationQuery(
                  paths, aggregations, startTime, endTime, interval, slidingStep);
        } catch (RedirectException redirectException) {
          logger.error(SessionMessages.REDIRECT_TWICE_LOG, redirectException);
          throw new StatementExecutionException(SessionMessages.REDIRECT_TWICE_MSG);
        }
      } else {
        throw new StatementExecutionException(MSG_DONOT_ENABLE_REDIRECT);
      }
    }
  }

  /**
   * insert data in one row, if you want to improve your performance, please use insertRecords
   * method or insertTablet method
   *
   * @see Session#insertRecords(List, List, List, List, List)
   * @see Session#insertTablet(Tablet)
   */
  @Override
  public void insertRecord(
      String deviceId,
      long time,
      List<String> measurements,
      List<TSDataType> types,
      Object... values)
      throws IoTDBConnectionException, StatementExecutionException {
    TSInsertRecordReq request;
    try {
      request =
          filterAndGenTSInsertRecordReq(
              deviceId, time, measurements, types, Arrays.asList(values), false);
    } catch (NoValidValueException e) {
      logger.warn(ALL_VALUES_ARE_NULL, deviceId, time, measurements);
      return;
    }

    insertRecord(deviceId, request);
  }

  private void insertRecord(String prefixPath, TSInsertRecordReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    try {
      getSessionConnection(prefixPath).insertRecord(request);
    } catch (RedirectException e) {
      handleRedirection(prefixPath, e.getEndPoint());
    } catch (IoTDBConnectionException e) {
      if (enableRedirection
          && !deviceIdToEndpoint.isEmpty()
          && deviceIdToEndpoint.get(prefixPath) != null) {
        logger.warn(SESSION_CANNOT_CONNECT, deviceIdToEndpoint.get(prefixPath));
        deviceIdToEndpoint.remove(prefixPath);

        // reconnect with default connection
        try {
          getDefaultSessionConnection().insertRecord(request);
        } catch (RedirectException ignored) {
        }
      } else {
        throw e;
      }
    }
  }

  private void insertRecord(String deviceId, TSInsertStringRecordReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    try {
      getSessionConnection(deviceId).insertRecord(request);
    } catch (RedirectException e) {
      handleRedirection(deviceId, e.getEndPoint());
    } catch (IoTDBConnectionException e) {
      if (enableRedirection
          && !deviceIdToEndpoint.isEmpty()
          && deviceIdToEndpoint.get(deviceId) != null) {
        logger.warn(SESSION_CANNOT_CONNECT, deviceIdToEndpoint.get(deviceId));
        deviceIdToEndpoint.remove(deviceId);

        // reconnect with default connection
        try {
          getDefaultSessionConnection().insertRecord(request);
        } catch (RedirectException ignored) {
        }
      } else {
        throw e;
      }
    }
  }

  private SessionConnection getSessionConnection(String deviceId) throws IoTDBConnectionException {
    TEndPoint endPoint;
    if (enableRedirection
        && deviceIdToEndpoint != null
        && !deviceIdToEndpoint.isEmpty()
        && (endPoint = deviceIdToEndpoint.get(deviceId)) != null
        && endPointToSessionConnection.containsKey(endPoint)) {
      return endPointToSessionConnection.get(endPoint);
    } else {
      return getDefaultSessionConnection();
    }
  }

  private SessionConnection getSessionConnection(
      Map<IDeviceID, TEndPoint> databaseToEndpoint, IDeviceID deviceId)
      throws IoTDBConnectionException {
    TEndPoint endPoint;
    if (enableRedirection
        && (endPoint = databaseToEndpoint.get(deviceId)) != null
        && endPointToSessionConnection.containsKey(endPoint)) {
      return endPointToSessionConnection.get(endPoint);
    } else {
      return getDefaultSessionConnection();
    }
  }

  private Map<IDeviceID, TEndPoint> getTableModelDatabaseRoutes(String routeDatabase) {
    if (tableModelDeviceIdToEndpoint == null) {
      return Collections.emptyMap();
    }
    Map<IDeviceID, TEndPoint> databaseToEndpoint = tableModelDeviceIdToEndpoint.get(routeDatabase);
    return databaseToEndpoint == null ? Collections.emptyMap() : databaseToEndpoint;
  }

  @Override
  public String getTimestampPrecision() throws TException, IoTDBConnectionException {
    return getDefaultSessionConnection().getClient().getProperties().getTimestampPrecision();
  }

  ConnectionState getConnectionState() {
    return connectionState;
  }

  boolean isClosing() {
    return connectionState.isClosing();
  }

  private void closeDiscardedConnection(SessionConnection connection, CloseMode mode) {
    if (mode == CloseMode.FORCE) {
      connection.forceCloseTransport();
    } else {
      try {
        connection.close();
      } catch (IoTDBConnectionException | RuntimeException e) {
        logger.warn(SessionMessages.CLOSE_CONNECTION_FAILED, e.getMessage());
      }
    }
  }

  boolean registerReconnectedConnection(SessionConnection connection, TEndPoint newEndPoint) {
    ConnectionState owner = connection.ownerState == null ? connectionState : connection.ownerState;
    SessionConnection displaced;
    CloseMode mode;
    CountDownLatch closed;
    synchronized (connectionStateLock) {
      if (connection.isClosed()
          || owner.closingConnections.containsKey(connection)
          || !newEndPoint.equals(connection.getEndPoint())) {
        return false;
      }
      mode = owner.closeMode;
      if (mode == null) {
        displaced = replaceDefaultConnection(connection, newEndPoint);
        if (displaced == null
            || displaced == connection
            || owner.closingConnections.containsKey(displaced)) {
          return true;
        }
      } else {
        // close() already owns every connection in its snapshot. An uncached connection
        // that finished its handshake later must close its own server session.
        if (owner == connectionState
            && (connection == defaultSessionConnection
                || (endPointToSessionConnection != null
                    && endPointToSessionConnection.containsValue(connection)))) {
          return false;
        }
        displaced = connection;
      }
      if (owner.closingConnections.isEmpty()) {
        owner.closingConnections = new IdentityHashMap<>(2);
      }
      closed = new CountDownLatch(1);
      owner.closingConnections.put(displaced, closed);
    }

    try {
      closeDiscardedConnection(displaced, mode);
    } finally {
      synchronized (connectionStateLock) {
        owner.closingConnections.remove(displaced, closed);
        if (owner.closingConnections.isEmpty()) {
          owner.closingConnections = Collections.emptyMap();
        }
        closed.countDown();
      }
    }
    return mode == null;
  }

  // Called under connectionStateLock. The caller closes any displaced connection outside the lock.
  private SessionConnection replaceDefaultConnection(
      SessionConnection connection, TEndPoint endPoint) {
    removeBrokenSessionConnection(connection);
    defaultEndPoint = endPoint;
    connection.setEnableRedirect(enableQueryRedirection);
    setDefaultSessionConnection(connection);
    if (endPointToSessionConnection != null) {
      return endPointToSessionConnection.put(endPoint, connection);
    }
    if (enableRedirection || enableQueryRedirection) {
      initializeConnectionCache(connection);
    }
    return null;
  }

  // TODO https://issues.apache.org/jira/browse/IOTDB-1399
  public void removeBrokenSessionConnection(SessionConnection sessionConnection) {
    Map<TEndPoint, SessionConnection> connections = endPointToSessionConnection;
    if (connections == null) {
      return;
    }
    if (!enableRedirection) {
      connections.values().removeIf(connection -> connection == sessionConnection);
      return;
    }
    Set<TEndPoint> removed = null;
    for (Iterator<Entry<TEndPoint, SessionConnection>> it = connections.entrySet().iterator();
        it.hasNext(); ) {
      Entry<TEndPoint, SessionConnection> entry = it.next();
      if (entry.getValue() == sessionConnection) {
        if (removed == null) {
          removed = new HashSet<>();
        }
        removed.add(entry.getKey());
        it.remove();
      }
    }
    if (removed != null) {
      removeDeviceRoutes(deviceIdToEndpoint, removed);
      if (tableModelDeviceIdToEndpoint != null) {
        for (Map<IDeviceID, TEndPoint> routes : tableModelDeviceIdToEndpoint.values()) {
          removeDeviceRoutes(routes, removed);
        }
      }
    }
  }

  private static void removeDeviceRoutes(Map<?, TEndPoint> routes, Set<TEndPoint> endpoints) {
    if (routes != null) {
      for (Iterator<TEndPoint> it = routes.values().iterator(); it.hasNext(); ) {
        if (endpoints.contains(it.next())) {
          it.remove();
        }
      }
    }
  }

  private void handleRedirection(String deviceId, TEndPoint endpoint) {
    if (enableRedirection) {
      if (isClosing()) {
        return;
      }
      // no need to redirection
      if (UrlUtils.isWildcardAddress(endpoint.ip)) {
        return;
      }
      if (!deviceIdToEndpoint.containsKey(deviceId)
          || !deviceIdToEndpoint.get(deviceId).equals(endpoint)) {
        deviceIdToEndpoint.put(deviceId, endpoint);
      }
      if (getRedirectedConnectionOrNull(endpoint) == null) {
        deviceIdToEndpoint.remove(deviceId);
      }
    }
  }

  private void handleRedirection(String routeDatabase, IDeviceID deviceId, TEndPoint endpoint) {
    if (enableRedirection) {
      if (isClosing()
          || tableModelDeviceIdToEndpoint == null
          || endPointToSessionConnection == null) {
        return;
      }
      // no need to redirection
      if (UrlUtils.isWildcardAddress(endpoint.ip)) {
        return;
      }
      Map<IDeviceID, TEndPoint> resolvedDatabaseToEndpoint =
          tableModelDeviceIdToEndpoint.computeIfAbsent(
              routeDatabase, ignored -> new ConcurrentHashMap<>());
      if (!endpoint.equals(resolvedDatabaseToEndpoint.get(deviceId))) {
        resolvedDatabaseToEndpoint.put(deviceId, endpoint);
      }
      if (getRedirectedConnectionOrNull(endpoint) == null) {
        resolvedDatabaseToEndpoint.remove(deviceId, endpoint);
      }
    }
  }

  private String resolveTableModelRouteDatabase(String database) {
    String routeDatabase = database == null ? this.database : database;
    return routeDatabase == null
        ? UNSPECIFIED_DATABASE_KEY
        : routeDatabase.toLowerCase(Locale.ENGLISH);
  }

  private static String normalizeTableModelDatabaseName(String database)
      throws StatementExecutionException {
    if (database == null) {
      return null;
    }
    String normalizedDatabase = database.toLowerCase(Locale.ENGLISH);
    if (!TableModelDatabaseUtils.isValidDatabaseName(
        normalizedDatabase, TableModelDatabaseUtils.MAX_DATABASE_NAME_LENGTH)) {
      throw new StatementExecutionException(
          new TSStatus(TSStatusCode.ILLEGAL_PATH.getStatusCode())
              .setMessage(
                  String.format(
                      SessionMessages.EXCEPTION_INVALID_TABLE_MODEL_DATABASE_NAME_ARG_ARG_BC5566E2,
                      database,
                      TableModelDatabaseUtils.MAX_DATABASE_NAME_LENGTH)));
    }
    return normalizedDatabase;
  }

  private void handleQueryRedirection(TEndPoint endPoint) throws IoTDBConnectionException {
    if (!enableQueryRedirection) {
      return;
    }
    Map<TEndPoint, SessionConnection> connections = endPointToSessionConnection;
    getOrCreateSessionConnection(connections, endPoint);
    synchronized (connectionStateLock) {
      if (isClosing() || connections != endPointToSessionConnection) {
        throw new IoTDBConnectionException(SessionMessages.SESSION_NOT_OPEN);
      }
      // A concurrent failover can replace the connection while the redirect is opening it.
      SessionConnection current = connections.get(endPoint);
      if (enableQueryRedirection
          && current != null
          && !connectionState.closingConnections.containsKey(current)) {
        setDefaultSessionConnection(current);
      }
    }
  }

  /**
   * insert data in one row, if you want improve your performance, please use insertRecords method
   * or insertTablet method
   *
   * @see Session#insertRecords(List, List, List, List, List)
   * @see Session#insertTablet(Tablet)
   */
  @Override
  public void insertRecord(
      String deviceId,
      long time,
      List<String> measurements,
      List<TSDataType> types,
      List<Object> values)
      throws IoTDBConnectionException, StatementExecutionException {
    // not vector by default
    TSInsertRecordReq request;
    try {
      request = filterAndGenTSInsertRecordReq(deviceId, time, measurements, types, values, false);
    } catch (NoValidValueException e) {
      logger.warn(ALL_VALUES_ARE_NULL, deviceId, time, measurements);
      return;
    }

    insertRecord(deviceId, request);
  }

  /**
   * insert aligned data in one row, if you want improve your performance, please use
   * insertAlignedRecords method or insertTablet method.
   *
   * @see Session#insertAlignedRecords(List, List, List, List, List)
   * @see Session#insertTablet(Tablet)
   */
  @Override
  public void insertAlignedRecord(
      String deviceId,
      long time,
      List<String> measurements,
      List<TSDataType> types,
      List<Object> values)
      throws IoTDBConnectionException, StatementExecutionException {
    TSInsertRecordReq request;
    try {
      request = filterAndGenTSInsertRecordReq(deviceId, time, measurements, types, values, true);
    } catch (NoValidValueException e) {
      logger.warn(ALL_VALUES_ARE_NULL, deviceId, time, measurements);
      return;
    }
    insertRecord(deviceId, request);
  }

  private TSInsertRecordReq filterAndGenTSInsertRecordReq(
      String prefixPath,
      long time,
      List<String> measurements,
      List<TSDataType> types,
      List<Object> values,
      boolean isAligned)
      throws IoTDBConnectionException {
    if (hasNull(values)) {
      measurements = new ArrayList<>(measurements);
      values = new ArrayList<>(values);
      types = new ArrayList<>(types);
      boolean isAllValuesNull =
          filterNullValueAndMeasurement(prefixPath, measurements, types, values);
      if (isAllValuesNull) {
        throw new NoValidValueException(ALL_INSERT_DATA_IS_NULL);
      }
    }
    return genTSInsertRecordReq(prefixPath, time, measurements, types, values, isAligned);
  }

  private TSInsertRecordReq genTSInsertRecordReq(
      String prefixPath,
      long time,
      List<String> measurements,
      List<TSDataType> types,
      List<Object> values,
      boolean isAligned)
      throws IoTDBConnectionException {
    TSInsertRecordReq request = new TSInsertRecordReq();
    request.setPrefixPath(prefixPath);
    request.setTimestamp(time);
    request.setMeasurements(measurements);
    ByteBuffer buffer = SessionUtils.getValueBuffer(types, values, measurements);
    request.setValues(buffer);
    request.setIsAligned(isAligned);
    return request;
  }

  /**
   * insert data in one row, if you want improve your performance, please use insertRecords method
   * or insertTablet method
   *
   * @see Session#insertRecords(List, List, List, List, List)
   * @see Session#insertTablet(Tablet)
   */
  @Override
  public void insertRecord(
      String deviceId, long time, List<String> measurements, List<String> values)
      throws IoTDBConnectionException, StatementExecutionException {
    TSInsertStringRecordReq request;
    try {
      request = filterAndGenTSInsertStringRecordReq(deviceId, time, measurements, values, false);
    } catch (NoValidValueException e) {
      logger.warn(ALL_VALUES_ARE_NULL, deviceId, time, measurements);
      return;
    }
    insertRecord(deviceId, request);
  }

  /**
   * insert aligned data in one row, if you want improve your performance, please use
   * insertAlignedRecords method or insertTablet method.
   *
   * @see Session#insertAlignedRecords(List, List, List, List, List)
   * @see Session#insertTablet(Tablet)
   */
  @Override
  public void insertAlignedRecord(
      String deviceId, long time, List<String> measurements, List<String> values)
      throws IoTDBConnectionException, StatementExecutionException {
    TSInsertStringRecordReq request;
    try {
      request = filterAndGenTSInsertStringRecordReq(deviceId, time, measurements, values, true);
    } catch (NoValidValueException e) {
      logger.warn(ALL_VALUES_ARE_NULL, deviceId, time, measurements);
      return;
    }
    insertRecord(deviceId, request);
  }

  private TSInsertStringRecordReq filterAndGenTSInsertStringRecordReq(
      String prefixPath,
      long time,
      List<String> measurements,
      List<String> values,
      boolean isAligned) {
    if (hasNull(values)) {
      measurements = new ArrayList<>(measurements);
      values = new ArrayList<>(values);
      boolean isAllValueNull =
          filterNullValueAndMeasurementWithStringType(values, prefixPath, measurements);
      if (isAllValueNull) {
        throw new NoValidValueException(ALL_INSERT_DATA_IS_NULL);
      }
    }
    return genTSInsertStringRecordReq(prefixPath, time, measurements, values, isAligned);
  }

  private TSInsertStringRecordReq genTSInsertStringRecordReq(
      String prefixPath,
      long time,
      List<String> measurements,
      List<String> values,
      boolean isAligned) {
    TSInsertStringRecordReq request = new TSInsertStringRecordReq();
    request.setPrefixPath(prefixPath);
    request.setTimestamp(time);
    request.setMeasurements(measurements);
    request.setValues(values);
    request.setIsAligned(isAligned);
    return request;
  }

  /**
   * Insert multiple rows, which can reduce the overhead of network. This method is just like jdbc
   * executeBatch, we pack some insert request in batch and send them to server. If you want improve
   * your performance, please see insertTablet method
   *
   * <p>Each row is independent, which could have different deviceId, time, number of measurements
   *
   * @see Session#insertTablet(Tablet)
   */
  @Override
  public void insertRecords(
      List<String> deviceIds,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<String>> valuesList)
      throws IoTDBConnectionException, StatementExecutionException {
    int len = deviceIds.size();
    if (len != times.size() || len != measurementsList.size() || len != valuesList.size()) {
      throw new IllegalArgumentException(
          SessionMessages
              .EXCEPTION_DEVICEIDS_TIMES_MEASUREMENTSLIST_VALUESLIST_S_SIZE_SHOULD_EQUAL_EC87D88B);
    }
    if (enableRedirection) {
      insertStringRecordsWithLeaderCache(deviceIds, times, measurementsList, valuesList, false);
    } else {
      TSInsertStringRecordsReq request;
      try {
        request =
            filterAndGenTSInsertStringRecordsReq(
                deviceIds, times, measurementsList, valuesList, false);
      } catch (NoValidValueException e) {
        logger.warn(ALL_VALUES_ARE_NULL_MULTI_DEVICES, deviceIds, times, measurementsList);
        return;
      }
      try {
        getDefaultSessionConnection().insertRecords(request);
      } catch (RedirectException ignored) {
      }
    }
  }

  /** When the value is null,filter this,don't use this measurement. */
  private void filterNullValueAndMeasurement(
      List<String> deviceIds,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<Object>> valuesList,
      List<List<TSDataType>> typesList) {
    for (int i = valuesList.size() - 1; i >= 0; i--) {
      List<Object> values = valuesList.get(i);
      List<String> measurements = measurementsList.get(i);
      List<TSDataType> types = typesList.get(i);
      boolean isAllValuesNull =
          filterNullValueAndMeasurement(deviceIds.get(i), measurements, types, values);
      if (isAllValuesNull) {
        valuesList.remove(i);
        measurementsList.remove(i);
        deviceIds.remove(i);
        times.remove(i);
        typesList.remove(i);
      }
    }
    if (valuesList.isEmpty()) {
      throw new NoValidValueException(ALL_INSERT_DATA_IS_NULL);
    }
  }

  /** Filter the null value of list。 */
  private void filterNullValueAndMeasurementOfOneDevice(
      String deviceId,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList) {
    for (int i = valuesList.size() - 1; i >= 0; i--) {
      List<Object> values = valuesList.get(i);
      List<String> measurements = measurementsList.get(i);
      List<TSDataType> types = typesList.get(i);
      boolean isAllValuesNull =
          filterNullValueAndMeasurement(deviceId, measurements, types, values);
      if (isAllValuesNull) {
        valuesList.remove(i);
        measurementsList.remove(i);
        typesList.remove(i);
        times.remove(i);
      }
    }
    if (valuesList.isEmpty()) {
      throw new NoValidValueException(ALL_INSERT_DATA_IS_NULL);
    }
  }

  /** Filter the null value of list。 */
  private void filterNullValueAndMeasurementWithStringTypeOfOneDevice(
      List<Long> times,
      String deviceId,
      List<List<String>> measurementsList,
      List<List<String>> valuesList) {
    for (int i = valuesList.size() - 1; i >= 0; i--) {
      List<String> values = valuesList.get(i);
      List<String> measurements = measurementsList.get(i);
      boolean isAllValuesNull =
          filterNullValueAndMeasurementWithStringType(values, deviceId, measurements);
      if (isAllValuesNull) {
        valuesList.remove(i);
        measurementsList.remove(i);
        times.remove(i);
      }
    }
    if (valuesList.isEmpty()) {
      throw new NoValidValueException(ALL_INSERT_DATA_IS_NULL);
    }
  }

  /**
   * Filter the null object of list。
   *
   * @return true:all value is null;false:not all null value is null.
   */
  private boolean filterNullValueAndMeasurement(
      String deviceId,
      List<String> measurementsList,
      List<TSDataType> types,
      List<Object> valuesList) {
    Map<String, Object> nullMap = logger.isInfoEnabled() ? new HashMap<>() : null;
    for (int i = valuesList.size() - 1; i >= 0; i--) {
      if (valuesList.get(i) == null) {
        if (nullMap != null) {
          nullMap.put(measurementsList.get(i), valuesList.get(i));
        }
        valuesList.remove(i);
        measurementsList.remove(i);
        types.remove(i);
      }
    }
    if (valuesList.isEmpty()) {
      if (nullMap != null) {
        logger.info(SessionMessages.ALL_VALUES_NULL, deviceId, nullMap);
      }
      return true;
    } else if (nullMap != null) {
      logger.info(SessionMessages.SOME_VALUES_NULL, deviceId, nullMap);
    }
    return false;
  }

  /** Filter the null object of list。 */
  private void filterNullValueAndMeasurementWithStringType(
      List<String> prefixPaths,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<String>> valuesList) {
    for (int i = valuesList.size() - 1; i >= 0; i--) {
      List<String> values = valuesList.get(i);
      List<String> measurements = measurementsList.get(i);
      boolean isAllValueNull =
          filterNullValueAndMeasurementWithStringType(values, prefixPaths.get(i), measurements);
      if (isAllValueNull) {
        valuesList.remove(i);
        measurementsList.remove(i);
        times.remove(i);
        prefixPaths.remove(i);
      }
    }
    if (valuesList.isEmpty()) {
      throw new NoValidValueException(ALL_INSERT_DATA_IS_NULL);
    }
  }

  /**
   * When the value is null,filter this,don't use this measurement.
   *
   * @return true:all value is null;false:not all null value is null.
   */
  private boolean filterNullValueAndMeasurementWithStringType(
      List<String> valuesList, String deviceId, List<String> measurementsList) {
    Map<String, Object> nullMap = logger.isInfoEnabled() ? new HashMap<>() : null;
    for (int i = valuesList.size() - 1; i >= 0; i--) {
      if (valuesList.get(i) == null) {
        if (nullMap != null) {
          nullMap.put(measurementsList.get(i), valuesList.get(i));
        }
        valuesList.remove(i);
        measurementsList.remove(i);
      }
    }
    if (valuesList.isEmpty()) {
      if (nullMap != null) {
        logger.info(SessionMessages.ALL_VALUES_NULL, deviceId, nullMap);
      }
      return true;
    } else if (nullMap != null) {
      logger.info(SessionMessages.SOME_VALUES_NULL, deviceId, nullMap);
    }
    return false;
  }

  private boolean hasNull(List valuesList) {
    boolean haveNull = false;
    for (int i1 = 0; i1 < valuesList.size(); i1++) {
      Object o = valuesList.get(i1);
      if (o instanceof List) {
        List o1 = (List) o;
        if (hasNull(o1)) {
          haveNull = true;
          break;
        }
      } else {
        if (o == null) {
          haveNull = true;
          break;
        }
      }
    }
    return haveNull;
  }

  /**
   * Insert aligned multiple rows, which can reduce the overhead of network. This method is just
   * like jdbc executeBatch, we pack some insert request in batch and send them to server. If you
   * want improve your performance, please see insertTablet method
   *
   * <p>Each row is independent, which could have different prefixPath, time, number of
   * subMeasurements
   *
   * @see Session#insertTablet(Tablet)
   */
  @Override
  public void insertAlignedRecords(
      List<String> deviceIds,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<String>> valuesList)
      throws IoTDBConnectionException, StatementExecutionException {
    int len = deviceIds.size();
    if (len != times.size() || len != measurementsList.size() || len != valuesList.size()) {
      throw new IllegalArgumentException(
          SessionMessages
              .EXCEPTION_PREFIXPATHS_TIMES_SUBMEASUREMENTSLIST_VALUESLIST_S_SIZE_SHOULD_EQUAL_1465011C);
    }
    if (enableRedirection) {
      insertStringRecordsWithLeaderCache(deviceIds, times, measurementsList, valuesList, true);
    } else {
      TSInsertStringRecordsReq request;
      try {
        request =
            filterAndGenTSInsertStringRecordsReq(
                deviceIds, times, measurementsList, valuesList, true);
      } catch (NoValidValueException e) {
        logger.warn(ALL_VALUES_ARE_NULL_MULTI_DEVICES, deviceIds, times, measurementsList);
        return;
      }

      try {
        getDefaultSessionConnection().insertRecords(request);
      } catch (RedirectException ignored) {
      }
    }
  }

  private void insertStringRecordsWithLeaderCache(
      List<String> deviceIds,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<String>> valuesList,
      boolean isAligned)
      throws IoTDBConnectionException, StatementExecutionException {
    Map<SessionConnection, TSInsertStringRecordsReq> recordsGroup = new HashMap<>();
    for (int i = 0; i < deviceIds.size(); i++) {
      final SessionConnection connection = getSessionConnection(deviceIds.get(i));
      TSInsertStringRecordsReq request =
          recordsGroup.getOrDefault(connection, new TSInsertStringRecordsReq());
      request.setIsAligned(isAligned);
      try {
        filterAndUpdateTSInsertStringRecordsReq(
            request, deviceIds.get(i), times.get(i), measurementsList.get(i), valuesList.get(i));
        recordsGroup.putIfAbsent(connection, request);
      } catch (NoValidValueException e) {
        logger.warn(
            ALL_VALUES_ARE_NULL,
            deviceIds.get(i),
            times.get(i),
            measurementsList.get(i).toString());
      }
    }
    if (recordsGroup.size() == 1) {
      insertOnce(recordsGroup, SessionConnection::insertRecords);
    } else {
      insertByGroup(recordsGroup, SessionConnection::insertRecords);
    }
  }

  private TSInsertStringRecordsReq filterAndGenTSInsertStringRecordsReq(
      List<String> prefixPaths,
      List<Long> time,
      List<List<String>> measurements,
      List<List<String>> values,
      boolean isAligned) {
    if (hasNull(values)) {
      values = changeToArrayListWithStringType(values);
      measurements = changeToArrayListWithStringType(measurements);
      prefixPaths = new ArrayList<>(prefixPaths);
      time = new ArrayList<>(time);
      filterNullValueAndMeasurementWithStringType(prefixPaths, time, measurements, values);
    }
    return genTSInsertStringRecordsReq(prefixPaths, time, measurements, values, isAligned);
  }

  private List<List<String>> changeToArrayListWithStringType(List<List<String>> values) {
    if (!(values instanceof ArrayList)) {
      values = new ArrayList<>(values);
    }
    for (int i = 0; i < values.size(); i++) {
      List<String> currentValue = values.get(i);
      if (!(currentValue instanceof ArrayList)) {
        values.set(i, new ArrayList<>(currentValue));
      }
    }
    return values;
  }

  private List<List<Object>> changeToArrayList(List<List<Object>> values) {
    if (!(values instanceof ArrayList)) {
      values = new ArrayList<>(values);
    }
    for (int i = 0; i < values.size(); i++) {
      List<Object> currentValue = values.get(i);
      if (!(currentValue instanceof ArrayList)) {
        values.set(i, new ArrayList<>(currentValue));
      }
    }
    return values;
  }

  private List<List<TSDataType>> changeToArrayListWithTSDataType(List<List<TSDataType>> values) {
    if (!(values instanceof ArrayList)) {
      values = new ArrayList<>(values);
    }
    for (int i = 0; i < values.size(); i++) {
      List<TSDataType> currentValue = values.get(i);
      if (!(currentValue instanceof ArrayList)) {
        values.set(i, new ArrayList<>(currentValue));
      }
    }
    return values;
  }

  private TSInsertStringRecordsReq genTSInsertStringRecordsReq(
      List<String> prefixPaths,
      List<Long> time,
      List<List<String>> measurements,
      List<List<String>> values,
      boolean isAligned) {
    TSInsertStringRecordsReq request = new TSInsertStringRecordsReq();

    request.setPrefixPaths(prefixPaths);
    request.setTimestamps(time);
    request.setMeasurementsList(measurements);
    request.setValuesList(values);
    request.setIsAligned(isAligned);
    return request;
  }

  private void filterAndUpdateTSInsertStringRecordsReq(
      TSInsertStringRecordsReq request,
      String deviceId,
      long time,
      List<String> measurements,
      List<String> values) {
    if (hasNull(values)) {
      measurements = new ArrayList<>(measurements);
      values = new ArrayList<>(values);
      boolean isAllValueNull =
          filterNullValueAndMeasurementWithStringType(values, deviceId, measurements);
      if (isAllValueNull) {
        throw new NoValidValueException(ALL_INSERT_DATA_IS_NULL);
      }
    }
    updateTSInsertStringRecordsReq(request, deviceId, time, measurements, values);
  }

  private void updateTSInsertStringRecordsReq(
      TSInsertStringRecordsReq request,
      String deviceId,
      long time,
      List<String> measurements,
      List<String> values) {
    request.addToPrefixPaths(deviceId);
    request.addToTimestamps(time);
    request.addToMeasurementsList(measurements);
    request.addToValuesList(values);
  }

  /**
   * Insert multiple rows, which can reduce the overhead of network. This method is just like jdbc
   * executeBatch, we pack some insert request in batch and send them to server. If you want improve
   * your performance, please see insertTablet method
   *
   * <p>Each row is independent, which could have different deviceId, time, number of measurements
   *
   * @see Session#insertTablet(Tablet)
   */
  @Override
  public void insertRecords(
      List<String> deviceIds,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList)
      throws IoTDBConnectionException, StatementExecutionException {
    int len = deviceIds.size();
    if (len != times.size() || len != measurementsList.size() || len != valuesList.size()) {
      throw new IllegalArgumentException(
          SessionMessages
              .EXCEPTION_DEVICEIDS_TIMES_MEASUREMENTSLIST_VALUESLIST_S_SIZE_SHOULD_EQUAL_EC87D88B);
    }
    // judge if convert records to tablets.
    if (enableRecordsAutoConvertTablet && len >= MIN_RECORDS_SIZE) {
      Set<String> deviceSet = new HashSet<>(deviceIds);
      if ((double) deviceSet.size() / deviceIds.size() <= CONVERT_THRESHOLD
          && judgeConvertOfMultiDevice(deviceIds, measurementsList)) {
        convertToTabletsAndInsert(
            deviceIds, times, measurementsList, typesList, valuesList, deviceSet.size(), false);
        return;
      }
    }
    // insert records
    if (enableRedirection) {
      insertRecordsWithLeaderCache(
          deviceIds, times, measurementsList, typesList, valuesList, false);
    } else {
      TSInsertRecordsReq request;
      try {
        request =
            filterAndGenTSInsertRecordsReq(
                deviceIds, times, measurementsList, typesList, valuesList, false);
      } catch (NoValidValueException e) {
        logger.warn(ALL_VALUES_ARE_NULL_MULTI_DEVICES, deviceIds, times, measurementsList);
        return;
      }
      try {
        getDefaultSessionConnection().insertRecords(request);
      } catch (RedirectException ignored) {
      }
    }
  }

  /**
   * Insert aligned multiple rows, which can reduce the overhead of network. This method is just
   * like jdbc executeBatch, we pack some insert request in batch and send them to server. If you
   * want improve your performance, please see insertTablet method
   *
   * <p>Each row is independent, which could have different prefixPath, time, number of
   * subMeasurements
   *
   * @see Session#insertTablet(Tablet)
   */
  @Override
  public void insertAlignedRecords(
      List<String> deviceIds,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList)
      throws IoTDBConnectionException, StatementExecutionException {
    int len = deviceIds.size();
    if (len != times.size() || len != measurementsList.size() || len != valuesList.size()) {
      throw new IllegalArgumentException(
          SessionMessages
              .EXCEPTION_PREFIXPATHS_TIMES_SUBMEASUREMENTSLIST_VALUESLIST_S_SIZE_SHOULD_EQUAL_1465011C);
    }
    // judge if convert records to tablets.
    if (enableRecordsAutoConvertTablet && len >= MIN_RECORDS_SIZE) {
      Set<String> deviceSet = new HashSet<>(deviceIds);
      if ((double) deviceSet.size() / deviceIds.size() <= CONVERT_THRESHOLD
          && judgeConvertOfMultiDevice(deviceIds, measurementsList)) {

        convertToTabletsAndInsert(
            deviceIds, times, measurementsList, typesList, valuesList, deviceSet.size(), true);
        return;
      }
    }
    if (enableRedirection) {
      insertRecordsWithLeaderCache(deviceIds, times, measurementsList, typesList, valuesList, true);
    } else {
      TSInsertRecordsReq request;
      try {
        request =
            filterAndGenTSInsertRecordsReq(
                deviceIds, times, measurementsList, typesList, valuesList, true);
      } catch (NoValidValueException e) {
        logger.warn(ALL_VALUES_ARE_NULL_MULTI_DEVICES, deviceIds, times, measurementsList);
        return;
      }
      try {
        getDefaultSessionConnection().insertRecords(request);
      } catch (RedirectException ignored) {
      }
    }
  }

  /**
   * Insert multiple rows, which can reduce the overhead of network. This method is just like jdbc
   * executeBatch, we pack some insert request in batch and send them to server. If you want improve
   * your performance, please see insertTablet method
   *
   * <p>Each row could have same deviceId but different time, number of measurements
   *
   * @see Session#insertTablet(Tablet)
   */
  @Override
  public void insertRecordsOfOneDevice(
      String deviceId,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList)
      throws IoTDBConnectionException, StatementExecutionException {
    insertRecordsOfOneDevice(deviceId, times, measurementsList, typesList, valuesList, false);
  }

  /**
   * Insert multiple rows, which can reduce the overhead of network. This method is just like jdbc
   * executeBatch, we pack some insert request in batch and send them to server. If you want improve
   * your performance, please see insertTablet method
   *
   * <p>Each row could have same deviceId but different time, number of measurements
   *
   * @param haveSorted deprecated, whether the times have been sorted
   * @see Session#insertTablet(Tablet)
   */
  @Override
  public void insertRecordsOfOneDevice(
      String deviceId,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList,
      boolean haveSorted)
      throws IoTDBConnectionException, StatementExecutionException {
    int len = times.size();
    if (len != measurementsList.size() || len != valuesList.size()) {
      throw new IllegalArgumentException(VALUES_SIZE_SHOULD_BE_EQUAL);
    }
    if (enableRecordsAutoConvertTablet
        && len >= MIN_RECORDS_SIZE
        && judgeConvertOfOneDevice(measurementsList)) {
      convertToTabletAndInsert(deviceId, times, measurementsList, typesList, valuesList, false);
      return;
    }
    TSInsertRecordsOfOneDeviceReq request;
    try {
      request =
          filterAndGenTSInsertRecordsOfOneDeviceReq(
              deviceId, times, measurementsList, typesList, valuesList, haveSorted, false);
    } catch (NoValidValueException e) {
      logger.warn(ALL_VALUES_ARE_NULL_WITH_TIME, deviceId, times, measurementsList);
      return;
    }
    try {
      getSessionConnection(deviceId).insertRecordsOfOneDevice(request);
    } catch (RedirectException e) {
      handleRedirection(deviceId, e.getEndPoint());
    } catch (IoTDBConnectionException e) {
      if (enableRedirection
          && deviceIdToEndpoint != null
          && !deviceIdToEndpoint.isEmpty()
          && deviceIdToEndpoint.get(deviceId) != null) {
        logger.warn(SESSION_CANNOT_CONNECT, deviceIdToEndpoint.get(deviceId));
        deviceIdToEndpoint.remove(deviceId);

        // reconnect with default connection
        try {
          getDefaultSessionConnection().insertRecordsOfOneDevice(request);
        } catch (RedirectException ignored) {
        }
      } else {
        throw e;
      }
    }
  }

  /**
   * Insert multiple rows with String format data, which can reduce the overhead of network. This
   * method is just like jdbc executeBatch, we pack some insert request in batch and send them to
   * server. If you want improve your performance, please see insertTablet method
   *
   * <p>Each row could have same deviceId but different time, number of measurements, number of
   * values as String
   *
   * @param haveSorted deprecated, whether the times have been sorted
   */
  @Override
  public void insertStringRecordsOfOneDevice(
      String deviceId,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<String>> valuesList,
      boolean haveSorted)
      throws IoTDBConnectionException, StatementExecutionException {
    int len = times.size();
    if (len != measurementsList.size() || len != valuesList.size()) {
      throw new IllegalArgumentException(VALUES_SIZE_SHOULD_BE_EQUAL);
    }
    TSInsertStringRecordsOfOneDeviceReq req;
    try {
      req =
          filterAndGenTSInsertStringRecordsOfOneDeviceReq(
              deviceId, times, measurementsList, valuesList, haveSorted, false);
    } catch (NoValidValueException e) {
      logger.warn(ALL_VALUES_ARE_NULL_WITH_TIME, deviceId, times, measurementsList);
      return;
    }
    try {
      getSessionConnection(deviceId).insertStringRecordsOfOneDevice(req);
    } catch (RedirectException e) {
      handleRedirection(deviceId, e.getEndPoint());
    } catch (IoTDBConnectionException e) {
      if (enableRedirection
          && deviceIdToEndpoint != null
          && !deviceIdToEndpoint.isEmpty()
          && deviceIdToEndpoint.get(deviceId) != null) {
        logger.warn(SESSION_CANNOT_CONNECT, deviceIdToEndpoint.get(deviceId));
        deviceIdToEndpoint.remove(deviceId);

        // reconnect with default connection
        try {
          getDefaultSessionConnection().insertStringRecordsOfOneDevice(req);
        } catch (RedirectException ignored) {
        }
      } else {
        throw e;
      }
    }
  }

  /**
   * Insert multiple rows with String format data, which can reduce the overhead of network. This
   * method is just like jdbc executeBatch, we pack some insert request in batch and send them to
   * server. If you want improve your performance, please see insertTablet method
   *
   * <p>Each row could have same deviceId but different time, number of measurements, number of
   * values as String
   */
  @Override
  public void insertStringRecordsOfOneDevice(
      String deviceId,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<String>> valuesList)
      throws IoTDBConnectionException, StatementExecutionException {
    insertStringRecordsOfOneDevice(deviceId, times, measurementsList, valuesList, false);
  }

  /**
   * Insert aligned multiple rows, which can reduce the overhead of network. This method is just
   * like jdbc executeBatch, we pack some insert request in batch and send them to server. If you
   * want improve your performance, please see insertTablet method
   *
   * <p>Each row could have same prefixPath but different time, number of measurements
   *
   * @see Session#insertTablet(Tablet)
   */
  @Override
  public void insertAlignedRecordsOfOneDevice(
      String deviceId,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList)
      throws IoTDBConnectionException, StatementExecutionException {
    insertAlignedRecordsOfOneDevice(
        deviceId, times, measurementsList, typesList, valuesList, false);
  }

  /**
   * Insert aligned multiple rows, which can reduce the overhead of network. This method is just
   * like jdbc executeBatch, we pack some insert request in batch and send them to server. If you
   * want improve your performance, please see insertTablet method
   *
   * <p>Each row could have same prefixPath but different time, number of measurements
   *
   * @param haveSorted deprecated, whether the times have been sorted
   * @see Session#insertTablet(Tablet)
   */
  @Override
  public void insertAlignedRecordsOfOneDevice(
      String deviceId,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList,
      boolean haveSorted)
      throws IoTDBConnectionException, StatementExecutionException {
    int len = times.size();
    if (len != measurementsList.size() || len != valuesList.size()) {
      throw new IllegalArgumentException(
          SessionMessages
              .EXCEPTION_TIMES_SUBMEASUREMENTSLIST_VALUESLIST_S_SIZE_SHOULD_EQUAL_002C539A);
    }
    if (enableRecordsAutoConvertTablet
        && len >= MIN_RECORDS_SIZE
        && judgeConvertOfOneDevice(measurementsList)) {
      convertToTabletAndInsert(deviceId, times, measurementsList, typesList, valuesList, true);
      return;
    }
    TSInsertRecordsOfOneDeviceReq request;
    try {
      request =
          filterAndGenTSInsertRecordsOfOneDeviceReq(
              deviceId, times, measurementsList, typesList, valuesList, haveSorted, true);
    } catch (NoValidValueException e) {
      logger.warn(ALL_VALUES_ARE_NULL_WITH_TIME, deviceId, times, measurementsList);
      return;
    }
    try {
      getSessionConnection(deviceId).insertRecordsOfOneDevice(request);
    } catch (RedirectException e) {
      handleRedirection(deviceId, e.getEndPoint());
    } catch (IoTDBConnectionException e) {
      if (enableRedirection
          && deviceIdToEndpoint != null
          && !deviceIdToEndpoint.isEmpty()
          && deviceIdToEndpoint.get(deviceId) != null) {
        logger.warn(SESSION_CANNOT_CONNECT, deviceIdToEndpoint.get(deviceId));
        deviceIdToEndpoint.remove(deviceId);

        // reconnect with default connection
        try {
          getDefaultSessionConnection().insertRecordsOfOneDevice(request);
        } catch (RedirectException ignored) {
        }
      } else {
        throw e;
      }
    }
  }

  /**
   * Insert multiple rows with String format data, which can reduce the overhead of network. This
   * method is just like jdbc executeBatch, we pack some insert request in batch and send them to
   * server. If you want improve your performance, please see insertTablet method
   *
   * <p>Each row could have same deviceId but different time, number of measurements, number of
   * values as String
   *
   * @param haveSorted deprecated, whether the times have been sorted
   */
  @Override
  public void insertAlignedStringRecordsOfOneDevice(
      String deviceId,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<String>> valuesList,
      boolean haveSorted)
      throws IoTDBConnectionException, StatementExecutionException {
    int len = times.size();
    if (len != measurementsList.size() || len != valuesList.size()) {
      throw new IllegalArgumentException(VALUES_SIZE_SHOULD_BE_EQUAL);
    }
    TSInsertStringRecordsOfOneDeviceReq req;
    try {
      req =
          filterAndGenTSInsertStringRecordsOfOneDeviceReq(
              deviceId, times, measurementsList, valuesList, haveSorted, true);
    } catch (NoValidValueException e) {
      logger.warn(ALL_VALUES_ARE_NULL_WITH_TIME, deviceId, times, measurementsList);
      return;
    }
    try {
      getSessionConnection(deviceId).insertStringRecordsOfOneDevice(req);
    } catch (RedirectException e) {
      handleRedirection(deviceId, e.getEndPoint());
    } catch (IoTDBConnectionException e) {
      if (enableRedirection
          && deviceIdToEndpoint != null
          && !deviceIdToEndpoint.isEmpty()
          && deviceIdToEndpoint.get(deviceId) != null) {
        logger.warn(SESSION_CANNOT_CONNECT, deviceIdToEndpoint.get(deviceId));
        deviceIdToEndpoint.remove(deviceId);

        // reconnect with default connection
        try {
          getDefaultSessionConnection().insertStringRecordsOfOneDevice(req);
        } catch (RedirectException ignored) {
        }
      } else {
        throw e;
      }
    }
  }

  /**
   * Insert aligned multiple rows with String format data, which can reduce the overhead of network.
   * This method is just like jdbc executeBatch, we pack some insert request in batch and send them
   * to server. If you want improve your performance, please see insertTablet method
   *
   * <p>Each row could have same prefixPath but different time, number of measurements, number of
   * values as String
   *
   * @see Session#insertTablet(Tablet)
   */
  @Override
  public void insertAlignedStringRecordsOfOneDevice(
      String deviceId,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<String>> valuesList)
      throws IoTDBConnectionException, StatementExecutionException {
    insertAlignedStringRecordsOfOneDevice(deviceId, times, measurementsList, valuesList, false);
  }

  private TSInsertRecordsOfOneDeviceReq filterAndGenTSInsertRecordsOfOneDeviceReq(
      String prefixPath,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList,
      boolean haveSorted,
      boolean isAligned)
      throws IoTDBConnectionException {
    if (hasNull(valuesList)) {
      measurementsList = changeToArrayListWithStringType(measurementsList);
      valuesList = changeToArrayList(valuesList);
      typesList = changeToArrayListWithTSDataType(typesList);
      times = new ArrayList<>(times);
      filterNullValueAndMeasurementOfOneDevice(
          prefixPath, times, measurementsList, typesList, valuesList);
    }
    return genTSInsertRecordsOfOneDeviceReq(
        prefixPath, times, measurementsList, typesList, valuesList, haveSorted, isAligned);
  }

  private TSInsertRecordsOfOneDeviceReq genTSInsertRecordsOfOneDeviceReq(
      String prefixPath,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList,
      boolean haveSorted,
      boolean isAligned)
      throws IoTDBConnectionException {
    // check params size
    int len = times.size();
    if (len != measurementsList.size() || len != valuesList.size()) {
      throw new IllegalArgumentException(VALUES_SIZE_SHOULD_BE_EQUAL);
    }

    if (!checkSorted(times)) {
      // sort
      int[] index = sortedIndex(times);
      times = sortList(times, index);
      // sort measurementList
      measurementsList = sortList(measurementsList, index);
      // sort typesList
      typesList = sortList(typesList, index);
      // sort values
      valuesList = sortList(valuesList, index);
    }

    TSInsertRecordsOfOneDeviceReq request = new TSInsertRecordsOfOneDeviceReq();
    request.setPrefixPath(prefixPath);
    request.setTimestamps(times);
    request.setMeasurementsList(measurementsList);
    List<ByteBuffer> buffersList =
        objectValuesListToByteBufferList(valuesList, typesList, measurementsList);
    request.setValuesList(buffersList);
    request.setIsAligned(isAligned);
    return request;
  }

  private TSInsertStringRecordsOfOneDeviceReq filterAndGenTSInsertStringRecordsOfOneDeviceReq(
      String prefixPath,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<String>> valuesList,
      boolean haveSorted,
      boolean isAligned) {
    if (hasNull(valuesList)) {
      measurementsList = changeToArrayListWithStringType(measurementsList);
      valuesList = changeToArrayListWithStringType(valuesList);
      times = new ArrayList<>(times);
      filterNullValueAndMeasurementWithStringTypeOfOneDevice(
          times, prefixPath, measurementsList, valuesList);
    }
    return genTSInsertStringRecordsOfOneDeviceReq(
        prefixPath, times, measurementsList, valuesList, haveSorted, isAligned);
  }

  private TSInsertStringRecordsOfOneDeviceReq genTSInsertStringRecordsOfOneDeviceReq(
      String prefixPath,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<String>> valuesList,
      boolean haveSorted,
      boolean isAligned) {
    // check params size
    int len = times.size();
    if (len != measurementsList.size() || len != valuesList.size()) {
      throw new IllegalArgumentException(VALUES_SIZE_SHOULD_BE_EQUAL);
    }

    if (!checkSorted(times)) {
      int[] index = sortedIndex(times);
      times = sortList(times, index);
      // sort measurementsList
      measurementsList = sortList(measurementsList, index);
      // sort valuesList
      valuesList = sortList(valuesList, index);
    }

    TSInsertStringRecordsOfOneDeviceReq req = new TSInsertStringRecordsOfOneDeviceReq();
    req.setPrefixPath(prefixPath);
    req.setTimestamps(times);
    req.setMeasurementsList(measurementsList);
    req.setValuesList(valuesList);
    req.setIsAligned(isAligned);
    return req;
  }

  /**
   * Sort the input source list.
   *
   * <p>e.g. source: [1,2,3,4,5], index:[1,0,3,2,4], return : [2,1,4,3,5]
   *
   * @param source Input list
   * @param index return order
   * @param <T> Input type
   * @return ordered list
   */
  private static <T> List<T> sortList(List<T> source, int[] index) {
    List<T> sortedList = new ArrayList<>(index.length);
    for (int position : index) {
      sortedList.add(source.get(position));
    }
    return sortedList;
  }

  private static List<Integer> toDataTypeOrdinals(List<TSDataType> dataTypes) {
    List<Integer> ordinals = new ArrayList<>(dataTypes.size());
    for (TSDataType dataType : dataTypes) {
      ordinals.add(dataType.ordinal());
    }
    return ordinals;
  }

  private static List<Integer> toEncodingOrdinals(List<TSEncoding> encodings) {
    List<Integer> ordinals = new ArrayList<>(encodings.size());
    for (TSEncoding encoding : encodings) {
      ordinals.add(encoding.ordinal());
    }
    return ordinals;
  }

  private static List<Integer> toCompressionOrdinals(List<CompressionType> compressors) {
    List<Integer> ordinals = new ArrayList<>(compressors.size());
    for (CompressionType compression : compressors) {
      ordinals.add((int) compression.serialize());
    }
    return ordinals;
  }

  private static List<Byte> toEnumOrdinalsAsBytes(List<? extends Enum<?>> enumValues) {
    List<Byte> ordinals = new ArrayList<>(enumValues.size());
    for (Enum<?> enumValue : enumValues) {
      ordinals.add((byte) enumValue.ordinal());
    }
    return ordinals;
  }

  private static List<String> replaceNullStrings(List<String> values) {
    if (values == null) {
      return null;
    }
    List<String> replacedValues = new ArrayList<>(values.size());
    for (String value : values) {
      replacedValues.add(value != null ? value : "");
    }
    return replacedValues;
  }

  private static List<Map<String, String>> replaceNullMaps(List<Map<String, String>> values) {
    if (values == null) {
      return null;
    }
    List<Map<String, String>> replacedValues = new ArrayList<>(values.size());
    for (Map<String, String> value : values) {
      replacedValues.add(value != null ? value : new HashMap<>());
    }
    return replacedValues;
  }

  private List<ByteBuffer> objectValuesListToByteBufferList(
      List<List<Object>> valuesList,
      List<List<TSDataType>> typesList,
      List<List<String>> measurementsList)
      throws IoTDBConnectionException {
    List<ByteBuffer> buffersList = new ArrayList<>(valuesList.size());
    for (int i = 0; i < valuesList.size(); i++) {
      ByteBuffer buffer =
          SessionUtils.getValueBuffer(typesList.get(i), valuesList.get(i), measurementsList.get(i));
      buffersList.add(buffer);
    }
    return buffersList;
  }

  private void insertRecordsWithLeaderCache(
      List<String> deviceIds,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList,
      boolean isAligned)
      throws IoTDBConnectionException, StatementExecutionException {
    Map<SessionConnection, TSInsertRecordsReq> recordsGroup = new HashMap<>();
    for (int i = 0; i < deviceIds.size(); i++) {
      final SessionConnection connection = getSessionConnection(deviceIds.get(i));
      TSInsertRecordsReq request = recordsGroup.getOrDefault(connection, new TSInsertRecordsReq());
      request.setIsAligned(isAligned);
      try {
        filterAndUpdateTSInsertRecordsReq(
            request,
            deviceIds.get(i),
            times.get(i),
            measurementsList.get(i),
            typesList.get(i),
            valuesList.get(i));
        recordsGroup.putIfAbsent(connection, request);
      } catch (NoValidValueException e) {
        logger.warn(
            SessionMessages
                .LOG_ALL_VALUES_NULL_SUBMISSION_IGNORED_DEVICEID_ARG_TIME_ARG_MEASUREMENTS_07AFDDFE,
            deviceIds.get(i),
            times.get(i),
            measurementsList.get(i));
      }
    }
    if (recordsGroup.size() == 1) {
      insertOnce(recordsGroup, SessionConnection::insertRecords);
    } else {
      insertByGroup(recordsGroup, SessionConnection::insertRecords);
    }
  }

  private TSInsertRecordsReq filterAndGenTSInsertRecordsReq(
      List<String> deviceIds,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList,
      boolean isAligned)
      throws IoTDBConnectionException {
    if (hasNull(valuesList)) {
      measurementsList = changeToArrayListWithStringType(measurementsList);
      valuesList = changeToArrayList(valuesList);
      deviceIds = new ArrayList<>(deviceIds);
      times = new ArrayList<>(times);
      typesList = changeToArrayListWithTSDataType(typesList);
      filterNullValueAndMeasurement(deviceIds, times, measurementsList, valuesList, typesList);
    }
    return genTSInsertRecordsReq(
        deviceIds, times, measurementsList, typesList, valuesList, isAligned);
  }

  private TSInsertRecordsReq genTSInsertRecordsReq(
      List<String> deviceIds,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList,
      boolean isAligned)
      throws IoTDBConnectionException {
    TSInsertRecordsReq request = new TSInsertRecordsReq();
    request.setPrefixPaths(deviceIds);
    request.setTimestamps(times);
    request.setMeasurementsList(measurementsList);
    request.setIsAligned(isAligned);
    List<ByteBuffer> buffersList =
        objectValuesListToByteBufferList(valuesList, typesList, measurementsList);
    request.setValuesList(buffersList);
    return request;
  }

  private void filterAndUpdateTSInsertRecordsReq(
      TSInsertRecordsReq request,
      String deviceId,
      Long time,
      List<String> measurements,
      List<TSDataType> types,
      List<Object> values)
      throws IoTDBConnectionException {
    if (hasNull(values)) {
      measurements = new ArrayList<>(measurements);
      types = new ArrayList<>(types);
      values = new ArrayList<>(values);
      boolean isAllValuesNull =
          filterNullValueAndMeasurement(deviceId, measurements, types, values);
      if (isAllValuesNull) {
        throw new NoValidValueException(ALL_INSERT_DATA_IS_NULL);
      }
    }
    updateTSInsertRecordsReq(request, deviceId, time, measurements, types, values);
  }

  private void updateTSInsertRecordsReq(
      TSInsertRecordsReq request,
      String deviceId,
      Long time,
      List<String> measurements,
      List<TSDataType> types,
      List<Object> values)
      throws IoTDBConnectionException {
    request.addToPrefixPaths(deviceId);
    request.addToTimestamps(time);
    request.addToMeasurementsList(measurements);
    ByteBuffer buffer = SessionUtils.getValueBuffer(types, values, measurements);
    request.addToValuesList(buffer);
  }

  /**
   * insert the data of a device. For each timestamp, the number of measurements is the same.
   *
   * <p>a Tablet example: device1 time s1, s2, s3 1, 1, 1, 1 2, 2, 2, 2 3, 3, 3, 3
   *
   * <p>times in Tablet may be not in ascending order
   *
   * @param tablet data batch
   */
  @Override
  public void insertTablet(Tablet tablet)
      throws StatementExecutionException, IoTDBConnectionException {
    insertTablet(tablet, false);
  }

  /**
   * insert a Tablet
   *
   * @param tablet data batch
   * @param sorted deprecated, whether times in Tablet are in ascending order
   */
  @Override
  public void insertTablet(Tablet tablet, boolean sorted)
      throws IoTDBConnectionException, StatementExecutionException {
    TSInsertTabletReq request = genTSInsertTabletReq(tablet, sorted, false);
    if (request == null) {
      logger.warn(
          ALL_VALUES_ARE_NULL,
          tablet.getDeviceId(),
          tablet.getRowSize() > 0 ? tablet.getTimestamp(0) : null,
          tablet.getSchemas());
      return;
    }
    insertTabletInternal(tablet, request);
  }

  private void insertTabletInternal(Tablet tablet, TSInsertTabletReq request)
      throws IoTDBConnectionException, StatementExecutionException {
    try {
      getSessionConnection(tablet.getDeviceId()).insertTablet(request);
    } catch (RedirectException e) {
      handleRedirection(tablet.getDeviceId(), e.getEndPoint());
    } catch (IoTDBConnectionException e) {
      if (enableRedirection
          && deviceIdToEndpoint != null
          && !deviceIdToEndpoint.isEmpty()
          && deviceIdToEndpoint.get(tablet.getDeviceId()) != null) {
        logger.warn(SESSION_CANNOT_CONNECT, deviceIdToEndpoint.get(tablet.getDeviceId()));
        deviceIdToEndpoint.remove(tablet.getDeviceId());

        // reconnect with default connection
        try {
          getDefaultSessionConnection().insertTablet(request);
        } catch (RedirectException ignored) {
        }
      } else {
        throw e;
      }
    }
  }

  /**
   * Tests a table-model tablet without writing data or changing metadata. Analysis and later stages
   * require existing schema, devices and partitions, and must not require attribute updates.
   */
  public void testInsertRelationalTablet(Tablet tablet, TestInsertStage stage)
      throws IoTDBConnectionException, StatementExecutionException {
    Objects.requireNonNull(
        stage, SessionMessages.EXCEPTION_TEST_INSERTION_STAGE_MUST_NOT_BE_NULL_EC9D4E51);
    TSInsertTabletReq request = genTSInsertTabletReq(tablet, false, false);
    if (request == null) {
      throw new StatementExecutionException(
          SessionMessages.EXCEPTION_TEST_INSERTION_HAS_NO_NON_NULL_VALUES_40F5D116);
    }
    request.setWriteToTable(true);
    getDefaultSessionConnection()
        .testInsert(new TSTestInsertReq(0, stage.getValue()).setTablet(request));
  }

  /**
   * insert a relational Tablet. Note: This method is for internal use only, we do not guarantee
   * compatibility with subsequent versions.
   *
   * <p>A multi-device Tablet may be written to multiple DataNodes. The operation is not atomic;
   * some rows may be persisted even if an error is returned.
   *
   * @param tablet data batch
   */
  public void insertRelationalTablet(Tablet tablet)
      throws IoTDBConnectionException, StatementExecutionException {
    insertRelationalTablet(tablet, null);
  }

  /**
   * Inserts a relational {@link Tablet} into the specified database for this invocation only.
   *
   * <p>A multi-device Tablet may be written to multiple DataNodes. The operation is not atomic;
   * some rows may be persisted even if an error is returned. Mixed-version clusters in which some
   * DataNodes do not support database-scoped Tablet insertion are not supported.
   *
   * @param tablet data batch
   * @param database target database; if null, use the current database of this session
   * @throws IoTDBConnectionException if there is an issue with the IoTDB connection
   * @throws StatementExecutionException if an error occurs while executing the statement
   */
  public void insertRelationalTablet(Tablet tablet, String database)
      throws IoTDBConnectionException, StatementExecutionException {
    String normalizedDatabase = normalizeTableModelDatabaseName(database);
    if (tablet.getRowSize() == 0) {
      return;
    }
    // Capture the effective database before grouping so a later USE cannot change cached routes.
    String routeDatabase = resolveTableModelRouteDatabase(normalizedDatabase);
    if (enableRedirection) {
      insertRelationalTabletWithLeaderCache(tablet, normalizedDatabase, routeDatabase);
    } else {
      TSInsertTabletReq request = genTSInsertTabletReq(tablet, false, false);
      if (request == null) {
        logger.warn(
            ALL_VALUES_ARE_NULL,
            tablet.getDeviceId(),
            tablet.getRowSize() > 0 ? tablet.getTimestamp(0) : null,
            tablet.getSchemas());
        return;
      }
      request.setWriteToTable(true);
      setRelationalRequestDatabase(request, normalizedDatabase);
      try {
        getDefaultSessionConnection().insertTablet(request);
      } catch (RedirectException ignored) {
      }
    }
  }

  private void insertRelationalTabletWithLeaderCache(
      Tablet tablet, String database, String routeDatabase)
      throws IoTDBConnectionException, StatementExecutionException {
    Map<SessionConnection, Tablet> relationalTabletGroup = new HashMap<>();
    Map<IDeviceID, TEndPoint> databaseToEndpoint = getTableModelDatabaseRoutes(routeDatabase);
    if (databaseToEndpoint.isEmpty()) {
      relationalTabletGroup.put(getDefaultSessionConnection(), tablet);
    } else if (SessionUtils.isTabletContainsSingleDevice(tablet)) {
      relationalTabletGroup.put(
          getSessionConnection(databaseToEndpoint, tablet.getDeviceID(0)), tablet);
    } else {
      for (int i = 0; i < tablet.getRowSize(); i++) {
        IDeviceID iDeviceID = tablet.getDeviceID(i);
        final SessionConnection connection = getSessionConnection(databaseToEndpoint, iDeviceID);
        int finalI = i;
        relationalTabletGroup.compute(
            connection,
            (k, v) -> {
              if (v == null) {
                List<String> measurements = new ArrayList<>(tablet.getSchemas().size());
                List<TSDataType> dataTypes = new ArrayList<>(tablet.getSchemas().size());
                tablet
                    .getSchemas()
                    .forEach(
                        schema -> {
                          measurements.add(schema.getMeasurementName());
                          dataTypes.add(schema.getType());
                        });
                v =
                    new Tablet(
                        tablet.getTableName(),
                        measurements,
                        dataTypes,
                        tablet.getColumnTypes(),
                        tablet.getRowSize());
              }
              for (int j = 0; j < v.getSchemas().size(); j++) {
                v.addValue(
                    v.getSchemas().get(j).getMeasurementName(),
                    v.getRowSize(),
                    tablet.getValue(finalI, j));
              }
              v.addTimestamp(v.getRowSize(), tablet.getTimestamp(finalI));
              return v;
            });
      }
    }
    if (relationalTabletGroup.size() == 1) {
      insertRelationalTabletOnce(relationalTabletGroup, database, routeDatabase);
    } else {
      insertRelationalTabletByGroup(relationalTabletGroup, database, routeDatabase);
    }
  }

  private void insertRelationalTabletOnce(
      Map<SessionConnection, Tablet> relationalTabletGroup, String database, String routeDatabase)
      throws IoTDBConnectionException, StatementExecutionException {
    Map.Entry<SessionConnection, Tablet> entry = relationalTabletGroup.entrySet().iterator().next();
    SessionConnection connection = entry.getKey();
    Tablet tablet = entry.getValue();
    TSInsertTabletReq request = genTSInsertTabletReq(tablet, false, false);
    if (request == null) {
      logger.warn(
          ALL_VALUES_ARE_NULL,
          tablet.getDeviceId(),
          tablet.getRowSize() > 0 ? tablet.getTimestamp(0) : null,
          tablet.getSchemas());
      return;
    }
    request.setWriteToTable(true);
    setRelationalRequestDatabase(request, database);
    try {
      connection.insertTablet(request);
    } catch (RedirectException e) {
      List<TEndPoint> endPointList = e.getEndPointList();
      Map<IDeviceID, TEndPoint> endPointMap = new HashMap<>();
      for (int i = 0; i < endPointList.size(); i++) {
        if (endPointList.get(i) != null) {
          endPointMap.put(tablet.getDeviceID(i), endPointList.get(i));
        }
      }
      endPointMap.forEach(
          (deviceId, endpoint) -> handleRedirection(routeDatabase, deviceId, endpoint));
    } catch (IoTDBConnectionException e) {
      if (endPointToSessionConnection != null && endPointToSessionConnection.size() > 1) {
        // remove the broken session
        removeBrokenSessionConnection(connection);
        try {
          getDefaultSessionConnection().insertTablet(request);
        } catch (RedirectException ignored) {
        }
      } else {
        throw e;
      }
    }
  }

  @SuppressWarnings({
    "squid:S3776"
  }) // ignore Cognitive Complexity of methods should not be too high
  private void insertRelationalTabletByGroup(
      Map<SessionConnection, Tablet> relationalTabletGroup, String database, String routeDatabase)
      throws IoTDBConnectionException, StatementExecutionException {
    List<CompletableFuture<Void>> completableFutures =
        relationalTabletGroup.entrySet().stream()
            .map(
                entry -> {
                  SessionConnection connection = entry.getKey();
                  Tablet subTablet = entry.getValue();
                  return CompletableFuture.runAsync(
                      () -> {
                        TSInsertTabletReq request = genTSInsertTabletReq(subTablet, false, false);
                        if (request == null) {
                          logger.warn(
                              ALL_VALUES_ARE_NULL,
                              subTablet.getDeviceId(),
                              subTablet.getRowSize() > 0 ? subTablet.getTimestamp(0) : null,
                              subTablet.getSchemas());
                          return;
                        }
                        request.setWriteToTable(true);
                        setRelationalRequestDatabase(request, database);
                        InsertConsumer<TSInsertTabletReq> insertConsumer =
                            SessionConnection::insertTablet;
                        try {
                          insertConsumer.insert(connection, request);
                        } catch (RedirectException e) {
                          List<TEndPoint> endPointList = e.getEndPointList();
                          Map<IDeviceID, TEndPoint> endPointMap = new HashMap<>();
                          for (int i = 0; i < endPointList.size(); i++) {
                            if (endPointList.get(i) != null) {
                              endPointMap.put(subTablet.getDeviceID(i), endPointList.get(i));
                            }
                          }
                          endPointMap.forEach(
                              (deviceId, endpoint) ->
                                  handleRedirection(routeDatabase, deviceId, endpoint));
                        } catch (StatementExecutionException e) {
                          throw new CompletionException(e);
                        } catch (IoTDBConnectionException e) {
                          // remove the broken session
                          removeBrokenSessionConnection(connection);
                          try {
                            insertConsumer.insert(getDefaultSessionConnection(), request);
                          } catch (IoTDBConnectionException | StatementExecutionException ex) {
                            throw new CompletionException(ex);
                          } catch (RedirectException ignored) {
                          }
                        }
                      },
                      OPERATION_EXECUTOR);
                })
            .collect(Collectors.toList());

    StringBuilder errMsgBuilder = new StringBuilder();
    List<Throwable> errors = new ArrayList<>();
    boolean unsupportedOperationFound = false;
    for (CompletableFuture<Void> completableFuture : completableFutures) {
      try {
        completableFuture.join();
      } catch (CompletionException completionException) {
        Throwable cause = completionException.getCause();
        logger.error(SessionMessages.MEET_ERROR_WHEN_ASYNC_INSERT, cause);
        if (cause instanceof IoTDBConnectionException) {
          throw (IoTDBConnectionException) cause;
        } else {
          errors.add(cause);
          if (cause instanceof StatementExecutionException
              && ((StatementExecutionException) cause).getStatusCode()
                  == TSStatusCode.UNSUPPORTED_OPERATION.getStatusCode()) {
            unsupportedOperationFound = true;
          }
          if (errMsgBuilder.length() > 0) {
            errMsgBuilder.append(";");
          }
          errMsgBuilder.append(cause.getMessage());
        }
      }
    }
    if (errMsgBuilder.length() > 0) {
      StatementExecutionException exception =
          unsupportedOperationFound
              ? new StatementExecutionException(
                  new TSStatus(TSStatusCode.UNSUPPORTED_OPERATION.getStatusCode())
                      .setMessage(errMsgBuilder.toString()))
              : new StatementExecutionException(errMsgBuilder.toString());
      errors.forEach(exception::addSuppressed);
      throw exception;
    }
  }

  private static void setRelationalRequestDatabase(TSInsertTabletReq request, String database) {
    if (database != null) {
      request.setDatabase(database);
    }
  }

  /**
   * insert the aligned timeseries data of a device. For each timestamp, the number of measurements
   * is the same.
   *
   * <p>a Tablet example: device1 time s1, s2, s3 1, 1, 1, 1 2, 2, 2, 2 3, 3, 3, 3
   *
   * <p>times in Tablet may be not in ascending order
   *
   * @param tablet data batch
   */
  @Override
  public void insertAlignedTablet(Tablet tablet)
      throws StatementExecutionException, IoTDBConnectionException {
    insertAlignedTablet(tablet, false);
  }

  /**
   * insert the aligned timeseries data of a device.
   *
   * @param tablet data batch
   * @param sorted deprecated, whether times in Tablet are in ascending order
   */
  @Override
  public void insertAlignedTablet(Tablet tablet, boolean sorted)
      throws IoTDBConnectionException, StatementExecutionException {
    TSInsertTabletReq request = genTSInsertTabletReq(tablet, sorted, true);
    if (request == null) {
      logger.warn(
          ALL_VALUES_ARE_NULL,
          tablet.getDeviceId(),
          tablet.getRowSize() > 0 ? tablet.getTimestamp(0) : null,
          tablet.getSchemas());
      return;
    }
    try {
      getSessionConnection(tablet.getDeviceId()).insertTablet(request);
    } catch (RedirectException e) {
      handleRedirection(tablet.getDeviceId(), e.getEndPoint());
    } catch (IoTDBConnectionException e) {
      if (enableRedirection
          && deviceIdToEndpoint != null
          && !deviceIdToEndpoint.isEmpty()
          && deviceIdToEndpoint.get(tablet.getDeviceId()) != null) {
        logger.warn(SESSION_CANNOT_CONNECT, deviceIdToEndpoint.get(tablet.getDeviceId()));
        deviceIdToEndpoint.remove(tablet.getDeviceId());

        // reconnect with default connection
        try {
          getDefaultSessionConnection().insertTablet(request);
        } catch (RedirectException ignored) {
        }
      } else {
        throw e;
      }
    }
  }

  private TSInsertTabletReq genTSInsertTabletReq(Tablet tablet, boolean sorted, boolean isAligned) {
    if (!checkSorted(tablet)) {
      sortTablet(tablet);
    }

    Tablet filtered = SessionUtils.filterNullColumns(tablet);
    if (filtered == null) {
      return null;
    }

    TSInsertTabletReq request = new TSInsertTabletReq();

    for (IMeasurementSchema measurementSchema : filtered.getSchemas()) {
      if (measurementSchema.getMeasurementName() == null) {
        throw new IllegalArgumentException(SessionMessages.MEASUREMENT_NON_NULL);
      }
      request.addToMeasurements(measurementSchema.getMeasurementName());
      request.addToTypes(measurementSchema.getType().ordinal());
    }

    request.setPrefixPath(filtered.getDeviceId());
    request.setIsAligned(isAligned);
    if (filtered.getColumnTypes() != null) {
      request.setColumnCategories(toEnumOrdinalsAsBytes(filtered.getColumnTypes()));
    }

    boolean trulyEnableRpcCompression =
        enableIoTDBRpcCompression && filtered.getRowSize() >= tabletCompressionMinRowSize;

    List<Byte> encodingTypes;
    if (trulyEnableRpcCompression) {
      encodingTypes = new ArrayList<>(filtered.getSchemas().size() + 1);
      encodingTypes.add(
          this.columnEncodersMap
              .getOrDefault(
                  TSDataType.INT64,
                  TSEncoding.valueOf(TSFileDescriptor.getInstance().getConfig().getTimeEncoder()))
              .serialize());
      for (IMeasurementSchema measurementSchema : filtered.getSchemas()) {
        if (measurementSchema.getMeasurementName() == null) {
          throw new IllegalArgumentException(SessionMessages.MEASUREMENT_NON_NULL);
        }
        encodingTypes.add(
            this.columnEncodersMap
                .getOrDefault(
                    measurementSchema.getType(),
                    TSFileDescriptor.getInstance()
                        .getConfig()
                        .getValueEncoder(measurementSchema.getType()))
                .serialize());
      }
    } else {
      encodingTypes =
          Collections.nCopies(filtered.getSchemas().size() + 1, TSEncoding.PLAIN.serialize());
    }

    TabletEncoder encoder =
        new TabletEncoder(
            trulyEnableRpcCompression ? this.compressionType : CompressionType.UNCOMPRESSED,
            encodingTypes.stream().map(TSEncoding::deserialize).collect(Collectors.toList()));

    request.setIsCompressed(trulyEnableRpcCompression);
    if (trulyEnableRpcCompression) {
      request.setCompressType(compressionType.serialize());
      request.setEncodingTypes(encodingTypes);
    }
    request.setTimestamps(encoder.encodeTime(filtered));
    request.setValues(encoder.encodeValues(filtered));

    request.setSize(filtered.getRowSize());
    return request;
  }

  /**
   * insert the data of several deivces. Given a deivce, for each timestamp, the number of
   * measurements is the same.
   *
   * <p>Times in each Tablet may not be in ascending order
   *
   * @param tablets data batch in multiple device
   */
  @Override
  public void insertTablets(Map<String, Tablet> tablets)
      throws IoTDBConnectionException, StatementExecutionException {
    insertTablets(tablets, false);
  }

  /**
   * insert the data of several devices. Given a device, for each timestamp, the number of
   * measurements is the same.
   *
   * @param tablets data batch in multiple device
   * @param sorted deprecated, whether times in each Tablet are in ascending order
   */
  @Override
  public void insertTablets(Map<String, Tablet> tablets, boolean sorted)
      throws IoTDBConnectionException, StatementExecutionException {
    if (enableRedirection) {
      insertTabletsWithLeaderCache(tabletMapToList(tablets), sorted, false);
    } else {
      insertTabletsWithDefaultConnection(new ArrayList<>(tablets.values()), sorted, false);
    }
  }

  /**
   * insert aligned data of several deivces. Given a deivce, for each timestamp, the number of
   * measurements is the same.
   *
   * <p>Times in each Tablet may not be in ascending order
   *
   * @param tablets data batch in multiple device
   */
  @Override
  public void insertAlignedTablets(Map<String, Tablet> tablets)
      throws IoTDBConnectionException, StatementExecutionException {
    insertAlignedTablets(tablets, false);
  }

  /**
   * insert aligned data of several devices. Given a device, for each timestamp, the number of
   * measurements is the same.
   *
   * @param tablets data batch in multiple device
   * @param sorted deprecated, whether times in each Tablet are in ascending order
   */
  @Override
  public void insertAlignedTablets(Map<String, Tablet> tablets, boolean sorted)
      throws IoTDBConnectionException, StatementExecutionException {
    if (enableRedirection) {
      insertTabletsWithLeaderCache(tabletMapToList(tablets), sorted, true);
    } else {
      insertTabletsWithDefaultConnection(new ArrayList<>(tablets.values()), sorted, true);
    }
  }

  /**
   * Inserts several tablets of possibly the same device in one request. With redirection enabled,
   * each tablet is routed by its own device id, so tablets whose devices have the same leader are
   * sent to that leader together.
   *
   * @param tablets data batch, possibly several tablets per device
   */
  @Override
  public void insertTablets(List<Tablet> tablets)
      throws IoTDBConnectionException, StatementExecutionException {
    insertTabletList(tablets, false);
  }

  /**
   * Inserts several tablets of possibly the same aligned device in one request. With redirection
   * enabled, each tablet is routed by its own device id, so tablets whose devices have the same
   * leader are sent to that leader together.
   *
   * @param tablets data batch, possibly several tablets per device
   */
  @Override
  public void insertAlignedTablets(List<Tablet> tablets)
      throws IoTDBConnectionException, StatementExecutionException {
    insertTabletList(tablets, true);
  }

  private void insertTabletList(List<Tablet> tablets, boolean isAligned)
      throws IoTDBConnectionException, StatementExecutionException {
    if (enableRedirection) {
      List<KeyedTablet> keyedTablets = new ArrayList<>(tablets.size());
      for (Tablet tablet : tablets) {
        keyedTablets.add(new KeyedTablet(tablet.getDeviceId(), tablet));
      }
      insertTabletsWithLeaderCache(keyedTablets, false, isAligned);
    } else {
      insertTabletsWithDefaultConnection(tablets, false, isAligned);
    }
  }

  private void insertTabletsWithDefaultConnection(
      List<Tablet> tablets, boolean sorted, boolean isAligned)
      throws IoTDBConnectionException, StatementExecutionException {
    TSInsertTabletsReq request = genTSInsertTabletsReq(tablets, sorted, isAligned);
    if (request == null) {
      return;
    }
    try {
      getDefaultSessionConnection().insertTablets(request);
    } catch (RedirectException ignored) {
    }
  }

  /** A tablet and the key under which its leader is looked up in the leader cache. */
  private record KeyedTablet(String leaderCacheKey, Tablet tablet) {}

  /** Keys each tablet by its map key, which callers of the map methods may choose freely. */
  private static List<KeyedTablet> tabletMapToList(Map<String, Tablet> tablets) {
    return tablets.entrySet().stream()
        .map(entry -> new KeyedTablet(entry.getKey(), entry.getValue()))
        .toList();
  }

  /**
   * @param tablets the tablets to insert; the same leader cache key may occur several times
   */
  private void insertTabletsWithLeaderCache(
      List<KeyedTablet> tablets, boolean sorted, boolean isAligned)
      throws IoTDBConnectionException, StatementExecutionException {
    Map<SessionConnection, TSInsertTabletsReq> tabletGroup = new HashMap<>();
    for (KeyedTablet keyedTablet : tablets) {
      final SessionConnection connection = getSessionConnection(keyedTablet.leaderCacheKey());
      TSInsertTabletsReq request =
          tabletGroup.computeIfAbsent(connection, k -> new TSInsertTabletsReq());
      updateTSInsertTabletsReq(request, keyedTablet.tablet(), sorted, isAligned);
    }

    tabletGroup.entrySet().removeIf(e -> e.getValue().getPrefixPathsSize() == 0);
    if (tabletGroup.isEmpty()) {
      return;
    }

    if (tabletGroup.size() == 1) {
      insertOnce(tabletGroup, SessionConnection::insertTablets);
    } else {
      insertByGroup(tabletGroup, SessionConnection::insertTablets);
    }
  }

  private TSInsertTabletsReq genTSInsertTabletsReq(
      List<Tablet> tablets, boolean sorted, boolean isAligned) throws BatchExecutionException {
    TSInsertTabletsReq request = new TSInsertTabletsReq();
    if (tablets.isEmpty()) {
      throw new BatchExecutionException(SessionMessages.NO_TABLET_INSERTING);
    }
    for (Tablet tablet : tablets) {
      updateTSInsertTabletsReq(request, tablet, sorted, isAligned);
    }
    if (request.getPrefixPathsSize() == 0) {
      return null;
    }
    return request;
  }

  private void updateTSInsertTabletsReq(
      TSInsertTabletsReq request, Tablet tablet, boolean sorted, boolean isAligned) {
    if (!checkSorted(tablet)) {
      sortTablet(tablet);
    }
    Tablet filtered = SessionUtils.filterNullColumns(tablet);
    if (filtered == null) {
      logger.warn(
          ALL_VALUES_ARE_NULL,
          tablet.getDeviceId(),
          tablet.getRowSize() > 0 ? tablet.getTimestamp(0) : null,
          tablet.getSchemas());
      return;
    }
    request.addToPrefixPaths(filtered.getDeviceId());
    List<String> measurements = new ArrayList<>(filtered.getSchemas().size());
    List<Integer> dataTypes = new ArrayList<>(filtered.getSchemas().size());
    request.setIsAligned(isAligned);
    for (IMeasurementSchema measurementSchema : filtered.getSchemas()) {
      if (measurementSchema.getMeasurementName() == null) {
        throw new IllegalArgumentException(SessionMessages.MEASUREMENT_NON_NULL);
      }
      measurements.add(measurementSchema.getMeasurementName());
      dataTypes.add(measurementSchema.getType().ordinal());
    }
    request.addToMeasurementsList(measurements);
    request.addToTypesList(dataTypes);
    request.addToTimestampsList(SessionUtils.getTimeBuffer(filtered));
    request.addToValuesList(SessionUtils.getValueBuffer(filtered));
    request.addToSizeList(filtered.getRowSize());
  }

  // sample some records and judge whether need to add too many null values to convert to tablet.
  private boolean judgeConvertOfOneDevice(List<List<String>> measurementsList) {
    int size = measurementsList.size();
    int sampleNum = (int) (size * SAMPLE_PROPORTION);
    List<Integer> indexList =
        ThreadLocalRandom.current()
            .ints(0, size)
            .distinct()
            .limit(sampleNum)
            .boxed()
            .collect(Collectors.toList());
    Set<String> allMeasurement =
        new HashSet<>(measurementsList.get(indexList.get(0)).size() + 1, 1);
    for (int i = 0; i < sampleNum; i++) {
      allMeasurement.addAll(measurementsList.get(indexList.get(i)));
    }
    for (int i = 0; i < sampleNum; i++) {
      if ((double) measurementsList.get(indexList.get(i)).size() / allMeasurement.size()
          < CONVERT_THRESHOLD) {
        return false;
      }
    }
    return true;
  }

  // convert records of one device to tablet and insert
  private void convertToTabletAndInsert(
      String deviceId,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList,
      boolean isAligned)
      throws IoTDBConnectionException, StatementExecutionException {
    // measurement -> <type,if null>
    Map<String, Pair<TSDataType, Boolean>> measuremenMap =
        new HashMap<>(measurementsList.get(0).size() + 1, 1);
    // build measurementType
    for (int rowIndex = 0; rowIndex < measurementsList.size(); rowIndex++) {
      List<String> measurements = measurementsList.get(rowIndex);
      List<TSDataType> types = typesList.get(rowIndex);
      for (int colIndex = 0; colIndex < measurements.size(); colIndex++) {
        String measurement = measurements.get(colIndex);
        if (!measuremenMap.containsKey(measurement)) {
          measuremenMap.put(measurement, new Pair<>(types.get(colIndex), true));
        }
      }
    }
    List<IMeasurementSchema> schemaList = new ArrayList<>(measuremenMap.size());
    // use measurementType to build schemaList
    for (Entry<String, Pair<TSDataType, Boolean>> entry : measuremenMap.entrySet()) {
      schemaList.add(new MeasurementSchema(entry.getKey(), entry.getValue().getLeft()));
    }
    // build tablet and insert
    Tablet tablet = new Tablet(deviceId, schemaList, times.size());
    for (int rowIndex = 0; rowIndex < times.size(); rowIndex++) {
      addRecordToTablet(
          tablet,
          times.get(rowIndex),
          measurementsList.get(rowIndex),
          valuesList.get(rowIndex),
          measuremenMap);
    }
    if (isAligned) {
      insertAlignedTablet(tablet);
    } else {
      insertTablet(tablet);
    }
  }

  // sample some records and judge weather need to add too many null values to convert to tablet.
  private boolean judgeConvertOfMultiDevice(
      List<String> deviceIds, List<List<String>> measurementsList) {
    int size = deviceIds.size();
    int sampleNum = (int) (size * SAMPLE_PROPORTION);
    Map<String, Set<String>> measurementMap = new HashMap<>(sampleNum + 1, 1);
    List<Integer> indexList =
        ThreadLocalRandom.current()
            .ints(0, size)
            .distinct()
            .limit(sampleNum)
            .boxed()
            .collect(Collectors.toList());
    for (int i = 0; i < sampleNum; i++) {
      int index = indexList.get(i);
      List<String> measurements = measurementsList.get(index);
      Set<String> allMeasurement =
          measurementMap.computeIfAbsent(
              deviceIds.get(index), k -> new HashSet<>(measurements.size() + 1, 1));
      allMeasurement.addAll(measurements);
    }
    for (int i = 0; i < sampleNum; i++) {
      int index = indexList.get(i);
      Set<String> allMeasurement = measurementMap.get(deviceIds.get(index));
      if ((double) measurementsList.get(index).size() / allMeasurement.size() < CONVERT_THRESHOLD) {
        return false;
      }
    }
    return true;
  }

  // convert records of multiple devices to tablets and insert
  private void convertToTabletsAndInsert(
      List<String> deviceIds,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList,
      int deviceSize,
      boolean isAligned)
      throws IoTDBConnectionException, StatementExecutionException {
    // device -> measurement -> <type,if null>
    Map<String, Map<String, Pair<TSDataType, Boolean>>> deviceMeasuremenMap =
        new HashMap<>(deviceSize + 1, 1);
    // device -> row count
    Map<String, Integer> rowMap = new HashMap<>(deviceSize + 1, 1);
    // first build measurementTypeMap and rowMap
    for (int rowIndex = 0; rowIndex < deviceIds.size(); rowIndex++) {
      String device = deviceIds.get(rowIndex);
      List<String> measurements = measurementsList.get(rowIndex);
      List<TSDataType> types = typesList.get(rowIndex);
      Map<String, Pair<TSDataType, Boolean>> measurementMap =
          deviceMeasuremenMap.computeIfAbsent(
              device, k -> new HashMap<>(measurements.size() + 1, 1));
      for (int colIndex = 0; colIndex < measurements.size(); colIndex++) {
        String measurement = measurements.get(colIndex);
        if (!measurementMap.containsKey(measurement)) {
          measurementMap.put(measurement, new Pair<>(types.get(colIndex), true));
        }
      }
      rowMap.merge(device, 1, Integer::sum);
    }
    // device -> schema
    Map<String, List<IMeasurementSchema>> schemaMap = new HashMap<>(deviceSize + 1, 1);
    // use measurementTypeMap to build schemaMap
    for (Map.Entry<String, Map<String, Pair<TSDataType, Boolean>>> entry :
        deviceMeasuremenMap.entrySet()) {
      List<IMeasurementSchema> schemaList = new ArrayList<>(entry.getValue().size() + 1);
      for (Map.Entry<String, Pair<TSDataType, Boolean>> schemaEntry : entry.getValue().entrySet()) {
        schemaList.add(
            new MeasurementSchema(schemaEntry.getKey(), schemaEntry.getValue().getLeft()));
      }
      schemaMap.put(entry.getKey(), schemaList);
    }
    // device -> tablet
    Map<String, Tablet> tablets = new HashMap<>(deviceSize + 1, 1);
    // use schemaMap and rowMap to build tablets and insert
    for (int rowIndex = 0; rowIndex < deviceIds.size(); rowIndex++) {
      String device = deviceIds.get(rowIndex);
      Tablet tablet =
          tablets.computeIfAbsent(
              device, k -> new Tablet(device, schemaMap.get(device), rowMap.get(device)));
      addRecordToTablet(
          tablet,
          times.get(rowIndex),
          measurementsList.get(rowIndex),
          valuesList.get(rowIndex),
          deviceMeasuremenMap.get(device));
    }
    if (isAligned) {
      insertAlignedTablets(tablets);
    } else {
      insertTablets(tablets);
    }
  }

  // add one record to  tablet.
  private void addRecordToTablet(
      Tablet tablet,
      Long timestamp,
      List<String> measurements,
      List<Object> values,
      Map<String, Pair<TSDataType, Boolean>> allMeasurementMap) {
    int row = tablet.getRowSize();
    tablet.addTimestamp(row, timestamp);
    // tablet without null value
    if (measurements.size() == allMeasurementMap.size()) {
      for (int i = 0; i < measurements.size(); i++) {
        tablet.addValue(measurements.get(i), row, values.get(i));
      }
      return;
    }
    // tablet with null value
    for (int i = 0; i < measurements.size(); i++) {
      String measurement = measurements.get(i);
      tablet.addValue(measurement, row, values.get(i));
      allMeasurementMap.get(measurement).setRight(false);
    }
    for (Entry<String, Pair<TSDataType, Boolean>> entry : allMeasurementMap.entrySet()) {
      if (entry.getValue().getRight()) {
        tablet.addValue(entry.getKey(), row, null);
      } else {
        entry.getValue().setRight(true);
      }
    }
  }

  /**
   * This method NOT insert data into database and the server just return after accept the request,
   * this method should be used to test other time cost in client
   */
  @Override
  public void testInsertTablet(Tablet tablet)
      throws IoTDBConnectionException, StatementExecutionException {
    testInsertTablet(tablet, false);
  }

  /**
   * This method NOT insert data into database and the server just return after accept the request,
   * this method should be used to test other time cost in client
   */
  @Override
  public void testInsertTablet(Tablet tablet, boolean sorted)
      throws IoTDBConnectionException, StatementExecutionException {
    TSInsertTabletReq request = genTSInsertTabletReq(tablet, sorted, false);
    if (request == null) {
      logger.warn(
          ALL_VALUES_ARE_NULL,
          tablet.getDeviceId(),
          tablet.getRowSize() > 0 ? tablet.getTimestamp(0) : null,
          tablet.getSchemas());
      return;
    }
    getDefaultSessionConnection().testInsertTablet(request);
  }

  /**
   * This method NOT insert data into database and the server just return after accept the request,
   * this method should be used to test other time cost in client
   */
  @Override
  public void testInsertTablets(Map<String, Tablet> tablets)
      throws IoTDBConnectionException, StatementExecutionException {
    testInsertTablets(tablets, false);
  }

  /**
   * This method NOT insert data into database and the server just return after accept the request,
   * this method should be used to test other time cost in client
   */
  @Override
  public void testInsertTablets(Map<String, Tablet> tablets, boolean sorted)
      throws IoTDBConnectionException, StatementExecutionException {
    TSInsertTabletsReq request =
        genTSInsertTabletsReq(new ArrayList<>(tablets.values()), sorted, false);
    if (request == null) {
      return;
    }
    getDefaultSessionConnection().testInsertTablets(request);
  }

  /**
   * This method NOT insert data into database and the server just return after accept the request,
   * this method should be used to test other time cost in client
   */
  @Override
  public void testInsertRecords(
      List<String> deviceIds,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<String>> valuesList)
      throws IoTDBConnectionException, StatementExecutionException {
    TSInsertStringRecordsReq request;
    try {
      request =
          filterAndGenTSInsertStringRecordsReq(
              deviceIds, times, measurementsList, valuesList, false);
    } catch (NoValidValueException e) {
      logger.warn(ALL_VALUES_ARE_NULL_MULTI_DEVICES, deviceIds, times, measurementsList);
      return;
    }

    getDefaultSessionConnection().testInsertRecords(request);
  }

  /**
   * This method NOT insert data into database and the server just return after accept the request,
   * this method should be used to test other time cost in client
   */
  @Override
  public void testInsertRecords(
      List<String> deviceIds,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList)
      throws IoTDBConnectionException, StatementExecutionException {
    TSInsertRecordsReq request;
    try {
      request =
          filterAndGenTSInsertRecordsReq(
              deviceIds, times, measurementsList, typesList, valuesList, false);
    } catch (NoValidValueException e) {
      logger.warn(ALL_VALUES_ARE_NULL_MULTI_DEVICES, deviceIds, times, measurementsList);
      return;
    }

    getDefaultSessionConnection().testInsertRecords(request);
  }

  /**
   * This method NOT insert data into database and the server just return after accept the request,
   * this method should be used to test other time cost in client
   */
  @Override
  public void testInsertRecord(
      String deviceId, long time, List<String> measurements, List<String> values)
      throws IoTDBConnectionException, StatementExecutionException {
    TSInsertStringRecordReq request;
    try {
      request = filterAndGenTSInsertStringRecordReq(deviceId, time, measurements, values, false);
    } catch (NoValidValueException e) {
      logger.warn(ALL_VALUES_ARE_NULL, deviceId, time, measurements);
      return;
    }
    getDefaultSessionConnection().testInsertRecord(request);
  }

  /**
   * This method NOT insert data into database and the server just return after accept the request,
   * this method should be used to test other time cost in client
   */
  @Override
  public void testInsertRecord(
      String deviceId,
      long time,
      List<String> measurements,
      List<TSDataType> types,
      List<Object> values)
      throws IoTDBConnectionException, StatementExecutionException {
    TSInsertRecordReq request;
    try {
      request = filterAndGenTSInsertRecordReq(deviceId, time, measurements, types, values, false);
    } catch (NoValidValueException e) {
      logger.warn(ALL_VALUES_ARE_NULL, deviceId, time, measurements);
      return;
    }
    getDefaultSessionConnection().testInsertRecord(request);
  }

  /** Test insertion up to the requested stage without writing data or metadata. */
  @Override
  public void testInsertTablet(Tablet tablet, TestInsertStage stage)
      throws IoTDBConnectionException, StatementExecutionException {
    testInsertTablet(tablet, false, stage);
  }

  /** Test insertion up to the requested stage without writing data or metadata. */
  @Override
  public void testInsertTablet(Tablet tablet, boolean sorted, TestInsertStage stage)
      throws IoTDBConnectionException, StatementExecutionException {
    Objects.requireNonNull(
        stage, SessionMessages.EXCEPTION_TEST_INSERTION_STAGE_MUST_NOT_BE_NULL_EC9D4E51);
    TSInsertTabletReq request = genTSInsertTabletReq(tablet, sorted, false);
    if (request == null) {
      throw new StatementExecutionException(
          SessionMessages.EXCEPTION_TEST_INSERTION_HAS_NO_NON_NULL_VALUES_40F5D116);
    }
    getDefaultSessionConnection()
        .testInsert(new TSTestInsertReq(0, stage.getValue()).setTablet(request));
  }

  /** Test insertion up to the requested stage without writing data or metadata. */
  @Override
  public void testInsertTablets(Map<String, Tablet> tablets, TestInsertStage stage)
      throws IoTDBConnectionException, StatementExecutionException {
    testInsertTablets(tablets, false, stage);
  }

  /** Test insertion up to the requested stage without writing data or metadata. */
  @Override
  public void testInsertTablets(Map<String, Tablet> tablets, boolean sorted, TestInsertStage stage)
      throws IoTDBConnectionException, StatementExecutionException {
    Objects.requireNonNull(
        stage, SessionMessages.EXCEPTION_TEST_INSERTION_STAGE_MUST_NOT_BE_NULL_EC9D4E51);
    TSInsertTabletsReq request =
        genTSInsertTabletsReq(new ArrayList<>(tablets.values()), sorted, false);
    if (request == null) {
      throw new StatementExecutionException(
          SessionMessages.EXCEPTION_TEST_INSERTION_HAS_NO_NON_NULL_VALUES_40F5D116);
    }
    getDefaultSessionConnection()
        .testInsert(new TSTestInsertReq(0, stage.getValue()).setTablets(request));
  }

  /** Test insertion up to the requested stage without writing data or metadata. */
  @Override
  public void testInsertRecords(
      List<String> deviceIds,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<String>> valuesList,
      TestInsertStage stage)
      throws IoTDBConnectionException, StatementExecutionException {
    Objects.requireNonNull(
        stage, SessionMessages.EXCEPTION_TEST_INSERTION_STAGE_MUST_NOT_BE_NULL_EC9D4E51);
    TSInsertStringRecordsReq request;
    try {
      request =
          filterAndGenTSInsertStringRecordsReq(
              deviceIds, times, measurementsList, valuesList, false);
    } catch (NoValidValueException e) {
      throw new StatementExecutionException(
          SessionMessages.EXCEPTION_TEST_INSERTION_HAS_NO_NON_NULL_VALUES_40F5D116);
    }

    getDefaultSessionConnection()
        .testInsert(new TSTestInsertReq(0, stage.getValue()).setStringRecords(request));
  }

  /** Test insertion up to the requested stage without writing data or metadata. */
  @Override
  public void testInsertRecords(
      List<String> deviceIds,
      List<Long> times,
      List<List<String>> measurementsList,
      List<List<TSDataType>> typesList,
      List<List<Object>> valuesList,
      TestInsertStage stage)
      throws IoTDBConnectionException, StatementExecutionException {
    Objects.requireNonNull(
        stage, SessionMessages.EXCEPTION_TEST_INSERTION_STAGE_MUST_NOT_BE_NULL_EC9D4E51);
    TSInsertRecordsReq request;
    try {
      request =
          filterAndGenTSInsertRecordsReq(
              deviceIds, times, measurementsList, typesList, valuesList, false);
    } catch (NoValidValueException e) {
      throw new StatementExecutionException(
          SessionMessages.EXCEPTION_TEST_INSERTION_HAS_NO_NON_NULL_VALUES_40F5D116);
    }

    getDefaultSessionConnection()
        .testInsert(new TSTestInsertReq(0, stage.getValue()).setRecords(request));
  }

  /** Test insertion up to the requested stage without writing data or metadata. */
  @Override
  public void testInsertRecord(
      String deviceId,
      long time,
      List<String> measurements,
      List<String> values,
      TestInsertStage stage)
      throws IoTDBConnectionException, StatementExecutionException {
    Objects.requireNonNull(
        stage, SessionMessages.EXCEPTION_TEST_INSERTION_STAGE_MUST_NOT_BE_NULL_EC9D4E51);
    TSInsertStringRecordReq request;
    try {
      request = filterAndGenTSInsertStringRecordReq(deviceId, time, measurements, values, false);
    } catch (NoValidValueException e) {
      throw new StatementExecutionException(
          SessionMessages.EXCEPTION_TEST_INSERTION_HAS_NO_NON_NULL_VALUES_40F5D116);
    }
    getDefaultSessionConnection()
        .testInsert(new TSTestInsertReq(0, stage.getValue()).setStringRecord(request));
  }

  /** Test insertion up to the requested stage without writing data or metadata. */
  @Override
  public void testInsertRecord(
      String deviceId,
      long time,
      List<String> measurements,
      List<TSDataType> types,
      List<Object> values,
      TestInsertStage stage)
      throws IoTDBConnectionException, StatementExecutionException {
    Objects.requireNonNull(
        stage, SessionMessages.EXCEPTION_TEST_INSERTION_STAGE_MUST_NOT_BE_NULL_EC9D4E51);
    TSInsertRecordReq request;
    try {
      request = filterAndGenTSInsertRecordReq(deviceId, time, measurements, types, values, false);
    } catch (NoValidValueException e) {
      throw new StatementExecutionException(
          SessionMessages.EXCEPTION_TEST_INSERTION_HAS_NO_NON_NULL_VALUES_40F5D116);
    }
    getDefaultSessionConnection()
        .testInsert(new TSTestInsertReq(0, stage.getValue()).setRecord(request));
  }

  /**
   * delete a timeseries, including data and schema
   *
   * @param path timeseries to delete, should be a whole path
   */
  @Override
  public void deleteTimeseries(String path)
      throws IoTDBConnectionException, StatementExecutionException {
    getDefaultSessionConnection().deleteTimeseries(Collections.singletonList(path));
  }

  /**
   * delete some timeseries, including data and schema
   *
   * @param paths timeseries to delete, should be a whole path
   */
  @Override
  public void deleteTimeseries(List<String> paths)
      throws IoTDBConnectionException, StatementExecutionException {
    getDefaultSessionConnection().deleteTimeseries(paths);
  }

  /**
   * delete data <= time in one timeseries
   *
   * @param path data in which time series to delete
   * @param endTime data with time stamp less than or equal to time will be deleted
   */
  @Override
  public void deleteData(String path, long endTime)
      throws IoTDBConnectionException, StatementExecutionException {
    deleteData(Collections.singletonList(path), Long.MIN_VALUE, endTime);
  }

  /**
   * delete data <= time in multiple timeseries
   *
   * @param paths data in which time series to delete
   * @param endTime data with time stamp less than or equal to time will be deleted
   */
  @Override
  public void deleteData(List<String> paths, long endTime)
      throws IoTDBConnectionException, StatementExecutionException {
    deleteData(paths, Long.MIN_VALUE, endTime);
  }

  /**
   * delete data >= startTime and data <= endTime in multiple timeseries
   *
   * @param paths data in which time series to delete
   * @param startTime delete range start time
   * @param endTime delete range end time
   */
  @Override
  public void deleteData(List<String> paths, long startTime, long endTime)
      throws IoTDBConnectionException, StatementExecutionException {
    TSDeleteDataReq request = genTSDeleteDataReq(paths, startTime, endTime);
    getDefaultSessionConnection().deleteData(request);
  }

  private TSDeleteDataReq genTSDeleteDataReq(List<String> paths, long startTime, long endTime) {
    TSDeleteDataReq request = new TSDeleteDataReq();
    request.setPaths(paths);
    request.setStartTime(startTime);
    request.setEndTime(endTime);
    return request;
  }

  /**
   * check whether the batch has been sorted
   *
   * @return whether the batch has been sorted
   */
  private boolean checkSorted(Tablet tablet) {
    for (int i = 1; i < tablet.getRowSize(); i++) {
      if (tablet.getTimestamp(i) < tablet.getTimestamp(i - 1)) {
        return false;
      }
    }
    return true;
  }

  private boolean checkSorted(List<Long> times) {
    for (int i = 1; i < times.size(); i++) {
      if (times.get(i) < times.get(i - 1)) {
        return false;
      }
    }
    return true;
  }

  public void sortTablet(Tablet tablet) {
    sortTabletInMemory(tablet);
  }

  /** Sorts the rows of the tablet by timestamp without using a server connection. */
  @SuppressWarnings({
    "squid:S3776"
  }) // ignore Cognitive Complexity of methods should not be too high
  public static void sortTabletInMemory(Tablet tablet) {
    /*
     * following part of code sort the batch data by time,
     * so we can insert continuous data in value list to get a better performance
     */
    // sort to get index, and use index to sort value list
    long[] timestamps = tablet.getTimestamps();
    Object[] values = tablet.getValues();
    BitMap[] bitMaps = tablet.getBitMaps();
    int[] index = sortedIndex(timestamps, tablet.getRowSize());
    Arrays.sort(timestamps, 0, tablet.getRowSize());
    int columnIndex = 0;
    for (int i = 0; i < tablet.getSchemas().size(); i++) {
      IMeasurementSchema schema = tablet.getSchemas().get(i);
      if (schema instanceof MeasurementSchema) {
        values[columnIndex] = sortList(values[columnIndex], schema.getType(), index);
        if (bitMaps != null && bitMaps[columnIndex] != null) {
          bitMaps[columnIndex] = sortBitMap(bitMaps[columnIndex], index);
        }
        columnIndex++;
      } else {
        int measurementSize = schema.getSubMeasurementsList().size();
        for (int j = 0; j < measurementSize; j++) {
          values[columnIndex] =
              sortList(
                  values[columnIndex], schema.getSubMeasurementsTSDataTypeList().get(j), index);
          if (bitMaps != null && bitMaps[columnIndex] != null) {
            bitMaps[columnIndex] = sortBitMap(bitMaps[columnIndex], index);
          }
          columnIndex++;
        }
      }
    }
  }

  /**
   * sort value list by index
   *
   * @param valueList value list
   * @param dataType data type
   * @param index index
   * @return sorted list
   */
  private static Object sortList(Object valueList, TSDataType dataType, int[] index) {
    return SessionUtils.sortValueList(valueList, dataType, index);
  }

  /**
   * sort BitMap by index
   *
   * @param bitMap BitMap to be sorted
   * @param index index
   * @return sorted bitMap
   */
  private static BitMap sortBitMap(BitMap bitMap, int[] index) {
    BitMap sortedBitMap = new BitMap(bitMap.getSize());
    for (int i = 0; i < index.length; i++) {
      if (bitMap.isMarked(index[i])) {
        sortedBitMap.mark(i);
      }
    }
    return sortedBitMap;
  }

  private static int[] sortedIndex(List<Long> values) {
    return sortedIndex(values.size(), index -> values.get(index));
  }

  private static int[] sortedIndex(long[] values, int size) {
    return sortedIndex(size, index -> values[index]);
  }

  private static int[] sortedIndex(int size, IntToLongFunction valueProvider) {
    int[] index = new int[size];
    for (int i = 0; i < size; i++) {
      index[i] = i;
    }
    // A strictly descending input can be reversed without changing equal-timestamp order.
    int descendingEnd = 1;
    while (descendingEnd < size
        && valueProvider.applyAsLong(index[descendingEnd - 1])
            > valueProvider.applyAsLong(index[descendingEnd])) {
      descendingEnd++;
    }
    if (descendingEnd == size) {
      for (int left = 0, right = size - 1; left < right; left++, right--) {
        int originalIndex = index[left];
        index[left] = index[right];
        index[right] = originalIndex;
      }
    } else if (size > 1) {
      sortIndexes(index, new int[size], 0, size, valueProvider);
    }
    return index;
  }

  private static void sortIndexes(
      int[] index, int[] scratch, int from, int to, IntToLongFunction valueProvider) {
    if (to - from < 2) {
      return;
    }
    // Stop at existing ordered runs before recursing. Restrict the scan to larger ranges
    // to avoid adding per-leaf probes on random inputs.
    if (to - from >= 1024) {
      int orderedEnd = from + 1;
      while (orderedEnd < to
          && valueProvider.applyAsLong(index[orderedEnd - 1])
              <= valueProvider.applyAsLong(index[orderedEnd])) {
        orderedEnd++;
      }
      if (orderedEnd == to) {
        return;
      }
    }
    int middle = (from + to) >>> 1;
    sortIndexes(index, scratch, from, middle, valueProvider);
    sortIndexes(index, scratch, middle, to, valueProvider);
    // Skip ordered merges above small leaf ranges; probing every leaf costs random-input
    // throughput.
    if (to - from >= 32
        && valueProvider.applyAsLong(index[middle - 1])
            <= valueProvider.applyAsLong(index[middle])) {
      return;
    }

    int left = from;
    int right = middle;
    int destination = from;
    while (left < middle && right < to) {
      if (valueProvider.applyAsLong(index[left]) <= valueProvider.applyAsLong(index[right])) {
        scratch[destination++] = index[left++];
      } else {
        scratch[destination++] = index[right++];
      }
    }
    while (left < middle) {
      scratch[destination++] = index[left++];
    }
    while (right < to) {
      scratch[destination++] = index[right++];
    }
    System.arraycopy(scratch, from, index, from, to - from);
  }

  @Override
  public void setSchemaTemplate(String templateName, String prefixPath)
      throws IoTDBConnectionException, StatementExecutionException {
    TSSetSchemaTemplateReq request = getTSSetSchemaTemplateReq(templateName, prefixPath);
    getDefaultSessionConnection().setSchemaTemplate(request);
  }

  /**
   * Construct Template at session and create it at server.
   *
   * <p>The template instance constructed within session is SUGGESTED to be a flat measurement
   * template, which has no internal nodes inside a template.
   *
   * <p>For example, template(s1, s2, s3) is a flat measurement template, while template2(GPS.x,
   * GPS.y, s1) is not.
   *
   * <p>Tree-structured template, which is contrary to flat measurement template, may not be
   * supported in further version of IoTDB
   *
   * @see Template
   */
  @Override
  public void createSchemaTemplate(Template template)
      throws IOException, IoTDBConnectionException, StatementExecutionException {
    TSCreateSchemaTemplateReq req = new TSCreateSchemaTemplateReq();
    req.setName(template.getName());
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    template.serialize(baos);
    req.setSerializedTemplate(baos.toByteArray());
    baos.close();
    getDefaultSessionConnection().createSchemaTemplate(req);
  }

  /**
   * Create a template with flat measurements, not tree structured. Need to specify datatype,
   * encoding and compressor of each measurement, and alignment of these measurements at once.
   *
   * @param measurements flat measurements of the template, cannot contain character dot
   * @param dataTypes datatype of each measurement in the template
   * @param encodings encodings of each measurement in the template
   * @param compressors compression type of each measurement in the template
   * @param isAligned specify whether these flat measurements are aligned
   * @oaram templateName name of template to create
   */
  @Override
  public void createSchemaTemplate(
      String templateName,
      List<String> measurements,
      List<TSDataType> dataTypes,
      List<TSEncoding> encodings,
      List<CompressionType> compressors,
      boolean isAligned)
      throws IOException, IoTDBConnectionException, StatementExecutionException {
    Template temp = new Template(templateName, isAligned);
    int len = measurements.size();
    if (len != dataTypes.size() || len != encodings.size() || len != compressors.size()) {
      throw new StatementExecutionException(
          SessionMessages.EXCEPTION_DIFFERENT_LENGTH_MEASUREMENTS_DATATYPES_ENCODINGS_ED354A24
              + SessionMessages.EXCEPTION_COMPRESSORS_CREATE_DEVICE_TEMPLATE_BBDBB28E);
    }
    for (int idx = 0; idx < measurements.size(); idx++) {
      MeasurementNode mNode =
          new MeasurementNode(
              measurements.get(idx), dataTypes.get(idx), encodings.get(idx), compressors.get(idx));
      temp.addToTemplate(mNode);
    }
    createSchemaTemplate(temp);
  }

  /**
   * Compatible for rel/0.12, this method will create an unaligned flat template as a result. Notice
   * that there is no aligned concept in 0.12, so only the first measurement in each nested list
   * matters.
   *
   * @param name name of the template
   * @param schemaNames it works as a virtual layer inside template in 0.12, and makes no difference
   *     after 0.13
   * @param measurements the first measurement in each nested list will constitute the final flat
   *     template
   * @param dataTypes the data type of each measurement, only the first one in each nested list
   *     matters as above
   * @param encodings the encoding of each measurement, only the first one in each nested list
   *     matters as above
   * @param compressors the compressor of each measurement
   * @deprecated
   */
  @Override
  @Deprecated
  public void createSchemaTemplate(
      String name,
      List<String> schemaNames,
      List<List<String>> measurements,
      List<List<TSDataType>> dataTypes,
      List<List<TSEncoding>> encodings,
      List<CompressionType> compressors)
      throws IoTDBConnectionException, StatementExecutionException {
    List<String> flatMeasurements = new ArrayList<>(measurements.size());
    List<TSDataType> flatDataTypes = new ArrayList<>(measurements.size());
    List<TSEncoding> flatEncodings = new ArrayList<>(measurements.size());
    for (int idx = 0; idx < measurements.size(); idx++) {
      flatMeasurements.add(measurements.get(idx).get(0));
      flatDataTypes.add(dataTypes.get(idx).get(0));
      flatEncodings.add(encodings.get(idx).get(0));
    }
    try {
      createSchemaTemplate(
          name, flatMeasurements, flatDataTypes, flatEncodings, compressors, false);
    } catch (IOException e) {
      throw new StatementExecutionException(e.getMessage());
    }
  }

  /**
   * @param templateName Template to add aligned measurements.
   * @param measurementsPath If measurements get different prefix, or the prefix already exists in
   *     template but not aligned, throw exception.
   * @param dataTypes Data type of these measurements.
   * @param encodings Encoding of these measurements.
   * @param compressors CompressionType of these measurements.
   */
  @Override
  public void addAlignedMeasurementsInTemplate(
      String templateName,
      List<String> measurementsPath,
      List<TSDataType> dataTypes,
      List<TSEncoding> encodings,
      List<CompressionType> compressors)
      throws IOException, IoTDBConnectionException, StatementExecutionException {
    TSAppendSchemaTemplateReq req = new TSAppendSchemaTemplateReq();
    req.setName(templateName);
    req.setMeasurements(measurementsPath);
    req.setDataTypes(toDataTypeOrdinals(dataTypes));
    req.setEncodings(toEncodingOrdinals(encodings));
    req.setCompressors(toCompressionOrdinals(compressors));
    req.setIsAligned(true);
    getDefaultSessionConnection().appendSchemaTemplate(req);
  }

  /**
   * @param templateName Template to add a single aligned measurement.
   * @param measurementPath If prefix of the path exists in template and not aligned, throw
   *     exception.
   */
  @Override
  public void addAlignedMeasurementInTemplate(
      String templateName,
      String measurementPath,
      TSDataType dataType,
      TSEncoding encoding,
      CompressionType compressor)
      throws IOException, IoTDBConnectionException, StatementExecutionException {
    TSAppendSchemaTemplateReq req = new TSAppendSchemaTemplateReq();
    req.setName(templateName);
    req.setMeasurements(Collections.singletonList(measurementPath));
    req.setDataTypes(Collections.singletonList(dataType.ordinal()));
    req.setEncodings(Collections.singletonList(encoding.ordinal()));
    req.setCompressors(Collections.singletonList((int) compressor.serialize()));
    req.setIsAligned(true);
    getDefaultSessionConnection().appendSchemaTemplate(req);
  }

  /**
   * @param templateName Template to add unaligned measurements.
   * @param measurementsPath If prefix of any path exist in template but aligned, throw exception.
   */
  @Override
  public void addUnalignedMeasurementsInTemplate(
      String templateName,
      List<String> measurementsPath,
      List<TSDataType> dataTypes,
      List<TSEncoding> encodings,
      List<CompressionType> compressors)
      throws IOException, IoTDBConnectionException, StatementExecutionException {
    TSAppendSchemaTemplateReq req = new TSAppendSchemaTemplateReq();
    req.setName(templateName);
    req.setMeasurements(measurementsPath);
    req.setDataTypes(toDataTypeOrdinals(dataTypes));
    req.setEncodings(toEncodingOrdinals(encodings));
    req.setCompressors(toCompressionOrdinals(compressors));
    req.setIsAligned(false);
    getDefaultSessionConnection().appendSchemaTemplate(req);
  }

  /**
   * @param templateName Template to add a single unaligned measurement.
   * @param measurementPath If prefix of path exists in template but aligned, throw exception.
   */
  @Override
  public void addUnalignedMeasurementInTemplate(
      String templateName,
      String measurementPath,
      TSDataType dataType,
      TSEncoding encoding,
      CompressionType compressor)
      throws IOException, IoTDBConnectionException, StatementExecutionException {
    TSAppendSchemaTemplateReq req = new TSAppendSchemaTemplateReq();
    req.setName(templateName);
    req.setMeasurements(Collections.singletonList(measurementPath));
    req.setDataTypes(Collections.singletonList(dataType.ordinal()));
    req.setEncodings(Collections.singletonList(encoding.ordinal()));
    req.setCompressors(Collections.singletonList((int) compressor.serialize()));
    req.setIsAligned(false);
    getDefaultSessionConnection().appendSchemaTemplate(req);
  }

  /**
   * @param templateName Template to prune.
   * @param path Remove node from template specified by the path, including its children nodes.
   */
  @Override
  public void deleteNodeInTemplate(String templateName, String path)
      throws IOException, IoTDBConnectionException, StatementExecutionException {
    TSPruneSchemaTemplateReq req = new TSPruneSchemaTemplateReq();
    req.setName(templateName);
    req.setPath(path);
    getDefaultSessionConnection().pruneSchemaTemplate(req);
  }

  /**
   * @return Amount of measurements in the template
   */
  @Override
  public int countMeasurementsInTemplate(String name)
      throws StatementExecutionException, IoTDBConnectionException {
    TSQueryTemplateReq req = new TSQueryTemplateReq();
    req.setName(name);
    req.setQueryType(TemplateQueryType.COUNT_MEASUREMENTS.ordinal());
    TSQueryTemplateResp resp = getDefaultSessionConnection().querySchemaTemplate(req);
    return resp.getCount();
  }

  /**
   * @return If the node specified by the path is a measurement.
   */
  @Override
  public boolean isMeasurementInTemplate(String templateName, String path)
      throws StatementExecutionException, IoTDBConnectionException {
    TSQueryTemplateReq req = new TSQueryTemplateReq();
    req.setName(templateName);
    req.setQueryType(TemplateQueryType.IS_MEASUREMENT.ordinal());
    req.setMeasurement(path);
    TSQueryTemplateResp resp = getDefaultSessionConnection().querySchemaTemplate(req);
    return resp.result;
  }

  /**
   * @return if there is a node correspond to the path in the template.
   */
  @Override
  public boolean isPathExistInTemplate(String templateName, String path)
      throws StatementExecutionException, IoTDBConnectionException {
    TSQueryTemplateReq req = new TSQueryTemplateReq();
    req.setName(templateName);
    req.setQueryType(TemplateQueryType.PATH_EXIST.ordinal());
    req.setMeasurement(path);
    TSQueryTemplateResp resp = getDefaultSessionConnection().querySchemaTemplate(req);
    return resp.result;
  }

  /**
   * @return All paths of measurements in the template.
   */
  @Override
  public List<String> showMeasurementsInTemplate(String templateName)
      throws StatementExecutionException, IoTDBConnectionException {
    TSQueryTemplateReq req = new TSQueryTemplateReq();
    req.setName(templateName);
    req.setQueryType(TemplateQueryType.SHOW_MEASUREMENTS.ordinal());
    req.setMeasurement("");
    TSQueryTemplateResp resp = getDefaultSessionConnection().querySchemaTemplate(req);
    return resp.getMeasurements();
  }

  /**
   * @return All paths of measurements under the pattern in the template.
   */
  @Override
  public List<String> showMeasurementsInTemplate(String templateName, String pattern)
      throws StatementExecutionException, IoTDBConnectionException {
    TSQueryTemplateReq req = new TSQueryTemplateReq();
    req.setName(templateName);
    req.setQueryType(TemplateQueryType.SHOW_MEASUREMENTS.ordinal());
    req.setMeasurement(pattern);
    TSQueryTemplateResp resp = getDefaultSessionConnection().querySchemaTemplate(req);
    return resp.getMeasurements();
  }

  /**
   * @return All template names.
   */
  @Override
  public List<String> showAllTemplates()
      throws StatementExecutionException, IoTDBConnectionException {
    TSQueryTemplateReq req = new TSQueryTemplateReq();
    req.setName("");
    req.setQueryType(TemplateQueryType.SHOW_TEMPLATES.ordinal());
    TSQueryTemplateResp resp = getDefaultSessionConnection().querySchemaTemplate(req);
    return resp.getMeasurements();
  }

  /**
   * @return All paths have been set to designated template.
   */
  @Override
  public List<String> showPathsTemplateSetOn(String templateName)
      throws StatementExecutionException, IoTDBConnectionException {
    TSQueryTemplateReq req = new TSQueryTemplateReq();
    req.setName(templateName);
    req.setQueryType(TemplateQueryType.SHOW_SET_TEMPLATES.ordinal());
    TSQueryTemplateResp resp = getDefaultSessionConnection().querySchemaTemplate(req);
    return resp.getMeasurements();
  }

  /**
   * @return All paths are using designated template.
   */
  @Override
  public List<String> showPathsTemplateUsingOn(String templateName)
      throws StatementExecutionException, IoTDBConnectionException {
    TSQueryTemplateReq req = new TSQueryTemplateReq();
    req.setName(templateName);
    req.setQueryType(TemplateQueryType.SHOW_USING_TEMPLATES.ordinal());
    TSQueryTemplateResp resp = getDefaultSessionConnection().querySchemaTemplate(req);
    return resp.getMeasurements();
  }

  @Override
  public void unsetSchemaTemplate(String prefixPath, String templateName)
      throws IoTDBConnectionException, StatementExecutionException {
    TSUnsetSchemaTemplateReq request = getTSUnsetSchemaTemplateReq(prefixPath, templateName);
    getDefaultSessionConnection().unsetSchemaTemplate(request);
  }

  @Override
  public void dropSchemaTemplate(String templateName)
      throws IoTDBConnectionException, StatementExecutionException {
    TSDropSchemaTemplateReq request = getTSDropSchemaTemplateReq(templateName);
    getDefaultSessionConnection().dropSchemaTemplate(request);
  }

  private TSSetSchemaTemplateReq getTSSetSchemaTemplateReq(String templateName, String prefixPath) {
    TSSetSchemaTemplateReq request = new TSSetSchemaTemplateReq();
    request.setTemplateName(templateName);
    request.setPrefixPath(prefixPath);
    return request;
  }

  private TSUnsetSchemaTemplateReq getTSUnsetSchemaTemplateReq(
      String prefixPath, String templateName) {
    TSUnsetSchemaTemplateReq request = new TSUnsetSchemaTemplateReq();
    request.setPrefixPath(prefixPath);
    request.setTemplateName(templateName);
    return request;
  }

  private TSDropSchemaTemplateReq getTSDropSchemaTemplateReq(String templateName) {
    TSDropSchemaTemplateReq request = new TSDropSchemaTemplateReq();
    request.setTemplateName(templateName);
    return request;
  }

  /**
   * Create timeseries represented by device template under given device paths.
   *
   * @param devicePathList the target device paths used for timeseries creation
   */
  @Override
  public void createTimeseriesUsingSchemaTemplate(List<String> devicePathList)
      throws IoTDBConnectionException, StatementExecutionException {
    if (devicePathList == null || devicePathList.contains(null)) {
      throw new StatementExecutionException(
          SessionMessages.EXCEPTION_GIVEN_DEVICE_PATH_LIST_SHOULD_NOT_CONTAINS_NULL_E9132577);
    }
    TCreateTimeseriesUsingSchemaTemplateReq request = new TCreateTimeseriesUsingSchemaTemplateReq();
    request.setDevicePathList(devicePathList);
    getDefaultSessionConnection().createTimeseriesUsingSchemaTemplate(request);
  }

  private <T> void insertOnce(
      Map<SessionConnection, T> insertGroup, InsertConsumer<T> insertConsumer)
      throws IoTDBConnectionException, StatementExecutionException {
    Map.Entry<SessionConnection, T> entry = insertGroup.entrySet().iterator().next();
    SessionConnection connection = entry.getKey();
    T insertReq = entry.getValue();
    try {
      insertConsumer.insert(connection, insertReq);
    } catch (RedirectException e) {
      e.getDeviceEndPointMap().forEach(this::handleRedirection);
    } catch (IoTDBConnectionException e) {
      if (endPointToSessionConnection != null && endPointToSessionConnection.size() > 1) {
        // remove the broken session
        removeBrokenSessionConnection(connection);
        try {
          insertConsumer.insert(getDefaultSessionConnection(), insertReq);
        } catch (RedirectException ignored) {
        }
      } else {
        throw e;
      }
    }
  }

  /**
   * @param insertGroup connection to request map
   * @param insertConsumer insert function
   * @param <T>
   *     <ul>
   *       <li>{@link TSInsertRecordsReq}
   *       <li>{@link TSInsertStringRecordsReq}
   *       <li>{@link TSInsertTabletsReq}
   *     </ul>
   */
  @SuppressWarnings({
    "squid:S3776"
  }) // ignore Cognitive Complexity of methods should not be too high
  private <T> void insertByGroup(
      Map<SessionConnection, T> insertGroup, InsertConsumer<T> insertConsumer)
      throws IoTDBConnectionException, StatementExecutionException {
    List<CompletableFuture<Void>> completableFutures =
        insertGroup.entrySet().stream()
            .map(
                entry -> {
                  SessionConnection connection = entry.getKey();
                  T insertReq = entry.getValue();
                  return CompletableFuture.runAsync(
                      () -> {
                        try {
                          insertConsumer.insert(connection, insertReq);
                        } catch (RedirectException e) {
                          e.getDeviceEndPointMap().forEach(this::handleRedirection);
                        } catch (StatementExecutionException e) {
                          throw new CompletionException(e);
                        } catch (IoTDBConnectionException e) {
                          // remove the broken session
                          removeBrokenSessionConnection(connection);
                          try {
                            insertConsumer.insert(getDefaultSessionConnection(), insertReq);
                          } catch (IoTDBConnectionException | StatementExecutionException ex) {
                            throw new CompletionException(ex);
                          } catch (RedirectException ignored) {
                          }
                        }
                      },
                      OPERATION_EXECUTOR);
                })
            .collect(Collectors.toList());

    StringBuilder errMsgBuilder = new StringBuilder();
    for (CompletableFuture<Void> completableFuture : completableFutures) {
      try {
        completableFuture.join();
      } catch (CompletionException completionException) {
        Throwable cause = completionException.getCause();
        logger.error(SessionMessages.MEET_ERROR_WHEN_ASYNC_INSERT, cause);
        if (cause instanceof IoTDBConnectionException) {
          throw (IoTDBConnectionException) cause;
        } else {
          if (errMsgBuilder.length() > 0) {
            errMsgBuilder.append(";");
          }
          errMsgBuilder.append(cause.getMessage());
        }
      }
    }
    if (errMsgBuilder.length() > 0) {
      throw new StatementExecutionException(errMsgBuilder.toString());
    }
  }

  @Override
  public boolean isEnableQueryRedirection() {
    return enableQueryRedirection;
  }

  @Override
  public void setEnableQueryRedirection(boolean enableQueryRedirection) {
    synchronized (connectionStateLock) {
      if (!isClosed && !isClosing()) {
        if (enableQueryRedirection && endPointToSessionConnection == null) {
          initializeConnectionCache(defaultSessionConnection);
        }
        defaultSessionConnection.setEnableRedirect(enableQueryRedirection);
        if (endPointToSessionConnection != null) {
          endPointToSessionConnection
              .values()
              .forEach(c -> c.setEnableRedirect(enableQueryRedirection));
        }
      }
      this.enableQueryRedirection = enableQueryRedirection;
    }
  }

  @Override
  public boolean isEnableRedirection() {
    return enableRedirection;
  }

  @Override
  public void setEnableRedirection(boolean enableRedirection) {
    this.enableRedirection = enableRedirection;
  }

  @Override
  public TSBackupConfigurationResp getBackupConfiguration()
      throws IoTDBConnectionException, StatementExecutionException {
    return getDefaultSessionConnection().getBackupConfiguration();
  }

  @Override
  public TSConnectionInfoResp fetchAllConnections() throws IoTDBConnectionException {
    return getDefaultSessionConnection().fetchAllConnections();
  }

  protected void changeDatabase(String database) {
    this.database = database;
  }

  public String getDatabase() {
    return database;
  }

  protected void changeSqlDialect(String sqlDialect) {
    this.sqlDialect = sqlDialect;
    // clean database to avoid misuse of it between different SqlDialect
    this.database = null;
  }

  public String getSqlDialect() {
    return sqlDialect;
  }

  protected SessionConnection getDefaultSessionConnection() throws IoTDBConnectionException {
    SessionConnection connection = defaultSessionConnection;
    if (connection == null || isClosing()) {
      throw new IoTDBConnectionException(SessionMessages.SESSION_NOT_OPEN);
    }
    return connection;
  }

  protected void setDefaultSessionConnection(SessionConnection defaultSessionConnection) {
    this.defaultSessionConnection = defaultSessionConnection;
  }

  protected String getRpcServiceName() {
    return null;
  }

  public boolean isEnableThriftRpcCompaction() {
    return enableThriftRpcCompaction;
  }

  public void setEnableThriftRpcCompaction(boolean enableThriftRpcCompaction) {
    this.enableThriftRpcCompaction = enableThriftRpcCompaction;
  }

  public static class Builder extends AbstractSessionBuilder {

    public Builder host(String host) {
      this.host = host;
      return this;
    }

    public Builder port(int port) {
      this.rpcPort = port;
      return this;
    }

    public Builder username(String username) {
      this.username = username;
      return this;
    }

    public Builder password(String password) {
      this.pw = password;
      return this;
    }

    public Builder fetchSize(int fetchSize) {
      this.fetchSize = fetchSize;
      return this;
    }

    public Builder zoneId(ZoneId zoneId) {
      this.zoneId = zoneId;
      return this;
    }

    public Builder enableIoTDBRpcCompression(boolean enabled) {
      this.isIoTDBRpcCompressionEnabled = enabled;
      return this;
    }

    public Builder enableThriftRpcCompression(boolean enabled) {
      this.isThriftRpcCompactionEnabled = enabled;
      return this;
    }

    public Builder thriftDefaultBufferSize(int thriftDefaultBufferSize) {
      this.thriftDefaultBufferSize = thriftDefaultBufferSize;
      return this;
    }

    public Builder thriftMaxFrameSize(int thriftMaxFrameSize) {
      this.thriftMaxFrameSize = thriftMaxFrameSize;
      return this;
    }

    /**
     * Buffer requests larger than this number of bytes use temporary arrays and reset reusable
     * buffers to {@code thriftDefaultBufferSize}. Applies to compressed and uncompressed
     * transports. The default {@link Integer#MAX_VALUE} keeps the original reuse policy; zero makes
     * every nonempty buffer request use temporary storage.
     */
    public Builder thriftMaxReusableBufferSize(int thriftMaxReusableBufferSize) {
      this.thriftMaxReusableBufferSize = thriftMaxReusableBufferSize;
      return this;
    }

    public Builder enableRedirection(boolean enableRedirection) {
      this.enableRedirection = enableRedirection;
      return this;
    }

    public Builder enableRecordsAutoConvertTablet(boolean enableRecordsAutoConvertTablet) {
      this.enableRecordsAutoConvertTablet = enableRecordsAutoConvertTablet;
      return this;
    }

    /**
     * Configure recovery seeds using the same host/IP form as each DataNode's dn_rpc_address.
     * Hostname aliases and IP literals are not DNS-deduplicated during recovery.
     */
    public Builder nodeUrls(List<String> nodeUrls) {
      this.nodeUrls = nodeUrls;
      return this;
    }

    public Builder version(Version version) {
      this.version = version;
      return this;
    }

    public Builder timeOut(long timeOut) {
      this.timeOut = timeOut;
      return this;
    }

    public Builder enableAutoFetch(boolean enableAutoFetch) {
      this.enableAutoFetch = enableAutoFetch;
      return this;
    }

    public Builder maxRetryCount(int maxRetryCount) {
      this.maxRetryCount = maxRetryCount;
      return this;
    }

    public Builder retryIntervalInMs(long retryIntervalInMs) {
      this.retryIntervalInMs = retryIntervalInMs;
      return this;
    }

    public Builder sqlDialect(String sqlDialect) {
      this.sqlDialect = sqlDialect;
      return this;
    }

    public Builder database(String database) {
      this.database = database;
      return this;
    }

    public Builder enableAutoCreateSchema(boolean enableAutoCreateSchema) {
      this.enableAutoCreateSchema = enableAutoCreateSchema;
      return this;
    }

    public Builder useSSL(boolean useSSL) {
      this.useSSL = useSSL;
      return this;
    }

    public Builder trustStore(String trustStore) {
      this.trustStore = trustStore;
      return this;
    }

    public Builder trustStorePwd(String trustStorePwd) {
      this.trustStorePwd = trustStorePwd;
      return this;
    }

    public Builder keyStore(String keyStore) {
      this.keyStore = keyStore;
      return this;
    }

    public Builder keyStorePwd(String keyStorePwd) {
      this.keyStorePwd = keyStorePwd;
      return this;
    }

    public Builder sslProtocol(String sslProtocol) {
      this.sslProtocol = sslProtocol;
      return this;
    }

    public Session build() {
      if (nodeUrls != null
          && (!SessionConfig.DEFAULT_HOST.equals(host) || rpcPort != SessionConfig.DEFAULT_PORT)) {
        throw new IllegalArgumentException(
            SessionMessages
                .EXCEPTION_YOU_SHOULD_SPECIFY_EITHER_NODEURLS_HOST_RPCPORT_BUT_NOT_BOTH_77E7B084);
      }
      return createSession();
    }

    protected Session createSession() {
      return new Session(this);
    }
  }
}
