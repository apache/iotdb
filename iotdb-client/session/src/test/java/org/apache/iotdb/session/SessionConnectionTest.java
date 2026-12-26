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
import org.apache.iotdb.rpc.BatchExecutionException;
import org.apache.iotdb.rpc.DeepCopyRpcTransportFactory;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.RedirectException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.TimeoutChangeableTFastFramedTransport;
import org.apache.iotdb.service.rpc.thrift.IClientRPCService;
import org.apache.iotdb.service.rpc.thrift.TCreateTimeseriesUsingSchemaTemplateReq;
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
import org.apache.iotdb.service.rpc.thrift.TSInsertRecordReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertRecordsOfOneDeviceReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertRecordsReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertStringRecordReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertStringRecordsOfOneDeviceReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertStringRecordsReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertTabletReq;
import org.apache.iotdb.service.rpc.thrift.TSInsertTabletsReq;
import org.apache.iotdb.service.rpc.thrift.TSOpenSessionResp;
import org.apache.iotdb.service.rpc.thrift.TSProtocolVersion;
import org.apache.iotdb.service.rpc.thrift.TSPruneSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSQueryTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSQueryTemplateResp;
import org.apache.iotdb.service.rpc.thrift.TSSetSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TSTestInsertReq;
import org.apache.iotdb.service.rpc.thrift.TSTestInsertResp;
import org.apache.iotdb.service.rpc.thrift.TSUnsetSchemaTemplateReq;
import org.apache.iotdb.service.rpc.thrift.TestInsertStage;
import org.apache.iotdb.session.i18n.SessionMessages;

import org.apache.thrift.TApplicationException;
import org.apache.thrift.TException;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TProtocol;
import org.apache.thrift.server.ServerContext;
import org.apache.thrift.server.TServerEventHandler;
import org.apache.thrift.server.TThreadPoolServer;
import org.apache.thrift.transport.TServerSocket;
import org.apache.thrift.transport.TTransport;
import org.apache.thrift.transport.TTransportException;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.powermock.reflect.Whitebox;

import java.net.ServerSocket;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;

public class SessionConnectionTest {

  @Mock private SessionConnection sessionConnection;
  @Mock private TTransport transport;
  @Mock private IClientRPCService.Iface client;

  @Mock private Session session;

  @Test
  public void testOldServerRejectsStagedInsertionWithoutFallback() throws Exception {
    Mockito.when(client.testInsert(any()))
        .thenThrow(new TApplicationException(TApplicationException.UNKNOWN_METHOD, "testInsert"));
    StatementExecutionException error =
        Assert.assertThrows(
            StatementExecutionException.class,
            () ->
                sessionConnection.testInsert(
                    new TSTestInsertReq(0, TestInsertStage.UNTIL_PLANNED.getValue())));
    Assert.assertTrue(
        error
            .getMessage()
            .contains(
                SessionMessages.MESSAGE_SERVER_DOES_NOT_SUPPORT_STAGED_TEST_INSERTION_0127CF25));
    Mockito.verify(client, Mockito.times(1)).testInsert(any());
    Mockito.verify(client, Mockito.never()).insertTablet(any());
    Mockito.verify(client, Mockito.never()).testInsertTablet(any());
  }

  @Test
  public void testStagedInsertionAcknowledgement() throws Exception {
    TSTestInsertReq request = new TSTestInsertReq(0, TestInsertStage.UNTIL_PLANNED.getValue());
    Mockito.when(client.testInsert(any()))
        .thenReturn(
            new TSTestInsertResp(
                new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()), request.getStage()));
    sessionConnection.testInsert(request);
    Mockito.verify(client).testInsert(request);
    Mockito.verify(client, Mockito.never()).insertTablet(any());
    Mockito.when(client.testInsert(any()))
        .thenReturn(
            new TSTestInsertResp(
                new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
                TestInsertStage.UNTIL_DECODED.getValue()));
    Assert.assertThrows(
        StatementExecutionException.class, () -> sessionConnection.testInsert(request));
    Mockito.when(client.testInsert(any()))
        .thenReturn(
            new TSTestInsertResp(new TSStatus(TSStatusCode.METADATA_ERROR.getStatusCode()), 0));
    Assert.assertThrows(
        StatementExecutionException.class, () -> sessionConnection.testInsert(request));
  }

  @Before
  public void setUp() throws IoTDBConnectionException, StatementExecutionException, TException {
    MockitoAnnotations.initMocks(this);
    sessionConnection = new SessionConnection("tree");
    Whitebox.setInternalState(sessionConnection, "transport", transport);
    Whitebox.setInternalState(sessionConnection, "client", client);
    session =
        new Session.Builder()
            .nodeUrls(Collections.singletonList("127.0.0.1:12"))
            .username("root")
            .password("root")
            .enableAutoFetch(false)
            .build();
    Whitebox.setInternalState(sessionConnection, "session", session);
    Mockito.when(transport.isOpen()).thenReturn(true);
    TSStatus tsStatus = new TSStatus(TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode());
    TSStatus tsStatusSuccess = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    tsStatus.setSubStatus(
        Arrays.asList(new TSStatus(TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode())));
    Mockito.when(client.setStorageGroup(anyLong(), anyString())).thenReturn(tsStatus);
    TSExecuteStatementResp execResp = new TSExecuteStatementResp(tsStatus);
    execResp.setColumns(Arrays.asList());
    execResp.setDataTypeList(Arrays.asList());
    execResp.setQueryId(1l);
    execResp.setQueryResult(Arrays.asList());
    execResp.setIgnoreTimeStamp(false);
    execResp.setMoreData(false);
    Mockito.when(client.executeQueryStatementV2(any())).thenReturn(execResp);
    Mockito.when(client.executeFastLastDataQueryForOneDeviceV2(any())).thenReturn(execResp);
    Mockito.when(client.executeFastLastDataQueryForOnePrefixPath(any())).thenReturn(execResp);
    Mockito.when(client.executeLastDataQueryV2(any())).thenReturn(execResp);
    Mockito.when(client.deleteStorageGroups(anyLong(), any())).thenReturn(tsStatus);
    Mockito.when(client.createTimeseries(any())).thenReturn(tsStatus);
    Mockito.when(client.createAlignedTimeseries(any())).thenReturn(tsStatus);
    Mockito.when(client.createMultiTimeseries(any())).thenReturn(tsStatus);
    Mockito.when(client.executeUpdateStatementV2(any())).thenReturn(execResp);
    Mockito.when(client.closeOperation(any())).thenReturn(tsStatus);
    Mockito.when(client.executeAggregationQueryV2(any())).thenReturn(execResp);
    Mockito.when(client.executeRawDataQueryV2(any())).thenReturn(execResp);
    Mockito.when(client.insertRecord(any())).thenReturn(tsStatus);
    Mockito.when(client.testInsertRecord(any())).thenReturn(tsStatus);
    Mockito.when(client.insertRecords(any())).thenReturn(tsStatusSuccess);
    Mockito.when(client.testInsertRecords(any())).thenReturn(tsStatusSuccess);
    Mockito.when(client.insertStringRecord(any())).thenReturn(tsStatus);
    Mockito.when(client.testInsertStringRecord(any())).thenReturn(tsStatus);
    Mockito.when(client.insertStringRecords(any())).thenReturn(tsStatusSuccess);
    Mockito.when(client.testInsertStringRecords(any())).thenReturn(tsStatusSuccess);
    Mockito.when(client.insertRecordsOfOneDevice(any())).thenReturn(tsStatus);
    Mockito.when(client.insertStringRecordsOfOneDevice(any())).thenReturn(tsStatus);
    Mockito.when(client.deleteTimeseries(anyLong(), any())).thenReturn(tsStatus);
    Mockito.when(client.insertTablet(any())).thenReturn(tsStatus);
    Mockito.when(client.testInsertTablet(any())).thenReturn(tsStatus);
    Mockito.when(client.insertTablets(any())).thenReturn(tsStatusSuccess);
    Mockito.when(client.testInsertTablets(any())).thenReturn(tsStatusSuccess);
    Mockito.when(client.deleteData(any())).thenReturn(tsStatusSuccess);
    Mockito.when(client.createSchemaTemplate(any())).thenReturn(tsStatusSuccess);
    Mockito.when(client.appendSchemaTemplate(any())).thenReturn(tsStatusSuccess);
    Mockito.when(client.pruneSchemaTemplate(any())).thenReturn(tsStatusSuccess);
    Mockito.when(client.querySchemaTemplate(any()))
        .thenReturn(new TSQueryTemplateResp(tsStatusSuccess, 1));
    Mockito.when(client.setSchemaTemplate(any())).thenReturn(tsStatusSuccess);
    Mockito.when(client.unsetSchemaTemplate(any())).thenReturn(tsStatusSuccess);
    Mockito.when(client.dropSchemaTemplate(any())).thenReturn(tsStatusSuccess);
    Mockito.when(client.createTimeseriesUsingSchemaTemplate(any())).thenReturn(tsStatusSuccess);
    Mockito.when(client.getBackupConfiguration())
        .thenReturn(new TSBackupConfigurationResp(tsStatusSuccess));
    Mockito.when(client.fetchAllConnectionsInfo()).thenReturn(new TSConnectionInfoResp());
    Mockito.when(client.setTimeZone(any())).thenReturn(tsStatusSuccess);
    Mockito.when(client.closeSession(any())).thenReturn(tsStatusSuccess);
  }

  @After
  public void close() throws IoTDBConnectionException {
    sessionConnection.close();
  }

  @Test(expected = NumberFormatException.class)
  public void testBuildSessionConnection() throws IoTDBConnectionException {
    session =
        new Session.Builder()
            .host("local")
            .port(12)
            .username("root")
            .password("root")
            .enableAutoFetch(false)
            .build();
    SessionConnection sessionConnection1 =
        new SessionConnection(
            session,
            ZoneId.systemDefault(),
            () -> Collections.singletonList(new TEndPoint("local", 12)),
            SessionConfig.MAX_RETRY_COUNT,
            SessionConfig.RETRY_INTERVAL_IN_MS,
            "tree",
            null);
  }

  @Test(expected = IoTDBConnectionException.class)
  public void testBuildSessionConnection2() throws IoTDBConnectionException {
    session =
        new Session.Builder()
            .host("local")
            .port(12)
            .username("root")
            .password("root")
            .enableAutoFetch(false)
            .build();
    SessionConnection sessionConnection1 =
        new SessionConnection(
            session,
            new TEndPoint("localhost", 1234),
            ZoneId.systemDefault(),
            () -> Collections.singletonList(new TEndPoint("local", 12)),
            SessionConfig.MAX_RETRY_COUNT,
            SessionConfig.RETRY_INTERVAL_IN_MS,
            "tree",
            null);
  }

  @Test
  public void testSetStorageGroup() throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.setTimeZone(ZoneId.systemDefault().getId());
    sessionConnection.setStorageGroup("root.test1");
  }

  @Test
  public void testTransportLifecycleControls() {
    final TimeoutChangeableTFastFramedTransport timeoutTransport =
        Mockito.mock(TimeoutChangeableTFastFramedTransport.class);
    Whitebox.setInternalState(sessionConnection, "transport", timeoutTransport);

    Assert.assertTrue(sessionConnection.setTransportTimeout(123));
    Mockito.verify(timeoutTransport).setTimeout(123);

    sessionConnection.forceCloseTransport();
    Mockito.verify(timeoutTransport).close();
  }

  @Test
  public void testConnectionTimeoutDoesNotLimitQueryReadTimeout() throws Exception {
    try (ForceCloseTestServer server = new ForceCloseTestServer(1500)) {
      Session session =
          new Session.Builder()
              .nodeUrls(
                  Collections.singletonList(
                      server.getEndpoint().getIp() + ":" + server.getEndpoint().getPort()))
              .username("root")
              .password("root")
              .timeOut(5000)
              .enableAutoFetch(false)
              .build();
      try {
        session.open(false, 500);
        Assert.assertNotNull(session.executeQueryStatement("select 1"));
      } finally {
        session.close();
      }
    }
  }

  @Test
  public void testForceClosePreventsReplayOfInFlightStatement() throws Exception {
    CountDownLatch rpcStarted = new CountDownLatch(1);
    CountDownLatch continueRpc = new CountDownLatch(1);
    try (ForceCloseTestServer server = new ForceCloseTestServer(rpcStarted, continueRpc)) {
      Session forceClosedSession =
          new Session.Builder()
              .nodeUrls(
                  Collections.singletonList(
                      server.getEndpoint().getIp() + ":" + server.getEndpoint().getPort()))
              .username("root")
              .password("root")
              .enableAutoFetch(false)
              .build();
      ExecutorService executor = Executors.newSingleThreadExecutor();
      try {
        forceClosedSession.open(false, 1000);
        Future<Void> rpcFuture =
            executor.submit(
                () -> {
                  forceClosedSession.executeNonQueryStatement("flush");
                  return null;
                });
        Assert.assertTrue("RPC did not start", rpcStarted.await(5, TimeUnit.SECONDS));

        forceClosedSession.forceClose();
        continueRpc.countDown();

        try {
          rpcFuture.get(5, TimeUnit.SECONDS);
          Assert.fail("Expected the force-closed RPC to fail");
        } catch (ExecutionException e) {
          Assert.assertTrue(e.getCause() instanceof IoTDBConnectionException);
        }
        Assert.assertEquals(1, server.getOpenSessionCount());
        Assert.assertEquals(1, server.getStatementExecutionCount());
        Assert.assertTrue(
            "The force-closed transport is still connected",
            server.awaitNoActiveConnections(5, TimeUnit.SECONDS));
      } finally {
        continueRpc.countDown();
        executor.shutdownNow();
        forceClosedSession.forceClose();
      }
    }
  }

  @Test
  public void testCloseDoesNotWaitForRedirectConnectionCreation() throws Exception {
    CountDownLatch redirectOpenStarted = new CountDownLatch(1);
    CountDownLatch continueRedirectOpen = new CountDownLatch(1);
    try (ForceCloseTestServer redirectedServer =
            new ForceCloseTestServer(redirectOpenStarted, continueRedirectOpen, null, null, null);
        ForceCloseTestServer primaryServer =
            new ForceCloseTestServer(null, null, redirectedServer.getEndpoint(), null, null)) {
      Session session =
          new Session.Builder()
              .nodeUrls(
                  Collections.singletonList(
                      primaryServer.getEndpoint().getIp()
                          + ":"
                          + primaryServer.getEndpoint().getPort()))
              .username("root")
              .password("root")
              .enableAutoFetch(false)
              .build();
      ExecutorService executor = Executors.newFixedThreadPool(2);
      try {
        session.open(false, 1000);
        Future<Void> queryFuture =
            executor.submit(
                () -> {
                  session.executeQueryStatement("select * from root.**");
                  return null;
                });
        Assert.assertTrue(
            "Redirected openSession did not start", redirectOpenStarted.await(5, TimeUnit.SECONDS));

        executor
            .submit(
                () -> {
                  session.close();
                  return null;
                })
            .get(1, TimeUnit.SECONDS);

        continueRedirectOpen.countDown();
        try {
          queryFuture.get(5, TimeUnit.SECONDS);
          Assert.fail("Expected the redirected query to fail after close");
        } catch (ExecutionException e) {
          Assert.assertTrue(e.getCause() instanceof IoTDBConnectionException);
        }

        Assert.assertEquals(1, primaryServer.getOpenSessionCount());
        Assert.assertEquals(1, redirectedServer.getOpenSessionCount());
        Assert.assertTrue(
            "The primary transport is still connected",
            primaryServer.awaitNoActiveConnections(5, TimeUnit.SECONDS));
        Assert.assertTrue(
            "The redirected transport is still connected",
            redirectedServer.awaitNoActiveConnections(5, TimeUnit.SECONDS));
      } finally {
        continueRedirectOpen.countDown();
        session.forceClose();
        executor.shutdownNow();
      }
    }
  }

  @Test
  public void testDatabaseScopedTabletCapabilityHandshake() throws Exception {
    assertDatabaseScopedTabletCapability(false, null);
    assertDatabaseScopedTabletCapability(false, Collections.emptyMap());
    assertDatabaseScopedTabletCapability(
        false,
        Collections.singletonMap(
            SessionConfig.SUPPORTS_DATABASE_SCOPED_TABLET, Boolean.FALSE.toString()));
    assertDatabaseScopedTabletCapability(
        true,
        Collections.singletonMap(
            SessionConfig.SUPPORTS_DATABASE_SCOPED_TABLET, Boolean.TRUE.toString()));
  }

  private void assertDatabaseScopedTabletCapability(
      boolean expected, Map<String, String> openSessionConfiguration) throws Exception {
    try (ForceCloseTestServer server =
        new ForceCloseTestServer(null, null, null, null, null, openSessionConfiguration)) {
      Session capabilitySession =
          new Session.Builder()
              .nodeUrls(
                  Collections.singletonList(
                      server.getEndpoint().getIp() + ":" + server.getEndpoint().getPort()))
              .username("root")
              .password("root")
              .enableAutoFetch(false)
              .build();
      try {
        capabilitySession.open(false, 1000);
        Assert.assertEquals(
            expected,
            Whitebox.getInternalState(
                capabilitySession.getDefaultSessionConnection(), "supportsDatabaseScopedTablet"));
      } finally {
        capabilitySession.forceClose();
      }
    }
  }

  @Test
  public void testSetTransportTimeoutOnUnsupportedTransport() {
    Assert.assertFalse(sessionConnection.setTransportTimeout(123));
  }

  @Test
  public void testDeleteStorageGroups()
      throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.deleteStorageGroups(Arrays.asList("root.test1"));
  }

  @Test
  public void testCreateTimeseries() throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.createTimeseries(new TSCreateTimeseriesReq());
  }

  @Test(expected = BatchExecutionException.class)
  public void testCreateTimeseriesRedirect()
      throws IoTDBConnectionException, StatementExecutionException, TException {
    TSStatus tsStatus = new TSStatus(TSStatusCode.MULTIPLE_ERROR.getStatusCode());
    tsStatus.setSubStatus(Arrays.asList(new TSStatus()));
    Mockito.when(client.createTimeseries(any())).thenReturn(tsStatus);
    sessionConnection.createTimeseries(new TSCreateTimeseriesReq());
  }

  @Test(expected = StatementExecutionException.class)
  public void testCreateTimeseriesException()
      throws IoTDBConnectionException, StatementExecutionException, TException {
    TSStatus tsStatus = new TSStatus(TSStatusCode.INCOMPATIBLE_VERSION.getStatusCode());
    tsStatus.setSubStatus(Arrays.asList(new TSStatus()));
    Mockito.when(client.createTimeseries(any())).thenReturn(tsStatus);
    sessionConnection.createTimeseries(new TSCreateTimeseriesReq());
  }

  @Test
  public void testCreateAlignedTimeseries()
      throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.createAlignedTimeseries(new TSCreateAlignedTimeseriesReq());
  }

  @Test
  public void testCreateMultiTimeseries()
      throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.createMultiTimeseries(new TSCreateMultiTimeseriesReq());
  }

  @Test
  public void testCheckTimeseriesExists()
      throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.checkTimeseriesExists("root.test1.dev1.s1", 500l);
  }

  @Test
  public void testExecuteQueryStatement()
      throws IoTDBConnectionException, StatementExecutionException, RedirectException {
    sessionConnection.executeQueryStatement("show version", 500l);
  }

  @Test
  public void testExecuteNonQueryStatement()
      throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.executeNonQueryStatement(
        "create timeseries root.stock.Legacy.0700HK.L1_BuyNo WITH datatype=BOOLEAN, encoding=PLAIN;");
  }

  @Test
  public void testExecuteRawDataQuery()
      throws IoTDBConnectionException, StatementExecutionException, RedirectException {
    sessionConnection.executeRawDataQuery(
        Arrays.asList("root.test1"),
        System.currentTimeMillis() - 1000 * 60 * 24,
        System.currentTimeMillis(),
        500l);
  }

  @Test
  public void testExecuteLastDataQueryForOneDevice()
      throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.executeLastDataQueryForOneDevice(
        "db1", "dev1", Arrays.asList("s1", "s2"), true, 500l);
  }

  @Test
  public void testExecuteLastDataQuery()
      throws IoTDBConnectionException, StatementExecutionException, RedirectException {
    sessionConnection.executeLastDataQuery(Arrays.asList("s1", "s2"), 5000, 500l);
  }

  @Test
  public void testExecuteAggregationQuery()
      throws IoTDBConnectionException, StatementExecutionException, RedirectException {
    sessionConnection.executeAggregationQuery(
        Arrays.asList("s1", "s2"),
        Arrays.asList(TAggregationType.LAST_VALUE, TAggregationType.MAX_VALUE));
    sessionConnection.executeAggregationQuery(
        Arrays.asList("s1", "s2"),
        Arrays.asList(TAggregationType.LAST_VALUE, TAggregationType.MAX_VALUE),
        System.currentTimeMillis() - 1000 * 60 * 24,
        System.currentTimeMillis());
    sessionConnection.executeAggregationQuery(
        Arrays.asList("s1", "s2"),
        Arrays.asList(TAggregationType.LAST_VALUE, TAggregationType.MAX_VALUE),
        System.currentTimeMillis() - 1000 * 60 * 24,
        System.currentTimeMillis(),
        500l);
    sessionConnection.executeAggregationQuery(
        Arrays.asList("s1", "s2"),
        Arrays.asList(TAggregationType.LAST_VALUE, TAggregationType.MAX_VALUE),
        System.currentTimeMillis() - 1000 * 60 * 24,
        System.currentTimeMillis(),
        500l,
        500l);
  }

  @Test
  public void testExecuteAggregationQueryWithTime()
      throws IoTDBConnectionException, StatementExecutionException, RedirectException {
    sessionConnection.executeAggregationQuery(
        Arrays.asList("s1", "s2"),
        Arrays.asList(TAggregationType.LAST_VALUE, TAggregationType.MAX_VALUE),
        System.currentTimeMillis() - 1000 * 60 * 24,
        System.currentTimeMillis());
  }

  @Test
  public void testCachedConnectionSyncsTimeZoneBeforeSql() throws Exception {
    sessionConnection.setTimeZoneOfSession("UTC");
    session.zoneId = ZoneId.of("Asia/Shanghai");
    session.setDefaultSessionConnection(sessionConnection);
    Assert.assertEquals("Asia/Shanghai", session.getTimeZone());
    sessionConnection.executeQueryStatement("show version", 500L).close();
    sessionConnection.executeQueryStatement("show version", 500L).close();
    Assert.assertEquals("Asia/Shanghai", sessionConnection.getTimeZone());
    Mockito.verify(client).setTimeZone(any());

    session.zoneId = ZoneId.of("UTC");
    sessionConnection.executeNonQueryStatement("flush");
    Assert.assertEquals("UTC", sessionConnection.getTimeZone());
    Mockito.verify(client, Mockito.times(2)).setTimeZone(any());
  }

  @Test
  public void testCachedConnectionSyncsTimeZoneBeforeDataQueries() throws Exception {
    List<String> paths = Collections.singletonList("root.sg.d1.s1");
    sessionConnection.setTimeZoneOfSession("UTC");
    session.zoneId = ZoneId.of("Asia/Shanghai");
    sessionConnection
        .executeAggregationQuery(
            paths, Collections.singletonList(TAggregationType.COUNT), 0, 100, 10)
        .close();
    session.zoneId = ZoneId.of("UTC");
    sessionConnection.executeRawDataQuery(paths, 0, 100, 500L).close();
    session.zoneId = ZoneId.of("Asia/Shanghai");
    sessionConnection.executeLastDataQuery(paths, 0, 500L).close();
    session.zoneId = ZoneId.of("UTC");
    sessionConnection.executeLastDataQueryForOnePrefixPath(paths).close();
    session.zoneId = ZoneId.of("Asia/Shanghai");
    sessionConnection
        .executeLastDataQueryForOneDevice(
            "root.sg", "root.sg.d1", Collections.singletonList("s1"), true, 500L)
        .left
        .close();

    InOrder order = Mockito.inOrder(client);
    order.verify(client).setTimeZone(any());
    order.verify(client).executeAggregationQueryV2(any());
    order.verify(client).setTimeZone(any());
    order.verify(client).executeRawDataQueryV2(any());
    order.verify(client).setTimeZone(any());
    order.verify(client).executeLastDataQueryV2(any());
    order.verify(client).setTimeZone(any());
    order.verify(client).executeFastLastDataQueryForOnePrefixPath(any());
    order.verify(client).setTimeZone(any());
    order.verify(client).executeFastLastDataQueryForOneDeviceV2(any());
    Assert.assertEquals("Asia/Shanghai", sessionConnection.getTimeZone());
  }

  @Test
  public void testTimeZone() {
    String zoneId = ZoneId.systemDefault().getId();
    sessionConnection.setTimeZoneOfSession(ZoneId.systemDefault().getId());
    Assert.assertEquals(zoneId, sessionConnection.getTimeZone());
  }

  @Test
  public void testInsertRecord()
      throws IoTDBConnectionException, StatementExecutionException, RedirectException {
    sessionConnection.insertRecord(new TSInsertRecordReq());
    sessionConnection.insertRecord(new TSInsertStringRecordReq());
    sessionConnection.testInsertRecord(new TSInsertStringRecordReq());
    sessionConnection.testInsertRecord(new TSInsertRecordReq());
    sessionConnection.insertRecords(new TSInsertRecordsReq());
    sessionConnection.insertRecords(new TSInsertStringRecordsReq());
    sessionConnection.testInsertRecords(new TSInsertRecordsReq());
    sessionConnection.testInsertRecords(new TSInsertStringRecordsReq());
    sessionConnection.insertRecordsOfOneDevice(new TSInsertRecordsOfOneDeviceReq());
    sessionConnection.insertStringRecordsOfOneDevice(new TSInsertStringRecordsOfOneDeviceReq());
    sessionConnection.insertTablet(new TSInsertTabletReq());
    sessionConnection.testInsertTablet(new TSInsertTabletReq());
    sessionConnection.insertTablets(new TSInsertTabletsReq());
    sessionConnection.testInsertTablets(new TSInsertTabletsReq());
    sessionConnection.deleteTimeseries(Arrays.asList("root.sg1.d1.s1"));
  }

  @Test
  public void testInsertDatabaseScopedTabletRequiresServerSupport()
      throws IoTDBConnectionException, TException {
    TSInsertTabletReq request = new TSInsertTabletReq();
    request.setDatabase("db1");

    StatementExecutionException exception =
        Assert.assertThrows(
            StatementExecutionException.class, () -> sessionConnection.insertTablet(request));

    Assert.assertEquals(
        TSStatusCode.UNSUPPORTED_OPERATION.getStatusCode(), exception.getStatusCode());
    Mockito.verify(client, Mockito.never()).insertTablet(any());
  }

  @Test
  public void testInsertDatabaseScopedTabletWithServerSupport()
      throws IoTDBConnectionException, StatementExecutionException, RedirectException, TException {
    Whitebox.setInternalState(sessionConnection, "supportsDatabaseScopedTablet", true);
    TSInsertTabletReq request = new TSInsertTabletReq();
    request.setDatabase("db1");
    Mockito.when(client.insertTablet(request))
        .thenReturn(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));

    sessionConnection.insertTablet(request);

    Mockito.verify(client).insertTablet(request);
  }

  @Test
  public void testDeleteEmptyTimeseries()
      throws IoTDBConnectionException, StatementExecutionException, TException {
    sessionConnection.deleteTimeseries(Collections.emptyList());

    Mockito.verify(client, Mockito.never()).deleteTimeseries(anyLong(), any());
  }

  @Test
  public void testDeleteData() throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.deleteData(new TSDeleteDataReq());
  }

  @Test
  public void testCreateSchemaTemplate()
      throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.createSchemaTemplate(new TSCreateSchemaTemplateReq());
  }

  @Test
  public void testAppendSchemaTemplate()
      throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.appendSchemaTemplate(new TSAppendSchemaTemplateReq());
  }

  @Test
  public void testPruneSchemaTemplate()
      throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.pruneSchemaTemplate(new TSPruneSchemaTemplateReq());
  }

  @Test
  public void testQuerySchemaTemplate()
      throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.querySchemaTemplate(new TSQueryTemplateReq());
  }

  @Test
  public void testSetSchemaTemplate() throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.setSchemaTemplate(new TSSetSchemaTemplateReq());
  }

  @Test
  public void testUnsetSchemaTemplate()
      throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.unsetSchemaTemplate(new TSUnsetSchemaTemplateReq());
  }

  @Test
  public void testDropSchemaTemplate()
      throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.dropSchemaTemplate(new TSDropSchemaTemplateReq());
  }

  @Test
  public void testCreateTimeseriesUsingSchemaTemplate()
      throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.createTimeseriesUsingSchemaTemplate(
        new TCreateTimeseriesUsingSchemaTemplateReq());
  }

  @Test
  public void testGetBackupConfiguration()
      throws IoTDBConnectionException, StatementExecutionException {
    sessionConnection.getBackupConfiguration();
  }

  @Test
  public void testFetchAllConnections() throws IoTDBConnectionException {
    sessionConnection.fetchAllConnections();
  }

  @Test
  public void testToString() {
    sessionConnection.setEnableRedirect(true);
    Assert.assertEquals(true, sessionConnection.isEnableRedirect());
    sessionConnection.setEndPoint(new TEndPoint("localhost", 1234));
    Assert.assertEquals("localhost", sessionConnection.getEndPoint().getIp());
    sessionConnection.toString();
  }

  @Test
  public void testCachedConnectionReconnectsWithSessionTimeZoneOnWrite() throws Exception {
    try (ReconnectTestServer seed = new ReconnectTestServer(0);
        ReconnectTestServer other = new ReconnectTestServer(1);
        Session testSession =
            new Session.Builder()
                .host(seed.getEndpoint().getIp())
                .port(seed.getEndpoint().getPort())
                .zoneId(ZoneId.of("UTC"))
                .enableRedirection(true)
                .enableAutoFetch(false)
                .retryIntervalInMs(1)
                .build()) {
      TSStatus success = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
      Mockito.when(seed.handler.setTimeZone(any())).thenReturn(success);
      Mockito.doReturn(
              new TSStatus(TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode())
                  .setRedirectNode(other.getEndpoint()),
              success)
          .when(seed.handler)
          .insertTablet(any());
      testSession.open(false, 1000);
      testSession.insertTablet(createSingleRowTablet());
      SessionConnection cached = testSession.endPointToSessionConnection.get(other.getEndpoint());
      Assert.assertNotNull(cached);
      Assert.assertEquals("UTC", cached.getTimeZone());

      testSession.setTimeZone("Asia/Shanghai");
      testSession.insertTablet(createSingleRowTablet());

      Assert.assertEquals(1, other.getInsertTabletCount());
      Assert.assertSame(cached, testSession.getDefaultSessionConnection());
      Assert.assertEquals("Asia/Shanghai", testSession.getTimeZone());
      Assert.assertEquals("Asia/Shanghai", cached.getTimeZone());
      Mockito.verify(seed.handler)
          .openSession(Mockito.argThat(req -> "Asia/Shanghai".equals(req.getZoneId())));
    }
  }

  @Test
  public void testReconnectWithoutRedirectionDoesNotSelfClose() throws Exception {
    try (ReconnectTestServer server = new ReconnectTestServer(2)) {
      Session testSession =
          new Session.Builder()
              .host(server.getEndpoint().getIp())
              .port(server.getEndpoint().getPort())
              .username("root")
              .password("root")
              .enableRedirection(false)
              .enableAutoFetch(false)
              .maxRetryCount(5)
              .retryIntervalInMs(10)
              .build();
      try {
        testSession.open(false, 1000);
        Assert.assertFalse(testSession.enableRedirection);
        Assert.assertFalse(testSession.enableQueryRedirection);
        Assert.assertNull(testSession.endPointToSessionConnection);

        testSession.insertTablet(createSingleRowTablet());

        Assert.assertEquals(3, server.getInsertTabletCount());
        Assert.assertEquals(3, server.getOpenSessionCount());
        Assert.assertEquals(0, server.getCloseSessionCount());
        Assert.assertNull(testSession.endPointToSessionConnection);
        TTransport activeTransport =
            Whitebox.getInternalState(testSession.getDefaultSessionConnection(), "transport");
        Assert.assertTrue(activeTransport.isOpen());
      } finally {
        testSession.close();
      }
    }
  }

  @Test
  public void testReconnectWithQueryRedirectionAndWriteRedirectionDisabledDoesNotSelfClose()
      throws Exception {
    try (ReconnectTestServer server = new ReconnectTestServer(1)) {
      Session testSession =
          new Session.Builder()
              .nodeUrls(
                  Collections.singletonList(
                      server.getEndpoint().getIp() + ":" + server.getEndpoint().getPort()))
              .username("root")
              .password("root")
              .enableRedirection(false)
              .enableAutoFetch(false)
              .maxRetryCount(5)
              .retryIntervalInMs(10)
              .build();
      try {
        testSession.open(false, 1000);
        Assert.assertFalse(testSession.enableRedirection);
        Assert.assertTrue(testSession.enableQueryRedirection);
        Assert.assertSame(
            testSession.getDefaultSessionConnection(),
            testSession.endPointToSessionConnection.get(testSession.defaultEndPoint));

        testSession.insertTablet(createSingleRowTablet());

        Assert.assertEquals(2, server.getInsertTabletCount());
        Assert.assertEquals(2, server.getOpenSessionCount());
        Assert.assertEquals(0, server.getCloseSessionCount());
        Assert.assertSame(
            testSession.getDefaultSessionConnection(),
            testSession.endPointToSessionConnection.get(testSession.defaultEndPoint));
        TTransport activeTransport =
            Whitebox.getInternalState(testSession.getDefaultSessionConnection(), "transport");
        Assert.assertTrue(activeTransport.isOpen());
      } finally {
        testSession.close();
      }
    }
  }

  @Test
  public void testReconnectStillClosesDifferentStaleConnectionForSameEndPoint() throws Exception {
    try (ReconnectTestServer server = new ReconnectTestServer(1)) {
      Session testSession =
          new Session.Builder()
              .nodeUrls(
                  Collections.singletonList(
                      server.getEndpoint().getIp() + ":" + server.getEndpoint().getPort()))
              .username("root")
              .password("root")
              .enableRedirection(true)
              .enableAutoFetch(false)
              .maxRetryCount(5)
              .retryIntervalInMs(10)
              .build();
      try {
        testSession.open(false, 1000);
        SessionConnection staleConnection = Mockito.mock(SessionConnection.class);
        TTransport staleTransport = Mockito.mock(TTransport.class);
        Mockito.when(staleTransport.isOpen()).thenReturn(true);
        Mockito.doThrow(new IllegalStateException("Transport closed while reading closeSession"))
            .when(staleConnection)
            .close();
        Whitebox.setInternalState(staleConnection, "transport", staleTransport);
        testSession.endPointToSessionConnection.put(testSession.defaultEndPoint, staleConnection);

        testSession.insertTablet(createSingleRowTablet());

        Assert.assertEquals(2, server.getInsertTabletCount());
        Assert.assertEquals(2, server.getOpenSessionCount());
        Mockito.verify(staleConnection, Mockito.times(1)).close();
        Assert.assertSame(
            testSession.getDefaultSessionConnection(),
            testSession.endPointToSessionConnection.get(testSession.defaultEndPoint));
        TTransport activeTransport =
            Whitebox.getInternalState(testSession.getDefaultSessionConnection(), "transport");
        Assert.assertTrue(activeTransport.isOpen());
      } finally {
        testSession.close();
      }
    }
  }

  @Test
  public void testForceCloseDuringNonDefaultQueryConnectionReconnectReleasesSocketAndStopsRetry()
      throws Exception {
    assertCloseDuringNonDefaultReconnect(true, false);
  }

  @Test
  public void testGracefulCloseReleasesReconnectMissingFromCloseSnapshot() throws Exception {
    assertCloseDuringNonDefaultReconnect(false, false);
  }

  @Test
  public void testReopenDoesNotAdoptPreviousQueryReconnect() throws Exception {
    assertCloseDuringNonDefaultReconnect(false, true);
  }

  private void assertCloseDuringNonDefaultReconnect(boolean forceClose, boolean reopen)
      throws Exception {
    CountDownLatch beforeRegister = new CountDownLatch(1);
    CountDownLatch resumeRegister = new CountDownLatch(1);
    try (ReconnectTestServer serverA = new ReconnectTestServer(0, 0);
        ReconnectTestServer serverB = new ReconnectTestServer(0, 1)) {
      INodeSupplier nodeSupplier =
          new INodeSupplier() {
            @Override
            public List<TEndPoint> get() {
              return Collections.singletonList(serverB.getEndpoint());
            }

            @Override
            public Optional<TEndPoint> getQueryEndPoint() {
              return Optional.of(serverB.getEndpoint());
            }

            @Override
            public void close() {}
          };
      Session testSession =
          new Session(
              new Session.Builder()
                  .nodeUrls(
                      Collections.singletonList(
                          serverA.getEndpoint().getIp() + ":" + serverA.getEndpoint().getPort()))
                  .username("root")
                  .password("root")
                  .enableRedirection(false)
                  .enableAutoFetch(false)
                  .maxRetryCount(5)
                  .retryIntervalInMs(10)) {
            @Override
            boolean registerReconnectedConnection(
                SessionConnection connection, TEndPoint newEndPoint) {
              beforeRegister.countDown();
              try {
                Assert.assertTrue(resumeRegister.await(5, TimeUnit.SECONDS));
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              return super.registerReconnectedConnection(connection, newEndPoint);
            }
          };
      ExecutorService executor = Executors.newSingleThreadExecutor();
      try {
        testSession.open(false, 1000, Collections.emptyMap(), nodeSupplier);
        Assert.assertFalse(testSession.enableRedirection);
        Assert.assertTrue(testSession.enableQueryRedirection);
        Assert.assertEquals(serverA.getEndpoint(), testSession.defaultEndPoint);

        Future<Void> queryFuture =
            executor.submit(
                () -> {
                  testSession.executeQueryStatement("select s1 from root.sg.d1");
                  return null;
                });
        if (!beforeRegister.await(5, TimeUnit.SECONDS)) {
          if (queryFuture.isDone()) {
            queryFuture.get(1, TimeUnit.SECONDS);
          }
          Assert.fail("Reconnect did not reach registration");
        }

        if (forceClose) {
          testSession.forceClose();
        } else {
          // Evict B after its handshake. The close snapshot now contains only A.
          testSession.removeBrokenSessionConnection(
              testSession.endPointToSessionConnection.get(serverB.getEndpoint()));
          testSession.close();
        }
        if (reopen) {
          testSession.open(false, 1000, Collections.emptyMap(), nodeSupplier);
        }
        resumeRegister.countDown();

        try {
          queryFuture.get(5, TimeUnit.SECONDS);
          Assert.fail("Expected query to fail after session shutdown");
        } catch (ExecutionException e) {
          Assert.assertTrue(e.getCause() instanceof IoTDBConnectionException);
        }
        Assert.assertEquals(1, serverB.getQueryCount());
        Assert.assertEquals(forceClose ? 0 : 1, serverB.getCloseSessionCount());
        if (reopen) {
          Assert.assertEquals(
              serverA.getEndpoint(), testSession.getDefaultSessionConnection().getEndPoint());
          testSession.close();
        }
        Assert.assertTrue(
            "Server A still has active connections",
            serverA.awaitNoActiveConnections(5, TimeUnit.SECONDS));
        Assert.assertTrue(
            "Server B still has active connections",
            serverB.awaitNoActiveConnections(5, TimeUnit.SECONDS));
      } finally {
        resumeRegister.countDown();
        executor.shutdownNow();
        testSession.forceClose();
      }
    }
  }

  @Test
  public void testGracefulCloseDuringReconnectHandshakeClosesNewSessionId() throws Exception {
    CountDownLatch secondOpen = new CountDownLatch(1);
    CountDownLatch completeOpen = new CountDownLatch(1);
    try (ReconnectTestServer server = new ReconnectTestServer(1)) {
      TSOpenSessionResp response =
          new TSOpenSessionResp(
              new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
              TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3);
      Mockito.when(server.handler.openSession(any()))
          .thenReturn(response.deepCopy().setSessionId(1L))
          .thenAnswer(
              invocation -> {
                secondOpen.countDown();
                Assert.assertTrue(completeOpen.await(10, TimeUnit.SECONDS));
                return response.deepCopy().setSessionId(2L);
              });
      Session testSession =
          new Session.Builder()
              .host(server.getEndpoint().getIp())
              .port(server.getEndpoint().getPort())
              .enableRedirection(false)
              .enableAutoFetch(false)
              .retryIntervalInMs(1)
              .build();
      ExecutorService executor = Executors.newFixedThreadPool(2);
      try {
        testSession.open(false, 0);
        Future<?> write =
            executor.submit(
                () -> {
                  testSession.insertTablet(createSingleRowTablet());
                  return null;
                });
        Assert.assertTrue(secondOpen.await(5, TimeUnit.SECONDS));
        Future<?> close =
            executor.submit(
                () -> {
                  testSession.close();
                  return null;
                });
        awaitSessionClosing(testSession);
        completeOpen.countDown();
        close.get(5, TimeUnit.SECONDS);
        ExecutionException failure =
            Assert.assertThrows(ExecutionException.class, () -> write.get(5, TimeUnit.SECONDS));
        Assert.assertTrue(failure.getCause() instanceof IoTDBConnectionException);
        Mockito.verify(server.handler).closeSession(new TSCloseSessionReq(2L));
        Assert.assertEquals(1, server.getCloseSessionCount());
        Assert.assertEquals(1, server.getInsertTabletCount());
        Assert.assertTrue(server.awaitNoActiveConnections(5, TimeUnit.SECONDS));
      } finally {
        completeOpen.countDown();
        executor.shutdownNow();
        testSession.forceClose();
      }
    }
  }

  @Test
  public void testGracefulCloseBeforeReconnectRegistration() throws Exception {
    assertGracefulCloseDuringReconnect(false);
  }

  @Test
  public void testGracefulCloseAfterReconnectRegistration() throws Exception {
    assertGracefulCloseDuringReconnect(true);
  }

  private void assertGracefulCloseDuringReconnect(boolean pauseAfterRegistration) throws Exception {
    CountDownLatch registration = new CountDownLatch(1);
    CountDownLatch resumeReconnect = new CountDownLatch(1);
    CountDownLatch closeStarted = new CountDownLatch(1);
    CountDownLatch replyToClose = new CountDownLatch(1);
    try (ReconnectTestServer server = new ReconnectTestServer(0, 1, closeStarted, replyToClose)) {
      Session testSession =
          new Session(
              new Session.Builder()
                  .host(server.getEndpoint().getIp())
                  .port(server.getEndpoint().getPort())
                  .enableRedirection(false)
                  .enableAutoFetch(false)
                  .retryIntervalInMs(1)) {
            @Override
            boolean registerReconnectedConnection(
                SessionConnection connection, TEndPoint endPoint) {
              boolean registered =
                  pauseAfterRegistration
                      && super.registerReconnectedConnection(connection, endPoint);
              registration.countDown();
              try {
                Assert.assertTrue(resumeReconnect.await(10, TimeUnit.SECONDS));
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
              }
              return pauseAfterRegistration
                  ? registered
                  : super.registerReconnectedConnection(connection, endPoint);
            }
          };
      ExecutorService executor = Executors.newFixedThreadPool(2);
      try {
        testSession.open(false, 0);
        Future<?> query = executor.submit(() -> testSession.executeQueryStatement("show devices"));
        Assert.assertTrue(registration.await(5, TimeUnit.SECONDS));
        TTransport reopened =
            Whitebox.getInternalState(testSession.getDefaultSessionConnection(), "transport");
        Future<?> close =
            executor.submit(
                () -> {
                  testSession.close();
                  return null;
                });
        Assert.assertTrue(closeStarted.await(5, TimeUnit.SECONDS));
        resumeReconnect.countDown();
        ExecutionException failure =
            Assert.assertThrows(ExecutionException.class, () -> query.get(5, TimeUnit.SECONDS));
        Assert.assertTrue(failure.getCause() instanceof IoTDBConnectionException);
        Assert.assertEquals(1, server.getQueryCount());
        Assert.assertTrue("Reconnect interrupted the closeSession RPC", reopened.isOpen());
        replyToClose.countDown();
        close.get(5, TimeUnit.SECONDS);
        Assert.assertEquals(1, server.getCloseSessionCount());
        Assert.assertTrue(server.awaitNoActiveConnections(5, TimeUnit.SECONDS));
      } finally {
        resumeReconnect.countDown();
        replyToClose.countDown();
        executor.shutdownNow();
        testSession.forceClose();
      }
    }
  }

  @Test
  public void testEnableQueryRedirectionOnOpenSessionAfterFailoverRoutesAcrossNodes()
      throws Exception {
    try (ReconnectTestServer serverA = new ReconnectTestServer(1, 0);
        ReconnectTestServer serverB = new ReconnectTestServer(0, 0)) {
      AtomicInteger rrIndex = new AtomicInteger(0);
      List<TEndPoint> roundRobinNodes = Arrays.asList(serverA.getEndpoint(), serverB.getEndpoint());
      INodeSupplier nodeSupplier =
          new INodeSupplier() {
            @Override
            public List<TEndPoint> get() {
              return Collections.singletonList(serverB.getEndpoint());
            }

            @Override
            public Optional<TEndPoint> getQueryEndPoint() {
              return Optional.of(
                  roundRobinNodes.get(rrIndex.getAndIncrement() % roundRobinNodes.size()));
            }

            @Override
            public void close() {}
          };
      Session testSession =
          new Session.Builder()
              .host(serverA.getEndpoint().getIp())
              .port(serverA.getEndpoint().getPort())
              .username("root")
              .password("root")
              .enableRedirection(false)
              .enableAutoFetch(false)
              .maxRetryCount(5)
              .retryIntervalInMs(10)
              .build();
      try {
        testSession.open(false, 1000, Collections.emptyMap(), nodeSupplier);
        Assert.assertFalse(testSession.enableRedirection);
        Assert.assertFalse(testSession.enableQueryRedirection);
        Assert.assertNull(testSession.endPointToSessionConnection);

        // Fail over from A to B while both redirection flags are disabled.
        testSession.insertTablet(createSingleRowTablet());
        Assert.assertEquals(serverB.getEndpoint(), testSession.defaultEndPoint);
        Assert.assertNull(testSession.endPointToSessionConnection);

        // Enable query redirection on the already-open session.
        testSession.setEnableQueryRedirection(true);
        Assert.assertNotNull(testSession.endPointToSessionConnection);
        Assert.assertSame(
            testSession.getDefaultSessionConnection(),
            testSession.endPointToSessionConnection.get(serverB.getEndpoint()));

        for (int i = 0; i < 4; i++) {
          testSession.executeQueryStatement("select s1 from root.sg.d1").close();
        }
        Assert.assertEquals(2, serverA.getQueryCount());
        Assert.assertEquals(2, serverB.getQueryCount());
        Assert.assertEquals(Arrays.asList(true, true), serverA.getObservedEnableRedirectQuery());
        Assert.assertEquals(Arrays.asList(true, true), serverB.getObservedEnableRedirectQuery());

        testSession.setEnableQueryRedirection(false);
        for (int i = 0; i < 2; i++) {
          testSession.executeQueryStatement("show devices").close();
        }
        Assert.assertEquals(2, serverA.getQueryCount());
        Assert.assertEquals(
            Arrays.asList(true, true, false, false), serverB.getObservedEnableRedirectQuery());

        testSession.close();
        testSession.open(false, 1000, Collections.emptyMap(), nodeSupplier);
        int opens = serverB.getOpenSessionCount();
        testSession.executeQueryStatement("show devices").close();
        Assert.assertEquals(2, serverA.getQueryCount());
        Assert.assertEquals(opens, serverB.getOpenSessionCount());
        Assert.assertEquals(5, serverB.getQueryCount());
      } finally {
        testSession.close();
      }
    }
  }

  @Test
  public void testNonDefaultQueryConnectionKeepsRedirectFlagAfterFailover() throws Exception {
    try (ReconnectTestServer seed = new ReconnectTestServer(0);
        ReconnectTestServer other = new ReconnectTestServer(0, 1)) {
      INodeSupplier nodes = Mockito.mock(INodeSupplier.class);
      Mockito.when(nodes.getQueryEndPoint()).thenReturn(Optional.of(other.getEndpoint()));
      Mockito.when(nodes.get()).thenReturn(Collections.singletonList(seed.getEndpoint()));
      Session testSession =
          new Session.Builder()
              .host(seed.getEndpoint().getIp())
              .port(seed.getEndpoint().getPort())
              .enableRedirection(false)
              .enableAutoFetch(false)
              .retryIntervalInMs(1)
              .build();
      testSession.setEnableQueryRedirection(true);
      try {
        testSession.open(false, 1000, Collections.emptyMap(), nodes);
        testSession.executeQueryStatement("show devices").close();
        Assert.assertEquals(
            Collections.singletonList(true), other.getObservedEnableRedirectQuery());
        Assert.assertEquals(Collections.singletonList(true), seed.getObservedEnableRedirectQuery());
        Assert.assertEquals(
            seed.getEndpoint(), testSession.getDefaultSessionConnection().getEndPoint());
        Assert.assertTrue(testSession.getDefaultSessionConnection().isEnableRedirect());
        Assert.assertEquals(1, seed.getCloseSessionCount());
      } finally {
        testSession.close();
      }
    }
  }

  @Test
  public void testEnablingQueryRedirectionAfterServerRedirectKeepsEndpointMapping()
      throws Exception {
    try (ReconnectTestServer target = new ReconnectTestServer(0);
        ForceCloseTestServer seed =
            new ForceCloseTestServer(null, null, target.getEndpoint(), null, null)) {
      Session testSession =
          new Session.Builder()
              .host(seed.getEndpoint().getIp())
              .port(seed.getEndpoint().getPort())
              .enableRedirection(false)
              .enableAutoFetch(false)
              .build();
      testSession.setEnableQueryRedirection(true);
      try {
        testSession.open(false, 1000);
        SessionConnection original = testSession.getDefaultSessionConnection();
        testSession.executeQueryStatement("show devices").close();
        SessionConnection redirected = testSession.getDefaultSessionConnection();
        Assert.assertEquals(target.getEndpoint(), redirected.getEndPoint());
        testSession.removeBrokenSessionConnection(original);
        original.close();

        testSession.setEnableQueryRedirection(true);
        Assert.assertFalse(testSession.endPointToSessionConnection.containsKey(seed.getEndpoint()));
        Assert.assertSame(
            redirected, testSession.endPointToSessionConnection.get(target.getEndpoint()));
      } finally {
        testSession.close();
      }
    }
  }

  @Test
  public void testForceCloseDuringStaleConnectionCloseUnblocksReconnectAndReleasesSocket()
      throws Exception {
    CountDownLatch closeSessionStarted = new CountDownLatch(1);
    CountDownLatch continueCloseSession = new CountDownLatch(1);
    try (ReconnectTestServer serverA =
            new ReconnectTestServer(0, 0, closeSessionStarted, continueCloseSession);
        ReconnectTestServer serverB = new ReconnectTestServer(0, 1)) {
      INodeSupplier nodeSupplier =
          new INodeSupplier() {
            @Override
            public List<TEndPoint> get() {
              return Collections.singletonList(serverA.getEndpoint());
            }

            @Override
            public Optional<TEndPoint> getQueryEndPoint() {
              return Optional.of(serverB.getEndpoint());
            }

            @Override
            public void close() {}
          };
      Session testSession =
          new Session.Builder()
              .nodeUrls(
                  Collections.singletonList(
                      serverA.getEndpoint().getIp() + ":" + serverA.getEndpoint().getPort()))
              .username("root")
              .password("root")
              .enableRedirection(false)
              .enableAutoFetch(false)
              .maxRetryCount(5)
              .retryIntervalInMs(10)
              .build();
      ExecutorService executor = Executors.newSingleThreadExecutor();
      try {
        // Disable client read timeout so the blocked closeSession RPC cannot time out on its own.
        testSession.open(false, 0, Collections.emptyMap(), nodeSupplier);
        Assert.assertEquals(serverA.getEndpoint(), testSession.defaultEndPoint);
        TTransport displacedTransport =
            Whitebox.getInternalState(testSession.getDefaultSessionConnection(), "transport");
        Assert.assertTrue(displacedTransport.isOpen());

        Future<Void> queryFuture =
            executor.submit(
                () -> {
                  testSession.executeQueryStatement("select s1 from root.sg.d1");
                  return null;
                });
        if (!closeSessionStarted.await(5, TimeUnit.SECONDS)) {
          if (queryFuture.isDone()) {
            queryFuture.get(1, TimeUnit.SECONDS);
          }
          Assert.fail("Stale connection closeSession did not start");
        }

        // Force-close while staleConnection.close() is blocked waiting for serverA's reply.
        testSession.forceClose();
        Assert.assertFalse(
            "Displaced transport should be closed immediately when forceClose() returns",
            displacedTransport.isOpen());

        try {
          queryFuture.get(5, TimeUnit.SECONDS);
          Assert.fail("Expected query to fail immediately after forceClose()");
        } catch (ExecutionException e) {
          Assert.assertTrue(e.getCause() instanceof IoTDBConnectionException);
        }
        Assert.assertEquals(0, serverA.getQueryCount());
        Assert.assertEquals(1, serverB.getQueryCount());
        continueCloseSession.countDown();
        Assert.assertTrue(
            "Server A still has active connections",
            serverA.awaitNoActiveConnections(5, TimeUnit.SECONDS));
        Assert.assertTrue(
            "Server B still has active connections",
            serverB.awaitNoActiveConnections(5, TimeUnit.SECONDS));
      } finally {
        continueCloseSession.countDown();
        executor.shutdownNow();
        testSession.forceClose();
      }
    }
  }

  @Test
  public void testGracefulCloseDuringStaleConnectionCloseDoesNotThrowOrDoubleClose()
      throws Exception {
    CountDownLatch closeSessionStarted = new CountDownLatch(1);
    CountDownLatch continueCloseSession = new CountDownLatch(1);
    try (ReconnectTestServer serverA =
            new ReconnectTestServer(0, 0, closeSessionStarted, continueCloseSession);
        ReconnectTestServer serverB = new ReconnectTestServer(0, 1)) {
      INodeSupplier nodeSupplier =
          new INodeSupplier() {
            @Override
            public List<TEndPoint> get() {
              return Collections.singletonList(serverA.getEndpoint());
            }

            @Override
            public Optional<TEndPoint> getQueryEndPoint() {
              return Optional.of(serverB.getEndpoint());
            }

            @Override
            public void close() {}
          };
      Session testSession =
          new Session.Builder()
              .nodeUrls(
                  Collections.singletonList(
                      serverA.getEndpoint().getIp() + ":" + serverA.getEndpoint().getPort()))
              .username("root")
              .password("root")
              .enableRedirection(false)
              .enableAutoFetch(false)
              .maxRetryCount(5)
              .retryIntervalInMs(10)
              .build();
      ExecutorService executor = Executors.newFixedThreadPool(2);
      try {
        testSession.open(false, 0, Collections.emptyMap(), nodeSupplier);
        Assert.assertEquals(serverA.getEndpoint(), testSession.defaultEndPoint);

        Future<Void> queryFuture =
            executor.submit(
                () -> {
                  testSession.executeQueryStatement("select s1 from root.sg.d1");
                  return null;
                });
        if (!closeSessionStarted.await(5, TimeUnit.SECONDS)) {
          if (queryFuture.isDone()) {
            queryFuture.get(1, TimeUnit.SECONDS);
          }
          Assert.fail("Stale connection closeSession did not start");
        }

        Future<Void> closeFuture =
            executor.submit(
                () -> {
                  testSession.close();
                  return null;
                });
        awaitSessionClosing(testSession);

        continueCloseSession.countDown();
        closeFuture.get(5, TimeUnit.SECONDS);

        try {
          queryFuture.get(5, TimeUnit.SECONDS);
          Assert.fail("Expected query to fail after Session.close()");
        } catch (ExecutionException e) {
          Assert.assertTrue(e.getCause() instanceof IoTDBConnectionException);
        }
        Assert.assertEquals(2, serverA.getCloseSessionCount());
        Assert.assertTrue(
            "Server A still has active connections",
            serverA.awaitNoActiveConnections(5, TimeUnit.SECONDS));
        Assert.assertTrue(
            "Server B still has active connections",
            serverB.awaitNoActiveConnections(5, TimeUnit.SECONDS));
      } finally {
        continueCloseSession.countDown();
        executor.shutdownNow();
        testSession.forceClose();
      }
    }
  }

  @Test
  public void testSetEnableQueryRedirectionPropagatesTrueAndFalseToOpenConnections()
      throws Exception {
    try (ReconnectTestServer server = new ReconnectTestServer(0, 0)) {
      Session testSession =
          new Session.Builder()
              .host(server.getEndpoint().getIp())
              .port(server.getEndpoint().getPort())
              .username("root")
              .password("root")
              .enableRedirection(false)
              .enableAutoFetch(false)
              .build();
      try {
        testSession.open(false, 1000);
        Assert.assertFalse(testSession.isEnableQueryRedirection());

        testSession.setEnableQueryRedirection(true);
        Assert.assertTrue(testSession.isEnableQueryRedirection());
        testSession.executeQueryStatement("select s1 from root.sg.d1").close();

        testSession.setEnableQueryRedirection(false);
        Assert.assertFalse(testSession.isEnableQueryRedirection());
        testSession.executeQueryStatement("select s1 from root.sg.d1").close();

        Assert.assertEquals(
            Arrays.asList(Boolean.TRUE, Boolean.FALSE), server.getObservedEnableRedirectQuery());

        testSession.close();
        testSession.open(false, 1000);
        testSession.executeQueryStatement("show devices").close();
        Assert.assertEquals(2, server.getOpenSessionCount());
        Assert.assertNull(testSession.endPointToSessionConnection);
        Assert.assertEquals(
            Arrays.asList(true, false, false), server.getObservedEnableRedirectQuery());
      } finally {
        testSession.close();
      }
    }
  }

  private static void awaitSessionClosing(Session session) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (!session.isClosing() && System.nanoTime() < deadline) {
      TimeUnit.MILLISECONDS.sleep(5);
    }
    Assert.assertTrue("Session.close() did not start", session.isClosing());
  }

  private static Tablet createSingleRowTablet() {
    Tablet tablet =
        new Tablet(
            "root.sg.d1",
            Collections.singletonList(new MeasurementSchema("s1", TSDataType.INT32)),
            1);
    tablet.addTimestamp(0, 1L);
    tablet.addValue("s1", 0, 42);
    return tablet;
  }

  private static class ReconnectTestServer implements AutoCloseable {

    private final IClientRPCService.Iface handler = Mockito.mock(IClientRPCService.Iface.class);
    private final TEndPoint endpoint;
    private final TServerSocket socket;
    private final TThreadPoolServer server;
    private final ExecutorService workers = Executors.newCachedThreadPool();
    private final Thread thread;
    private final AtomicInteger openSessionCount = new AtomicInteger();
    private final AtomicInteger closeSessionCount = new AtomicInteger();
    private final AtomicInteger insertTabletCount = new AtomicInteger();
    private final AtomicInteger queryCount = new AtomicInteger();
    private final AtomicInteger activeConnections = new AtomicInteger();
    private final List<Boolean> observedEnableRedirectQuery = new CopyOnWriteArrayList<>();

    private ReconnectTestServer(int failInsertCount) throws Exception {
      this(failInsertCount, 0, null, null);
    }

    private ReconnectTestServer(int failInsertCount, int failQueryCount) throws Exception {
      this(failInsertCount, failQueryCount, null, null);
    }

    private ReconnectTestServer(
        int failInsertCount,
        int failQueryCount,
        CountDownLatch closeSessionStarted,
        CountDownLatch continueCloseSession)
        throws Exception {
      ServerSocket listener = new ServerSocket(0);
      endpoint = new TEndPoint("127.0.0.1", listener.getLocalPort());
      socket = new TServerSocket(listener);
      Mockito.when(handler.openSession(any()))
          .thenAnswer(
              ignored ->
                  new TSOpenSessionResp(
                          new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
                          TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3)
                      .setSessionId(openSessionCount.incrementAndGet()));
      Mockito.when(handler.requestStatementId(anyLong())).thenReturn(1L);
      Mockito.when(handler.closeOperation(any()))
          .thenReturn(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
      Mockito.when(handler.closeSession(any()))
          .thenAnswer(
              ignored -> {
                int count = closeSessionCount.incrementAndGet();
                if (closeSessionStarted != null && count == 1) {
                  closeSessionStarted.countDown();
                  continueCloseSession.await(30, TimeUnit.SECONDS);
                }
                return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
              });
      Mockito.when(handler.insertTablet(any()))
          .thenAnswer(
              ignored -> {
                if (insertTabletCount.incrementAndGet() <= failInsertCount) {
                  throw new TTransportException(
                      TTransportException.END_OF_FILE, "Simulated transport failure");
                }
                return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
              });
      Mockito.when(handler.executeQueryStatementV2(any()))
          .thenAnswer(
              invocation -> {
                TSExecuteStatementReq req = invocation.getArgument(0);
                observedEnableRedirectQuery.add(req.isEnableRedirectQuery());
                if (queryCount.incrementAndGet() <= failQueryCount) {
                  throw new TTransportException(
                      TTransportException.END_OF_FILE, "Simulated query transport failure");
                }
                TSExecuteStatementResp resp =
                    new TSExecuteStatementResp(
                        new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
                resp.setColumns(Collections.emptyList());
                resp.setDataTypeList(Collections.emptyList());
                resp.setQueryId(1L);
                resp.setQueryResult(Collections.emptyList());
                resp.setIgnoreTimeStamp(false);
                resp.setMoreData(false);
                return resp;
              });

      server =
          new TThreadPoolServer(
              new TThreadPoolServer.Args(socket)
                  .processor(new IClientRPCService.Processor<>(handler))
                  .protocolFactory(new TBinaryProtocol.Factory())
                  .transportFactory(DeepCopyRpcTransportFactory.INSTANCE)
                  .executorService(workers));
      CountDownLatch serving = new CountDownLatch(1);
      server.setServerEventHandler(
          new TServerEventHandler() {
            @Override
            public void preServe() {
              serving.countDown();
            }

            @Override
            public ServerContext createContext(TProtocol input, TProtocol output) {
              activeConnections.incrementAndGet();
              return Mockito.mock(ServerContext.class);
            }

            @Override
            public void processContext(
                ServerContext context, TTransport input, TTransport output) {}

            @Override
            public void deleteContext(ServerContext context, TProtocol input, TProtocol output) {
              activeConnections.decrementAndGet();
            }
          });
      thread = new Thread(server::serve, "reconnect-test-server");
      thread.setDaemon(true);
      thread.start();
      Assert.assertTrue("Fake server did not start", serving.await(5, TimeUnit.SECONDS));
    }

    private TEndPoint getEndpoint() {
      return endpoint;
    }

    private int getOpenSessionCount() {
      return openSessionCount.get();
    }

    private int getCloseSessionCount() {
      return closeSessionCount.get();
    }

    private int getInsertTabletCount() {
      return insertTabletCount.get();
    }

    private int getQueryCount() {
      return queryCount.get();
    }

    private List<Boolean> getObservedEnableRedirectQuery() {
      return observedEnableRedirectQuery;
    }

    private boolean awaitNoActiveConnections(long timeout, TimeUnit unit)
        throws InterruptedException {
      long deadline = System.nanoTime() + unit.toNanos(timeout);
      while (activeConnections.get() != 0 && System.nanoTime() < deadline) {
        TimeUnit.MILLISECONDS.sleep(10);
      }
      return activeConnections.get() == 0;
    }

    @Override
    public void close() throws Exception {
      server.stop();
      socket.close();
      workers.shutdownNow();
      thread.join(5000);
      workers.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  private static class ForceCloseTestServer implements AutoCloseable {

    private final TEndPoint endpoint;
    private final TServerSocket socket;
    private final TThreadPoolServer server;
    private final ExecutorService workers = Executors.newCachedThreadPool();
    private final Thread thread;
    private final AtomicInteger openSessionCount = new AtomicInteger();
    private final AtomicInteger statementExecutionCount = new AtomicInteger();
    private final AtomicInteger activeConnections = new AtomicInteger();
    private final long queryDelayInMs;

    private ForceCloseTestServer(CountDownLatch rpcStarted, CountDownLatch continueRpc)
        throws Exception {
      this(null, null, null, rpcStarted, continueRpc, null, 0);
    }

    private ForceCloseTestServer(long queryDelayInMs) throws Exception {
      this(null, null, null, null, null, null, queryDelayInMs);
    }

    private ForceCloseTestServer(
        CountDownLatch openSessionStarted,
        CountDownLatch continueOpenSession,
        TEndPoint redirectEndpoint,
        CountDownLatch rpcStarted,
        CountDownLatch continueRpc)
        throws Exception {
      this(
          openSessionStarted,
          continueOpenSession,
          redirectEndpoint,
          rpcStarted,
          continueRpc,
          null,
          0);
    }

    private ForceCloseTestServer(
        CountDownLatch openSessionStarted,
        CountDownLatch continueOpenSession,
        TEndPoint redirectEndpoint,
        CountDownLatch rpcStarted,
        CountDownLatch continueRpc,
        Map<String, String> openSessionConfiguration)
        throws Exception {
      this(
          openSessionStarted,
          continueOpenSession,
          redirectEndpoint,
          rpcStarted,
          continueRpc,
          openSessionConfiguration,
          0);
    }

    private ForceCloseTestServer(
        CountDownLatch openSessionStarted,
        CountDownLatch continueOpenSession,
        TEndPoint redirectEndpoint,
        CountDownLatch rpcStarted,
        CountDownLatch continueRpc,
        Map<String, String> openSessionConfiguration,
        long queryDelayInMs)
        throws Exception {
      this.queryDelayInMs = queryDelayInMs;
      ServerSocket listener = new ServerSocket(0);
      endpoint = new TEndPoint("127.0.0.1", listener.getLocalPort());
      socket = new TServerSocket(listener);
      IClientRPCService.Iface handler = Mockito.mock(IClientRPCService.Iface.class);
      Mockito.when(handler.openSession(any()))
          .thenAnswer(
              ignored -> {
                openSessionCount.incrementAndGet();
                if (openSessionStarted != null) {
                  openSessionStarted.countDown();
                  continueOpenSession.await(5, TimeUnit.SECONDS);
                }
                TSOpenSessionResp response =
                    new TSOpenSessionResp(
                            new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
                            TSProtocolVersion.IOTDB_SERVICE_PROTOCOL_V3)
                        .setSessionId(1);
                if (openSessionConfiguration != null) {
                  response.setConfiguration(openSessionConfiguration);
                }
                return response;
              });
      Mockito.when(handler.requestStatementId(anyLong())).thenReturn(1L);
      Mockito.when(handler.closeSession(any()))
          .thenReturn(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
      Mockito.doAnswer(
              ignored -> {
                if (rpcStarted != null && statementExecutionCount.incrementAndGet() == 1) {
                  rpcStarted.countDown();
                  continueRpc.await(5, TimeUnit.SECONDS);
                }
                return new TSExecuteStatementResp(
                    new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
              })
          .when(handler)
          .executeUpdateStatementV2(any());
      Mockito.when(handler.executeQueryStatementV2(any()))
          .thenAnswer(
              ignored -> {
                if (queryDelayInMs > 0) {
                  TimeUnit.MILLISECONDS.sleep(queryDelayInMs);
                  TSExecuteStatementResp response =
                      new TSExecuteStatementResp(
                          new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
                  response.setColumns(Collections.emptyList());
                  response.setDataTypeList(Collections.emptyList());
                  response.setQueryId(1L);
                  response.setQueryResult(Collections.emptyList());
                  response.setIgnoreTimeStamp(false);
                  response.setMoreData(false);
                  return response;
                }
                if (redirectEndpoint == null) {
                  return new TSExecuteStatementResp(
                      new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
                }
                return new TSExecuteStatementResp(
                    new TSStatus(TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode())
                        .setRedirectNode(redirectEndpoint));
              });

      server =
          new TThreadPoolServer(
              new TThreadPoolServer.Args(socket)
                  .processor(new IClientRPCService.Processor<>(handler))
                  .protocolFactory(new TBinaryProtocol.Factory())
                  .transportFactory(DeepCopyRpcTransportFactory.INSTANCE)
                  .executorService(workers));
      CountDownLatch serving = new CountDownLatch(1);
      server.setServerEventHandler(
          new TServerEventHandler() {
            @Override
            public void preServe() {
              serving.countDown();
            }

            @Override
            public ServerContext createContext(TProtocol input, TProtocol output) {
              activeConnections.incrementAndGet();
              return Mockito.mock(ServerContext.class);
            }

            @Override
            public void processContext(
                ServerContext context, TTransport input, TTransport output) {}

            @Override
            public void deleteContext(ServerContext context, TProtocol input, TProtocol output) {
              activeConnections.decrementAndGet();
            }
          });
      thread = new Thread(server::serve, "force-close-test-server");
      thread.setDaemon(true);
      thread.start();
      Assert.assertTrue("Fake server did not start", serving.await(5, TimeUnit.SECONDS));
    }

    private TEndPoint getEndpoint() {
      return endpoint;
    }

    private int getOpenSessionCount() {
      return openSessionCount.get();
    }

    private int getStatementExecutionCount() {
      return statementExecutionCount.get();
    }

    private boolean awaitNoActiveConnections(long timeout, TimeUnit unit)
        throws InterruptedException {
      long deadline = System.nanoTime() + unit.toNanos(timeout);
      while (activeConnections.get() != 0 && System.nanoTime() < deadline) {
        TimeUnit.MILLISECONDS.sleep(10);
      }
      return activeConnections.get() == 0;
    }

    @Override
    public void close() throws Exception {
      server.stop();
      socket.close();
      workers.shutdownNow();
      thread.join(5000);
      workers.awaitTermination(5, TimeUnit.SECONDS);
    }
  }
}
