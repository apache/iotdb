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

package org.apache.iotdb.db.service;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.consensus.ConsensusGroupId;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.consensus.SchemaRegionId;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.exception.MetadataLeaseFencedException;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.AttributeColumnSchema;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.consensus.IConsensus;
import org.apache.iotdb.consensus.common.Peer;
import org.apache.iotdb.consensus.config.ConsensusConfig;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.consensus.iot.IoTConsensus;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.consensus.DataRegionConsensusImpl;
import org.apache.iotdb.db.consensus.SchemaRegionConsensusImpl;
import org.apache.iotdb.db.consensus.statemachine.dataregion.IoTConsensusDataRegionStateMachine;
import org.apache.iotdb.db.exception.StorageEngineException;
import org.apache.iotdb.db.exception.load.LoadFileException;
import org.apache.iotdb.db.protocol.thrift.impl.DataNodeInternalRPCServiceImpl;
import org.apache.iotdb.db.protocol.thrift.impl.DataNodeRegionManager;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.common.schematree.DeviceSchemaInfo;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.DataNodeSchemaLockManager;
import org.apache.iotdb.db.queryengine.plan.analyze.lock.SchemaLockType;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.CreateAlignedTimeSeriesNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.CreateMultiTimeSeriesNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.CreateTimeSeriesNode;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TreeDeviceSchemaCacheManager;
import org.apache.iotdb.db.schemaengine.SchemaEngine;
import org.apache.iotdb.db.schemaengine.lease.MetadataLeaseManager;
import org.apache.iotdb.db.schemaengine.rescon.DataNodeSchemaQuotaManager;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.schemaengine.table.ITableCache;
import org.apache.iotdb.db.service.DataNode.DataNodeContext;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.utils.EnvironmentUtils;
import org.apache.iotdb.mpp.rpc.thrift.TCreateSchemaRegionReq;
import org.apache.iotdb.mpp.rpc.thrift.TDataNodeHeartbeatReq;
import org.apache.iotdb.mpp.rpc.thrift.TDataNodeHeartbeatResp;
import org.apache.iotdb.mpp.rpc.thrift.TInvalidateCacheReq;
import org.apache.iotdb.mpp.rpc.thrift.TPlanNode;
import org.apache.iotdb.mpp.rpc.thrift.TSendBatchPlanNodeReq;
import org.apache.iotdb.mpp.rpc.thrift.TSendBatchPlanNodeResp;
import org.apache.iotdb.mpp.rpc.thrift.TSendSinglePlanNodeReq;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.util.FileUtils;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.Binary;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.mockito.Mockito.when;

public class DataNodeInternalRPCServiceImplTest {

  private static final IoTDBConfig conf = IoTDBDescriptor.getInstance().getConfig();
  DataNodeInternalRPCServiceImpl dataNodeInternalRPCServiceImpl;
  private static IConsensus instance;
  private static final int dataNodeId = 0;
  private static final File storageDir = new File("target" + java.io.File.separator + "impl");
  private static DataRegion dataRegion;

  // Each parallel surefire fork binds its own consensus port. Reuses
  // EnvironmentUtils.FORK_PORT_OFFSET so this binding and examinePorts() are
  // guaranteed to look at the same port — fork-local leaks still fail, sibling
  // forks no longer cause cross-fork false positives.
  private static final int CONSENSUS_PORT = 6667 + EnvironmentUtils.FORK_PORT_OFFSET;

  @BeforeClass
  public static void setUpBeforeClass() throws IOException, MetadataException, ConsensusException {
    // In standalone mode, we need to set dataNodeId to 0 for RaftPeerId in RatisConsensus
    conf.setDataNodeId(dataNodeId);

    org.apache.iotdb.commons.utils.FileUtils.deleteFileOrDirectory(storageDir);
    SchemaEngine.getInstance().init();
    SchemaEngine.getInstance().createSchemaRegion("root.ln", new SchemaRegionId(0));
    final DataRegionId id = new DataRegionId(1);
    dataRegion = new DataRegion("root.ln", "1");
    instance = DataRegionConsensusImpl.getInstance();
    DataRegionConsensusImpl.setInstance(
        ConsensusFactory.getConsensusImpl(
                ConsensusFactory.IOT_CONSENSUS,
                ConsensusConfig.newBuilder()
                    .setThisNodeId(1)
                    .setThisNode(new TEndPoint("0.0.0.0", CONSENSUS_PORT))
                    .setStorageDir(storageDir.getAbsolutePath())
                    .setConsensusGroupType(TConsensusGroupType.DataRegion)
                    .build(),
                gid -> new IoTConsensusDataRegionStateMachine(dataRegion))
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        String.format(
                            ConsensusFactory.CONSTRUCT_FAILED_MSG,
                            ConsensusFactory.IOT_CONSENSUS))));
    if (Objects.isNull(
        ((IoTConsensus) DataRegionConsensusImpl.getInstance()).getImpl(new DataRegionId(1)))) {
      DataRegionConsensusImpl.getInstance()
          .createLocalPeer(
              id,
              Collections.singletonList(new Peer(id, 1, new TEndPoint("0.0.0.0", CONSENSUS_PORT))));
    }
    DataRegionConsensusImpl.getInstance().start();
    SchemaRegionConsensusImpl.getInstance().start();
    DataNodeRegionManager.getInstance().init();
  }

  @Before
  public void setUp() throws Exception {
    TRegionReplicaSet regionReplicaSet = genRegionReplicaSet();
    SchemaRegionConsensusImpl.getInstance()
        .createLocalPeer(
            ConsensusGroupId.Factory.createFromTConsensusGroupId(regionReplicaSet.getRegionId()),
            genSchemaRegionPeerList(regionReplicaSet));
    DataNodeContext context = Mockito.mock(DataNodeContext.class);
    when(context.isAllConsensusStarted()).thenReturn(true);
    dataNodeInternalRPCServiceImpl = new DataNodeInternalRPCServiceImpl(context);
  }

  @After
  public void tearDown() throws Exception {
    TRegionReplicaSet regionReplicaSet = genRegionReplicaSet();
    SchemaRegionConsensusImpl.getInstance()
        .deleteLocalPeer(
            ConsensusGroupId.Factory.createFromTConsensusGroupId(regionReplicaSet.getRegionId()));
    FileUtils.deleteFully(new File(conf.getConsensusDir()));
  }

  @AfterClass
  public static void tearDownAfterClass() throws IOException, StorageEngineException {
    DataNodeRegionManager.getInstance().clear();
    DataRegionConsensusImpl.getInstance().stop();
    DataRegionConsensusImpl.setInstance(instance);
    SchemaRegionConsensusImpl.getInstance().stop();
    SchemaEngine.getInstance().clear();
    EnvironmentUtils.cleanEnv();
    org.apache.iotdb.commons.utils.FileUtils.deleteFileOrDirectory(storageDir);
  }

  @Test
  public void testTableDatabaseInvalidationWaitsOnlyForTableValidation() throws Exception {
    final String database = "table_drop";
    MetadataLeaseManager.getInstance().recoveryLeaseForTest(true);
    final ITableCache tables = DataNodeTableCache.getInstance();
    final TableDeviceSchemaCache deviceCache = TableDeviceSchemaCache.getInstance();
    final TreeDeviceSchemaCacheManager treeCache = TreeDeviceSchemaCacheManager.getInstance();
    final DataNodeSchemaLockManager locks = DataNodeSchemaLockManager.getInstance();
    final MPPQueryContext treeWrite = new MPPQueryContext(new QueryId("tree_write"));
    final MPPQueryContext tableWrite = new MPPQueryContext(new QueryId("table_write"));
    final FutureTask<TSStatus> invalidation =
        new FutureTask<>(
            () ->
                dataNodeInternalRPCServiceImpl.invalidateSchemaCache(
                    new TInvalidateCacheReq(true, database)));
    final Thread worker = new Thread(invalidation);

    locks.takeReadLock(treeWrite, SchemaLockType.VALIDATE_VS_DELETION_TREE);
    treeCache.takeReadLock();
    try {
      final TsTable table = new TsTable("t");
      table.addColumnSchema(new AttributeColumnSchema("attr", TSDataType.STRING));
      tables.preUpdateTable(database, table, null);
      tables.commitUpdateTable(database, "t", null, null);
      final IDeviceID tableDevice =
          IDeviceID.Factory.DEFAULT_FACTORY.create(new String[] {"t", "d1"});
      final Map<String, Binary> attributeMap =
          Collections.singletonMap("attr", new Binary("value", TSFileConfig.STRING_CHARSET));
      deviceCache.putAttributes(database, tableDevice, attributeMap);
      Assert.assertEquals(
          attributeMap, deviceCache.getDeviceAttribute(database, tableDevice, true));
      final PartialPath treeDevicePath = new PartialPath("root." + database + ".d1");
      final IDeviceID treeDevice = treeDevicePath.getIDeviceID();
      deviceCache.putDeviceSchema(
          "root." + database,
          new DeviceSchemaInfo(treeDevicePath, false, -1, Collections.emptyList()));
      Assert.assertNotNull(deviceCache.getDeviceSchema(treeDevice));
      locks.takeReadLock(tableWrite, SchemaLockType.VALIDATE_VS_DELETION_TABLE);
      try {
        worker.start();
        Awaitility.await()
            .atMost(10, TimeUnit.SECONDS)
            .until(() -> invalidation.isDone() || worker.getState() == Thread.State.WAITING);
        Assert.assertFalse("Invalidation bypassed table validation", invalidation.isDone());
        Assert.assertNotNull(tables.getTableInCache(database, "t"));
      } finally {
        locks.releaseReadLock(tableWrite);
      }

      // Both tree locks are still held, just as they can be during a slow tree schema fetch.
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          invalidation.get(10, TimeUnit.SECONDS).getCode());
      Assert.assertNull(tables.getTableInCache(database, "t"));
      Assert.assertNull(deviceCache.getDeviceAttribute(database, tableDevice, true));
      Assert.assertNotNull(deviceCache.getDeviceSchema(treeDevice));
    } finally {
      treeCache.releaseReadLock();
      locks.releaseReadLock(treeWrite);
      worker.join(TimeUnit.SECONDS.toMillis(10));
      tables.invalid(database);
      deviceCache.invalidate(database);
      deviceCache.invalidate("root." + database);
      Assert.assertFalse(worker.isAlive());
    }
  }

  @Test
  public void testCreateTimeSeries() throws MetadataException {
    CreateTimeSeriesNode createTimeSeriesNode =
        new CreateTimeSeriesNode(
            new PlanNodeId("0"),
            new MeasurementPath("root.ln.wf01.wt01.status"),
            TSDataType.BOOLEAN,
            TSEncoding.PLAIN,
            CompressionType.SNAPPY,
            new HashMap<String, String>() {
              {
                put("MAX_POINT_NUMBER", "3");
              }
            },
            new HashMap<String, String>() {
              {
                put("tag1", "v1");
                put("tag2", "v2");
              }
            },
            new HashMap<String, String>() {
              {
                put("attr1", "a1");
                put("attr2", "a2");
              }
            },
            "meter1");

    TRegionReplicaSet regionReplicaSet = genRegionReplicaSet();

    // serialize planNode
    ByteBuffer byteBuffer = createTimeSeriesNode.serializeToByteBuffer();

    // put serialized planNode to TSendPlanNodeReq
    TSendSinglePlanNodeReq request = new TSendSinglePlanNodeReq();
    TPlanNode tPlanNode = new TPlanNode();
    tPlanNode.setBody(byteBuffer);
    request.setPlanNode(tPlanNode);
    request.setConsensusGroupId(regionReplicaSet.getRegionId());

    // Use consensus layer to execute request
    TSendBatchPlanNodeResp response =
        dataNodeInternalRPCServiceImpl.sendBatchPlanNode(
            new TSendBatchPlanNodeReq(Collections.singletonList(request)));

    Assert.assertTrue(response.getResponses().get(0).accepted);
  }

  @Test(expected = LoadFileException.class)
  public void testRejectLoad4NonActiveImpl() throws LoadFileException {
    ((IoTConsensus) DataRegionConsensusImpl.getInstance())
        .getImpl(new DataRegionId(1))
        .setActive(false);
    dataRegion.loadNewTsFile(new TsFileResource(), false, false, false, Optional.empty());
    ((IoTConsensus) DataRegionConsensusImpl.getInstance())
        .getImpl(new DataRegionId(1))
        .setActive(true);
  }

  @Test
  public void testHeartbeatWithoutOptionalSamplingDoesNotReadDataConsensus() throws Exception {
    final TDataNodeHeartbeatReq request =
        new TDataNodeHeartbeatReq()
            .setHeartbeatTimestamp(123L)
            .setNeedJudgeLeader(false)
            .setNeedSamplingLoad(false)
            .setTimeSeriesQuotaRemain(-1L)
            .setDeviceQuotaRemain(-1L)
            .setLogicalClock(0L);
    final TDataNodeHeartbeatReq originalRequest = request.deepCopy();
    final IConsensus previous = DataRegionConsensusImpl.getInstance();
    final IConsensus consensus = Mockito.mock(IConsensus.class);
    try {
      DataRegionConsensusImpl.setInstance(consensus);
      final TDataNodeHeartbeatResp response =
          dataNodeInternalRPCServiceImpl.getDataNodeHeartBeat(request);
      Assert.assertEquals(request.getHeartbeatTimestamp(), response.getHeartbeatTimestamp());
      Assert.assertNotNull(response.getStatus());
      Assert.assertFalse(response.isSetJudgedLeaders());
      Assert.assertFalse(response.isSetLoadSample());
      Assert.assertEquals(originalRequest, request);
      Mockito.verifyZeroInteractions(consensus);
    } finally {
      DataRegionConsensusImpl.setInstance(previous);
    }
  }

  @Test
  public void testHeartbeatSkipsSchemaUsageWhenMetadataLeaseIsFenced() throws Exception {
    final MetadataLeaseManager leaseManager = MetadataLeaseManager.getInstance();
    final Field hasPullTaskNowRefField =
        MetadataLeaseManager.class.getDeclaredField("hasPullTaskNowRef");
    hasPullTaskNowRefField.setAccessible(true);
    final AtomicBoolean hasPullTaskNowRef =
        (AtomicBoolean) hasPullTaskNowRefField.get(leaseManager);
    final Map<String, Long> tableDeviceNumberMap =
        SchemaEngine.getInstance()
            .getSchemaRegion(new SchemaRegionId(0))
            .getSchemaRegionStatistics()
            .getTable2DevicesNumMap();

    try {
      Awaitility.await()
          .atMost(10, TimeUnit.SECONDS)
          .until(() -> SchemaRegionConsensusImpl.getInstance().isLeader(new SchemaRegionId(0)));
      hasPullTaskNowRef.set(true);
      tableDeviceNumberMap.put("table", 1L);
      leaseManager.recoveryLeaseForTest(false);
      final Method checkLeaseStatus =
          MetadataLeaseManager.class.getDeclaredMethod("checkLeaseStatus");
      checkLeaseStatus.setAccessible(true);
      checkLeaseStatus.invoke(leaseManager);
      Assert.assertTrue(leaseManager.isFenced());

      final TDataNodeHeartbeatReq req =
          new TDataNodeHeartbeatReq()
              .setHeartbeatTimestamp(1L)
              .setNeedJudgeLeader(false)
              .setNeedSamplingLoad(false)
              .setTimeSeriesQuotaRemain(10L)
              .setDeviceQuotaRemain(10L)
              .setLogicalClock(0L);
      final Map<Integer, Long> previousDeviceCountMap = new HashMap<>();
      previousDeviceCountMap.put(-1, 1L);
      final Map<Integer, Long> previousSeriesCountMap = new HashMap<>();
      previousSeriesCountMap.put(-1, 2L);
      final TDataNodeHeartbeatResp schemaCountResp =
          new TDataNodeHeartbeatResp()
              .setRegionDeviceUsageMap(new HashMap<>(previousDeviceCountMap))
              .setRegionSeriesUsageMap(new HashMap<>(previousSeriesCountMap));

      Assert.assertThrows(
          MetadataLeaseFencedException.class,
          () -> SchemaEngine.getInstance().updateAndFillSchemaCountMap(req, schemaCountResp));
      Assert.assertEquals(previousDeviceCountMap, schemaCountResp.getRegionDeviceUsageMap());
      Assert.assertEquals(previousSeriesCountMap, schemaCountResp.getRegionSeriesUsageMap());

      final TDataNodeHeartbeatResp resp = dataNodeInternalRPCServiceImpl.getDataNodeHeartBeat(req);

      Assert.assertEquals(req.getHeartbeatTimestamp(), resp.getHeartbeatTimestamp());
      Assert.assertFalse(resp.isSetRegionDeviceUsageMap());
      Assert.assertFalse(resp.isSetRegionSeriesUsageMap());
    } finally {
      tableDeviceNumberMap.remove("table");
      hasPullTaskNowRef.set(false);
      leaseManager.recoveryLeaseForTest(true);
      DataNodeSchemaQuotaManager.getInstance().updateRemain(-1, -1);
    }
  }

  @Test
  public void testCreateAlignedTimeSeries() throws MetadataException {
    CreateAlignedTimeSeriesNode createAlignedTimeSeriesNode =
        new CreateAlignedTimeSeriesNode(
            new PlanNodeId("0"),
            new PartialPath("root.ln.wf01.GPS"),
            new ArrayList<String>() {
              {
                add("latitude");
                add("longitude");
              }
            },
            new ArrayList<TSDataType>() {
              {
                add(TSDataType.FLOAT);
                add(TSDataType.FLOAT);
              }
            },
            new ArrayList<TSEncoding>() {
              {
                add(TSEncoding.PLAIN);
                add(TSEncoding.PLAIN);
              }
            },
            new ArrayList<CompressionType>() {
              {
                add(CompressionType.SNAPPY);
                add(CompressionType.SNAPPY);
              }
            },
            new ArrayList<String>() {
              {
                add("meter1");
                add(null);
              }
            },
            new ArrayList<Map<String, String>>() {
              {
                add(
                    new HashMap<String, String>() {
                      {
                        put("tag1", "t1");
                      }
                    });
                add(null);
              }
            },
            new ArrayList<Map<String, String>>() {
              {
                add(
                    new HashMap<String, String>() {
                      {
                        put("tag1", "t1");
                      }
                    });
                add(null);
              }
            });

    TRegionReplicaSet regionReplicaSet = genRegionReplicaSet();
    // serialize planNode
    ByteBuffer byteBuffer = createAlignedTimeSeriesNode.serializeToByteBuffer();

    // put serialized planNode to TSendPlanNodeReq
    TSendSinglePlanNodeReq request = new TSendSinglePlanNodeReq();
    TPlanNode tPlanNode = new TPlanNode();
    tPlanNode.setBody(byteBuffer);
    request.setPlanNode(tPlanNode);
    request.setConsensusGroupId(regionReplicaSet.getRegionId());

    // Use consensus layer to execute request
    TSendBatchPlanNodeResp response =
        dataNodeInternalRPCServiceImpl.sendBatchPlanNode(
            new TSendBatchPlanNodeReq(Collections.singletonList(request)));

    Assert.assertTrue(response.getResponses().get(0).accepted);
  }

  @Test
  public void testCreateMultiTimeSeries() throws MetadataException {
    CreateMultiTimeSeriesNode createMultiTimeSeriesNode =
        new CreateMultiTimeSeriesNode(
            new PlanNodeId("0"),
            new ArrayList<MeasurementPath>() {
              {
                add(new MeasurementPath("root.ln.d3.s1"));
                add(new MeasurementPath("root.ln.d3.s2"));
              }
            },
            new ArrayList<TSDataType>() {
              {
                add(TSDataType.FLOAT);
                add(TSDataType.FLOAT);
              }
            },
            new ArrayList<TSEncoding>() {
              {
                add(TSEncoding.PLAIN);
                add(TSEncoding.PLAIN);
              }
            },
            new ArrayList<CompressionType>() {
              {
                add(CompressionType.SNAPPY);
                add(CompressionType.SNAPPY);
              }
            },
            new ArrayList<Map<String, String>>() {
              {
                add(
                    new HashMap<String, String>() {
                      {
                        put("MAX_POINT_NUMBER", "3");
                      }
                    });
                add(null);
              }
            },
            new ArrayList<String>() {
              {
                add("meter1");
                add(null);
              }
            },
            new ArrayList<Map<String, String>>() {
              {
                add(
                    new HashMap<String, String>() {
                      {
                        put("tag1", "t1");
                      }
                    });
                add(null);
              }
            },
            new ArrayList<Map<String, String>>() {
              {
                add(
                    new HashMap<String, String>() {
                      {
                        put("tag1", "t1");
                      }
                    });
                add(null);
              }
            });

    TRegionReplicaSet regionReplicaSet = genRegionReplicaSet();

    // serialize planNode
    ByteBuffer byteBuffer = createMultiTimeSeriesNode.serializeToByteBuffer();

    // put serialized planNode to TSendPlanNodeReq
    TSendSinglePlanNodeReq request = new TSendSinglePlanNodeReq();
    TPlanNode tPlanNode = new TPlanNode();
    tPlanNode.setBody(byteBuffer);
    request.setPlanNode(tPlanNode);
    request.setConsensusGroupId(regionReplicaSet.getRegionId());

    // Use consensus layer to execute request
    TSendBatchPlanNodeResp response =
        dataNodeInternalRPCServiceImpl.sendBatchPlanNode(
            new TSendBatchPlanNodeReq(Collections.singletonList(request)));

    Assert.assertTrue(response.getResponses().get(0).accepted);
  }

  @Test
  public void testRegionOperationRetryReturnsAlreadyCompletedStatus() {
    TRegionReplicaSet regionReplicaSet = genRegionReplicaSet();
    regionReplicaSet.setRegionId(new TConsensusGroupId(TConsensusGroupType.SchemaRegion, 2));
    TCreateSchemaRegionReq createReq =
        new TCreateSchemaRegionReq()
            .setRegionReplicaSet(regionReplicaSet)
            .setStorageGroup("root.retry_test");

    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        dataNodeInternalRPCServiceImpl.createSchemaRegion(createReq).getCode());
    Assert.assertEquals(
        TSStatusCode.REGION_ALREADY_EXISTS.getStatusCode(),
        dataNodeInternalRPCServiceImpl.createSchemaRegion(createReq).getCode());

    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        dataNodeInternalRPCServiceImpl.deleteRegion(regionReplicaSet.getRegionId()).getCode());
    Assert.assertEquals(
        TSStatusCode.REGION_NOT_EXIST.getStatusCode(),
        dataNodeInternalRPCServiceImpl.deleteRegion(regionReplicaSet.getRegionId()).getCode());
  }

  private TRegionReplicaSet genRegionReplicaSet() {
    List<TDataNodeLocation> dataNodeList = new ArrayList<>();
    dataNodeList.add(
        new TDataNodeLocation()
            .setClientRpcEndPoint(new TEndPoint(conf.getRpcAddress(), conf.getRpcPort()))
            .setInternalEndPoint(new TEndPoint(conf.getInternalAddress(), conf.getInternalPort()))
            .setMPPDataExchangeEndPoint(
                new TEndPoint(conf.getInternalAddress(), conf.getMppDataExchangePort()))
            .setDataRegionConsensusEndPoint(
                new TEndPoint(conf.getInternalAddress(), conf.getDataRegionConsensusPort()))
            .setSchemaRegionConsensusEndPoint(
                new TEndPoint(conf.getInternalAddress(), conf.getSchemaRegionConsensusPort())));

    // construct fragmentInstance
    return new TRegionReplicaSet(
        new TConsensusGroupId(TConsensusGroupType.SchemaRegion, conf.getDataNodeId()),
        dataNodeList);
  }

  private List<Peer> genSchemaRegionPeerList(TRegionReplicaSet regionReplicaSet) {
    List<Peer> peerList = new ArrayList<>();
    for (TDataNodeLocation node : regionReplicaSet.getDataNodeLocations()) {
      peerList.add(
          new Peer(
              new SchemaRegionId(regionReplicaSet.getRegionId().getId()),
              node.getDataNodeId(),
              node.getSchemaRegionConsensusEndPoint()));
    }
    return peerList;
  }
}
