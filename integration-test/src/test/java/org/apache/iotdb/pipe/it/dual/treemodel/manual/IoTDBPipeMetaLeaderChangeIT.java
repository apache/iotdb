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

package org.apache.iotdb.pipe.it.dual.treemodel.manual;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TPipeHeartbeatResp;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.ClientPoolFactory;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.sync.SyncConfigNodeIServiceClient;
import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;
import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TDataNodeInfo;
import org.apache.iotdb.confignode.rpc.thrift.TGetAllPipeInfoResp;
import org.apache.iotdb.confignode.rpc.thrift.TShowDataNodesResp;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.db.it.utils.TestUtils;
import org.apache.iotdb.isession.ISession;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.it.env.cluster.env.AbstractEnv;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.MultiClusterIT2DualTreeManual;
import org.apache.iotdb.mpp.rpc.thrift.TPipeHeartbeatReq;
import org.apache.iotdb.rpc.TSStatusCode;

import org.awaitility.Awaitility;
import org.junit.Assert;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

@RunWith(IoTDBTestRunner.class)
@Category({MultiClusterIT2DualTreeManual.class})
public class IoTDBPipeMetaLeaderChangeIT extends AbstractPipeTreeModelManualSharedClusterIT {

  private static final String CONFIG_DATABASE_PREFIX = "root.meta_leader_config";
  private static final String SCHEMA_DATABASE = "root.meta_leader_schema";
  private static final String SHUTDOWN_PROGRESS_DATABASE = "root.shutdown_progress";
  private static final String SHUTDOWN_PROGRESS_PIPE_NAME = "shutdownProgressPipe";

  private int stoppedConfigNodeIndex = -1;
  private int stoppedDataNodeIndex = -1;

  @Override
  protected void setupConfig() {
    senderEnv
        .getConfig()
        .getCommonConfig()
        .setDatanodeMemoryProportion("3:3:1:1:1:0")
        .setConfigNodeConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        .setSchemaRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        .setDataRegionConsensusProtocolClass(ConsensusFactory.IOT_CONSENSUS)
        .setSchemaReplicationFactor(3)
        .setPipeMemoryManagementEnabled(false)
        .setIsPipeEnableMemoryCheck(false)
        .setPipeHeartbeatIntervalSecondsForCollectingPipeMeta(600);

    // 10 min, assert that the operations will not time out
    senderEnv.getConfig().getCommonConfig().setDnConnectionTimeoutMs(600000);
    receiverEnv
        .getConfig()
        .getCommonConfig()
        .setDatanodeMemoryProportion("3:3:1:1:1:0")
        .setPipeMemoryManagementEnabled(false)
        .setIsPipeEnableMemoryCheck(false)
        .setDnConnectionTimeoutMs(600000);
  }

  @Override
  protected CompletableFuture<Void> initializeClusters() {
    // The scenarios need three sender replicas for leader failover, with the original receiver
    // topology. Only their initial startup is independent; restore stopped nodes between methods.
    return CompletableFuture.allOf(
        CompletableFuture.runAsync(() -> senderEnv.initClusterEnvironment(3, 3, 180)),
        CompletableFuture.runAsync(receiverEnv::initClusterEnvironment));
  }

  @Override
  protected void cleanEnvironment() {
    // Restore the failed node before resetting pipe/data state: cleanup must reach every replica,
    // and the next scenario must start with the full topology even if this test's assertions fail.
    if (stoppedConfigNodeIndex >= 0
        && !senderEnv.getConfigNodeWrapper(stoppedConfigNodeIndex).isAlive()) {
      senderEnv.startConfigNode(stoppedConfigNodeIndex);
    }
    if (stoppedDataNodeIndex >= 0
        && !senderEnv.getDataNodeWrapper(stoppedDataNodeIndex).isAlive()) {
      senderEnv.startDataNode(stoppedDataNodeIndex);
    }
    if (stoppedConfigNodeIndex >= 0 || stoppedDataNodeIndex >= 0) {
      ((AbstractEnv) senderEnv).checkClusterStatusWithoutUnknown();
    }
    super.cleanEnvironment();
  }

  // Create ten databases, stop the ConfigNode leader, then create ten more through the new leader;
  // the receiver must contain all twenty under this scenario's database prefix.
  @Test
  public void testConfigNodeLeaderChange() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);

    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();

    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      final Map<String, String> sourceAttributes = new HashMap<>();
      final Map<String, String> processorAttributes = new HashMap<>();
      final Map<String, String> sinkAttributes = new HashMap<>();

      sourceAttributes.put("source.inclusion", "all");
      sourceAttributes.put("source.inclusion.exclusion", "");
      sourceAttributes.put("source.forwarding-pipe-requests", "false");
      sourceAttributes.put("user", SessionConfig.DEFAULT_USER);

      sinkAttributes.put("sink", "iotdb-thrift-sink");
      sinkAttributes.put("sink.ip", receiverIp);
      sinkAttributes.put("sink.port", Integer.toString(receiverPort));
      sinkAttributes.put("sink.exception.conflict.resolve-strategy", "retry");
      sinkAttributes.put("sink.exception.conflict.retry-max-time-seconds", "-1");

      final TSStatus status =
          client.createPipe(
              new TCreatePipeReq("testPipe", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));

      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());

      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("testPipe").getCode());
    }

    createDatabases(0, 10);
    final String databaseWithSchemaRegion = CONFIG_DATABASE_PREFIX + "0";
    try (final ISession session = senderEnv.getSessionConnection()) {
      session.executeNonQueryStatement(
          "create timeSeries "
              + databaseWithSchemaRegion
              + ".wf01.GPS.status0 with datatype=BOOLEAN,encoding=PLAIN");
    }
    TestUtils.awaitDatabaseRegionsRunningIfExists(senderEnv, databaseWithSchemaRegion, false);
    awaitFirstSchemaRegionLeader("SchemaRegion leader election before ConfigNode failover", 60);

    failOverConfigNode();

    final int pipeDataNodeIndex =
        awaitFirstSchemaRegionLeader("SchemaRegion leader election after ConfigNode failover", 180);
    awaitPipeRunning("testPipe", senderEnv.getDataNodeWrapper(pipeDataNodeIndex));
    createDatabases(10, 20);

    TestUtils.assertDataEventuallyOnEnv(
        receiverEnv,
        "count databases " + CONFIG_DATABASE_PREFIX + "*",
        "count,",
        Collections.singleton("20,"));
  }

  private int awaitFirstSchemaRegionLeader(final String alias, final long timeoutSeconds)
      throws Exception {
    final AtomicReference<Integer> leaderIndex = new AtomicReference<>();
    Awaitility.await()
        .alias(alias)
        .pollInSameThread()
        .pollDelay(0, TimeUnit.MILLISECONDS)
        .pollInterval(100, TimeUnit.MILLISECONDS)
        .atMost(timeoutSeconds, TimeUnit.SECONDS)
        .ignoreExceptions()
        .until(
            () -> {
              final int dataNodeIndex = senderEnv.getFirstLeaderSchemaRegionDataNodeIndex();
              if (dataNodeIndex >= 0) {
                leaderIndex.set(dataNodeIndex);
                return true;
              }
              return false;
            });
    return leaderIndex.get();
  }

  // Stop the SchemaRegion leader after ten timeseries, then alter the first and create ten more.
  // Failover must preserve all twenty timeseries and merge the alias, tags and attributes remotely.
  @Test
  public void testSchemaRegionLeaderChange() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);

    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();

    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      final Map<String, String> sourceAttributes = new HashMap<>();
      final Map<String, String> processorAttributes = new HashMap<>();
      final Map<String, String> sinkAttributes = new HashMap<>();

      sourceAttributes.put("source.inclusion", "all");
      sourceAttributes.put("source.inclusion.exclusion", "");
      sourceAttributes.put("source.forwarding-pipe-requests", "false");
      sourceAttributes.put("user", SessionConfig.DEFAULT_USER);

      sinkAttributes.put("sink", "iotdb-thrift-sink");
      sinkAttributes.put("sink.ip", receiverIp);
      sinkAttributes.put("sink.port", Integer.toString(receiverPort));
      sinkAttributes.put("sink.exception.conflict.resolve-strategy", "retry");
      sinkAttributes.put("sink.exception.conflict.retry-max-time-seconds", "-1");

      final TSStatus status =
          client.createPipe(
              new TCreatePipeReq("testPipe", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));

      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());

      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("testPipe").getCode());
    }

    // Close this phase's session before stopping a node; client reconnection is not under test.
    try (final ISession session = senderEnv.getSessionConnection()) {
      for (int i = 0; i < 10; ++i) {
        session.executeNonQueryStatement(createTimeseriesStatement(i));
      }
    }
    TestUtils.awaitAllRegionsRunning(senderEnv);

    stoppedDataNodeIndex = senderEnv.getFirstLeaderSchemaRegionDataNodeIndex();
    Assert.assertTrue(stoppedDataNodeIndex >= 0);
    senderEnv.shutdownDataNode(stoppedDataNodeIndex);
    Assert.assertFalse(senderEnv.getDataNodeWrapper(stoppedDataNodeIndex).isAlive());
    // Observe a replacement leader before sending mutations, avoiding a fixed election sleep.
    final AtomicReference<Integer> newLeaderIndex = new AtomicReference<>();
    Awaitility.await()
        .pollInSameThread()
        .pollDelay(0, TimeUnit.MILLISECONDS)
        .pollInterval(100, TimeUnit.MILLISECONDS)
        .atMost(180, TimeUnit.SECONDS)
        .ignoreExceptions()
        .until(
            () -> {
              final int leaderIndex = senderEnv.getFirstLeaderSchemaRegionDataNodeIndex();
              if (leaderIndex >= 0 && leaderIndex != stoppedDataNodeIndex) {
                newLeaderIndex.set(leaderIndex);
                return true;
              }
              return false;
            });

    // Include "alter" in historical transfer for new leader as possible
    // in order to test the "withMerge" creation in receiver side
    // Use one session on a surviving node after election. The session's RPC retries apply only to
    // the current statement, so an error cannot replay earlier successful CREATE statements.
    final DataNodeWrapper survivingDataNode = senderEnv.getDataNodeWrapper(newLeaderIndex.get());
    TestUtils.awaitDataNodeQueryable(senderEnv, survivingDataNode);
    awaitPipeRunning("testPipe", survivingDataNode);
    try (final ISession session =
        senderEnv.getSessionConnection(
            Collections.singletonList(survivingDataNode.getIpAndPortString()))) {
      session.executeNonQueryStatement(
          "ALTER timeSeries "
              + SCHEMA_DATABASE
              + ".wf01.GPS.status0 UPSERT ALIAS=newAlias TAGS(tag3=v3) ATTRIBUTES(attr4=v4)");
      for (int i = 10; i < 20; ++i) {
        session.executeNonQueryStatement(createTimeseriesStatement(i));
      }
    }

    TestUtils.assertDataEventuallyOnEnv(
        receiverEnv,
        "show timeSeries " + SCHEMA_DATABASE + ".wf01.GPS.status0",
        "Timeseries,Alias,Database,DataType,Encoding,Compression,Tags,Attributes,Deadband,DeadbandParameters,ViewType,",
        Collections.singleton(
            SCHEMA_DATABASE
                + ".wf01.GPS.status0,newAlias,"
                + SCHEMA_DATABASE
                + ",BOOLEAN,PLAIN,LZ4,{\"tag3\":\"v3\"},{\"attr4\":\"v4\"},null,null,BASE,"));

    TestUtils.assertDataEventuallyOnEnv(
        receiverEnv,
        "count timeSeries " + SCHEMA_DATABASE + ".**",
        "count(timeseries),",
        Collections.singleton("20,"));
  }

  @Test
  public void testDataNodeShutdownPersistsPipeProgress() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);
    final Map<String, String> sourceAttributes = new HashMap<>();
    final Map<String, String> processorAttributes = new HashMap<>();
    final Map<String, String> sinkAttributes = new HashMap<>();
    sourceAttributes.put("source.inclusion", "all");
    sourceAttributes.put("source.inclusion.exclusion", "");
    sourceAttributes.put("source.forwarding-pipe-requests", "false");
    sourceAttributes.put("user", SessionConfig.DEFAULT_USER);
    sinkAttributes.put("sink", "iotdb-thrift-sink");
    sinkAttributes.put("sink.ip", receiverDataNode.getIp());
    sinkAttributes.put("sink.port", Integer.toString(receiverDataNode.getPort()));
    sinkAttributes.put("sink.exception.conflict.resolve-strategy", "retry");
    sinkAttributes.put("sink.exception.conflict.retry-max-time-seconds", "-1");

    try (final ISession session = senderEnv.getSessionConnection();
        final SyncConfigNodeIServiceClient client =
            (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      session.executeNonQueryStatement("create database " + SHUTDOWN_PROGRESS_DATABASE);
      session.executeNonQueryStatement(
          "create timeseries "
              + SHUTDOWN_PROGRESS_DATABASE
              + ".d1.s1 with datatype=INT64, encoding=RLE");
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client
              .createPipe(
                  new TCreatePipeReq(SHUTDOWN_PROGRESS_PIPE_NAME, sinkAttributes)
                      .setExtractorAttributes(sourceAttributes)
                      .setProcessorAttributes(processorAttributes))
              .getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client.startPipe(SHUTDOWN_PROGRESS_PIPE_NAME).getCode());
      for (int i = 1; i <= 10; i++) {
        session.executeNonQueryStatement(
            "insert into "
                + SHUTDOWN_PROGRESS_DATABASE
                + ".d1(time, s1) values ("
                + i
                + ", "
                + i
                + ")");
      }
      session.executeNonQueryStatement("flush");
    }

    TestUtils.assertDataEventuallyOnEnv(
        receiverEnv,
        "select count(*) from " + SHUTDOWN_PROGRESS_DATABASE + ".**",
        "count(" + SHUTDOWN_PROGRESS_DATABASE + ".d1.s1),",
        Collections.singleton("10,"));

    final IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> dataNodeClientManager =
        new IClientManager.Factory<TEndPoint, SyncDataNodeInternalServiceClient>()
            .createClientManager(
                new ClientPoolFactory.SyncDataNodeInternalServiceClientPoolFactory());
    try {
      final AtomicReference<ShutdownProgressSnapshot> snapshotReference = new AtomicReference<>();
      Awaitility.await()
          .pollInSameThread()
          .pollDelay(0, TimeUnit.MILLISECONDS)
          .pollInterval(100, TimeUnit.MILLISECONDS)
          .atMost(30, TimeUnit.SECONDS)
          .until(
              () -> {
                final ShutdownProgressSnapshot snapshot =
                    findUnpersistedProgress(dataNodeClientManager);
                if (snapshot != null) {
                  snapshotReference.set(snapshot);
                  return true;
                }
                return false;
              });

      final ShutdownProgressSnapshot snapshot = snapshotReference.get();
      Assert.assertFalse(
          getCoordinatorProgress(snapshot.dataRegionId).isEqualOrAfter(snapshot.progressIndex));

      stoppedDataNodeIndex = senderEnv.getDataNodeWrapperList().indexOf(snapshot.dataNodeWrapper);
      Assert.assertTrue(stoppedDataNodeIndex >= 0);
      if (System.getProperty("os.name").startsWith("Windows")) {
        // Process.destroy does not deliver a shutdown signal that runs JVM hooks on Windows.
        try (final SyncConfigNodeIServiceClient client =
            (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
          final TSStatus status =
              client.pushHeartbeat(
                  snapshot.dataNodeId,
                  getDataNodePipeHeartbeat(dataNodeClientManager, snapshot.dataNodeWrapper));
          Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
        }
      }
      senderEnv.shutdownDataNode(stoppedDataNodeIndex);
      Assert.assertFalse(senderEnv.getDataNodeWrapper(stoppedDataNodeIndex).isAlive());

      Assert.assertTrue(
          getCoordinatorProgress(snapshot.dataRegionId).isEqualOrAfter(snapshot.progressIndex));

      // The heartbeat parser updates the leader's in-memory progress before the consensus write.
      // Keep the reporting DataNode offline so the new leader cannot collect its progress again.
      failOverConfigNode();
      Assert.assertTrue(
          "The new ConfigNode leader lost the shutdown progress for region "
              + snapshot.dataRegionId,
          getCoordinatorProgress(snapshot.dataRegionId).isEqualOrAfter(snapshot.progressIndex));
    } finally {
      dataNodeClientManager.close();
    }
  }

  private void failOverConfigNode() throws Exception {
    stoppedConfigNodeIndex = senderEnv.getLeaderConfigNodeIndex();
    senderEnv.shutdownConfigNode(stoppedConfigNodeIndex);
    Assert.assertFalse(senderEnv.getConfigNodeWrapper(stoppedConfigNodeIndex).isAlive());
    Assert.assertNotEquals(stoppedConfigNodeIndex, senderEnv.getLeaderConfigNodeIndex());
  }

  private ProgressIndex getCoordinatorProgress(final int dataRegionId) throws Exception {
    return getCoordinatorPipeMeta(SHUTDOWN_PROGRESS_PIPE_NAME)
        .getRuntimeMeta()
        .getConsensusGroupId2TaskMetaMap()
        .get(dataRegionId)
        .getProgressIndex();
  }

  private ShutdownProgressSnapshot findUnpersistedProgress(
      final IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> dataNodeClientManager)
      throws Exception {
    final PipeMeta coordinatorPipeMeta = getCoordinatorPipeMeta(SHUTDOWN_PROGRESS_PIPE_NAME);
    final Map<Integer, DataNodeWrapper> dataNodeIdToWrapper = getDataNodeIdToWrapper();
    for (final Map.Entry<Integer, PipeTaskMeta> entry :
        coordinatorPipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().entrySet()) {
      final PipeTaskMeta coordinatorTaskMeta = entry.getValue();
      final DataNodeWrapper leader = dataNodeIdToWrapper.get(coordinatorTaskMeta.getLeaderNodeId());
      if (leader == null) {
        continue;
      }

      final PipeMeta dataNodePipeMeta = getDataNodePipeMeta(dataNodeClientManager, leader);
      final PipeTaskMeta dataNodeTaskMeta =
          dataNodePipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().get(entry.getKey());
      if (dataNodeTaskMeta != null
          && !coordinatorTaskMeta
              .getProgressIndex()
              .isEqualOrAfter(dataNodeTaskMeta.getProgressIndex())) {
        return new ShutdownProgressSnapshot(
            leader,
            coordinatorTaskMeta.getLeaderNodeId(),
            entry.getKey(),
            dataNodeTaskMeta.getProgressIndex());
      }
    }
    return null;
  }

  private Map<Integer, DataNodeWrapper> getDataNodeIdToWrapper() throws Exception {
    final Map<Integer, DataNodeWrapper> dataNodeIdToWrapper = new HashMap<>();
    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      final TShowDataNodesResp response = client.showDataNodes();
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), response.getStatus().getCode());
      for (final TDataNodeInfo dataNodeInfo : response.getDataNodesInfoList()) {
        for (final DataNodeWrapper dataNodeWrapper : senderEnv.getDataNodeWrapperList()) {
          if (dataNodeWrapper.getIp().equals(dataNodeInfo.getRpcAddresss())
              && dataNodeWrapper.getPort() == dataNodeInfo.getRpcPort()) {
            dataNodeIdToWrapper.put(dataNodeInfo.getDataNodeId(), dataNodeWrapper);
            break;
          }
        }
      }
    }
    return dataNodeIdToWrapper;
  }

  private PipeMeta getCoordinatorPipeMeta(final String pipeName) throws Exception {
    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      final TGetAllPipeInfoResp response = client.getAllPipeInfo();
      Assert.assertEquals(
          response.toString(),
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          response.getStatus().getCode());
      for (final ByteBuffer binary : response.getAllPipeInfo()) {
        final PipeMeta pipeMeta = PipeMeta.deserialize4Coordinator(binary);
        if (pipeName.equals(pipeMeta.getStaticMeta().getPipeName())) {
          return pipeMeta;
        }
      }
    }
    throw new AssertionError("Missing pipe " + pipeName);
  }

  private PipeMeta getDataNodePipeMeta(
      final IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> dataNodeClientManager,
      final DataNodeWrapper dataNodeWrapper)
      throws Exception {
    final TPipeHeartbeatResp response =
        getDataNodePipeHeartbeat(dataNodeClientManager, dataNodeWrapper);
    for (final ByteBuffer binary : response.getPipeMetaList()) {
      final PipeMeta pipeMeta = PipeMeta.deserialize4Coordinator(binary);
      if (SHUTDOWN_PROGRESS_PIPE_NAME.equals(pipeMeta.getStaticMeta().getPipeName())) {
        return pipeMeta;
      }
    }
    throw new AssertionError(
        "Missing pipe "
            + SHUTDOWN_PROGRESS_PIPE_NAME
            + " on DataNode "
            + dataNodeWrapper.getIpAndPortString());
  }

  private TPipeHeartbeatResp getDataNodePipeHeartbeat(
      final IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> dataNodeClientManager,
      final DataNodeWrapper dataNodeWrapper)
      throws Exception {
    return getDataNodePipeHeartbeat(dataNodeClientManager, dataNodeWrapper, Long.MIN_VALUE);
  }

  private TPipeHeartbeatResp getDataNodePipeHeartbeat(
      final IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> dataNodeClientManager,
      final DataNodeWrapper dataNodeWrapper,
      final long heartbeatId)
      throws Exception {
    final TEndPoint endpoint =
        new TEndPoint(dataNodeWrapper.getInternalAddress(), dataNodeWrapper.getInternalPort());
    try (final SyncDataNodeInternalServiceClient client =
        dataNodeClientManager.borrowClient(endpoint)) {
      return client.pipeHeartbeat(new TPipeHeartbeatReq(heartbeatId));
    }
  }

  private static class ShutdownProgressSnapshot {
    private final DataNodeWrapper dataNodeWrapper;
    private final int dataNodeId;
    private final int dataRegionId;
    private final ProgressIndex progressIndex;

    private ShutdownProgressSnapshot(
        final DataNodeWrapper dataNodeWrapper,
        final int dataNodeId,
        final int dataRegionId,
        final ProgressIndex progressIndex) {
      this.dataNodeWrapper = dataNodeWrapper;
      this.dataNodeId = dataNodeId;
      this.dataRegionId = dataRegionId;
      this.progressIndex = progressIndex;
    }
  }

  private void createDatabases(final int startInclusive, final int endExclusive) throws Exception {
    // Reuse one session per phase, closing it before ConfigNode failover.
    try (final ISession session = senderEnv.getSessionConnection()) {
      for (int i = startInclusive; i < endExclusive; ++i) {
        session.executeNonQueryStatement("create database " + CONFIG_DATABASE_PREFIX + i);
      }
    }
  }

  private static String createTimeseriesStatement(final int index) {
    return String.format(
        "create timeSeries %s.wf01.GPS.status%d with datatype=BOOLEAN,encoding=PLAIN",
        SCHEMA_DATABASE, index);
  }
}
