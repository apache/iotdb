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

package org.apache.iotdb.pipe.it.dual.treemodel.auto.basic;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.sync.SyncConfigNodeIServiceClient;
import org.apache.iotdb.commons.service.metric.enums.Metric;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipeReq;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeInfo;
import org.apache.iotdb.confignode.rpc.thrift.TShowPipeReq;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.it.utils.TestUtils;
import org.apache.iotdb.isession.ISession;
import org.apache.iotdb.isession.SessionConfig;
import org.apache.iotdb.it.env.cluster.config.MppCommonConfig;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.MultiClusterIT2DualTreeAutoBasic;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.pipe.it.dual.PipeTestUtils;
import org.apache.iotdb.pipe.it.dual.treemodel.auto.AbstractPipeTreeModelSharedClusterIT;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.UrlUtils;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import javax.management.ObjectName;
import javax.management.remote.JMXConnector;
import javax.management.remote.JMXConnectorFactory;
import javax.management.remote.JMXServiceURL;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.fail;

@RunWith(IoTDBTestRunner.class)
@Category({MultiClusterIT2DualTreeAutoBasic.class})
public class IoTDBPipeSourceIT extends AbstractPipeTreeModelSharedClusterIT {

  @Override
  protected void setupConfig() {
    super.setupConfig();
    senderEnv
        .getConfig()
        .getDataNodeConfig()
        .setMetricReporterType(Collections.singletonList("JMX"))
        .setCompactionScheduleInterval(100);
    // Keep a backlog at the oldest end while one file is being sent. Compaction stays disabled
    // for the other source tests; only the concurrent-compaction scenario enables it temporarily.
    final Properties queueProperties = new Properties();
    queueProperties.setProperty("pipe_realTime_queue_max_waiting_tsFile_size", "1");
    queueProperties.setProperty("pipe_realtime_queue_poll_historical_tsfile_threshold", "1000000");
    ((MppCommonConfig) senderEnv.getConfig().getDataNodeCommonConfig())
        .updateProperties(queueProperties);
    senderEnv
        .getConfig()
        .getCommonConfig()
        .setAutoCreateSchemaEnabled(true)
        .setDatanodeMemoryProportion("3:3:1:1:1:0")
        .setConfigNodeConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        .setSchemaRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        // Disable sender compaction for tsfile determination in loose range test
        .setEnableSeqSpaceCompaction(false)
        .setEnableUnseqSpaceCompaction(false)
        .setEnableCrossSpaceCompaction(false)
        .setTimePartitionInterval(TimeUnit.DAYS.toMillis(7))
        .setPipeMemoryManagementEnabled(false)
        .setIsPipeEnableMemoryCheck(false)
        .setPipeAutoSplitFullEnabled(false);
    senderEnv.getConfig().getConfigNodeConfig().setLeaderDistributionPolicy("HASH");
    receiverEnv
        .getConfig()
        .getCommonConfig()
        .setAutoCreateSchemaEnabled(true)
        .setDatanodeMemoryProportion("3:3:1:1:1:0")
        .setConfigNodeConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        .setSchemaRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS)
        .setPipeMemoryManagementEnabled(false)
        .setIsPipeEnableMemoryCheck(false)
        .setPipeAutoSplitFullEnabled(false);
    receiverEnv.getConfig().getConfigNodeConfig().setLeaderDistributionPolicy("HASH");

    // 10 min, assert that the operations will not time out
    senderEnv.getConfig().getCommonConfig().setDnConnectionTimeoutMs(600000);
    receiverEnv.getConfig().getCommonConfig().setDnConnectionTimeoutMs(600000);
  }

  // Each valid history/realtime time-boundary parameter creates a pipe successfully; reuse one
  // tree-model JDBC connection for all ten CREATE PIPE statements and retain count checkpoints.
  @Test
  public void testExtractorValidParameter() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);

    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();

    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      // ---------------------------------------------------------- //
      // Scenario 1: when 'source.history.enable' is set to true //
      // ---------------------------------------------------------- //

      // Scenario 1.1: test when 'source.history.start-time' and 'source.history.end-time' are
      // not set
      final String p1_1 =
          String.format(
              "create pipe p1_1"
                  + " with source ("
                  + "'source.history.enable'='true')"
                  + " with sink ("
                  + "'sink'='iotdb-thrift-sink',"
                  + "'sink.ip'='%s',"
                  + "'sink.port'='%s',"
                  + "'sink.batch.enable'='false')",
              receiverIp, receiverPort);
      statement.execute(p1_1);

      // Scenario 1.2: test when only 'source.history.start-time' is set
      final String p1_2 =
          String.format(
              "create pipe p1_2"
                  + " with source ("
                  + "'source.history.enable'='true',"
                  + "'source.history.start-time'='2000.01.01T08:00:00')"
                  + " with sink ("
                  + "'sink'='iotdb-thrift-sink',"
                  + "'sink.ip'='%s',"
                  + "'sink.port'='%s',"
                  + "'sink.batch.enable'='false')",
              receiverIp, receiverPort);
      statement.execute(p1_2);

      // Scenario 1.3: test when only 'source.history.end-time' is set
      final String p1_3 =
          String.format(
              "create pipe p1_3"
                  + " with source ("
                  + "'source.history.enable'='true',"
                  + "'source.history.end-time'='2000.01.01T08:00:00')"
                  + " with sink ("
                  + "'sink'='iotdb-thrift-sink',"
                  + "'sink.ip'='%s',"
                  + "'sink.port'='%s',"
                  + "'sink.batch.enable'='false')",
              receiverIp, receiverPort);
      statement.execute(p1_3);

      // Scenario 1.4: test when 'source.history.start-time' equals 'source.history.end-time'
      final String p1_4 =
          String.format(
              "create pipe p1_4"
                  + " with source ("
                  + "'source.history.enable'='true',"
                  + "'source.history.start-time'='2000.01.01T08:00:00',"
                  + "'source.history.end-time'='2000.01.01T08:00:00')"
                  + " with sink ("
                  + "'sink'='iotdb-thrift-sink',"
                  + "'sink.ip'='%s',"
                  + "'sink.port'='%s',"
                  + "'sink.batch.enable'='false')",
              receiverIp, receiverPort);
      statement.execute(p1_4);

      // Scenario 1.5: test when 'source.history.end-time' is future time
      final String p1_5 =
          String.format(
              "create pipe p1_5"
                  + " with source ("
                  + "'source.history.enable'='true',"
                  + "'source.history.start-time'='2000.01.01T08:00:00',"
                  + "'source.history.end-time'='2100.01.01T08:00:00')"
                  + " with sink ("
                  + "'sink'='iotdb-thrift-sink',"
                  + "'sink.ip'='%s',"
                  + "'sink.port'='%s',"
                  + "'sink.batch.enable'='false')",
              receiverIp, receiverPort);
      statement.execute(p1_5);

      assertPipeCount(5);

      // ---------------------------------------------------------------------- //
      // Scenario 2: when 'source.start-time' or 'source.end-time' is specified //
      // ---------------------------------------------------------------------- //

      // Scenario 2.1: test when only 'source.start-time' is set
      final String p2_1 =
          String.format(
              "create pipe p2_1"
                  + " with source ("
                  + "'source.start-time'='2000.01.01T08:00:00')"
                  + " with sink ("
                  + "'sink'='iotdb-thrift-sink',"
                  + "'sink.ip'='%s',"
                  + "'sink.port'='%s',"
                  + "'sink.batch.enable'='false')",
              receiverIp, receiverPort);
      statement.execute(p2_1);

      // Scenario 2.2: test when only 'source.end-time' is set
      final String p2_2 =
          String.format(
              "create pipe p2_2"
                  + " with source ("
                  + "'source.end-time'='2000.01.01T08:00:00')"
                  + " with sink ("
                  + "'sink'='iotdb-thrift-sink',"
                  + "'sink.ip'='%s',"
                  + "'sink.port'='%s',"
                  + "'sink.batch.enable'='false')",
              receiverIp, receiverPort);
      statement.execute(p2_2);

      // Scenario 2.3: test when 'source.start-time' equals 'source.end-time'
      final String p2_3 =
          String.format(
              "create pipe p2_3"
                  + " with source ("
                  + "'source.start-time'='2000.01.01T08:00:00',"
                  + "'source.end-time'='2000.01.01T08:00:00')"
                  + " with sink ("
                  + "'sink'='iotdb-thrift-sink',"
                  + "'sink.ip'='%s',"
                  + "'sink.port'='%s',"
                  + "'sink.batch.enable'='false')",
              receiverIp, receiverPort);
      statement.execute(p2_3);

      // Scenario 2.4: test when only when 'source.start-time' is less than 'source.end-time'
      final String p2_4 =
          String.format(
              "create pipe p2_4"
                  + " with source ("
                  + "'source.start-time'='2000.01.01T08:00:00',"
                  + "'source.end-time'='2100.01.01T08:00:00')"
                  + " with sink ("
                  + "'sink'='iotdb-thrift-sink',"
                  + "'sink.ip'='%s',"
                  + "'sink.port'='%s',"
                  + "'sink.batch.enable'='false')",
              receiverIp, receiverPort);
      statement.execute(p2_4);

      assertPipeCount(9);

      // ---------------------------------------------------------------------- //
      // Scenario 3: when 'source.start-time' or 'source.end-time' is timestamp //
      // ---------------------------------------------------------------------- //

      // Scenario 3.1: test when 'source.start-time' is timestamp string
      final String p3_1 =
          String.format(
              "create pipe p3_1"
                  + " with source ("
                  + "'source.start-time'='1000',"
                  + "'source.end-time'='2000.01.01T08:00:00')"
                  + " with sink ("
                  + "'sink'='iotdb-thrift-sink',"
                  + "'sink.ip'='%s',"
                  + "'sink.port'='%s',"
                  + "'sink.batch.enable'='false')",
              receiverIp, receiverPort);
      statement.execute(p3_1);

      assertPipeCount(10);
    } catch (final SQLException e) {
      fail(e.getMessage());
    }
  }

  // Invalid time bounds and mutually disabled history/realtime options must be rejected without
  // leaving any pipe behind; expected failures share one connection across all parameter checks.
  @Test
  public void testExtractorInvalidParameter() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);

    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();

    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      // Scenario 1: invalid 'source.history.start-time'
      final String formatString =
          String.format(
              "create pipe p1"
                  + " with source ("
                  + "'source.history.enable'='true',"
                  + "'source.history.start-time'=%s)"
                  + " with sink ("
                  + "'sink'='iotdb-thrift-sink',"
                  + "'sink.ip'='%s',"
                  + "'sink.port'='%s',"
                  + "'sink.batch.enable'='false')",
              "%s", receiverIp, receiverPort);

      final List<String> invalidStartTimes =
          Arrays.asList("''", "null", "'null'", "'-1000-01-01T00:00:00'", "'2000-01-01T00:00:0'");
      for (final String invalidStartTime : invalidStartTimes) {
        try {
          statement.execute(String.format(formatString, invalidStartTime));
          fail();
        } catch (final SQLException ignored) {
        }
      }
      assertPipeCount(0);

      // Scenario 2: can not set 'source.history.enable' and 'source.realtime.enable' both to
      // false
      final String p2 =
          String.format(
              "create pipe p2"
                  + " with source ("
                  + "'source.history.enable'='false',"
                  + "'source.realtime.enable'='false')"
                  + " with sink ("
                  + "'sink'='iotdb-thrift-sink',"
                  + "'sink.ip'='%s',"
                  + "'sink.port'='%s',"
                  + "'sink.batch.enable'='false')",
              receiverIp, receiverPort);
      try {
        statement.execute(p2);
        fail();
      } catch (final SQLException ignored) {
      }
      assertPipeCount(0);

      // Scenario 3: test when 'source.history.start-time' is greater than
      // 'source.history.end-time'
      final String p3 =
          String.format(
              "create pipe p3"
                  + " with source ("
                  + "'source.history.enable'='true',"
                  + "'source.history.start-time'='2001.01.01T08:00:00',"
                  + "'source.history.end-time'='2000.01.01T08:00:00')"
                  + " with sink ("
                  + "'sink'='iotdb-thrift-sink',"
                  + "'sink.ip'='%s',"
                  + "'sink.port'='%s',"
                  + "'sink.batch.enable'='false')",
              receiverIp, receiverPort);
      try {
        statement.execute(p3);
        fail();
      } catch (final SQLException ignored) {
      }
      assertPipeCount(0);

      // Scenario 4: test when 'source.start-time' is greater than 'source.end-time'
      final String p4 =
          String.format(
              "create pipe p4"
                  + " with source ("
                  + "'source.start-time'='2001.01.01T08:00:00',"
                  + "'source.end-time'='2000.01.01T08:00:00')"
                  + " with sink ("
                  + "'sink'='iotdb-thrift-sink',"
                  + "'sink.ip'='%s',"
                  + "'sink.port'='%s',"
                  + "'sink.batch.enable'='false')",
              receiverIp, receiverPort);
      try {
        statement.execute(p4);
        fail();
      } catch (final SQLException ignored) {
      }
      assertPipeCount(0);
    } catch (final SQLException e) {
      fail(e.getMessage());
    }
  }

  @Test
  public void testExtractorPatternMatch() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);

    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();

    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "insert into root.nonAligned.1TS (time, s_float) values (now(), 0.5)",
              "insert into root.nonAligned.100TS (time, s_float) values (now(), 0.5)",
              "insert into root.nonAligned.1000TS (time, s_float) values (now(), 0.5)",
              "insert into root.nonAligned.`1(TS)` (time, s_float) values (now(), 0.5)",
              "insert into root.nonAligned.6TS.`6` ("
                  + "time, `s_float(1)`, `s_int(1)`, `s_double(1)`, `s_long(1)`, `s_text(1)`, `s_bool(1)`) "
                  + "values (now(), 0.5, 1, 1.5, 2, \"text1\", true)",
              "insert into root.aligned.1TS (time, s_float) aligned values (now(), 0.5)",
              "insert into root.aligned.100TS (time, s_float) aligned values (now(), 0.5)",
              "insert into root.aligned.1000TS (time, s_float) aligned values (now(), 0.5)",
              "insert into root.aligned.`1(TS)` (time, s_float) aligned values (now(), 0.5)",
              "insert into root.aligned.6TS.`6` ("
                  + "time, `s_float(1)`, `s_int(1)`, `s_double(1)`, `s_long(1)`, `s_text(1)`, `s_bool(1)`) "
                  + "aligned values (now(), 0.5, 1, 1.5, 2, \"text1\", true)"),
          null);

      final Map<String, String> sourceAttributes = new HashMap<>();
      final Map<String, String> processorAttributes = new HashMap<>();
      final Map<String, String> sinkAttributes = new HashMap<>();

      sourceAttributes.put("source.pattern", null);
      sourceAttributes.put("source.inclusion", "data.insert");
      sourceAttributes.put("user", "root");

      sinkAttributes.put("sink", "iotdb-thrift-sink");
      sinkAttributes.put("sink.batch.enable", "false");
      sinkAttributes.put("sink.ip", receiverIp);
      sinkAttributes.put("sink.port", Integer.toString(receiverPort));

      final List<String> patterns =
          Arrays.asList(
              "root.db.nonExistPath", // match nothing
              "root.nonAligned.1TS.s_float",
              "root.nonAligned.6TS.`6`.`s_text(1)`",
              "root.aligned.1TS",
              "root.aligned.6TS.`6`.`s_int(1)`",
              "root.aligned.`1(TS)`",
              "root.nonAligned.`1(TS)`",
              "root.aligned.6TS.`6`", // match device root.aligned.6TS.`6`
              "root.nonAligned.6TS.`6`", // match device root.nonAligned.6TS.`6`
              "root.nonAligned.`1`", // match nothing
              "root.nonAligned.1", // match device root.nonAligned.1TS, 100TS and 100TS
              "root.aligned.1" // match device root.aligned.1TS, 100TS and 100TS
              );

      final List<Integer> expectedTimeseriesCount =
          Arrays.asList(0, 1, 2, 3, 4, 5, 6, 11, 16, 16, 18, 20);

      for (int i = 0; i < patterns.size(); ++i) {
        sourceAttributes.replace("source.pattern", patterns.get(i));
        final TSStatus status =
            client.createPipe(
                new TCreatePipeReq("p" + i, sinkAttributes)
                    .setExtractorAttributes(sourceAttributes)
                    .setProcessorAttributes(processorAttributes));
        Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
        Assert.assertEquals(
            TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("p" + i).getCode());
        // We add flush here because the pipe may be created on the new IoT leader
        // and the old leader's data may come as an unclosed historical tsfile
        // and is skipped flush when the pipe starts. In this case, the "waitForTsFileClose()"
        // may not return until a flush is executed, namely the data transfer relies
        // on a flush operation.
        TestUtils.executeNonQuery(senderEnv, "flush", null);
        assertTimeseriesCountOnReceiver(receiverEnv, expectedTimeseriesCount.get(i));
      }

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "show devices root.nonAligned.**",
          "Device,IsAligned,Template,TTL(ms),",
          new HashSet<>(
              Arrays.asList(
                  "root.nonAligned.1TS,false,null,INF,",
                  "root.nonAligned.100TS,false,null,INF,",
                  "root.nonAligned.1000TS,false,null,INF,",
                  "root.nonAligned.`1(TS)`,false,null,INF,",
                  "root.nonAligned.6TS.`6`,false,null,INF,")));
      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "show devices root.aligned.**",
          "Device,IsAligned,Template,TTL(ms),",
          new HashSet<>(
              Arrays.asList(
                  "root.aligned.1TS,true,null,INF,",
                  "root.aligned.100TS,true,null,INF,",
                  "root.aligned.1000TS,true,null,INF,",
                  "root.aligned.`1(TS)`,true,null,INF,",
                  "root.aligned.6TS.`6`,true,null,INF,")));
    }
  }

  @Test
  public void testMatchingMultipleDatabases() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);

    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();

    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      final Map<String, String> sourceAttributes = new HashMap<>();
      final Map<String, String> processorAttributes = new HashMap<>();
      final Map<String, String> sinkAttributes = new HashMap<>();

      sourceAttributes.put("source.pattern", "root.db1");
      sourceAttributes.put("source.inclusion", "data.insert");
      sourceAttributes.put("user", "root");

      sinkAttributes.put("sink", "iotdb-thrift-sink");
      sinkAttributes.put("sink.batch.enable", "false");
      sinkAttributes.put("sink.ip", receiverIp);
      sinkAttributes.put("sink.port", Integer.toString(receiverPort));

      TSStatus status =
          client.createPipe(
              new TCreatePipeReq("p1", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("p1").getCode());
      assertTimeseriesCountOnReceiver(receiverEnv, 0);

      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "insert into root.db1.d1 (time, at1) values (1, 10)",
              "insert into root.db2.d1 (time, at1) values (1, 20)",
              "flush"),
          null);

      sourceAttributes.replace("source.pattern", "root.db2");
      status =
          client.createPipe(
              new TCreatePipeReq("p2", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("p2").getCode());
      assertTimeseriesCountOnReceiver(receiverEnv, 2);

      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.dropPipe("p1").getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.dropPipe("p2").getCode());

      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "insert into root.db1.d1 (time, at1) values (2, 11)",
              "insert into root.db2.d1 (time, at1) values (2, 21)",
              "flush"),
          null);

      sourceAttributes.remove("source.pattern"); // no pattern, will match all databases
      status =
          client.createPipe(
              new TCreatePipeReq("p3", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("p3").getCode());

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(*) from root.db*.**",
          "count(root.db1.d1.at1),count(root.db2.d1.at1),",
          Collections.singleton("2,2,"));
    }
  }

  @Test
  public void testHistoryAndRealtime() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);

    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();

    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "insert into root.db.d1 (time, at1) values (1, 10)",
              "insert into root.db.d2 (time, at1) values (1, 20)",
              "insert into root.db.d3 (time, at1) values (1, 30)",
              "insert into root.db.d4 (time, at1) values (1, 40)",
              "flush"),
          null);

      final Map<String, String> sourceAttributes = new HashMap<>();
      final Map<String, String> processorAttributes = new HashMap<>();
      final Map<String, String> sinkAttributes = new HashMap<>();

      sinkAttributes.put("sink", "iotdb-thrift-sink");
      sinkAttributes.put("sink.batch.enable", "false");
      sinkAttributes.put("sink.ip", receiverIp);
      sinkAttributes.put("sink.port", Integer.toString(receiverPort));

      sourceAttributes.put("source.inclusion", "data.insert");
      sourceAttributes.put("source.pattern", "root.db.d2");
      sourceAttributes.put("source.history.enable", "false");
      sourceAttributes.put("source.realtime.enable", "true");
      sourceAttributes.put("user", "root");
      TSStatus status =
          client.createPipe(
              new TCreatePipeReq("p2", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("p2").getCode());

      sourceAttributes.replace("source.pattern", "root.db.d3");
      sourceAttributes.replace("source.history.enable", "true");
      sourceAttributes.replace("source.realtime.enable", "false");
      status =
          client.createPipe(
              new TCreatePipeReq("p3", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("p3").getCode());

      sourceAttributes.replace("source.pattern", "root.db.d4");
      sourceAttributes.replace("source.history.enable", "true");
      sourceAttributes.replace("source.realtime.enable", "true");
      status =
          client.createPipe(
              new TCreatePipeReq("p4", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("p4").getCode());

      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "insert into root.db.d1 (time, at1) values (2, 11)",
              "insert into root.db.d2 (time, at1) values (2, 21)",
              "insert into root.db.d3 (time, at1) values (2, 31)",
              "insert into root.db.d4 (time, at1) values (2, 41), (3, 51)"),
          null);

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(*) from root.db.** where time <= 1",
          "count(root.db.d4.at1),count(root.db.d2.at1),count(root.db.d3.at1),",
          Collections.singleton("1,0,1,"));
      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(*) from root.db.** where time >= 2",
          "count(root.db.d4.at1),count(root.db.d2.at1),count(root.db.d3.at1),",
          Collections.singleton("2,1,0,"));
    }
  }

  @Test
  public void testHistoryStartTimeAndEndTimeWorkingWithOrWithoutPattern() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);

    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();

    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "insert into root.db.d1 (time, at1)"
                  + " values (1000, 1), (2000, 2), (3000, 3), (4000, 4), (5000, 5)",
              "insert into root.db.d2 (time, at1)"
                  + " values (1000, 1), (2000, 2), (3000, 3), (4000, 4), (5000, 5)",
              "flush"),
          null);

      final Map<String, String> sourceAttributes = new HashMap<>();
      final Map<String, String> processorAttributes = new HashMap<>();
      final Map<String, String> sinkAttributes = new HashMap<>();

      sourceAttributes.put("source.pattern", "root.db.d1");
      sourceAttributes.put("source.inclusion", "data.insert");
      sourceAttributes.put("source.history.enable", "true");
      // 1970-01-01T08:00:02+08:00
      sourceAttributes.put("source.history.start-time", "2000");
      sourceAttributes.put("source.history.end-time", "1970-01-01T08:00:04+08:00");
      sourceAttributes.put("user", "root");

      sinkAttributes.put("sink", "iotdb-thrift-sink");
      sinkAttributes.put("sink.batch.enable", "false");
      sinkAttributes.put("sink.ip", receiverIp);
      sinkAttributes.put("sink.port", Integer.toString(receiverPort));

      TSStatus status =
          client.createPipe(
              new TCreatePipeReq("p1", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("p1").getCode());

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(*) from root.db.**",
          "count(root.db.d1.at1),",
          Collections.singleton("3,"));

      sourceAttributes.remove("source.pattern");
      status =
          client.createPipe(
              new TCreatePipeReq("p2", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("p2").getCode());

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(*) from root.db.**",
          "count(root.db.d1.at1),count(root.db.d2.at1),",
          Collections.singleton("3,3,"));
    }
  }

  // Replicate only timestamps in [2000, 4000] from history and realtime events, including a Tablet
  // with unused tail slots. After data completion, out-of-range devices must have no receiver
  // series.
  @Test
  public void testExtractorTimeRangeMatch() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);

    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();
    final Consumer<String> handleFailure =
        o -> {
          TestUtils.executeNonQueryWithRetry(senderEnv, "flush");
          TestUtils.executeNonQueryWithRetry(receiverEnv, "flush");
        };

    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      // insert history data
      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "insert into root.db.d1 (time, at1)"
                  + " values (1000, 1), (2000, 2), (3000, 3), (4000, 4), (5000, 5)",
              "insert into root.db.d2 (time, at1)"
                  + " values (6000, 6), (7000, 7), (8000, 8), (9000, 9), (10000, 10)",
              "flush"),
          null);

      final Map<String, String> sourceAttributes = new HashMap<>();
      final Map<String, String> processorAttributes = new HashMap<>();
      final Map<String, String> sinkAttributes = new HashMap<>();

      sinkAttributes.put("sink", "iotdb-thrift-sink");
      sinkAttributes.put("sink.batch.enable", "false");
      sinkAttributes.put("sink.ip", receiverIp);
      sinkAttributes.put("sink.port", Integer.toString(receiverPort));

      sourceAttributes.put("source.inclusion", "data");
      sourceAttributes.put("source.start-time", "1970-01-01T08:00:02+08:00");
      sourceAttributes.put("source.end-time", "1970-01-01T08:00:04+08:00");
      sourceAttributes.put("source.realtime.mode", "stream");
      sourceAttributes.put("user", "root");

      final TSStatus status =
          client.createPipe(
              new TCreatePipeReq("p1", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(at1) from root.db.d1",
          "count(root.db.d1.at1),",
          Collections.singleton("3,"),
          handleFailure);

      // Insert realtime data that overlapped with time range
      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "insert into root.db.d3 (time, at1)"
                  + " values (1000, 1), (2000, 2), (3000, 3), (4000, 4), (5000, 5)",
              "flush"),
          null);

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(at1) from root.db.d1, root.db.d3",
          "count(root.db.d1.at1),count(root.db.d3.at1),",
          Collections.singleton("3,3,"),
          handleFailure);

      // Session Tablet can have unused timestamp slots when rowSize is smaller than maxRowNumber.
      // The pipe source time range filter should ignore the unused zero tail.
      final List<IMeasurementSchema> schemas =
          Collections.singletonList(new MeasurementSchema("at1", TSDataType.INT32));
      final Tablet tabletWithUnusedTail = new Tablet("root.db.d5", schemas, 5);
      for (int time = 2000; time <= 4000; time += 1000) {
        final int rowIndex = tabletWithUnusedTail.getRowSize();
        tabletWithUnusedTail.addTimestamp(rowIndex, time);
        tabletWithUnusedTail.addValue("at1", rowIndex, time / 1000);
      }
      Assert.assertEquals(3, tabletWithUnusedTail.getRowSize());
      Assert.assertEquals(5, tabletWithUnusedTail.getTimestamps().length);
      try (final ISession session = senderEnv.getSessionConnection()) {
        session.insertTablet(tabletWithUnusedTail);
      }

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(at1) from root.db.d1, root.db.d3, root.db.d5",
          "count(root.db.d1.at1),count(root.db.d3.at1),count(root.db.d5.at1),",
          Collections.singleton("3,3,3,"),
          handleFailure);

      // Insert realtime data that does not overlap with time range
      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "insert into root.db.d4 (time, at1)"
                  + " values (6000, 6), (7000, 7), (8000, 8), (9000, 9), (10000, 10)",
              "flush"),
          null);

      // Check the updated value as well as absence of excluded devices after every DataRegion has
      // committed its flush barrier. Align by device because schema-region column order can vary.
      TestUtils.executeNonQuery(
          senderEnv, "insert into root.db.d5 (time, at1) values (3000, 30)", null);
      PipeTestUtils.awaitDataPipeCompletion(senderEnv, "p1");
      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select at1 from root.db.d5 where time = 3000",
          "Time,root.db.d5.at1,",
          Collections.singleton("3000,30,"),
          handleFailure);
      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(at1) from root.db.** align by device",
          "Device,count(at1),",
          new HashSet<>(Arrays.asList("root.db.d1,3,", "root.db.d3,3,", "root.db.d5,3,")),
          handleFailure);
    }
  }

  // A start-time bound must not re-enable history: historical series stay absent after initial
  // completion and after realtime events, while timestamps at and above 2000 are transferred.
  @Test
  public void testSourceTimeRangeRespectsHistoryDisable() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);

    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();

    TestUtils.executeNonQueries(
        senderEnv,
        Arrays.asList(
            "insert into root.db.history (time, at1) values (2000, 2), (3000, 3)", "flush"),
        null);

    final Map<String, String> sourceAttributes = new HashMap<>();
    final Map<String, String> sinkAttributes = new HashMap<>();

    sourceAttributes.put("source.inclusion", "data");
    sourceAttributes.put("source.start-time", "2000");
    sourceAttributes.put("source.history.enable", "false");
    sourceAttributes.put("source.realtime.mode", "stream");
    sourceAttributes.put("user", "root");

    sinkAttributes.put("sink", "iotdb-thrift-sink");
    sinkAttributes.put("sink.batch.enable", "false");
    sinkAttributes.put("sink.ip", receiverIp);
    sinkAttributes.put("sink.port", Integer.toString(receiverPort));

    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      final TSStatus status =
          client.createPipe(
              new TCreatePipeReq("p1", sinkAttributes).setExtractorAttributes(sourceAttributes));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());

      PipeTestUtils.awaitDataPipeCompletion(senderEnv, "p1");
      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "show timeseries root.db.history.**",
          "Timeseries,Alias,Database,DataType,Encoding,Compression,Tags,Attributes,Deadband,DeadbandParameters,ViewType,",
          Collections.emptySet());

      TestUtils.executeNonQueries(
          senderEnv,
          Collections.singletonList(
              "insert into root.db.realtime (time, at1)"
                  + " values (1000, 1), (2000, 2), (3000, 3)"),
          null);

      PipeTestUtils.awaitDataPipeCompletion(senderEnv, "p1");
      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(at1) from root.db.realtime",
          "count(root.db.realtime.at1),",
          Collections.singleton("2,"));
      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "show timeseries root.db.history.**",
          "Timeseries,Alias,Database,DataType,Encoding,Compression,Tags,Attributes,Deadband,DeadbandParameters,ViewType,",
          Collections.emptySet());
    }
  }

  @Test
  public void testSourceStartTimeAndEndTimeWorkingWithOrWithoutPattern() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);

    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();

    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "insert into root.db.d1 (time, at1)"
                  + " values (1000, 1), (2000, 2), (3000, 3), (4000, 4), (5000, 5)",
              "insert into root.db.d2 (time, at1)"
                  + " values (1000, 1), (2000, 2), (3000, 3), (4000, 4), (5000, 5)",
              "flush"),
          null);

      final Map<String, String> sourceAttributes = new HashMap<>();
      final Map<String, String> processorAttributes = new HashMap<>();
      final Map<String, String> sinkAttributes = new HashMap<>();

      sourceAttributes.put("source.pattern", "root.db.d1");
      sourceAttributes.put("source.inclusion", "data.insert");
      sourceAttributes.put("source.start-time", "1970-01-01T08:00:02+08:00");
      // 1970-01-01T08:00:04+08:00
      sourceAttributes.put("source.end-time", "4000");
      sourceAttributes.put("user", "root");

      sinkAttributes.put("sink", "iotdb-thrift-sink");
      sinkAttributes.put("sink.batch.enable", "false");
      sinkAttributes.put("sink.ip", receiverIp);
      sinkAttributes.put("sink.port", Integer.toString(receiverPort));

      TSStatus status =
          client.createPipe(
              new TCreatePipeReq("p1", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("p1").getCode());

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(*) from root.db.**",
          "count(root.db.d1.at1),",
          Collections.singleton("3,"));

      sourceAttributes.remove("source.pattern");
      status =
          client.createPipe(
              new TCreatePipeReq("p2", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("p2").getCode());

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(*) from root.db.**",
          "count(root.db.d1.at1),count(root.db.d2.at1),",
          Collections.singleton("3,3,"));
    }
  }

  @Test
  public void testHistoryLooseRange() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);

    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();

    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              // TsFile 1, extracted without parse
              "insert into root.db.d1 (time, at1, at2)" + " values (1000, 1, 2), (2000, 3, 4)",
              // TsFile 2, not extracted because pattern not overlapped
              "insert into root.db1.d1 (time, at1, at2)" + " values (1000, 1, 2), (2000, 3, 4)",
              "flush"),
          null);

      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              // TsFile 3, not extracted because time range not overlapped
              "insert into root.db.d1 (time, at1, at2)" + " values (3000, 1, 2), (4000, 3, 4)",
              "flush"),
          null);

      final Map<String, String> sourceAttributes = new HashMap<>();
      final Map<String, String> processorAttributes = new HashMap<>();
      final Map<String, String> sinkAttributes = new HashMap<>();

      sourceAttributes.put("source.path", "root.db.d1.at1");
      sourceAttributes.put("source.inclusion", "data.insert");
      sourceAttributes.put("source.history.start-time", "1500");
      sourceAttributes.put("source.history.end-time", "2500");
      sourceAttributes.put("source.history.loose-range", "time, path");
      sourceAttributes.put("user", "root");

      sinkAttributes.put("sink", "iotdb-thrift-sink");
      sinkAttributes.put("sink.batch.enable", "false");
      sinkAttributes.put("sink.ip", receiverIp);
      sinkAttributes.put("sink.port", Integer.toString(receiverPort));

      TSStatus status =
          client.createPipe(
              new TCreatePipeReq("p1", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("p1").getCode());

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(*) from root.db.** group by level=0",
          "count(root.*.*.*),",
          Collections.singleton("4,"));
    }
  }

  @Test
  public void testRealtimeLooseRange() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);
    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();

    final Map<String, String> sourceAttributes = new HashMap<>();
    final Map<String, String> processorAttributes = new HashMap<>();
    final Map<String, String> sinkAttributes = new HashMap<>();

    sourceAttributes.put("source.path", "root.db.d1.at1");
    sourceAttributes.put("source.inclusion", "data.insert");
    sourceAttributes.put("source.realtime.loose-range", "time, path");
    sourceAttributes.put("source.start-time", "2000");
    sourceAttributes.put("source.end-time", "10000");
    sourceAttributes.put("source.realtime.mode", "batch");
    sourceAttributes.put("user", "root");

    sinkAttributes.put("sink", "iotdb-thrift-sink");
    sinkAttributes.put("sink.batch.enable", "false");
    sinkAttributes.put("sink.ip", receiverIp);
    sinkAttributes.put("sink.port", Integer.toString(receiverPort));

    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      TSStatus status =
          client.createPipe(
              new TCreatePipeReq("p1", sinkAttributes)
                  .setExtractorAttributes(sourceAttributes)
                  .setProcessorAttributes(processorAttributes));
      Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe("p1").getCode());

      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "insert into root.db.d1 (time, at1, at2)" + " values (1000, 1, 2), (3000, 3, 4)",
              "flush"),
          null);

      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "insert into root.db1.d1 (time, at1, at2)" + " values (1000, 1, 2), (3000, 3, 4)",
              "flush"),
          null);

      TestUtils.executeNonQueries(
          senderEnv,
          Arrays.asList(
              "insert into root.db.d1 (time, at1)" + " values (5000, 1), (16000, 3)",
              "insert into root.db.d1 (time, at1, at2)" + " values (5001, 1, 2), (6001, 3, 4)",
              "flush"),
          null);

      TestUtils.assertDataEventuallyOnEnv(
          receiverEnv,
          "select count(at1) from root.db.d1 where time >= 2000 and time <= 10000",
          new HashMap<String, String>() {
            {
              put("count(root.db.d1.at1)", "4");
            }
          });
    }
  }

  @Test
  public void testConcurrentSendingAndCompaction() throws Exception {
    final String pipeName = "compaction_correctness";
    final String device = "root.compaction_correctness.d1";
    final String query = "select s1 from " + device;
    final String header = "Time," + device + ".s1,";
    final Set<String> expectedRows = new HashSet<>();
    final DataNodeWrapper receiver = receiverEnv.getDataNodeWrapper(0);
    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement();
        final SyncConfigNodeIServiceClient client =
            (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      statement.execute("create timeseries " + device + ".s1 with datatype=INT64,encoding=RLE");
      statement.execute(
          "create timeseries " + device + ".payload with datatype=TEXT,encoding=PLAIN");
      final long blockerTime = 0;
      final long sourceTimeBase = TimeUnit.DAYS.toMillis(7);
      final byte[] payload = new byte[65536];
      final Random random = new Random(0);
      random.nextBytes(payload);
      statement.execute(
          "insert into "
              + device
              + "(time,s1,payload) values ("
              + blockerTime
              + ",1536,'"
              + Base64.getEncoder().encodeToString(payload)
              + "')");
      statement.execute("flush");
      expectedRows.add(blockerTime + ",1536,");

      final Map<String, String> sinkAttributes = new HashMap<>();
      sinkAttributes.put("sink", "iotdb-thrift-sync-sink");
      sinkAttributes.put("sink.ip", receiver.getIp());
      sinkAttributes.put("sink.port", Integer.toString(receiver.getPort()));
      sinkAttributes.put("sink.enable-compaction", "true");
      sinkAttributes.put("sink.parallel.tasks", "1");
      // Keep a synchronous send in flight while the remaining historical files are compacted.
      sinkAttributes.put("sink.rate-limit-bytes-per-second", "16384");
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          client
              .createPipe(
                  new TCreatePipeReq(pipeName, sinkAttributes)
                      .setExtractorAttributes(
                          Map.of(
                              "source.path", "root.compaction_correctness.**",
                              "source.inclusion", "data.insert",
                              "source.realtime.mode", "batch")))
              .getCode());
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), client.startPipe(pipeName).getCode());

      try {
        // Wait for the blocker TsFile to enter the sink before creating the compaction sources.
        await()
            .alias("The blocker TsFile queued for " + pipeName)
            .pollInterval(100, TimeUnit.MILLISECONDS)
            .atMost(60, TimeUnit.SECONDS)
            .until(
                () ->
                    getPipeMetricSum(senderEnv, pipeName, Metric.UNTRANSFERRED_TSFILE_COUNT) >= 1);

        final int sourceFileCount = 24;
        for (int file = 0; file < sourceFileCount; file++) {
          final StringBuilder insert =
              new StringBuilder("insert into " + device + "(time,s1) values ");
          for (int point = 0; point < 64; point++) {
            final int value = file * 64 + point;
            if (point > 0) {
              insert.append(',');
            }
            final long time = sourceTimeBase + value;
            insert.append('(').append(time).append(',').append(value).append(')');
            expectedRows.add(time + "," + value + ",");
          }
          statement.execute(insert.toString());
          statement.execute("flush");
        }

        await()
            .alias("All compaction source TsFiles queued for " + pipeName)
            .pollInterval(1, TimeUnit.SECONDS)
            .atMost(60, TimeUnit.SECONDS)
            .until(
                () ->
                    getPipeMetricSum(senderEnv, pipeName, Metric.UNTRANSFERRED_TSFILE_COUNT)
                        >= sourceFileCount + 1);

        statement.execute("set configuration 'enable_seq_space_compaction'='true'");
        final Pattern replacementMessage =
            Pattern.compile(
                Pattern.quote(DataNodePipeMessages.REGION_REPLACED_TSFILEINSERTIONEVENTS_WITH)
                    .replace("{}", "\\E.*\\Q"));
        await()
            .alias("A real queued compaction replacement for " + pipeName)
            .atMost(60, TimeUnit.SECONDS)
            .until(() -> hasCompactionReplacement(pipeName, replacementMessage));

        TestUtils.assertDataEventuallyOnEnv(
            receiverEnv,
            query + " where time = " + blockerTime,
            header,
            Collections.singleton(blockerTime + ",1536,"));

        try {
          PipeTestUtils.awaitDataPipeCompletion(senderEnv, pipeName);
        } catch (final Exception e) {
          throw new AssertionError(
              "Pipe completion did not settle: " + getPipeMetricSummary(senderEnv, pipeName), e);
        }
        TestUtils.assertDataEventuallyOnEnv(senderEnv, query, header, expectedRows);
        TestUtils.assertDataEventuallyOnEnv(receiverEnv, query, header, expectedRows);

        // A later overwrite must also arrive and commit after the compacted backlog is drained.
        statement.execute("insert into " + device + "(time,s1) values (0,-1),(1536,1536)");
        statement.execute("flush");
        expectedRows.remove("0,1536,");
        expectedRows.add("0,-1,");
        expectedRows.add("1536,1536,");
        PipeTestUtils.awaitDataPipeCompletion(senderEnv, pipeName);
        TestUtils.assertDataEventuallyOnEnv(senderEnv, query, header, expectedRows);
        TestUtils.assertDataEventuallyOnEnv(receiverEnv, query, header, expectedRows);
      } finally {
        statement.execute("set configuration 'enable_seq_space_compaction'='false'");
      }
    }
  }

  private int getPipeMetricSum(final BaseEnv env, final String pipeName, final Metric metric)
      throws Exception {
    int valueSum = 0;
    final ObjectName metricPattern =
        new ObjectName("org.apache.iotdb.metrics:name=" + metric + ",*");
    for (final DataNodeWrapper node : env.getDataNodeWrapperList()) {
      final JMXServiceURL url =
          new JMXServiceURL(
              "service:jmx:rmi:///jndi/rmi://"
                  + UrlUtils.formatTEndPointIpv4AndIpv6Url(node.getIp(), node.getJmxPort())
                  + "/jmxrmi");
      try (final JMXConnector connector = JMXConnectorFactory.connect(url)) {
        for (final ObjectName name :
            connector.getMBeanServerConnection().queryNames(metricPattern, null)) {
          if (!"IoTDBAutoGauge".equals(name.getKeyProperty("type"))
              || (!isMetricTagValue(pipeName, name.getKeyProperty("tag.pipe"))
                  && !isMetricTagValue(pipeName, name.getKeyProperty("tag.name")))) {
            continue;
          }
          final Object value = connector.getMBeanServerConnection().getAttribute(name, "Value");
          if (value instanceof Number number) {
            valueSum += number.intValue();
          }
        }
      }
    }
    return valueSum;
  }

  private static boolean isMetricTagValue(final String expectedValue, final String actualValue) {
    return actualValue != null
        && expectedValue.equals(
            actualValue.startsWith("\"") ? ObjectName.unquote(actualValue) : actualValue);
  }

  private String getPipeMetricSummary(final BaseEnv env, final String pipeName) {
    try {
      return String.format(
          "remainingEventCount=%d, untransferredTsFileCount=%d, commitQueueSize=%d",
          getPipeMetricSum(env, pipeName, Metric.PIPE_DATANODE_REMAINING_EVENT_COUNT),
          getPipeMetricSum(env, pipeName, Metric.UNTRANSFERRED_TSFILE_COUNT),
          getPipeMetricSum(env, pipeName, Metric.PIPE_EVENT_COMMIT_QUEUE_SIZE));
    } catch (final Exception e) {
      return "pipe metrics unavailable: " + e.getMessage();
    }
  }

  private boolean hasCompactionReplacement(final String pipeName, final Pattern replacementMessage)
      throws Exception {
    for (final DataNodeWrapper node : senderEnv.getDataNodeWrapperList()) {
      try (final Stream<Path> logs = Files.walk(Path.of(node.getLogDirPath()))) {
        for (final Path log :
            logs.filter(Files::isRegularFile)
                .filter(path -> path.toString().endsWith(".log"))
                .collect(Collectors.toList())) {
          try (final Stream<String> lines = Files.lines(log)) {
            if (lines.anyMatch(
                line -> line.contains(pipeName) && replacementMessage.matcher(line).find())) {
              return true;
            }
          }
        }
      }
    }
    return false;
  }

  private void assertTimeseriesCountOnReceiver(BaseEnv receiverEnv, int count) {
    TestUtils.assertDataEventuallyOnEnv(
        receiverEnv,
        "count timeseries root.**",
        "count(timeseries),",
        Collections.singleton(count + ","));
  }

  private void assertPipeCount(int count) throws Exception {
    try (final SyncConfigNodeIServiceClient client =
        (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
      final List<TShowPipeInfo> showPipeResult =
          client.showPipe(new TShowPipeReq().setUserName(SessionConfig.DEFAULT_USER)).pipeInfoList;
      showPipeResult.removeIf(i -> i.getId().startsWith("__consensus"));
      Assert.assertEquals(count, showPipeResult.size());
      // for (TShowPipeInfo showPipeInfo : showPipeResult) {
      //   System.out.println(showPipeInfo);
      // }
    }
  }
}
