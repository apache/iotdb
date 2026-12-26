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

import org.apache.iotdb.commons.client.sync.SyncConfigNodeIServiceClient;
import org.apache.iotdb.commons.service.metric.enums.Metric;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipeReq;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.it.utils.TestUtils;
import org.apache.iotdb.it.env.cluster.config.MppCommonConfig;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.MultiClusterIT2DualTreeAutoBasic;
import org.apache.iotdb.itbase.env.BaseEnv;
import org.apache.iotdb.pipe.it.dual.PipeTestUtils;
import org.apache.iotdb.pipe.it.dual.treemodel.auto.AbstractPipeDualTreeModelAutoIT;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.rpc.UrlUtils;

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
import java.sql.Statement;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;

@RunWith(IoTDBTestRunner.class)
@Category({MultiClusterIT2DualTreeAutoBasic.class})
public class IoTDBPipeSourceCompactionIT extends AbstractPipeDualTreeModelAutoIT {

  @Override
  protected void setupConfig() {
    super.setupConfig();
    senderEnv
        .getConfig()
        .getDataNodeConfig()
        .setMetricReporterType(Collections.singletonList("JMX"))
        .setCompactionScheduleInterval(100);
    // Keep a backlog at the oldest end while one file is being sent. Compaction stays disabled
    // until the concurrent-compaction scenario enables it temporarily.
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
        // Disable sender compaction until this test enables sequence-space compaction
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
      final byte[] payload = new byte[1024 * 1024];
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
            .pollInterval(100, TimeUnit.MILLISECONDS)
            .atMost(90, TimeUnit.SECONDS)
            .until(
                () ->
                    getPipeMetricSum(senderEnv, pipeName, Metric.UNTRANSFERRED_TSFILE_COUNT)
                        >= sourceFileCount);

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
}
