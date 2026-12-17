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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.pipe.it.dual.treemodel.auto.basic;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.client.sync.SyncConfigNodeIServiceClient;
import org.apache.iotdb.confignode.rpc.thrift.TCreatePipeReq;
import org.apache.iotdb.db.it.utils.TestUtils;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.MultiClusterIT2DualTreeAutoBasic;
import org.apache.iotdb.pipe.it.dual.treemodel.auto.AbstractPipeTreeModelSharedClusterIT;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Assert;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;

@RunWith(IoTDBTestRunner.class)
@Category({MultiClusterIT2DualTreeAutoBasic.class})
public class IoTDBPipeHistoricalTsFileCloseIT extends AbstractPipeTreeModelSharedClusterIT {

  private static final String PIPE_NAME = "historicalTsFileClose";
  private static final long TIME_PARTITION_INTERVAL_IN_MS = 1_000_000L;
  private static final int PRE_PIPE_INSERT_COUNT = 50;

  @Override
  protected void setupConfig() {
    super.setupConfig();
    senderEnv
        .getConfig()
        .getCommonConfig()
        .setTimestampPrecision("ms")
        .setPartitionInterval(TIME_PARTITION_INTERVAL_IN_MS)
        .setAutoCreateSchemaEnabled(true)
        .setEnableSeqSpaceCompaction(false)
        .setEnableUnseqSpaceCompaction(false)
        .setEnableCrossSpaceCompaction(false)
        .setPipeMemoryManagementEnabled(false)
        .setIsPipeEnableMemoryCheck(false)
        .setDnConnectionTimeoutMs(600000);
    receiverEnv
        .getConfig()
        .getCommonConfig()
        .setTimestampPrecision("ms")
        .setAutoCreateSchemaEnabled(true)
        .setPipeMemoryManagementEnabled(false)
        .setIsPipeEnableMemoryCheck(false)
        .setDnConnectionTimeoutMs(600000);
  }

  @Test
  public void testHistoricalPipeClosesTsFilesCreatedDuringWriting() throws Exception {
    final DataNodeWrapper receiverDataNode = receiverEnv.getDataNodeWrapper(0);
    final String receiverIp = receiverDataNode.getIp();
    final int receiverPort = receiverDataNode.getPort();

    try (final Connection connection = senderEnv.getConnection();
        final Statement statement = connection.createStatement()) {
      statement.execute("create database root.db");
    }

    final CountDownLatch initialWritesCompleted = new CountDownLatch(1);
    final CountDownLatch continueWriting = new CountDownLatch(1);
    final CountDownLatch stopWriting = new CountDownLatch(1);
    final CountDownLatch startPipeCallInvoked = new CountDownLatch(1);
    final CountDownLatch historicalExtractionStarted = new CountDownLatch(1);
    final CountDownLatch writeCompletedAfterStartPipe = new CountDownLatch(1);
    final CountDownLatch writeCompletedAfterExtractionStarted = new CountDownLatch(1);
    final AtomicInteger insertedRowCount = new AtomicInteger();
    final ExecutorService writerExecutor = Executors.newSingleThreadExecutor();
    final ExecutorService pipeStarterExecutor = Executors.newSingleThreadExecutor();
    final Future<?> writeFuture =
        writerExecutor.submit(
            () -> {
              try (final Connection connection = senderEnv.getConnection();
                  final Statement statement = connection.createStatement()) {
                for (int index = 0; index < PRE_PIPE_INSERT_COUNT; ++index) {
                  statement.execute(
                      "insert into root.db.d1 (time, s1) values ("
                          + timestampFor(index)
                          + ", "
                          + index
                          + ")");
                  insertedRowCount.incrementAndGet();
                }
                initialWritesCompleted.countDown();
                if (!continueWriting.await(1, TimeUnit.MINUTES)) {
                  throw new AssertionError("Timed out waiting to continue the writes");
                }
                while (stopWriting.getCount() > 0) {
                  final int index = insertedRowCount.get();
                  statement.execute(
                      "insert into root.db.d1 (time, s1) values ("
                          + timestampFor(index)
                          + ", "
                          + index
                          + ")");
                  insertedRowCount.incrementAndGet();
                  if (startPipeCallInvoked.getCount() == 0) {
                    writeCompletedAfterStartPipe.countDown();
                  }
                  if (historicalExtractionStarted.getCount() == 0) {
                    writeCompletedAfterExtractionStarted.countDown();
                  }
                  TimeUnit.MILLISECONDS.sleep(20);
                }
              } catch (final Exception e) {
                throw new RuntimeException(e);
              }
            });

    try {
      Assert.assertTrue(initialWritesCompleted.await(1, TimeUnit.MINUTES));

      final Map<String, String> sourceAttributes = new HashMap<>();
      sourceAttributes.put("source.inclusion", "data.insert");
      sourceAttributes.put("source.pattern", "root.db.d1");
      sourceAttributes.put("source.history.enable", "true");
      sourceAttributes.put("source.realtime.enable", "true");
      sourceAttributes.put("user", "root");

      final Map<String, String> sinkAttributes = new HashMap<>();
      sinkAttributes.put("sink", "iotdb-thrift-sink");
      sinkAttributes.put("sink.batch.enable", "false");
      sinkAttributes.put("sink.ip", receiverIp);
      sinkAttributes.put("sink.port", Integer.toString(receiverPort));

      try (final SyncConfigNodeIServiceClient client =
          (SyncConfigNodeIServiceClient) senderEnv.getLeaderConfigNodeConnection()) {
        final TSStatus createStatus =
            client.createPipe(
                new TCreatePipeReq(PIPE_NAME, sinkAttributes)
                    .setExtractorAttributes(sourceAttributes)
                    .setProcessorAttributes(Collections.emptyMap()));
        Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), createStatus.getCode());

        continueWriting.countDown();
        final Future<TSStatus> startPipeFuture =
            pipeStarterExecutor.submit(
                () -> {
                  startPipeCallInvoked.countDown();
                  return client.startPipe(PIPE_NAME);
                });
        Assert.assertTrue(writeCompletedAfterStartPipe.await(1, TimeUnit.MINUTES));
        await()
            .pollInSameThread()
            .pollDelay(0, TimeUnit.MILLISECONDS)
            .pollInterval(100, TimeUnit.MILLISECONDS)
            .atMost(1, TimeUnit.MINUTES)
            .until(this::hasHistoricalExtractionStarted);
        historicalExtractionStarted.countDown();
        Assert.assertTrue(writeCompletedAfterExtractionStarted.await(1, TimeUnit.MINUTES));
        Assert.assertEquals(
            TSStatusCode.SUCCESS_STATUS.getStatusCode(),
            startPipeFuture.get(1, TimeUnit.MINUTES).getCode());
      }

      stopWriting.countDown();
      writeFuture.get(2, TimeUnit.MINUTES);

      final Set<String> expectedRows = new HashSet<>();
      for (int index = 0; index < insertedRowCount.get(); ++index) {
        expectedRows.add(timestampFor(index) + "," + index + ".0,");
      }
      await()
          .pollInSameThread()
          .pollDelay(0, TimeUnit.MILLISECONDS)
          .pollInterval(1, TimeUnit.SECONDS)
          .atMost(2, TimeUnit.MINUTES)
          .untilAsserted(
              () -> {
                try (final Connection connection = receiverEnv.getConnection();
                    final Statement statement = connection.createStatement();
                    final ResultSet resultSet =
                        statement.executeQuery("select s1 from root.db.d1")) {
                  TestUtils.assertResultSetEqual(resultSet, "Time,root.db.d1.s1,", expectedRows);
                }
              });
    } finally {
      continueWriting.countDown();
      stopWriting.countDown();
      writerExecutor.shutdownNow();
      pipeStarterExecutor.shutdownNow();
      Assert.assertTrue(writerExecutor.awaitTermination(1, TimeUnit.MINUTES));
      Assert.assertTrue(pipeStarterExecutor.awaitTermination(1, TimeUnit.MINUTES));
    }
  }

  private static long timestampFor(final int index) {
    if (index < PRE_PIPE_INSERT_COUNT) {
      return index * TIME_PARTITION_INTERVAL_IN_MS + 1;
    }
    return PRE_PIPE_INSERT_COUNT * TIME_PARTITION_INTERVAL_IN_MS
        + index
        - PRE_PIPE_INSERT_COUNT
        + 1;
  }

  private boolean hasHistoricalExtractionStarted() throws Exception {
    for (final DataNodeWrapper dataNode : senderEnv.getDataNodeWrapperList()) {
      if (dataNode.logContains("Pipe " + PIPE_NAME + "@")
          && dataNode.logContains(
              "start to extract historical TsFile, original sequence file count ")) {
        return true;
      }
    }
    return false;
  }
}
