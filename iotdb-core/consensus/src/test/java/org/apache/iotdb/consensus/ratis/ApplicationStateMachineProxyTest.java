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

package org.apache.iotdb.consensus.ratis;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.request.IConsensusRequest;
import org.apache.iotdb.consensus.common.request.ByteBufferConsensusRequest;
import org.apache.iotdb.consensus.ratis.utils.Utils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.proto.RaftProtos;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ApplicationStateMachineProxyTest {

  @Test
  public void testFollowerRetriesThrownStorageFailureWhileManualBeforeNextEntry() throws Exception {
    assertStorageFailureWaitsForRecovery(FailureMode.THROW);
  }

  @Test
  public void testFollowerRetriesDiskFullStatusBeforeApplyingNextEntry() throws Exception {
    assertStorageFailureWaitsForRecovery(FailureMode.DISK_FULL_STATUS);
  }

  @Test
  public void testFollowerRetriesWriteProcessErrorBeforeApplyingNextEntry() throws Exception {
    assertStorageFailureWaitsForRecovery(FailureMode.WRITE_PROCESS_ERROR_STATUS);
  }

  @Test
  public void testFollowerAppliesCommittedEntryInManualReadOnly() throws Exception {
    CommonConfig config = CommonDescriptor.getInstance().getConfig();
    NodeStatus previousStatus = config.getNodeStatus();
    String previousReason = config.getStatusReason();
    boolean previousStopping = config.isStopping();
    TestUtils.IntegerCounter stateMachine = new TestUtils.IntegerCounter();
    ApplicationStateMachineProxy proxy = newProxy(stateMachine);
    try {
      config.setStopping(false);
      config.setNodeStatusWithReason(NodeStatus.ReadOnly, NodeStatus.MANUAL);

      Message response = proxy.applyTransaction(transaction(1)).get(5, TimeUnit.SECONDS);
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), responseStatusCode(response));
      Assert.assertEquals(1, readCounter(stateMachine));
    } finally {
      proxy.close();
      config.setNodeStatusWithReason(previousStatus, previousReason);
      config.setStopping(previousStopping);
    }
  }

  private void assertStorageFailureWaitsForRecovery(FailureMode failureMode) throws Exception {
    CommonConfig config = CommonDescriptor.getInstance().getConfig();
    NodeStatus previousStatus = config.getNodeStatus();
    String previousReason = config.getStatusReason();
    boolean previousStopping = config.isStopping();
    RecoveringStateMachine stateMachine = new RecoveringStateMachine(config, failureMode);
    TestApplicationStateMachineProxy proxy = new TestApplicationStateMachineProxy(stateMachine);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      config.setStopping(false);
      config.setNodeStatus(NodeStatus.Running);
      if (failureMode != FailureMode.DISK_FULL_STATUS) {
        config.setNodeStatusWithReason(NodeStatus.ReadOnly, NodeStatus.MANUAL);
      }
      Future<Message> firstApply =
          executor.submit(() -> proxy.applyTransaction(transaction(1)).get());

      Assert.assertTrue(stateMachine.failedFirstAttempt.await(5, TimeUnit.SECONDS));
      Assert.assertTrue(Utils.stallApply(TConsensusGroupType.DataRegion, true));
      if (failureMode != FailureMode.DISK_FULL_STATUS) {
        Assert.assertEquals(NodeStatus.MANUAL, config.getStatusReason());
      }
      Assert.assertTrue(proxy.retryWaitEntered.await(5, TimeUnit.SECONDS));
      Assert.assertFalse("The failed log entry must remain pending", firstApply.isDone());
      Future<Message> secondApply =
          executor.submit(() -> proxy.applyTransaction(transaction(2)).get());
      Assert.assertFalse(
          "A later log entry must not overtake the failed entry", secondApply.isDone());
      Assert.assertEquals(1, stateMachine.writeAttempts.get());

      config.setNodeStatus(NodeStatus.Running);
      proxy.allowRetry.countDown();
      Message firstResponse = firstApply.get(5, TimeUnit.SECONDS);
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), responseStatusCode(firstResponse));
      Message secondResponse = secondApply.get(5, TimeUnit.SECONDS);
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(), responseStatusCode(secondResponse));
      Assert.assertEquals(2, readCounter(stateMachine));
      Assert.assertEquals(3, stateMachine.writeAttempts.get());
    } finally {
      proxy.allowRetry.countDown();
      executor.shutdownNow();
      proxy.close();
      config.setNodeStatusWithReason(previousStatus, previousReason);
      config.setStopping(previousStopping);
    }
  }

  private static ApplicationStateMachineProxy newProxy(TestUtils.IntegerCounter stateMachine) {
    return new ApplicationStateMachineProxy(
        stateMachine, Utils.fromConsensusGroupIdToRaftGroupId(new DataRegionId(1)));
  }

  private static TransactionContext transaction(long index) {
    ByteBufferConsensusRequest request = TestUtils.TestRequest.incrRequest();
    RaftProtos.LogEntryProto logEntry =
        RaftProtos.LogEntryProto.newBuilder()
            .setTerm(1)
            .setIndex(index)
            .setStateMachineLogEntry(
                RaftProtos.StateMachineLogEntryProto.newBuilder()
                    .setLogData(ByteString.copyFrom(request.serializeToByteBuffer())))
            .build();
    TransactionContext transaction = mock(TransactionContext.class);
    when(transaction.getLogEntry()).thenReturn(logEntry);
    return transaction;
  }

  private static int readCounter(TestUtils.IntegerCounter stateMachine) {
    TestUtils.TestDataSet dataSet =
        (TestUtils.TestDataSet) stateMachine.read(TestUtils.TestRequest.getRequest());
    return dataSet.getNumber();
  }

  private static int responseStatusCode(Message message) {
    return ((TSStatus) ((ResponseMessage) message).getContentHolder()).getCode();
  }

  private enum FailureMode {
    THROW,
    DISK_FULL_STATUS,
    WRITE_PROCESS_ERROR_STATUS
  }

  private static class RecoveringStateMachine extends TestUtils.IntegerCounter {
    private final CommonConfig config;
    private final FailureMode failureMode;
    private final CountDownLatch failedFirstAttempt = new CountDownLatch(1);
    private final AtomicInteger writeAttempts = new AtomicInteger();

    private RecoveringStateMachine(CommonConfig config, FailureMode failureMode) {
      this.config = config;
      this.failureMode = failureMode;
    }

    @Override
    public TSStatus write(IConsensusRequest request) {
      if (writeAttempts.incrementAndGet() == 1) {
        config.setNodeStatusWithReason(
            NodeStatus.ReadOnly,
            failureMode == FailureMode.DISK_FULL_STATUS
                ? NodeStatus.DISK_FULL
                : NodeStatus.UNRECOVERABLE_ERROR);
        failedFirstAttempt.countDown();
        if (failureMode == FailureMode.THROW) {
          throw new IllegalStateException("Injected storage failure");
        }
        if (failureMode == FailureMode.WRITE_PROCESS_ERROR_STATUS) {
          return new TSStatus(TSStatusCode.WRITE_PROCESS_ERROR.getStatusCode());
        }
        return new TSStatus(TSStatusCode.DISK_SPACE_INSUFFICIENT.getStatusCode());
      }
      return super.write(request);
    }
  }

  private static class TestApplicationStateMachineProxy extends ApplicationStateMachineProxy {
    private final CountDownLatch retryWaitEntered = new CountDownLatch(1);
    private final CountDownLatch allowRetry = new CountDownLatch(1);
    private final AtomicInteger waitCount = new AtomicInteger();

    private TestApplicationStateMachineProxy(TestUtils.IntegerCounter stateMachine) {
      super(stateMachine, Utils.fromConsensusGroupIdToRaftGroupId(new DataRegionId(1)));
    }

    @Override
    boolean waitUntilSystemAllowApply(boolean allowApplyWhileReadOnly) {
      if (waitCount.incrementAndGet() == 2) {
        retryWaitEntered.countDown();
        try {
          return allowRetry.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return false;
        }
      }
      return true;
    }
  }
}
