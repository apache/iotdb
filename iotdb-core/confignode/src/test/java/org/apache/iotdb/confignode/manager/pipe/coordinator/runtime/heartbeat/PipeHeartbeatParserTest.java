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

package org.apache.iotdb.confignode.manager.pipe.coordinator.runtime.heartbeat;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TPipeCompletedDataRegion;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.RecoverProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.SimpleProgressIndex;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeCriticalException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeSinkCriticalException;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStaticMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeStatus;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTemporaryMeta;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTemporaryMetaInCoordinator;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.confignode.consensus.request.write.pipe.task.CreatePipePlanV2;
import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.ProcedureManager;
import org.apache.iotdb.confignode.manager.node.NodeManager;
import org.apache.iotdb.confignode.manager.partition.PartitionManager;
import org.apache.iotdb.confignode.manager.pipe.coordinator.PipeManager;
import org.apache.iotdb.confignode.manager.pipe.coordinator.runtime.PipeRuntimeCoordinator;
import org.apache.iotdb.confignode.manager.pipe.coordinator.task.PipeTaskCoordinator;
import org.apache.iotdb.confignode.manager.subscription.SubscriptionCoordinator;
import org.apache.iotdb.confignode.manager.subscription.SubscriptionManager;
import org.apache.iotdb.confignode.persistence.pipe.PipeTaskInfo;
import org.apache.iotdb.confignode.persistence.subscription.SubscriptionInfo;
import org.apache.iotdb.confignode.procedure.impl.pipe.runtime.PipeHandleMetaChangeProcedure;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class PipeHeartbeatParserTest {

  private static final int DATA_NODE_ID = 1;

  private boolean originalSeparatedPipeHeartbeatEnabled;

  @Before
  public void setUp() {
    originalSeparatedPipeHeartbeatEnabled =
        CommonDescriptor.getInstance().getConfig().isSeperatedPipeHeartbeatEnabled();
  }

  @After
  public void tearDown() {
    CommonDescriptor.getInstance()
        .getConfig()
        .setSeperatedPipeHeartbeatEnabled(originalSeparatedPipeHeartbeatEnabled);
  }

  @Test
  public void testParseHeartbeatCountsOnlyDataNodesWhenSeparatedHeartbeatDisabled()
      throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final ParserTestContext context = createParserTestContext(2);
    setMetaChangeFlags(context.parser, true, false);

    context.parser.parseHeartbeat(1, emptyHeartbeat());
    verify(context.procedureManager, never()).pipeHandleMetaChange(anyBoolean(), anyBoolean());

    context.parser.parseHeartbeat(2, emptyHeartbeat());
    verify(context.procedureManager, times(1)).pipeHandleMetaChange(true, false);
  }

  @Test
  public void testParseHeartbeatCountsLocalConfigNodeWhenSeparatedHeartbeatEnabled()
      throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(true);

    final ParserTestContext context = createParserTestContext(2);
    setMetaChangeFlags(context.parser, true, false);

    context.parser.parseHeartbeat(1, emptyHeartbeat());
    context.parser.parseHeartbeat(2, emptyHeartbeat());
    verify(context.procedureManager, never()).pipeHandleMetaChange(anyBoolean(), anyBoolean());

    context.parser.parseHeartbeat(3, emptyHeartbeat());
    verify(context.procedureManager, times(1)).pipeHandleMetaChange(true, false);
  }

  @Test
  public void testParseHeartbeatQueuesRoundEndWithoutPendingMetaChange() {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final ParserTestContext context = createParserTestContext(2);
    final List<Runnable> pendingProcedures = new ArrayList<>();
    Mockito.doAnswer(
            invocation -> {
              pendingProcedures.add(invocation.getArgument(0));
              return CompletableFuture.completedFuture(null);
            })
        .when(context.procedureSubmitter)
        .submit(any(Runnable.class));

    context.parser.parseHeartbeat(1, emptyHeartbeat());
    Assert.assertTrue(pendingProcedures.isEmpty());

    context.parser.parseHeartbeat(2, emptyHeartbeat());
    Assert.assertEquals(1, pendingProcedures.size());
    pendingProcedures.get(0).run();

    verify(context.procedureManager, never()).pipeHandleMetaChange(anyBoolean(), anyBoolean());
  }

  @Test
  public void testParseHeartbeatDoesNotDropRoundEndWhenPreviousMetaChangeIsPending()
      throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final PipeMeta pipeMeta = createHistoryOnlyPipeMeta(1);
    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(pipeMeta.getStaticMeta(), pipeMeta.getRuntimeMeta()));

    final ParserTestContext context = createParserTestContext(2, pipeTaskInfo);
    final List<Runnable> pendingProcedures = new ArrayList<>();
    Mockito.doAnswer(
            invocation -> {
              pendingProcedures.add(invocation.getArgument(0));
              return CompletableFuture.completedFuture(null);
            })
        .when(context.procedureSubmitter)
        .submit(any(Runnable.class));

    context.parser.parseHeartbeat(
        1, createPipeHeartbeatWithCompletedRegions(pipeMeta, false, Collections.singletonList(1)));
    context.parser.parseHeartbeat(2, emptyHeartbeat());

    Assert.assertEquals(2, pendingProcedures.size());
    pendingProcedures.forEach(Runnable::run);

    Assert.assertNull(pipeTaskInfo.getPipeMetaByPipeName("test_pipe"));
    verify(context.procedureManager, times(1)).pipeHandleMetaChange(true, true);
  }

  @Test
  public void testParseHeartbeatKeepsPendingFlagsWhenProcedureSubmissionFails() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final ParserTestContext context = createParserTestContext(2);
    when(context.procedureManager.pipeHandleMetaChange(anyBoolean(), anyBoolean()))
        .thenReturn(false, true);
    setMetaChangeFlags(context.parser, true, false);

    context.parser.parseHeartbeat(1, emptyHeartbeat());
    verify(context.procedureManager, never()).pipeHandleMetaChange(anyBoolean(), anyBoolean());

    context.parser.parseHeartbeat(2, emptyHeartbeat());
    verify(context.procedureManager, times(1)).pipeHandleMetaChange(true, false);

    context.parser.parseHeartbeat(3, emptyHeartbeat());
    verify(context.procedureManager, times(1)).pipeHandleMetaChange(true, false);

    context.parser.parseHeartbeat(4, emptyHeartbeat());
    verify(context.procedureManager, times(2)).pipeHandleMetaChange(true, false);
  }

  @Test
  public void testShutdownHeartbeatPersistsProgressAlreadyReportedByOrdinaryHeartbeat()
      throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final PipeMeta coordinatorPipeMeta = createPipeMeta();
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(
            coordinatorPipeMeta.getStaticMeta(), coordinatorPipeMeta.getRuntimeMeta()));
    final PipeMeta agentPipeMeta = createPipeMeta();
    agentPipeMeta
        .getRuntimeMeta()
        .getConsensusGroupId2TaskMetaMap()
        .get(DATA_NODE_ID)
        .updateProgressIndex(createRecoverProgressIndex(10, 11));
    final PipeHeartbeat heartbeat = createPipeHeartbeat(agentPipeMeta, false);
    final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
    final PipeHandleMetaChangeProcedure procedure = new PipeHandleMetaChangeProcedure(true, false);
    when(context.procedureManager.submitPipeHandleMetaChange(true, false)).thenReturn(procedure);
    when(context.procedureManager.waitForPipeHandleMetaChange(eq(procedure), anyLong()))
        .thenReturn(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));

    context.parser.parseHeartbeat(DATA_NODE_ID, heartbeat);
    verify(context.procedureManager).pipeHandleMetaChange(true, false);

    final TSStatus status = context.parser.parseShutdownHeartbeat(DATA_NODE_ID, () -> heartbeat);

    assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
    verify(context.pipeTaskCoordinator).tryLockImmediately();
    verify(context.procedureManager).submitPipeHandleMetaChange(true, false);
    verify(context.procedureManager).waitForPipeHandleMetaChange(eq(procedure), anyLong());
  }

  @Test
  public void testShutdownHeartbeatReturnsDeserializationFailure() {
    final ParserTestContext context = createParserTestContext(1);

    final TSStatus status =
        context.parser.parseShutdownHeartbeat(
            DATA_NODE_ID,
            () ->
                new PipeHeartbeat(
                    Collections.singletonList(ByteBuffer.allocate(0)), null, null, null, null));

    assertEquals(TSStatusCode.PIPE_ERROR.getStatusCode(), status.getCode());
    assertEquals(BufferUnderflowException.class.getName(), status.getMessage());
    verify(context.procedureManager, never())
        .submitPipeHandleMetaChange(anyBoolean(), anyBoolean());
  }

  @Test
  public void testContendedShutdownHeartbeatYieldsToOrdinaryHeartbeat() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);
    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
    setMetaChangeFlags(context.parser, true, false);
    final PipeHeartbeat heartbeat = createPipeHeartbeat(createPipeMeta(), false);
    final AtomicBoolean decoded = new AtomicBoolean();
    final PipeHandleMetaChangeProcedure procedure = new PipeHandleMetaChangeProcedure(true, false);
    when(context.procedureManager.submitPipeHandleMetaChange(true, false)).thenReturn(procedure);
    when(context.procedureManager.waitForPipeHandleMetaChange(eq(procedure), anyLong()))
        .thenReturn(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    when(context.pipeTaskCoordinator.tryLockImmediately())
        .thenAnswer(
            invocation -> {
              context.parser.parseHeartbeat(2, emptyHeartbeat());
              return null;
            })
        .thenReturn(new AtomicReference<>(pipeTaskInfo));

    final ExecutorService submitter = Executors.newSingleThreadExecutor();
    try {
      useProcedureSubmitter(context, submitter);
      final TSStatus status =
          context.parser.parseShutdownHeartbeat(
              DATA_NODE_ID,
              () -> {
                Assert.assertFalse(decoded.getAndSet(true));
                return heartbeat;
              });

      assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
      final InOrder order = Mockito.inOrder(context.pipeTaskCoordinator, context.procedureManager);
      order.verify(context.pipeTaskCoordinator).tryLockImmediately();
      order.verify(context.pipeTaskCoordinator).tryLock();
      order.verify(context.procedureManager).pipeHandleMetaChange(true, false);
      order.verify(context.pipeTaskCoordinator).unlock();
      order.verify(context.pipeTaskCoordinator).tryLockImmediately();
      order.verify(context.procedureManager).submitPipeHandleMetaChange(true, false);
      order.verify(context.pipeTaskCoordinator).unlock();
      order.verify(context.procedureManager).waitForPipeHandleMetaChange(eq(procedure), anyLong());
      verify(context.pipeTaskCoordinator, never()).lock();
      verify(context.pipeTaskCoordinator, times(2)).unlock();
      verify(context.procedureManager).submitPipeHandleMetaChange(true, false);
    } finally {
      submitter.shutdownNow();
    }
  }

  @Test
  public void testShutdownHeartbeatWaitsOnRpcThread() throws Exception {
    final ParserTestContext context = createParserTestContext(1);
    setMetaChangeFlags(context.parser, true, false);
    final PipeHandleMetaChangeProcedure procedure = new PipeHandleMetaChangeProcedure(true, false);
    final Thread rpcThread = Thread.currentThread();
    final TSStatus writeFailure = new TSStatus(TSStatusCode.PIPE_ERROR.getStatusCode());
    final ExecutorService submitter = Executors.newSingleThreadExecutor();
    try {
      useProcedureSubmitter(context, submitter);
      when(context.procedureManager.submitPipeHandleMetaChange(true, false))
          .thenAnswer(
              invocation -> {
                Assert.assertNotSame(rpcThread, Thread.currentThread());
                return procedure;
              });
      when(context.procedureManager.waitForPipeHandleMetaChange(eq(procedure), anyLong()))
          .thenAnswer(
              invocation -> {
                Assert.assertSame(rpcThread, Thread.currentThread());
                return writeFailure;
              });

      final TSStatus status =
          context.parser.parseShutdownHeartbeat(DATA_NODE_ID, this::emptyHeartbeat);

      Assert.assertSame(writeFailure, status);
    } finally {
      submitter.shutdownNow();
    }
  }

  @Test
  public void testShutdownHeartbeatContinuesAfterRpcTimeout() throws Exception {
    final ParserTestContext context = createParserTestContext(1);
    setMetaChangeFlags(context.parser, true, false);
    final List<Runnable> queuedHeartbeats = new ArrayList<>();
    final PipeHandleMetaChangeProcedure procedure = new PipeHandleMetaChangeProcedure(true, false);
    Mockito.doAnswer(
            invocation -> {
              queuedHeartbeats.add(invocation.getArgument(0));
              return null;
            })
        .when(context.procedureSubmitter)
        .execute(any(Runnable.class));
    when(context.procedureManager.submitPipeHandleMetaChange(true, false)).thenReturn(procedure);

    final TSStatus status =
        context.parser.parseShutdownHeartbeat(DATA_NODE_ID, this::emptyHeartbeat);

    assertEquals(TSStatusCode.INTERNAL_REQUEST_TIME_OUT.getStatusCode(), status.getCode());
    assertEquals(1, queuedHeartbeats.size());
    queuedHeartbeats.get(0).run();
    verify(context.pipeTaskCoordinator).tryLockImmediately();
    verify(context.pipeTaskCoordinator).unlock();
    verify(context.procedureManager).submitPipeHandleMetaChange(true, false);
    verify(context.procedureManager, never()).waitForPipeHandleMetaChange(any(), anyLong());
  }

  @Test
  public void testShutdownHeartbeatCompletesAfterMaxLockAttempts() throws Exception {
    final ParserTestContext context = createParserTestContext(1);
    final CompletableFuture<PipeHandleMetaChangeProcedure> submission = new CompletableFuture<>();
    final Method processHeartbeat =
        PipeHeartbeatParser.class.getDeclaredMethod(
            "processHeartbeat",
            int.class,
            PipeHeartbeat.class,
            boolean.class,
            CompletableFuture.class,
            int.class);
    processHeartbeat.setAccessible(true);
    when(context.pipeTaskCoordinator.tryLockImmediately()).thenReturn(null);

    processHeartbeat.invoke(context.parser, DATA_NODE_ID, emptyHeartbeat(), true, submission, 40);

    Assert.assertTrue(submission.isCompletedExceptionally());
    try {
      submission.get();
      Assert.fail();
    } catch (ExecutionException e) {
      Assert.assertTrue(e.getCause() instanceof TimeoutException);
    }
    verify(context.pipeTaskCoordinator).tryLockImmediately();
    verify(context.procedureSubmitter, never()).execute(any(Runnable.class));
  }

  @Test
  public void testParseHeartbeatSkipsConsensusWriteWhenCoordinatorProgressCoversAgent()
      throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final PipeMeta coordinatorPipeMeta = createPipeMeta();
    final RecoverProgressIndex coordinatorProgressIndex = createRecoverProgressIndex(10, 10);
    coordinatorPipeMeta
        .getRuntimeMeta()
        .getConsensusGroupId2TaskMetaMap()
        .get(DATA_NODE_ID)
        .updateProgressIndex(coordinatorProgressIndex);
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(
            coordinatorPipeMeta.getStaticMeta(), coordinatorPipeMeta.getRuntimeMeta()));

    final PipeMeta agentPipeMeta = createPipeMeta();
    agentPipeMeta
        .getRuntimeMeta()
        .getConsensusGroupId2TaskMetaMap()
        .get(DATA_NODE_ID)
        .updateProgressIndex(createRecoverProgressIndex(10, 5));

    final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
    context.parser.parseHeartbeat(DATA_NODE_ID, createPipeHeartbeat(agentPipeMeta, false));

    assertEquals(
        coordinatorProgressIndex,
        pipeTaskInfo
            .getPipeMetaByPipeName("test_pipe")
            .getRuntimeMeta()
            .getConsensusGroupId2TaskMetaMap()
            .get(DATA_NODE_ID)
            .getProgressIndex());
    verify(context.procedureManager, never()).pipeHandleMetaChange(anyBoolean(), anyBoolean());
  }

  @Test
  public void testParseHeartbeatWritesConsensusWhenAgentProgressAdvancesCoordinator()
      throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final PipeMeta coordinatorPipeMeta = createPipeMeta();
    coordinatorPipeMeta
        .getRuntimeMeta()
        .getConsensusGroupId2TaskMetaMap()
        .get(DATA_NODE_ID)
        .updateProgressIndex(createRecoverProgressIndex(10, 10));
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(
            coordinatorPipeMeta.getStaticMeta(), coordinatorPipeMeta.getRuntimeMeta()));

    final PipeMeta agentPipeMeta = createPipeMeta();
    final RecoverProgressIndex agentProgressIndex = createRecoverProgressIndex(10, 11);
    agentPipeMeta
        .getRuntimeMeta()
        .getConsensusGroupId2TaskMetaMap()
        .get(DATA_NODE_ID)
        .updateProgressIndex(agentProgressIndex);

    final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
    context.parser.parseHeartbeat(DATA_NODE_ID, createPipeHeartbeat(agentPipeMeta, false));

    assertEquals(
        agentProgressIndex,
        pipeTaskInfo
            .getPipeMetaByPipeName("test_pipe")
            .getRuntimeMeta()
            .getConsensusGroupId2TaskMetaMap()
            .get(DATA_NODE_ID)
            .getProgressIndex());
    verify(context.procedureManager, times(1)).pipeHandleMetaChange(true, false);
  }

  @Test
  public void testParseHeartbeatIgnoresExceptionsBeforeClearTime() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final String pipeName = "staleExceptionPipe";
    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    createPipe(pipeTaskInfo, pipeName, PipeStatus.RUNNING);

    final PipeMeta pipeMeta = pipeTaskInfo.getPipeMetaByPipeName(pipeName);
    final PipeRuntimeMeta runtimeMeta = pipeMeta.getRuntimeMeta();
    final PipeTaskMeta coordinatorTaskMeta =
        runtimeMeta.getConsensusGroupId2TaskMetaMap().get(DATA_NODE_ID);
    coordinatorTaskMeta.trackExceptionMessage(
        new PipeRuntimeCriticalException("stale failure", 100L));

    pipeTaskInfo.clearExceptionsAndSetIsStoppedByRuntimeExceptionToFalse(pipeName, 200L);

    final PipeTaskMeta agentTaskMeta =
        new PipeTaskMeta(MinimumProgressIndex.INSTANCE, DATA_NODE_ID);
    agentTaskMeta.trackExceptionMessage(new PipeRuntimeCriticalException("stale failure", 100L));
    final ConcurrentMap<Integer, PipeTaskMeta> agentPipeTasks = new ConcurrentHashMap<>();
    agentPipeTasks.put(DATA_NODE_ID, agentTaskMeta);
    final PipeHeartbeat heartbeat =
        new PipeHeartbeat(
            Collections.singletonList(
                new PipeMeta(pipeMeta.getStaticMeta(), new PipeRuntimeMeta(agentPipeTasks))
                    .serialize()),
            Collections.singletonList(false),
            Collections.singletonList(0L),
            Collections.singletonList(0D),
            null);

    final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
    context.parser.parseHeartbeat(DATA_NODE_ID, heartbeat);

    Assert.assertFalse(coordinatorTaskMeta.hasExceptionMessages());
    Assert.assertEquals(PipeStatus.RUNNING, runtimeMeta.getStatus().get());
    verify(context.procedureManager, times(1)).pipeHandleMetaChange(false, true);
  }

  @Test
  public void testParseHeartbeatTracksExceptionsAfterClearTime() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final String pipeName = "freshExceptionPipe";
    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    createPipe(pipeTaskInfo, pipeName, PipeStatus.RUNNING);

    final PipeMeta pipeMeta = pipeTaskInfo.getPipeMetaByPipeName(pipeName);
    final PipeRuntimeMeta runtimeMeta = pipeMeta.getRuntimeMeta();
    final PipeTaskMeta coordinatorTaskMeta =
        runtimeMeta.getConsensusGroupId2TaskMetaMap().get(DATA_NODE_ID);
    pipeTaskInfo.clearExceptionsAndSetIsStoppedByRuntimeExceptionToFalse(pipeName, 200L);

    final PipeTaskMeta agentTaskMeta =
        new PipeTaskMeta(MinimumProgressIndex.INSTANCE, DATA_NODE_ID);
    agentTaskMeta.trackExceptionMessage(new PipeRuntimeCriticalException("fresh failure", 300L));
    final ConcurrentMap<Integer, PipeTaskMeta> agentPipeTasks = new ConcurrentHashMap<>();
    agentPipeTasks.put(DATA_NODE_ID, agentTaskMeta);
    final PipeHeartbeat heartbeat =
        new PipeHeartbeat(
            Collections.singletonList(
                new PipeMeta(pipeMeta.getStaticMeta(), new PipeRuntimeMeta(agentPipeTasks))
                    .serialize()),
            Collections.singletonList(false),
            Collections.singletonList(0L),
            Collections.singletonList(0D),
            null);

    final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
    context.parser.parseHeartbeat(DATA_NODE_ID, heartbeat);

    Assert.assertTrue(coordinatorTaskMeta.hasExceptionMessages());
    Assert.assertEquals(PipeStatus.STOPPED, runtimeMeta.getStatus().get());
    Assert.assertTrue(runtimeMeta.getIsStoppedByRuntimeException());
    verify(context.procedureManager, times(1)).pipeHandleMetaChange(true, false);
  }

  @Test
  public void testParseHeartbeatDoesNotPropagateSinkExceptionToOtherPipes() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final String failedPipeName = "failedPipe";
    final String unaffectedPipeName = "unaffectedPipe";
    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    createPipe(pipeTaskInfo, failedPipeName, PipeStatus.RUNNING);
    createPipe(pipeTaskInfo, unaffectedPipeName, PipeStatus.RUNNING);

    final PipeMeta failedPipeMeta = pipeTaskInfo.getPipeMetaByPipeName(failedPipeName);
    final PipeRuntimeMeta failedRuntimeMeta = failedPipeMeta.getRuntimeMeta();
    final PipeRuntimeMeta unaffectedRuntimeMeta =
        pipeTaskInfo.getPipeMetaByPipeName(unaffectedPipeName).getRuntimeMeta();

    final PipeTaskMeta agentTaskMeta =
        new PipeTaskMeta(MinimumProgressIndex.INSTANCE, DATA_NODE_ID);
    agentTaskMeta.trackExceptionMessage(new PipeRuntimeSinkCriticalException("sink failure", 300L));
    final ConcurrentMap<Integer, PipeTaskMeta> agentPipeTasks = new ConcurrentHashMap<>();
    agentPipeTasks.put(DATA_NODE_ID, agentTaskMeta);
    final PipeHeartbeat heartbeat =
        new PipeHeartbeat(
            Collections.singletonList(
                new PipeMeta(failedPipeMeta.getStaticMeta(), new PipeRuntimeMeta(agentPipeTasks))
                    .serialize()),
            Collections.singletonList(false),
            Collections.singletonList(0L),
            Collections.singletonList(0D),
            null);

    final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
    context.parser.parseHeartbeat(DATA_NODE_ID, heartbeat);

    Assert.assertEquals(PipeStatus.STOPPED, failedRuntimeMeta.getStatus().get());
    Assert.assertTrue(failedRuntimeMeta.getIsStoppedByRuntimeException());
    Assert.assertEquals(PipeStatus.RUNNING, unaffectedRuntimeMeta.getStatus().get());
    Assert.assertFalse(unaffectedRuntimeMeta.getIsStoppedByRuntimeException());
    Assert.assertTrue(unaffectedRuntimeMeta.getNodeId2PipeRuntimeExceptionMap().isEmpty());
    verify(context.procedureManager, times(1)).pipeHandleMetaChange(true, false);
  }

  @Test
  public void testParseHeartbeatDoesNotOverwritePreDeleteStatus() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final String pipeName = "preDeletePipe";
    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    createPipe(pipeTaskInfo, pipeName, PipeStatus.RUNNING);

    final PipeMeta pipeMeta = pipeTaskInfo.getPipeMetaByPipeName(pipeName);
    final PipeRuntimeMeta runtimeMeta = pipeMeta.getRuntimeMeta();
    runtimeMeta.getStatus().set(PipeStatus.PRE_DELETE);

    final PipeTaskMeta agentTaskMeta =
        new PipeTaskMeta(MinimumProgressIndex.INSTANCE, DATA_NODE_ID);
    agentTaskMeta.trackExceptionMessage(new PipeRuntimeCriticalException("fresh failure", 300L));
    final ConcurrentMap<Integer, PipeTaskMeta> agentPipeTasks = new ConcurrentHashMap<>();
    agentPipeTasks.put(DATA_NODE_ID, agentTaskMeta);
    final PipeHeartbeat heartbeat =
        new PipeHeartbeat(
            Collections.singletonList(
                new PipeMeta(pipeMeta.getStaticMeta(), new PipeRuntimeMeta(agentPipeTasks))
                    .serialize()),
            Collections.singletonList(false),
            Collections.singletonList(0L),
            Collections.singletonList(0D),
            null);

    final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
    context.parser.parseHeartbeat(DATA_NODE_ID, heartbeat);

    Assert.assertEquals(PipeStatus.PRE_DELETE, runtimeMeta.getStatus().get());
    Assert.assertFalse(
        runtimeMeta.getConsensusGroupId2TaskMetaMap().get(DATA_NODE_ID).hasExceptionMessages());
    verify(context.procedureManager, never()).pipeHandleMetaChange(anyBoolean(), anyBoolean());
  }

  @Test
  public void testParseHeartbeatRecordsPipeDegradedStatus() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final PipeMeta pipeMeta = createPipeMeta();
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(pipeMeta.getStaticMeta(), pipeMeta.getRuntimeMeta()));

    final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
    context.parser.parseHeartbeat(
        1,
        new PipeHeartbeat(
            Collections.singletonList(pipeMeta.serialize()),
            Collections.singletonList(false),
            Collections.singletonList(0L),
            Collections.singletonList(0d),
            Collections.singletonList(PipeTemporaryMeta.TS_FILE_EPOCH_DEGRADED_STATUS_TRUE)));

    assertEquals(Boolean.TRUE, getTemporaryMeta(pipeTaskInfo).getGlobalDegraded());
    verify(context.procedureManager, never()).pipeHandleMetaChange(anyBoolean(), anyBoolean());
  }

  @Test
  public void testParseHeartbeatAggregatesPipeDegradedStatusFromAllDataNodes() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final PipeMeta pipeMeta = createPipeMeta();
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(pipeMeta.getStaticMeta(), pipeMeta.getRuntimeMeta()));

    final ParserTestContext context = createParserTestContext(2, pipeTaskInfo);
    context.parser.parseHeartbeat(1, createPipeHeartbeat(pipeMeta, true));
    assertEquals(Boolean.TRUE, getTemporaryMeta(pipeTaskInfo).getGlobalDegraded());

    context.parser.parseHeartbeat(2, createPipeHeartbeat(pipeMeta, false));
    assertEquals(Boolean.TRUE, getTemporaryMeta(pipeTaskInfo).getGlobalDegraded());

    context.parser.parseHeartbeat(1, createPipeHeartbeat(pipeMeta, false));
    assertEquals(Boolean.FALSE, getTemporaryMeta(pipeTaskInfo).getGlobalDegraded());
    verify(context.procedureManager, never()).pipeHandleMetaChange(anyBoolean(), anyBoolean());
  }

  @Test
  public void testParseHeartbeatTreatsMissingPipeDegradedStatusAsUnknown() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final PipeMeta pipeMeta = createPipeMeta();
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(pipeMeta.getStaticMeta(), pipeMeta.getRuntimeMeta()));

    final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
    context.parser.parseHeartbeat(
        1,
        new PipeHeartbeat(
            Collections.singletonList(pipeMeta.serialize()),
            Collections.singletonList(false),
            Collections.singletonList(0L),
            Collections.singletonList(0d),
            null));

    assertNull(getTemporaryMeta(pipeTaskInfo).getGlobalDegraded());
    verify(context.procedureManager, never()).pipeHandleMetaChange(anyBoolean(), anyBoolean());
  }

  @Test
  public void testParseHeartbeatAggregatesRecentFailuresFromAllDataNodes() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final PipeMeta pipeMeta = createPipeMeta();
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(pipeMeta.getStaticMeta(), pipeMeta.getRuntimeMeta()));

    final ParserTestContext context = createParserTestContext(2, pipeTaskInfo);
    final Map<String, Long> firstNodeFailures = new HashMap<>();
    firstNodeFailures.put("network_timeout", 10L);
    final Map<String, Long> secondNodeFailures = new HashMap<>();
    secondNodeFailures.put("network_timeout", 2L);
    secondNodeFailures.put("memory_timeout", 15L);

    context.parser.parseHeartbeat(1, createPipeHeartbeat(pipeMeta, false, firstNodeFailures));
    context.parser.parseHeartbeat(2, createPipeHeartbeat(pipeMeta, false, secondNodeFailures));

    Assert.assertEquals(
        Long.valueOf(12),
        getTemporaryMeta(pipeTaskInfo).getGlobalRecentFailures().get("network_timeout"));
    Assert.assertEquals(
        Long.valueOf(15),
        getTemporaryMeta(pipeTaskInfo).getGlobalRecentFailures().get("memory_timeout"));
    verify(context.procedureManager, never()).pipeHandleMetaChange(anyBoolean(), anyBoolean());
  }

  @Test
  public void testPipeHeartbeatTreatsNullRecentFailureMapAsEmpty() throws Exception {
    final PipeMeta pipeMeta = createPipeMeta();
    final PipeHeartbeat heartbeat =
        new PipeHeartbeat(
            Collections.singletonList(pipeMeta.serialize()),
            Collections.singletonList(false),
            Collections.singletonList(0L),
            Collections.singletonList(0d),
            Collections.singletonList(PipeTemporaryMeta.TS_FILE_EPOCH_DEGRADED_STATUS_UNKNOWN),
            Collections.singletonList(null));

    Assert.assertTrue(heartbeat.getRecentFailures(pipeMeta.getStaticMeta()).isEmpty());
  }

  @Test
  public void testParseHeartbeatDoesNotCompleteWhenRequiredDataRegionMissing() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final PipeMeta pipeMeta = createHistoryOnlyPipeMeta(1);
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(pipeMeta.getStaticMeta(), pipeMeta.getRuntimeMeta()));

    final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
    context.parser.parseHeartbeat(
        1,
        new PipeHeartbeat(
            Collections.singletonList(pipeMeta.serialize()),
            Collections.singletonList(true),
            Collections.singletonList(0L),
            Collections.singletonList(0d),
            null,
            null,
            Collections.singletonList(
                new TPipeCompletedDataRegion(
                    pipeMeta.getStaticMeta().getPipeName(),
                    pipeMeta.getStaticMeta().getCreationTime(),
                    Collections.emptyList()))));

    Assert.assertTrue(getTemporaryMeta(pipeTaskInfo).getCompletedDataRegionIds().isEmpty());
    Assert.assertNotNull(pipeTaskInfo.getPipeMetaByPipeName("test_pipe"));
    verify(context.procedureManager, never()).pipeHandleMetaChange(anyBoolean(), anyBoolean());
  }

  @Test
  public void testParseHeartbeatCompletesHistoryOnlyPipeWithoutRequiredDataRegion()
      throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put("source.realtime.enable", Boolean.FALSE.toString());
    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final PipeMeta pipeMeta = createPipeMeta(sourceAttributes);
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(pipeMeta.getStaticMeta(), pipeMeta.getRuntimeMeta()));

    final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
    context.parser.parseHeartbeat(
        1, createPipeHeartbeatWithCompletedRegions(pipeMeta, false, Collections.emptyList()));

    Assert.assertNull(pipeTaskInfo.getPipeMetaByPipeName("test_pipe"));
    verify(context.procedureManager, times(1)).pipeHandleMetaChange(true, true);
  }

  @Test
  public void testParseHeartbeatKeepsHistoryOnlyPipeWithoutDataRegionReport() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put("source.realtime.enable", Boolean.FALSE.toString());
    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final PipeMeta pipeMeta = createPipeMeta(sourceAttributes);
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(pipeMeta.getStaticMeta(), pipeMeta.getRuntimeMeta()));

    final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
    context.parser.parseHeartbeat(1, createPipeHeartbeat(pipeMeta, false));

    Assert.assertNotNull(pipeTaskInfo.getPipeMetaByPipeName("test_pipe"));
    verify(context.procedureManager, never()).pipeHandleMetaChange(anyBoolean(), anyBoolean());
  }

  @Test
  public void testParseHeartbeatKeepsRealtimePipeWithoutRequiredDataRegion() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final PipeMeta pipeMeta = createPipeMeta(Collections.emptyMap());
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(pipeMeta.getStaticMeta(), pipeMeta.getRuntimeMeta()));

    final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
    context.parser.parseHeartbeat(
        1, createPipeHeartbeatWithCompletedRegions(pipeMeta, false, Collections.emptyList()));

    Assert.assertNotNull(pipeTaskInfo.getPipeMetaByPipeName("test_pipe"));
    verify(context.procedureManager, never()).pipeHandleMetaChange(anyBoolean(), anyBoolean());
  }

  @Test
  public void testParseHeartbeatDoesNotTrustDataNodeBooleanForCompletion() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final PipeMeta pipeMeta = createHistoryOnlyPipeMeta(1);
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(pipeMeta.getStaticMeta(), pipeMeta.getRuntimeMeta()));

    final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
    // The DataNode's boolean is false, but the required DataRegion is reported complete. The
    // coordinator should still complete the pipe because it no longer trusts the boolean.
    context.parser.parseHeartbeat(
        1, createPipeHeartbeatWithCompletedRegions(pipeMeta, false, Collections.singletonList(1)));

    Assert.assertNull(pipeTaskInfo.getPipeMetaByPipeName("test_pipe"));
  }

  @Test
  public void testParseHeartbeatCompletesOnlyAfterAllRequiredDataRegionsReported()
      throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final PipeMeta pipeMeta = createHistoryOnlyPipeMeta(1, 2);
    pipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().get(2).setLeaderNodeId(2);
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(pipeMeta.getStaticMeta(), pipeMeta.getRuntimeMeta()));

    final ParserTestContext context = createParserTestContext(2, pipeTaskInfo);

    context.parser.parseHeartbeat(
        1, createPipeHeartbeatWithCompletedRegions(pipeMeta, true, Collections.singletonList(1)));
    Assert.assertNotNull(pipeTaskInfo.getPipeMetaByPipeName("test_pipe"));

    context.parser.parseHeartbeat(
        2, createPipeHeartbeatWithCompletedRegions(pipeMeta, true, Collections.singletonList(2)));
    Assert.assertNull(pipeTaskInfo.getPipeMetaByPipeName("test_pipe"));
    // After CN decides the pipe is complete, the next heartbeat round pushes the updated meta so
    // DataNodes will drop their local pipe tasks.
    verify(context.procedureManager, times(1)).pipeHandleMetaChange(true, true);
  }

  @Test
  public void testParseHeartbeatKeepsCompletedDataRegionAfterLeaderChange() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
    final PipeMeta pipeMeta = createHistoryOnlyPipeMeta(1, 2);
    pipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().get(2).setLeaderNodeId(2);
    pipeTaskInfo.createPipe(
        new CreatePipePlanV2(pipeMeta.getStaticMeta(), pipeMeta.getRuntimeMeta()));

    final ParserTestContext context = createParserTestContext(2, pipeTaskInfo);

    // The old leader of region 1 reports it complete before the leader changes.
    context.parser.parseHeartbeat(
        1, createPipeHeartbeatWithCompletedRegions(pipeMeta, true, Collections.singletonList(1)));
    Assert.assertNotNull(pipeTaskInfo.getPipeMetaByPipeName("test_pipe"));

    // Region 1's leader moves to node 2, which only reports region 2. Region 1's completion is
    // still valid because its historical data was already transferred by the old leader.
    pipeMeta.getRuntimeMeta().getConsensusGroupId2TaskMetaMap().get(1).setLeaderNodeId(2);
    context.parser.parseHeartbeat(
        2, createPipeHeartbeatWithCompletedRegions(pipeMeta, true, Collections.singletonList(2)));

    Assert.assertNull(pipeTaskInfo.getPipeMetaByPipeName("test_pipe"));
  }

  @Test
  public void testParseHeartbeatRetainsCompletedSnapshotSubscriptionPipe() throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    for (final boolean retainProgress : new boolean[] {false, true}) {
      final String topicName = "snapshot_topic_" + retainProgress;
      final String groupId = "snapshot_group_" + retainProgress;
      final Map<String, String> sourceAttributes = new HashMap<>();
      sourceAttributes.put("source.mode", "snapshot");
      sourceAttributes.put("source.realtime.enable", Boolean.FALSE.toString());
      final Map<String, String> sinkAttributes = new HashMap<>();
      sinkAttributes.put(PipeSinkConstant.SINK_TOPIC_KEY, topicName);
      sinkAttributes.put(PipeSinkConstant.SINK_CONSUMER_GROUP_KEY, groupId);
      final PipeMeta pipeMeta =
          new PipeMeta(
              new PipeStaticMeta(
                  PipeStaticMeta.generateSubscriptionPipeName(topicName, groupId),
                  1L,
                  sourceAttributes,
                  Collections.emptyMap(),
                  sinkAttributes),
              new PipeRuntimeMeta(
                  new ConcurrentHashMap<>(
                      Collections.singletonMap(
                          1, new PipeTaskMeta(MinimumProgressIndex.INSTANCE, DATA_NODE_ID)))));
      final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
      pipeTaskInfo.createPipe(
          new CreatePipePlanV2(pipeMeta.getStaticMeta(), pipeMeta.getRuntimeMeta()));
      final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
      when(context.subscriptionInfo.shouldRetainSubscriptionPipe(groupId, topicName, false))
          .thenReturn(retainProgress);

      context.parser.parseHeartbeat(
          1,
          createPipeHeartbeatWithCompletedRegions(pipeMeta, false, Collections.singletonList(1)));

      if (retainProgress) {
        Assert.assertNotNull(
            pipeTaskInfo.getPipeMetaByPipeName(pipeMeta.getStaticMeta().getPipeName()));
        verify(context.procedureManager, never()).pipeHandleMetaChange(anyBoolean(), anyBoolean());
      } else {
        Assert.assertNull(
            pipeTaskInfo.getPipeMetaByPipeName(pipeMeta.getStaticMeta().getPipeName()));
        verify(context.procedureManager).pipeHandleMetaChange(true, true);
      }
    }
  }

  @Test
  public void testParseHeartbeatCompletesRetainedSnapshotSubscriptionPipeWithoutDataRegions()
      throws Exception {
    CommonDescriptor.getInstance().getConfig().setSeperatedPipeHeartbeatEnabled(false);

    for (final boolean tableModel : new boolean[] {false, true}) {
      final String topicName = "snapshot_topic_without_data_regions";
      final String groupId = "snapshot_group_without_data_regions";
      final Map<String, String> sourceAttributes = new HashMap<>();
      sourceAttributes.put(SystemConstant.SQL_DIALECT_KEY, tableModel ? "table" : "tree");
      sourceAttributes.put("source.mode", "snapshot");
      sourceAttributes.put("source.realtime.enable", Boolean.FALSE.toString());
      final Map<String, String> sinkAttributes = new HashMap<>();
      sinkAttributes.put(PipeSinkConstant.SINK_TOPIC_KEY, topicName);
      sinkAttributes.put(PipeSinkConstant.SINK_CONSUMER_GROUP_KEY, groupId);
      final PipeMeta pipeMeta =
          new PipeMeta(
              new PipeStaticMeta(
                  PipeStaticMeta.generateSubscriptionPipeName(topicName, groupId),
                  1L,
                  sourceAttributes,
                  Collections.emptyMap(),
                  sinkAttributes),
              new PipeRuntimeMeta());
      final PipeTaskInfo pipeTaskInfo = new PipeTaskInfo();
      pipeTaskInfo.createPipe(
          new CreatePipePlanV2(pipeMeta.getStaticMeta(), pipeMeta.getRuntimeMeta()));
      final ParserTestContext context = createParserTestContext(1, pipeTaskInfo);
      when(context.subscriptionInfo.shouldRetainSubscriptionPipe(groupId, topicName, tableModel))
          .thenReturn(true);

      // Legacy heartbeats do not establish that a DataNode has received the empty snapshot.
      context.parser.parseHeartbeat(1, createPipeHeartbeat(pipeMeta, false));
      Assert.assertFalse(
          sourceAttributes.containsKey(SystemConstant.SUBSCRIPTION_EMPTY_SNAPSHOT_COMPLETED_KEY));
      verify(context.procedureManager, never()).pipeHandleMetaChange(anyBoolean(), anyBoolean());

      context.parser.parseHeartbeat(
          1, createPipeHeartbeatWithCompletedRegions(pipeMeta, false, Collections.emptyList()));

      final PipeMeta completedPipe =
          pipeTaskInfo.getPipeMetaByPipeName(pipeMeta.getStaticMeta().getPipeName(), tableModel);
      Assert.assertNotNull(completedPipe);
      Assert.assertTrue(
          completedPipe
              .getStaticMeta()
              .getSourceParameters()
              .getBooleanOrDefault(
                  SystemConstant.SUBSCRIPTION_EMPTY_SNAPSHOT_COMPLETED_KEY, false));
      final PipeMeta recovered = PipeMeta.deserialize4Coordinator(completedPipe.serialize());
      Assert.assertEquals(completedPipe.getStaticMeta(), recovered.getStaticMeta());
      verify(context.procedureManager).pipeHandleMetaChange(true, true);

      // Region creation after completion must neither reopen the snapshot nor prevent cleanup.
      for (final PipeMeta meta : new PipeMeta[] {completedPipe, recovered}) {
        meta.getRuntimeMeta()
            .getConsensusGroupId2TaskMetaMap()
            .put(7, new PipeTaskMeta(MinimumProgressIndex.INSTANCE, DATA_NODE_ID));
      }
      // Completion is durable and idempotent; a later metadata sync must keep the same snapshot.
      context.parser.parseHeartbeat(
          1, createPipeHeartbeatWithCompletedRegions(recovered, false, Collections.emptyList()));
      Assert.assertSame(
          completedPipe,
          pipeTaskInfo.getPipeMetaByPipeName(pipeMeta.getStaticMeta().getPipeName(), tableModel));
      verify(context.procedureManager, times(1)).pipeHandleMetaChange(true, true);

      // Turning retention off still releases the completed Pipe.
      when(context.subscriptionInfo.shouldRetainSubscriptionPipe(groupId, topicName, tableModel))
          .thenReturn(false);
      context.parser.parseHeartbeat(
          1, createPipeHeartbeatWithCompletedRegions(recovered, false, Collections.emptyList()));
      Assert.assertNull(
          pipeTaskInfo.getPipeMetaByPipeName(pipeMeta.getStaticMeta().getPipeName(), tableModel));
      verify(context.procedureManager, times(2)).pipeHandleMetaChange(true, true);
    }
  }

  private void useProcedureSubmitter(
      final ParserTestContext context, final ExecutorService submitter) {
    Mockito.doAnswer(
            invocation -> {
              submitter.execute(invocation.getArgument(0));
              return null;
            })
        .when(context.procedureSubmitter)
        .execute(any(Runnable.class));
    Mockito.doAnswer(invocation -> submitter.submit(invocation.<Runnable>getArgument(0)))
        .when(context.procedureSubmitter)
        .submit(any(Runnable.class));
  }

  private ParserTestContext createParserTestContext(final int registeredDataNodeCount) {
    return createParserTestContext(registeredDataNodeCount, new PipeTaskInfo());
  }

  private ParserTestContext createParserTestContext(
      final int registeredDataNodeCount, final PipeTaskInfo pipeTaskInfo) {
    final ConfigManager configManager = Mockito.mock(ConfigManager.class);
    final NodeManager nodeManager = Mockito.mock(NodeManager.class);
    final ProcedureManager procedureManager = Mockito.mock(ProcedureManager.class);
    final PipeManager pipeManager = Mockito.mock(PipeManager.class);
    final PipeRuntimeCoordinator pipeRuntimeCoordinator =
        Mockito.mock(PipeRuntimeCoordinator.class);
    final PipeTaskCoordinator pipeTaskCoordinator = Mockito.mock(PipeTaskCoordinator.class);
    final PartitionManager partitionManager = Mockito.mock(PartitionManager.class);
    final ExecutorService procedureSubmitter = Mockito.mock(ExecutorService.class);
    final SubscriptionManager subscriptionManager = Mockito.mock(SubscriptionManager.class);
    final SubscriptionCoordinator subscriptionCoordinator =
        Mockito.mock(SubscriptionCoordinator.class);
    final SubscriptionInfo subscriptionInfo = Mockito.mock(SubscriptionInfo.class);

    when(configManager.getNodeManager()).thenReturn(nodeManager);
    when(configManager.getProcedureManager()).thenReturn(procedureManager);
    when(configManager.getPipeManager()).thenReturn(pipeManager);
    when(configManager.getSubscriptionManager()).thenReturn(subscriptionManager);
    when(nodeManager.getRegisteredDataNodeCount()).thenReturn(registeredDataNodeCount);
    when(pipeManager.getPipeRuntimeCoordinator()).thenReturn(pipeRuntimeCoordinator);
    when(pipeManager.getPipeTaskCoordinator()).thenReturn(pipeTaskCoordinator);
    when(pipeRuntimeCoordinator.getProcedureSubmitter()).thenReturn(procedureSubmitter);
    when(configManager.getPartitionManager()).thenReturn(partitionManager);
    when(subscriptionManager.getSubscriptionCoordinator()).thenReturn(subscriptionCoordinator);
    when(subscriptionCoordinator.getSubscriptionInfo()).thenReturn(subscriptionInfo);
    when(subscriptionInfo.shouldRetainSubscriptionPipe(any(), any(), anyBoolean()))
        .thenReturn(false);
    when(partitionManager.isRegionGroupExists(any(TConsensusGroupId.class))).thenReturn(true);
    when(pipeTaskCoordinator.tryLock()).thenReturn(new AtomicReference<>(pipeTaskInfo));
    when(pipeTaskCoordinator.tryLockImmediately()).thenReturn(new AtomicReference<>(pipeTaskInfo));
    when(procedureManager.pipeHandleMetaChange(anyBoolean(), anyBoolean())).thenReturn(true);
    Mockito.doAnswer(
            invocation -> {
              ((Runnable) invocation.getArgument(0)).run();
              return CompletableFuture.completedFuture(null);
            })
        .when(procedureSubmitter)
        .submit(any(Runnable.class));
    Mockito.doAnswer(
            invocation -> {
              ((Runnable) invocation.getArgument(0)).run();
              return null;
            })
        .when(procedureSubmitter)
        .execute(any(Runnable.class));

    return new ParserTestContext(
        new PipeHeartbeatParser(configManager),
        procedureManager,
        subscriptionInfo,
        procedureSubmitter,
        pipeTaskCoordinator);
  }

  private void createPipe(
      final PipeTaskInfo pipeTaskInfo, final String pipeName, final PipeStatus initialStatus) {
    final Map<String, String> extractorAttributes = new HashMap<>();
    extractorAttributes.put("extractor", "iotdb-source");
    final Map<String, String> processorAttributes = new HashMap<>();
    processorAttributes.put("processor", "do-nothing-processor");
    final Map<String, String> connectorAttributes = new HashMap<>();
    connectorAttributes.put("connector", "iotdb-thrift-sink");

    final PipeTaskMeta pipeTaskMeta = new PipeTaskMeta(MinimumProgressIndex.INSTANCE, DATA_NODE_ID);
    final ConcurrentMap<Integer, PipeTaskMeta> pipeTasks = new ConcurrentHashMap<>();
    pipeTasks.put(DATA_NODE_ID, pipeTaskMeta);
    final PipeStaticMeta pipeStaticMeta =
        new PipeStaticMeta(
            pipeName,
            System.currentTimeMillis(),
            extractorAttributes,
            processorAttributes,
            connectorAttributes);
    final PipeRuntimeMeta pipeRuntimeMeta = new PipeRuntimeMeta(pipeTasks);
    pipeTaskInfo.createPipe(new CreatePipePlanV2(pipeStaticMeta, pipeRuntimeMeta));

    if (PipeStatus.RUNNING.equals(initialStatus)) {
      pipeTaskInfo
          .getPipeMetaByPipeName(pipeName)
          .getRuntimeMeta()
          .getStatus()
          .set(PipeStatus.RUNNING);
    }
  }

  private PipeHeartbeat createPipeHeartbeat(final PipeMeta pipeMeta, final boolean isDegraded)
      throws Exception {
    return createPipeHeartbeat(pipeMeta, isDegraded, Collections.emptyMap());
  }

  private PipeHeartbeat createPipeHeartbeat(
      final PipeMeta pipeMeta, final boolean isDegraded, final Map<String, Long> recentFailures)
      throws Exception {
    return new PipeHeartbeat(
        Collections.singletonList(pipeMeta.serialize()),
        Collections.singletonList(false),
        Collections.singletonList(0L),
        Collections.singletonList(0d),
        Collections.singletonList(PipeTemporaryMeta.encodeTsFileEpochDegradedStatus(isDegraded)),
        Collections.singletonList(recentFailures));
  }

  private PipeTemporaryMetaInCoordinator getTemporaryMeta(final PipeTaskInfo pipeTaskInfo) {
    return (PipeTemporaryMetaInCoordinator)
        pipeTaskInfo.getPipeMetaByPipeName("test_pipe").getTemporaryMeta();
  }

  private void setMetaChangeFlags(
      final PipeHeartbeatParser parser,
      final boolean needWriteConsensusOnConfigNodes,
      final boolean needPushPipeMetaToDataNodes)
      throws Exception {
    setAtomicBooleanField(
        parser, "needWriteConsensusOnConfigNodes", needWriteConsensusOnConfigNodes);
    setAtomicBooleanField(parser, "needPushPipeMetaToDataNodes", needPushPipeMetaToDataNodes);
  }

  private void setAtomicBooleanField(
      final PipeHeartbeatParser parser, final String fieldName, final boolean value)
      throws Exception {
    final Field field = PipeHeartbeatParser.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    ((AtomicBoolean) field.get(parser)).set(value);
  }

  private PipeMeta createPipeMeta() {
    return createPipeMeta(1);
  }

  private PipeMeta createPipeMeta(final int... regionIds) {
    return createPipeMeta(Collections.emptyMap(), regionIds);
  }

  private PipeMeta createHistoryOnlyPipeMeta(final int... regionIds) {
    final Map<String, String> sourceAttributes = new HashMap<>();
    sourceAttributes.put("source.realtime.enable", Boolean.FALSE.toString());
    return createPipeMeta(sourceAttributes, regionIds);
  }

  private RecoverProgressIndex createRecoverProgressIndex(
      final long firstDataNodeIndex, final long secondDataNodeIndex) {
    final Map<Integer, SimpleProgressIndex> dataNodeId2LocalIndex = new HashMap<>();
    dataNodeId2LocalIndex.put(1, new SimpleProgressIndex(0, firstDataNodeIndex));
    dataNodeId2LocalIndex.put(2, new SimpleProgressIndex(0, secondDataNodeIndex));
    return new RecoverProgressIndex(dataNodeId2LocalIndex);
  }

  private PipeMeta createPipeMeta(
      final Map<String, String> sourceAttributes, final int... regionIds) {
    final PipeRuntimeMeta pipeRuntimeMeta = new PipeRuntimeMeta();
    for (final int regionId : regionIds) {
      pipeRuntimeMeta
          .getConsensusGroupId2TaskMetaMap()
          .put(regionId, new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1));
    }
    return new PipeMeta(
        new PipeStaticMeta("test_pipe", 1L, sourceAttributes, new HashMap<>(), new HashMap<>()),
        pipeRuntimeMeta);
  }

  private PipeHeartbeat createPipeHeartbeatWithCompletedRegions(
      final PipeMeta pipeMeta, final boolean isCompleted, final List<Integer> completedRegionIds)
      throws Exception {
    return new PipeHeartbeat(
        Collections.singletonList(pipeMeta.serialize()),
        Collections.singletonList(isCompleted),
        Collections.singletonList(0L),
        Collections.singletonList(0d),
        null,
        null,
        Collections.singletonList(
            new TPipeCompletedDataRegion(
                pipeMeta.getStaticMeta().getPipeName(),
                pipeMeta.getStaticMeta().getCreationTime(),
                completedRegionIds)));
  }

  private PipeHeartbeat emptyHeartbeat() {
    return new PipeHeartbeat(Collections.emptyList(), null, null, null, null);
  }

  private static class ParserTestContext {
    private final PipeHeartbeatParser parser;
    private final ProcedureManager procedureManager;
    private final SubscriptionInfo subscriptionInfo;
    private final ExecutorService procedureSubmitter;
    private final PipeTaskCoordinator pipeTaskCoordinator;

    private ParserTestContext(
        final PipeHeartbeatParser parser,
        final ProcedureManager procedureManager,
        final SubscriptionInfo subscriptionInfo,
        final ExecutorService procedureSubmitter,
        final PipeTaskCoordinator pipeTaskCoordinator) {
      this.parser = parser;
      this.procedureManager = procedureManager;
      this.subscriptionInfo = subscriptionInfo;
      this.procedureSubmitter = procedureSubmitter;
      this.pipeTaskCoordinator = pipeTaskCoordinator;
    }
  }
}
