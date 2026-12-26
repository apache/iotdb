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

package org.apache.iotdb.confignode.procedure.impl.pipe;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.confignode.i18n.ProcedureMessages;
import org.apache.iotdb.confignode.persistence.pipe.PipeTaskInfo;
import org.apache.iotdb.confignode.procedure.Procedure;
import org.apache.iotdb.confignode.procedure.impl.StateMachineProcedure;
import org.apache.iotdb.confignode.procedure.impl.pipe.task.AlterPipeProcedureV2;
import org.apache.iotdb.confignode.procedure.state.pipe.task.OperatePipeTaskState;
import org.apache.iotdb.confignode.rpc.thrift.TAlterPipeReq;
import org.apache.iotdb.mpp.rpc.thrift.TPushPipeMetaResp;
import org.apache.iotdb.mpp.rpc.thrift.TPushPipeMetaRespExceptionMessage;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

public class AbstractOperatePipeProcedureV2Test {

  @Test
  public void testParsePushPipeMetaExceptionForPipeIncludesUnscopedException() {
    final TPushPipeMetaRespExceptionMessage exceptionMessage =
        new TPushPipeMetaRespExceptionMessage(
            "", "failed to close schema listening queue", System.currentTimeMillis());
    final TPushPipeMetaResp response =
        new TPushPipeMetaResp()
            .setStatus(new TSStatus(TSStatusCode.PIPE_PUSH_META_ERROR.getStatusCode()))
            .setExceptionMessages(Collections.singletonList(exceptionMessage));

    final String message =
        AbstractOperatePipeProcedureV2.parsePushPipeMetaExceptionForPipe(
            "targetPipe", Map.of(1, response));

    Assert.assertTrue(message.contains("DataNodeId: 1"));
    Assert.assertTrue(message.contains("Message: failed to close schema listening queue"));
  }

  @Test
  public void testAlterIfExistsAfterConcurrentDropSucceedsSilently() throws Exception {
    final AbstractOperatePipeProcedureV2 procedure =
        new AlterPipeProcedureV2(
            new TAlterPipeReq().setPipeName("removed").setIfExistsCondition(true));
    procedure.pipeTaskInfo = new AtomicReference<>(new PipeTaskInfo());

    Assert.assertEquals(
        StateMachineProcedure.Flow.NO_MORE_STATE,
        procedure.executeFromState(null, OperatePipeTaskState.VALIDATE_TASK));
    Assert.assertFalse(procedure.isFailed());
    Assert.assertNull(procedure.getResult());
  }

  @Test
  public void testSkippedStartAndStopKeepTheirResult() throws Exception {
    for (final PipeTaskOperation operation :
        new PipeTaskOperation[] {PipeTaskOperation.START_PIPE, PipeTaskOperation.STOP_PIPE}) {
      final TestOperatePipeProcedure procedure = new TestOperatePipeProcedure();
      procedure.operation = operation;
      procedure.skipValidation = true;
      Assert.assertEquals(
          StateMachineProcedure.Flow.NO_MORE_STATE,
          procedure.executeFromState(null, OperatePipeTaskState.VALIDATE_TASK));
      Assert.assertEquals(
          ProcedureMessages
              .MESSAGE_TRY_TO_START_A_RUNNING_PIPE_OR_STOP_A_STOPPED_PIPE_DO_NOTHING_EB6A38D3,
          new String(procedure.getResult(), StandardCharsets.UTF_8));
    }
  }

  @Test
  public void testSuccessfulStateDoesNotYield() throws Exception {
    final TestOperatePipeProcedure procedure = new TestOperatePipeProcedure();

    Assert.assertEquals(
        StateMachineProcedure.Flow.HAS_MORE_STATE,
        procedure.executeFromState(null, OperatePipeTaskState.VALIDATE_TASK));

    Assert.assertFalse(procedure.isYieldAfterExecution(null));
    Assert.assertEquals(1, procedure.validateExecutionCount);
  }

  @Test
  public void testRetryStateYieldsAndResetsAfterNextExecution() throws Exception {
    final TestOperatePipeProcedure procedure = new TestOperatePipeProcedure();
    procedure.failValidation = true;

    Assert.assertEquals(
        StateMachineProcedure.Flow.HAS_MORE_STATE,
        procedure.executeFromState(null, OperatePipeTaskState.VALIDATE_TASK));

    Assert.assertTrue(procedure.isYieldAfterExecution(null));
    Assert.assertEquals(1, procedure.validateExecutionCount);

    procedure.failValidation = false;
    Assert.assertEquals(
        StateMachineProcedure.Flow.HAS_MORE_STATE,
        procedure.executeFromState(null, OperatePipeTaskState.VALIDATE_TASK));

    Assert.assertFalse(procedure.isYieldAfterExecution(null));
    Assert.assertEquals(2, procedure.validateExecutionCount);
  }

  @Test
  public void testRetryStateYieldsOnlyBeforeRetryThreshold() throws Exception {
    final TestOperatePipeProcedure procedure = new TestOperatePipeProcedure();

    final Procedure<?>[] validateSubProcedures = procedure.runOnce();
    Assert.assertEquals(1, validateSubProcedures.length);
    Assert.assertSame(procedure, validateSubProcedures[0]);
    Assert.assertFalse(procedure.isYieldAfterExecution(null));

    procedure.failCalculation = true;
    final Procedure<?>[] calculateSubProcedures = procedure.runOnce();
    Assert.assertEquals(1, calculateSubProcedures.length);
    Assert.assertSame(procedure, calculateSubProcedures[0]);
    Assert.assertTrue(procedure.isYieldAfterExecution(null));
    Assert.assertEquals(1, procedure.calculateExecutionCount);

    final Procedure<?>[] failedSubProcedures = procedure.runOnce();
    Assert.assertEquals(0, failedSubProcedures.length);
    Assert.assertTrue(procedure.hasException());
    Assert.assertFalse(procedure.isYieldAfterExecution(null));
    Assert.assertEquals(2, procedure.calculateExecutionCount);
  }

  @Test
  public void testTimeoutDiagnosticReportsCurrentStateAndRetryReason() throws Exception {
    final TestOperatePipeProcedure procedure = new TestOperatePipeProcedure();
    procedure.failValidation = true;

    procedure.executeFromState(null, OperatePipeTaskState.VALIDATE_TASK);

    final String diagnosticMessage = procedure.getTimeoutDiagnosticMessage();
    Assert.assertTrue(diagnosticMessage.contains("START_PIPE"));
    Assert.assertTrue(diagnosticMessage.contains("VALIDATE_TASK"));
    Assert.assertTrue(diagnosticMessage.contains("retry"));
  }

  @Test
  public void testTimeoutDiagnosticReportsDataNodeOperation() throws Exception {
    final TestOperatePipeProcedure procedure = new TestOperatePipeProcedure();
    procedure.setPendingDataNodeIdsForTest(Set.of(3, 1));

    procedure.executeFromState(null, OperatePipeTaskState.OPERATE_ON_DATA_NODES);

    final String diagnosticMessage = procedure.getTimeoutDiagnosticMessage();
    Assert.assertTrue(diagnosticMessage.contains("OPERATE_ON_DATA_NODES"));
    Assert.assertTrue(diagnosticMessage.contains("DataNodes [1, 3]"));
    Assert.assertTrue(diagnosticMessage.contains("SHOW CLUSTER"));
  }

  private static class TestOperatePipeProcedure extends AbstractOperatePipeProcedureV2 {

    private int validateExecutionCount;
    private int calculateExecutionCount;
    private PipeTaskOperation operation = PipeTaskOperation.START_PIPE;
    private boolean skipValidation;
    private boolean failValidation;
    private boolean failCalculation;

    private TestOperatePipeProcedure() {
      pipeTaskInfo = new AtomicReference<>(new PipeTaskInfo());
    }

    private Procedure<?>[] runOnce() throws InterruptedException {
      return execute(null);
    }

    private void setPendingDataNodeIdsForTest(final Set<Integer> pendingDataNodeIds) {
      setPendingDataNodeIds(pendingDataNodeIds);
    }

    @Override
    protected PipeTaskOperation getOperation() {
      return operation;
    }

    @Override
    public boolean executeFromValidateTask(
        final org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv env)
        throws PipeException {
      validateExecutionCount++;
      if (failValidation) {
        throw new PipeException("retry");
      }
      return !skipValidation;
    }

    @Override
    public void executeFromCalculateInfoForTask(
        final org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv env) {
      calculateExecutionCount++;
      if (failCalculation) {
        throw new RuntimeException("retry");
      }
    }

    @Override
    public void executeFromWriteConfigNodeConsensus(
        final org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv env) {
      // Do nothing
    }

    @Override
    public void executeFromOperateOnDataNodes(
        final org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv env) {
      // Do nothing
    }

    @Override
    public void rollbackFromValidateTask(
        final org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv env) {
      // Do nothing
    }

    @Override
    public void rollbackFromCalculateInfoForTask(
        final org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv env) {
      // Do nothing
    }

    @Override
    public void rollbackFromWriteConfigNodeConsensus(
        final org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv env) {
      // Do nothing
    }

    @Override
    public void rollbackFromOperateOnDataNodes(
        final org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv env)
        throws IOException {
      // Do nothing
    }
  }
}
