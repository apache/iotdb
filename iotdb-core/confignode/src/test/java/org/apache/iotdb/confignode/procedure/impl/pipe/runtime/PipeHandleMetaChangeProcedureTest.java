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

package org.apache.iotdb.confignode.procedure.impl.pipe.runtime;

import org.apache.iotdb.confignode.manager.ConfigManager;
import org.apache.iotdb.confignode.manager.pipe.coordinator.PipeManager;
import org.apache.iotdb.confignode.manager.pipe.coordinator.task.PipeTaskCoordinator;
import org.apache.iotdb.confignode.persistence.pipe.PipeTaskInfo;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;
import org.apache.iotdb.confignode.procedure.store.ProcedureFactory;

import org.apache.tsfile.utils.PublicBAOS;
import org.junit.Assert;
import org.junit.Test;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class PipeHandleMetaChangeProcedureTest {

  @Test
  public void serializeDeserializeTest() throws IOException {
    PublicBAOS byteArrayOutputStream = new PublicBAOS();
    DataOutputStream outputStream = new DataOutputStream(byteArrayOutputStream);

    PipeHandleMetaChangeProcedure proc = new PipeHandleMetaChangeProcedure(true, false);

    try {
      proc.serialize(outputStream);
      ByteBuffer buffer =
          ByteBuffer.wrap(byteArrayOutputStream.getBuf(), 0, byteArrayOutputStream.size());
      PipeHandleMetaChangeProcedure proc2 =
          (PipeHandleMetaChangeProcedure) ProcedureFactory.getInstance().create(buffer);

      assertEquals(proc, proc2);
    } catch (Exception e) {
      e.printStackTrace();
      fail();
    }
  }

  @Test
  public void acquireLockWaitsForPipeTaskCoordinatorLock() {
    final ConfigNodeProcedureEnv env = mock(ConfigNodeProcedureEnv.class);
    final ConfigManager configManager = mock(ConfigManager.class);
    final PipeManager pipeManager = mock(PipeManager.class);
    final PipeTaskCoordinator pipeTaskCoordinator = mock(PipeTaskCoordinator.class);
    final AtomicReference<PipeTaskInfo> pipeTaskInfo = new AtomicReference<>(new PipeTaskInfo());
    when(env.getConfigManager()).thenReturn(configManager);
    when(configManager.getPipeManager()).thenReturn(pipeManager);
    when(pipeManager.getPipeTaskCoordinator()).thenReturn(pipeTaskCoordinator);
    when(pipeTaskCoordinator.lock()).thenReturn(pipeTaskInfo);

    final TestablePipeHandleMetaChangeProcedure procedure =
        new TestablePipeHandleMetaChangeProcedure();
    Assert.assertSame(pipeTaskInfo, procedure.acquirePipeTaskCoordinatorLock(env));

    verify(pipeTaskCoordinator).lock();
    verify(pipeTaskCoordinator, never()).tryLock();
  }

  private static class TestablePipeHandleMetaChangeProcedure extends PipeHandleMetaChangeProcedure {

    private AtomicReference<PipeTaskInfo> acquirePipeTaskCoordinatorLock(
        final ConfigNodeProcedureEnv env) {
      return super.acquireLockInternal(env);
    }
  }
}
