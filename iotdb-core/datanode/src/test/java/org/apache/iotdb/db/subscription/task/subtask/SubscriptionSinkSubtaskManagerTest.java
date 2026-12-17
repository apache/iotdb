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

package org.apache.iotdb.db.subscription.task.subtask;

import org.apache.iotdb.db.pipe.agent.task.stage.PipeTaskSinkStage;
import org.apache.iotdb.db.pipe.agent.task.subtask.sink.PipeSinkSubtaskLifeCycle;
import org.apache.iotdb.db.subscription.task.stage.SubscriptionTaskSinkStage;

import org.junit.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public class SubscriptionSinkSubtaskManagerTest {

  @Test
  @SuppressWarnings("unchecked")
  public void testSubscriptionSinkStageAwaitsItsRegisteredSubtask() throws Exception {
    final SubscriptionSinkSubtaskManager manager = SubscriptionSinkSubtaskManager.instance();
    final Field lifecycleMapField =
        SubscriptionSinkSubtaskManager.class.getDeclaredField(
            "attributeSortedString2SubtaskLifeCycleMap");
    lifecycleMapField.setAccessible(true);
    final Map<String, PipeSinkSubtaskLifeCycle> lifecycles =
        (Map<String, PipeSinkSubtaskLifeCycle>) lifecycleMapField.get(manager);
    final String subtaskId = "subscription-await-test-" + UUID.randomUUID();
    final long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
    final PipeSinkSubtaskLifeCycle lifeCycle = Mockito.mock(PipeSinkSubtaskLifeCycle.class);
    final SubscriptionTaskSinkStage stage =
        Mockito.mock(SubscriptionTaskSinkStage.class, Mockito.CALLS_REAL_METHODS);
    final Field sinkSubtaskIdField = PipeTaskSinkStage.class.getDeclaredField("sinkSubtaskId");
    sinkSubtaskIdField.setAccessible(true);
    sinkSubtaskIdField.set(stage, subtaskId);
    synchronized (manager) {
      lifecycles.put(subtaskId, lifeCycle);
    }

    try {
      stage.awaitFirstExecutionUntil(deadlineNanos);
      Mockito.verify(lifeCycle).awaitFirstExecutionUntil(deadlineNanos);
    } finally {
      synchronized (manager) {
        lifecycles.remove(subtaskId);
      }
    }
  }
}
