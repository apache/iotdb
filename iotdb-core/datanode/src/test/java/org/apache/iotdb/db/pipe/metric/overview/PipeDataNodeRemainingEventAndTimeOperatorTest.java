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

package org.apache.iotdb.db.pipe.metric.overview;

import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.enums.PipeRateAverage;
import org.apache.iotdb.db.pipe.event.common.schema.PipeSchemaRegionWritePlanEvent;
import org.apache.iotdb.db.pipe.source.dataregion.IoTDBDataRegionSource;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.DeleteDataNode;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class PipeDataNodeRemainingEventAndTimeOperatorTest {

  @Test
  public void testPendingHistoricalEventsAreIncludedInRemainingCount() {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        new PipeDataNodeRemainingEventAndTimeOperator("test_pipe", 1L);
    final IoTDBDataRegionSource source = mock(IoTDBDataRegionSource.class);
    when(source.getHistoricalEventCount()).thenReturn(2);

    operator.register(source);

    assertEquals(2, operator.getRemainingNonHeartbeatEvents());

    operator.increaseTsFileEventCount();
    assertEquals(3, operator.getRemainingNonHeartbeatEvents());

    operator.deregister(source);
    assertEquals(1, operator.getRemainingNonHeartbeatEvents());
  }

  @Test
  public void testDeletionEventRemainsCountedUntilReleased() {
    final String pipeName = "test_deletion_pipe_" + System.nanoTime();
    final long creationTime = 1L;
    final PipeSchemaRegionWritePlanEvent event =
        new PipeSchemaRegionWritePlanEvent(
            mock(DeleteDataNode.class), pipeName, creationTime, null, null, false);
    assertTrue(event.isDataRegionEvent());
    final PipeDataNodeSinglePipeMetrics metrics = PipeDataNodeSinglePipeMetrics.getInstance();
    final IoTDBDataRegionSource source = mock(IoTDBDataRegionSource.class);
    when(source.getPipeName()).thenReturn(pipeName);
    when(source.getCreationTime()).thenReturn(creationTime);

    metrics.register(source);
    try {
      assertTrue(event.increaseReferenceCount("test"));
      assertEquals(
          1L, metrics.getRemainingEventAndTime(pipeName, creationTime).getLeft().longValue());

      assertTrue(event.decreaseReferenceCount("test", false));
      assertEquals(
          0L, metrics.getRemainingEventAndTime(pipeName, creationTime).getLeft().longValue());
    } finally {
      metrics.deregister(pipeName + "_" + creationTime);
    }
  }

  @Test
  public void testPendingHistoricalEventsAreIncludedInRemainingTime() {
    final PipeDataNodeRemainingEventAndTimeOperator operator =
        new PipeDataNodeRemainingEventAndTimeOperator("test_pipe", 1L);
    final IoTDBDataRegionSource source = mock(IoTDBDataRegionSource.class);
    when(source.getHistoricalEventCount()).thenReturn(2);
    when(source.getHistoricalTsFileInsertionEventCount()).thenReturn(2);
    final CommonConfig config = CommonDescriptor.getInstance().getConfig();
    final PipeRateAverage previousAverageTime = config.getPipeRemainingTimeCommitRateAverageTime();
    config.setPipeRemainingTimeCommitRateAverageTime(PipeRateAverage.MEAN);

    try {
      operator.register(source);
      operator.thawRate(true);
      operator.markDataRegionCommit();

      assertTrue(operator.getRemainingTime() > 0);
    } finally {
      operator.freezeRate(true);
      config.setPipeRemainingTimeCommitRateAverageTime(previousAverageTime);
    }
  }

  @Test
  public void testHistoricalNonTsFileEventsAreNotMultipliedByTsFileInvocations() {
    assertEquals(
        318,
        PipeDataNodeRemainingEventAndTimeOperator.calculateTotalDataRegionWriteEventCount(
            1, 2, 3, 4, 5, 6, 100),
        0);
  }
}
