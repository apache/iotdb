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

package org.apache.iotdb.db.pipe.event.common.tablet;

import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryBlock;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryBlockCategory;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeTabletMemoryBlock;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest(PipeDataNodeResourceManager.class)
public class PipeInsertNodeTabletInsertionEventMemoryTest {

  @Test
  public void testTabletConversionRetriesMemoryAllocationAfterFailure() throws Exception {
    final PipeMemoryManager memoryManager = Mockito.mock(PipeMemoryManager.class);
    final PipeMemoryBlock eventMemoryBlock = Mockito.mock(PipeMemoryBlock.class);
    final PipeTabletMemoryBlock tabletMemoryBlock = Mockito.mock(PipeTabletMemoryBlock.class);
    mockStatic(PipeDataNodeResourceManager.class);
    when(PipeDataNodeResourceManager.memory()).thenReturn(memoryManager);
    Mockito.when(
            memoryManager.forceAllocate(
                Mockito.anyString(),
                Mockito.anyLong(),
                Mockito.any(PipeMemoryBlockCategory.class),
                Mockito.any(),
                Mockito.isNull(PipeMemoryBlock.class)))
        .thenReturn(eventMemoryBlock);
    Mockito.when(
            memoryManager.forceAllocateForTabletWithRetry(
                Mockito.anyString(),
                Mockito.anyLong(),
                Mockito.any(PipeMemoryBlockCategory.class),
                Mockito.any(),
                Mockito.eq(eventMemoryBlock)))
        .thenThrow(new RuntimeException("temporary allocation failure"))
        .thenReturn(tabletMemoryBlock);

    final InsertRowNode insertRowNode =
        new InsertRowNode(
            new PlanNodeId("plan node 1"),
            new PartialPath("root.sg.d1"),
            false,
            new String[] {"s1"},
            new TSDataType[] {TSDataType.INT32},
            new MeasurementSchema[] {new MeasurementSchema("s1", TSDataType.INT32)},
            1L,
            new Object[] {1},
            false);
    final PipeInsertNodeTabletInsertionEvent event =
        new PipeInsertNodeTabletInsertionEvent(false, "root.sg", insertRowNode);

    try {
      Assert.assertThrows(RuntimeException.class, event::convertToTablets);

      Assert.assertEquals(1, event.convertToTablets().size());
      Mockito.verify(memoryManager, Mockito.times(2))
          .forceAllocateForTabletWithRetry(
              Mockito.anyString(),
              Mockito.anyLong(),
              Mockito.any(PipeMemoryBlockCategory.class),
              Mockito.any(),
              Mockito.eq(eventMemoryBlock));
    } finally {
      event.close();
    }
  }
}
