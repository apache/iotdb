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

package org.apache.iotdb.db.queryengine.plan.planner.node.write;

import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalInsertTabletNode;
import org.apache.iotdb.db.storageengine.dataregion.memtable.AbstractMemTable;
import org.apache.iotdb.db.storageengine.dataregion.memtable.AlignedWritableMemChunk;
import org.apache.iotdb.db.storageengine.dataregion.memtable.AlignedWritableMemChunkGroup;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

public class RelationalInsertTabletNodeTest {
  @Test
  public void testDeviceRangesAreReusedAndClipped() {
    RelationalInsertTabletNode node = spy(tablet("a", "a", "b", "b", "b", "c"));
    List<Pair<IDeviceID, Integer>> ranges = node.splitByDevice(0, 6);
    assertEquals(List.of(2, 5, 6), ranges.stream().map(Pair::getRight).toList());
    clearInvocations(node);

    assertSame(ranges, node.splitByDevice(0, 6));
    assertEquals(
        List.of(new Pair<>(ranges.get(0).left, 2), new Pair<>(ranges.get(1).left, 4)),
        node.splitByDevice(1, 4));
    assertEquals(List.of(new Pair<>(ranges.get(1).left, 3)), node.splitByDevice(2, 3));
    assertEquals(List.of(ranges.get(2)), node.splitByDevice(5, 6));
    assertEquals(List.of(2, 5, 6), ranges.stream().map(Pair::getRight).toList());
    verify(node, never()).getDeviceID(anyInt());
  }

  @Test
  public void testDisjointRangesAndRepeatedDevice() {
    RelationalInsertTabletNode node = tablet("a", "a", "b", "b", "a", "a");
    List<Pair<IDeviceID, Integer>> middle = node.splitByDevice(2, 4);
    List<Pair<IDeviceID, Integer>> full = node.splitByDevice(0, 6);
    assertEquals(List.of(full.get(1)), middle);
    assertEquals(full.get(0).left, full.get(2).left);
    assertEquals(List.of(2, 4, 6), full.stream().map(Pair::getRight).toList());
  }

  @Test
  public void testSingleDeviceSubrange() {
    RelationalInsertTabletNode node = tablet("a", "a", "a");
    node.setSingleDevice();
    assertEquals(List.of(new Pair<>(node.getDeviceID(0), 2)), node.splitByDevice(1, 2));
    assertEquals(List.of(new Pair<>(node.getDeviceID(0), 3)), node.splitByDevice(0, 3));
  }

  @Test
  public void testOrdinaryTabletChecksOncePerDeviceRange() throws Exception {
    RelationalInsertTabletNode node = tablet("a", "a", "b", "b", "b");
    AbstractMemTable memTable = mock(AbstractMemTable.class);
    AlignedWritableMemChunkGroup firstGroup = mock(AlignedWritableMemChunkGroup.class);
    AlignedWritableMemChunkGroup secondGroup = mock(AlignedWritableMemChunkGroup.class);
    AlignedWritableMemChunk firstChunk = mock(AlignedWritableMemChunk.class);
    AlignedWritableMemChunk secondChunk = mock(AlignedWritableMemChunk.class);
    when(firstGroup.getAlignedMemChunk()).thenReturn(firstChunk);
    when(secondGroup.getAlignedMemChunk()).thenReturn(secondChunk);
    when(memTable.getMemTableMap())
        .thenReturn(Map.of(node.getDeviceID(0), firstGroup, node.getDeviceID(2), secondGroup));

    node.checkDataType(memTable);

    verify(firstChunk).checkDataType(node, 0, 2, null);
    verify(secondChunk).checkDataType(node, 2, 5, null);
    verifyNoMoreInteractions(firstChunk, secondChunk);
  }

  @Test
  public void testRangesRebuiltAfterSerialization() {
    RelationalInsertTabletNode node = tablet("a", "a", "b");
    List<Pair<IDeviceID, Integer>> ranges = node.splitByDevice(0, 3);
    ByteBuffer buffer = ByteBuffer.allocate(1024);
    node.serialize(buffer);
    buffer.flip();
    buffer.getShort();
    RelationalInsertTabletNode restored = RelationalInsertTabletNode.deserialize(buffer);
    assertEquals(ranges, restored.splitByDevice(0, 3));
    assertEquals(List.of(new Pair<>(ranges.get(0).left, 2)), restored.splitByDevice(1, 2));
  }

  private RelationalInsertTabletNode tablet(String... devices) {
    Binary[] tags = new Binary[devices.length];
    long[] times = new long[devices.length];
    int[] values = new int[devices.length];
    for (int row = 0; row < devices.length; row++) {
      tags[row] = new Binary(devices[row], TSFileConfig.STRING_CHARSET);
      times[row] = row;
      values[row] = row;
    }
    return new RelationalInsertTabletNode(
        new PlanNodeId("tablet"),
        new PartialPath("t", false),
        true,
        new String[] {"d", "v"},
        new TSDataType[] {TSDataType.STRING, TSDataType.INT32},
        new MeasurementSchema[] {
          new MeasurementSchema("d", TSDataType.STRING),
          new MeasurementSchema("v", TSDataType.INT32)
        },
        times,
        null,
        new Object[] {tags, values},
        devices.length,
        new TsTableColumnCategory[] {TsTableColumnCategory.TAG, TsTableColumnCategory.FIELD});
  }
}
