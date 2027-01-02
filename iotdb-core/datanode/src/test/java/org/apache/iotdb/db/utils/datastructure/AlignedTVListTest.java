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
package org.apache.iotdb.db.utils.datastructure;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALByteBufferForTest;
import org.apache.iotdb.db.utils.MemUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.external.commons.lang3.ArrayUtils;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.apache.iotdb.db.storageengine.rescon.memory.PrimitiveArrayManager.ARRAY_SIZE;
import static org.apache.tsfile.utils.RamUsageEstimator.NUM_BYTES_ARRAY_HEADER;
import static org.apache.tsfile.utils.RamUsageEstimator.NUM_BYTES_OBJECT_REF;

public class AlignedTVListTest {

  @Test
  public void testBlockRolloverKeepsOldBlockVisibleToConcurrentReaders() {
    ExpansionProbe list = new ExpansionProbe();
    list.putAlignedValue(0, new Object[] {1L});
    for (int row = 1; row < ARRAY_SIZE; row++) {
      list.putAlignedValue(row, new Object[0], new int[0]);
    }
    list.oldBlockVisible = false;
    list.putAlignedValue(ARRAY_SIZE, new Object[] {2L});
    Assert.assertTrue(
        "a scan during rollover must not see the closed block as all null", list.oldBlockVisible);
    list.clear();
  }

  /** Observes the old block from expandValues(), i.e. after timestamps.size() was reset. */
  private static final class ExpansionProbe extends TimAlignedTVList {
    private boolean oldBlockVisible;

    private ExpansionProbe() {
      super(Collections.singletonList(TSDataType.INT64));
    }

    @Override
    protected void expandValues() {
      super.expandValues();
      oldBlockVisible = !isNullValue(0, 0);
    }
  }

  @Test
  public void testDeleteDoesNotCountImplicitOpenBlockNull() {
    AlignedTVList list =
        AlignedTVList.newAlignedList(new ArrayList<>(Collections.singletonList(TSDataType.INT64)));
    list.putAlignedValue(0, new Object[] {1L});
    // The second row is written without this column, so its cell is an implicit open-block null.
    list.putAlignedValue(1, new Object[0], new int[0]);

    Pair<Integer, Boolean> deleted = list.delete(1, 1, 0);
    Assert.assertEquals(0, deleted.left.intValue());
    list.clear();
  }

  // Deleting an implicit null in the open block must reclaim neither a value nor memory bytes.
  @Test
  public void testDeleteWithMemSizeDeltaDoesNotCountImplicitOpenBlockNull() {
    AlignedTVList list =
        AlignedTVList.newAlignedList(new ArrayList<>(Collections.singletonList(TSDataType.INT64)));
    list.putAlignedValue(0, new Object[] {1L});
    list.putAlignedValue(1, new Object[0], new int[0]);

    AlignedTVList.ColumnDeleteResult deleteResult = list.deleteWithMemSizeDelta(1, 1, 0);

    Assert.assertEquals(0, deleteResult.deletedPoints());
    Assert.assertEquals(0, deleteResult.reclaimedMemSize());
    list.clear();
  }

  @Test
  public void testClearResetsDeletionState() {
    AlignedTVList list =
        AlignedTVList.newAlignedList(new ArrayList<>(Collections.singletonList(TSDataType.INT64)));
    list.putAlignedValue(0, new Object[] {1L});
    list.putAlignedValue(1, new Object[] {2L});
    list.deleteTime(0, 0);
    Assert.assertNotNull(list.getTimeColDeletedMap());
    list.clear();
    Assert.assertNull(list.getTimeColDeletedMap());
  }

  @Test
  public void testPreallocationHintIsCapped() {
    Assert.assertEquals(
        TVList.MAX_PREALLOCATED_BLOCKS, TVList.capPreallocatedBlocks(1_000_000_000L));
    Assert.assertEquals(1, TVList.capPreallocatedBlocks(0L));
  }

  @Test
  public void testExtendColumnRetainsImplicitNullsOnFirstWrite() {
    AlignedTVList list =
        AlignedTVList.newAlignedList(new ArrayList<>(Collections.singletonList(TSDataType.INT64)));
    list.putAlignedValue(0, new Object[] {null});
    list.putAlignedValue(1, new Object[] {1L});
    list.extendColumn(TSDataType.INT32);
    Assert.assertNull(list.getValues().get(1).get(0));
    list.putAlignedValue(2, new Object[] {2L, 7});
    Assert.assertTrue(list.isNullValue(0, 0));
    Assert.assertTrue(list.isNullValue(0, 1));
    Assert.assertTrue(list.isNullValue(1, 1));
    Assert.assertEquals(7, list.getIntByValueIndex(2, 1));
    list.clear();
  }

  @Test
  public void testEmptyBatchDoesNotAppendRowLessBlock() {
    AlignedTVList list =
        AlignedTVList.newAlignedList(new ArrayList<>(Collections.singletonList(TSDataType.INT64)));
    long ramSize = list.getRamSize();
    list.putAlignedValues(new long[0], new Object[0], null, 0, 0, null);
    Assert.assertEquals(ramSize, list.getRamSize());

    list.putAlignedValue(0, new Object[] {1L});
    Assert.assertEquals(1, list.rowCount());
    Assert.assertFalse(list.isNullValue(0, 0));
    list.clear();
  }

  @Test
  public void testExtendColumnsPreservesLazyBlocksAndAccounting() {
    AlignedTVList list =
        AlignedTVList.newAlignedList(
            new ArrayList<>(Arrays.asList(TSDataType.INT64, TSDataType.TEXT)));
    Binary text = new Binary("value", TSFileConfig.STRING_CHARSET);
    for (int row = 0; row <= ARRAY_SIZE; row++) {
      list.putAlignedValue(row, new Object[] {row == 1 ? null : (long) row, text});
    }
    long ramBefore = list.getRamSize();
    long containersBefore = list.calculateContainerRamCost(null);
    long binarySizeBefore = list.memoryBinaryChunkSize[1];
    list.extendColumns(Arrays.asList(TSDataType.INT32, TSDataType.TEXT, TSDataType.DOUBLE));

    Assert.assertEquals(5, list.memoryBinaryChunkSize.length);
    Assert.assertEquals(binarySizeBefore, list.memoryBinaryChunkSize[1]);
    for (int column = 2; column < 5; column++) {
      Assert.assertEquals(0, list.memoryBinaryChunkSize[column]);
      Assert.assertEquals(2, list.getValues().get(column).size());
      Assert.assertNull(list.getValues().get(column).get(0));
      Assert.assertNull(list.getValues().get(column).get(1));
      Assert.assertNull(list.getBitMaps().get(column));
      for (int row = 0; row <= ARRAY_SIZE; row++) {
        Assert.assertTrue(list.isNullValue(row, column));
      }
    }
    Assert.assertEquals(
        ramBefore + list.calculateContainerRamCost(null) - containersBefore, list.getRamSize());

    list.putAlignedValue(ARRAY_SIZE + 1L, new Object[] {null, null, 7, text, 3.5});
    Assert.assertEquals(7, list.getIntByValueIndex(ARRAY_SIZE + 1, 2));
    Assert.assertEquals(text, list.getBinaryByValueIndex(ARRAY_SIZE + 1, 3));
    Assert.assertEquals(3.5, list.getDoubleByValueIndex(ARRAY_SIZE + 1, 4), 0);
    Assert.assertTrue(list.memoryBinaryChunkSize[3] > 0);
    for (int column = 2; column < 5; column++) {
      Assert.assertNull(list.getValues().get(column).get(0));
      Assert.assertTrue(list.isNullValue(ARRAY_SIZE, column));
    }
    Assert.assertEquals(list.getRamSize(null), list.getRamSize());
    AlignedTVList clone = list.clone();
    Assert.assertEquals(list.getRamSize(), clone.getRamSize());
    Assert.assertEquals(list.getRamSize(), list.cloneForFlushSort().getRamSize());
    clone.clear();
    list.clear();
    Assert.assertEquals(list.calculateContainerRamCost(null), list.getRamSize());
    list.putAlignedValue(0, new Object[] {1L, text, 2, text, 3.0});
    Assert.assertEquals(list.getRamSize(null), list.getRamSize());
    list.clear();
  }

  @Test
  public void testExtendColumnsBeforeFirstWriteAndEmptyBatch() {
    AlignedTVList list = AlignedTVList.newAlignedList(new ArrayList<>());
    list.extendColumns(Arrays.asList(TSDataType.INT32, TSDataType.INT64));
    long[] binarySizes = list.memoryBinaryChunkSize;
    long ramSize = list.getRamSize();
    list.extendColumns(Collections.emptyList());
    Assert.assertSame(binarySizes, list.memoryBinaryChunkSize);
    Assert.assertEquals(ramSize, list.getRamSize());
    list.putAlignedValue(0, new Object[] {3, 4L});
    Assert.assertEquals(3, list.getIntByValueIndex(0, 0));
    Assert.assertEquals(4L, list.getLongByValueIndex(0, 1));
    Assert.assertEquals(list.getRamSize(null), list.getRamSize());
    list.clear();
  }

  @Test
  public void testValueListArrayMemCostExcludesLazyBitmapAndNullPlaceholder() {
    long expected = (long) ARRAY_SIZE * Long.BYTES + NUM_BYTES_ARRAY_HEADER + NUM_BYTES_OBJECT_REF;

    Assert.assertEquals(expected, AlignedTVList.valueListArrayMemCost(TSDataType.INT64));
    Assert.assertEquals(
        BitMap.createBitMapDynamically(ARRAY_SIZE).ramBytesUsed(), AlignedTVList.bitmapRamCost());
    Assert.assertEquals(NUM_BYTES_OBJECT_REF, AlignedTVList.bitmapReferenceRamCost());
  }

  @Test
  public void testAlignedTVList1() {
    List<TSDataType> dataTypes = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      dataTypes.add(TSDataType.INT64);
    }
    AlignedTVList tvList = AlignedTVList.newAlignedList(dataTypes);
    for (long i = 0; i < 1000; i++) {
      Object[] value = new Object[5];
      for (int j = 0; j < 5; j++) {
        value[j] = i;
      }
      tvList.putAlignedValue(i, value);
    }
    for (int i = 0; i < tvList.rowCount; i++) {
      StringBuilder builder = new StringBuilder("[");
      builder.append(i);
      for (int j = 1; j < 5; j++) {
        builder.append(", ").append(i);
      }
      builder.append("]");
      Assert.assertEquals(builder.toString(), tvList.getAlignedValue(i).toString());
      Assert.assertEquals(i, tvList.getTime(i));
    }
  }

  @Test
  public void testAlignedTVList2() {
    List<TSDataType> dataTypes = new ArrayList<>();
    dataTypes.add(TSDataType.BOOLEAN);
    dataTypes.add(TSDataType.INT32);
    dataTypes.add(TSDataType.INT64);
    dataTypes.add(TSDataType.FLOAT);
    dataTypes.add(TSDataType.DOUBLE);
    dataTypes.add(TSDataType.TEXT);
    AlignedTVList tvList = AlignedTVList.newAlignedList(dataTypes);
    for (int i = 1000; i >= 0; i--) {
      Object[] value = new Object[6];
      value[0] = false;
      value[1] = 100;
      value[2] = 1000L;
      value[3] = 0.1f;
      value[4] = 0.2d;
      value[5] = new Binary("Test", TSFileConfig.STRING_CHARSET);
      tvList.putAlignedValue(i, value);
    }
    tvList.sort();
    for (int i = 0; i < tvList.rowCount; i++) {
      StringBuilder builder = new StringBuilder("[");
      builder.append("false, 100, 1000, 0.1, 0.2, Test");
      builder.append("]");
      Assert.assertEquals(builder.toString(), tvList.getAlignedValue(i).toString());
      Assert.assertEquals(i, tvList.getTime(i));
    }
  }

  @Test
  public void testSegmentMovedMapOnlyMarksMovedSegments() {
    AlignedTVList tvList = AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT64));
    int rowCount = ARRAY_SIZE + 3;
    for (int i = 0; i < rowCount; i++) {
      // Keep the first segment ordered and introduce an inversion only in the second segment.
      long time =
          i < ARRAY_SIZE
              ? i
              : (i == ARRAY_SIZE
                  ? ARRAY_SIZE + 1L
                  : i == ARRAY_SIZE + 1 ? ARRAY_SIZE + 2L : ARRAY_SIZE);
      tvList.putAlignedValue(time, new Object[] {(long) i});
    }

    tvList.sort();

    Assert.assertNotNull(tvList.getSegmentMovedMap());
    Assert.assertTrue(tvList.getSegmentMovedMap().isMarked(1));
    for (int segmentIndex = 0; segmentIndex < 2; segmentIndex++) {
      boolean moved = false;
      int segmentStart = segmentIndex * ARRAY_SIZE;
      int segmentEnd = Math.min(segmentStart + ARRAY_SIZE, rowCount);
      for (int rowIndex = segmentStart; rowIndex < segmentEnd; rowIndex++) {
        moved |= tvList.getValueIndex(rowIndex) != rowIndex;
      }
      Assert.assertEquals(moved, tvList.getSegmentMovedMap().isMarked(segmentIndex));
    }
    Assert.assertEquals(0, tvList.getValueIndex(0));
    Assert.assertEquals(ARRAY_SIZE + 2, tvList.getValueIndex(ARRAY_SIZE));
  }

  @Test
  public void testAlignedTVLists() {
    List<TSDataType> dataTypes = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      dataTypes.add(TSDataType.INT64);
    }
    AlignedTVList tvList = AlignedTVList.newAlignedList(dataTypes);
    long[][] vectorArray = new long[5][1001];
    List<Long> timeList = new ArrayList<>();
    for (int i = 1000; i >= 0; i--) {
      timeList.add((long) i);
      for (int j = 0; j < 5; j++) {
        vectorArray[j][i] = (long) i;
      }
    }

    tvList.putAlignedValues(
        ArrayUtils.toPrimitive(timeList.toArray(new Long[0])), vectorArray, null, 0, 1000, null);
    for (long i = 0; i < tvList.rowCount; i++) {
      Assert.assertEquals(tvList.rowCount - i, tvList.getTime((int) i));
    }
  }

  @Test
  public void testAlignedTVListsWithBitMaps() {
    List<TSDataType> dataTypes = new ArrayList<>();
    BitMap[] bitMaps = new BitMap[5];
    for (int i = 0; i < 5; i++) {
      dataTypes.add(TSDataType.INT64);
      bitMaps[i] = new BitMap(1001);
    }
    AlignedTVList tvList = AlignedTVList.newAlignedList(dataTypes);
    long[][] vectorArray = new long[5][1001];
    List<Long> timeList = new ArrayList<>();
    for (int i = 1000; i >= 0; i--) {
      timeList.add((long) i);
      for (int j = 0; j < 5; j++) {
        vectorArray[j][i] = (long) i;
        if (i % 100 == 0) {
          bitMaps[j].mark(i);
        }
      }
    }

    tvList.putAlignedValues(
        ArrayUtils.toPrimitive(timeList.toArray(new Long[0])), vectorArray, bitMaps, 0, 1000, null);
    for (long i = 0; i < tvList.rowCount; i++) {
      Assert.assertEquals(tvList.rowCount - i, tvList.getTime((int) i));
      if (i % 100 == 0) {
        Assert.assertEquals(
            "[null, null, null, null, null]", tvList.getAlignedValue((int) i).toString());
      }
    }
  }

  @Test
  public void testBitmapIsAllocatedLazilyWithCompactBackingArray() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT64, TSDataType.INT64));
    Object[] values = new Object[] {1L, 1L};
    for (int i = 0; i < ARRAY_SIZE * 2 + 1; i++) {
      tvList.putAlignedValue(i, values);
    }

    Assert.assertNull(tvList.getBitMaps());
    long ramSizeBeforeBitmapAllocation = tvList.calculateRamSize().getRamSize();
    tvList.putAlignedValue(ARRAY_SIZE * 2 + 1L, new Object[] {null, 1L});

    List<BitMap> firstColumnBitMaps = tvList.getBitMaps().get(0);
    Assert.assertEquals(3, firstColumnBitMaps.size());
    Assert.assertNull(firstColumnBitMaps.get(0));
    Assert.assertNull(firstColumnBitMaps.get(1));
    Assert.assertNotNull(firstColumnBitMaps.get(2));
    Assert.assertEquals(
        BitMap.getSizeOfBytes(ARRAY_SIZE), firstColumnBitMaps.get(2).getByteArray().length);
    Assert.assertTrue(
        firstColumnBitMaps.get(2).ramBytesUsed() < new BitMap(ARRAY_SIZE).ramBytesUsed());
    Assert.assertTrue(tvList.isNullValue(ARRAY_SIZE * 2 + 1, 0));
    Assert.assertFalse(tvList.isNullValue(ARRAY_SIZE * 2, 0));
    // Only the bitmap and its container slot are charged.
    Assert.assertEquals(
        AlignedTVList.bitmapRamCost()
            + AlignedTVList.listRamCostWithReferences(tvList.getBitMaps())
            + LazyBlockList.instanceRamCost()
            + LazyBlockList.materializedInstanceRamCost()
            + RamUsageEstimator.sizeOfObjectArray(1),
        tvList.calculateRamSize().getRamSize() - ramSizeBeforeBitmapAllocation);
  }

  @Test
  public void testFailedStatusBitmapWithNonByteAlignedOffset() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT64, TSDataType.INT64));
    long[] times = new long[ARRAY_SIZE + 3];
    long[][] values = new long[2][ARRAY_SIZE + 3];
    TSStatus[] results = new TSStatus[ARRAY_SIZE + 3];
    for (int i = 0; i < times.length; i++) {
      times[i] = i;
      values[0][i] = i;
      values[1][i] = i;
    }
    results[ARRAY_SIZE - 1] = new TSStatus(TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());
    results[ARRAY_SIZE + 1] = new TSStatus(TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());

    tvList.putAlignedValues(times, values, null, 0, 3, results);
    tvList.putAlignedValues(times, values, null, 3, times.length, results);

    for (int column = 0; column < 2; column++) {
      Assert.assertFalse(tvList.isNullValue(ARRAY_SIZE - 2, column));
      Assert.assertTrue(tvList.isNullValue(ARRAY_SIZE - 1, column));
      Assert.assertFalse(tvList.isNullValue(ARRAY_SIZE, column));
      Assert.assertTrue(tvList.isNullValue(ARRAY_SIZE + 1, column));
      Assert.assertFalse(tvList.isNullValue(ARRAY_SIZE + 2, column));
    }

    Assert.assertEquals(1, AlignedTVList.buildResultBitMapBytes(new TSStatus[8], 0, 0, 8).length);
  }

  // Bitmap-null and failed Binary cells carry input payloads that must be discarded while valid
  // neighboring payloads remain in the TVList and in its memory estimate.
  @Test
  public void testAlignedBinaryAppendDoesNotRetainNullOrFailedPayloads() {
    AlignedTVList tvList = AlignedTVList.newAlignedList(List.of(TSDataType.TEXT));
    long[] times = new long[] {0, 1, 2, 3};
    Binary[] values =
        new Binary[] {
          new Binary("kept-0", TSFileConfig.STRING_CHARSET),
          new Binary("null-payload", TSFileConfig.STRING_CHARSET),
          new Binary("failed-payload", TSFileConfig.STRING_CHARSET),
          new Binary("kept-3", TSFileConfig.STRING_CHARSET)
        };
    BitMap nullValues = new BitMap(values.length);
    nullValues.mark(1);
    TSStatus[] results = new TSStatus[values.length];
    results[2] = new TSStatus(TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());

    tvList.putAlignedValues(
        times, new Object[] {values}, new BitMap[] {nullValues}, 0, values.length, results);

    long retainedBinaryBytes =
        MemUtils.getBinarySize(values[0]) + MemUtils.getBinarySize(values[3]);
    Assert.assertNull(tvList.getBinaryByValueIndex(1, 0));
    Assert.assertNull(tvList.getBinaryByValueIndex(2, 0));
    Assert.assertEquals(retainedBinaryBytes, tvList.memoryBinaryChunkSize[0]);
    Assert.assertEquals(
        retainedBinaryBytes,
        MemUtils.getBinaryColumnSize(values, 0, values.length, results, nullValues));
  }

  // A nonzero Tablet slice with matching timestamps replaces rows across block boundaries while
  // bitmap-null and failed cells preserve their previous values and the row count stays fixed.
  @Test
  public void testAlignedTabletOverwritesMatchingRowsInPlace() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT64, TSDataType.INT64));
    int rowCount = ARRAY_SIZE + 3;
    long[] initialTimes = new long[rowCount];
    long[][] initialValues = new long[2][rowCount];
    for (int rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      initialTimes[rowIndex] = rowIndex;
      initialValues[0][rowIndex] = rowIndex + 100L;
      initialValues[1][rowIndex] = rowIndex + 200L;
    }
    tvList.putAlignedValues(initialTimes, initialValues, null, 0, rowCount, null);
    long ramSizeBeforeOverwrite = tvList.calculateRamSize().getRamSize();

    long[] tabletTimes = new long[rowCount + 2];
    long[][] tabletValues = new long[2][rowCount + 2];
    for (int rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      tabletTimes[rowIndex + 1] = rowIndex;
      tabletValues[0][rowIndex + 1] = rowIndex + 1000L;
      tabletValues[1][rowIndex + 1] = rowIndex + 2000L;
    }
    BitMap[] bitMaps = new BitMap[] {new BitMap(rowCount + 2), null};
    bitMaps[0].mark(2);
    TSStatus[] results = new TSStatus[rowCount + 2];
    results[4] = new TSStatus(TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());

    tvList.putAlignedValuesWithMemoryDelta(
        tabletTimes, tabletValues, bitMaps, null, 1, rowCount + 1, results);

    Assert.assertEquals(rowCount, tvList.rowCount());
    Assert.assertEquals(ramSizeBeforeOverwrite, tvList.calculateRamSize().getRamSize());
    Assert.assertEquals(1000L, tvList.getLongByValueIndex(0, 0));
    Assert.assertEquals(101L, tvList.getLongByValueIndex(1, 0));
    Assert.assertEquals(103L, tvList.getLongByValueIndex(3, 0));
    Assert.assertEquals(2000L, tvList.getLongByValueIndex(0, 1));
    Assert.assertEquals(203L, tvList.getLongByValueIndex(3, 1));
    Assert.assertEquals(1000L + ARRAY_SIZE, tvList.getLongByValueIndex(ARRAY_SIZE, 0));
    Assert.assertEquals(1000L + rowCount - 1, tvList.getLongByValueIndex(rowCount - 1, 0));
    Assert.assertEquals(0L, tvList.getTime(0));
    Assert.assertEquals(rowCount - 1L, tvList.getTime(rowCount - 1));
  }

  // A matching Tablet suffix spans two blocks; it replaces only that tail and leaves earlier rows
  // and masked or failed cells untouched.
  @Test
  public void testAlignedTabletOverwritesMatchingSuffixInPlace() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT64, TSDataType.INT64));
    int initialRowCount = ARRAY_SIZE + 5;
    long[] initialTimes = new long[initialRowCount];
    long[][] initialValues = new long[2][initialRowCount];
    for (int rowIndex = 0; rowIndex < initialRowCount; rowIndex++) {
      initialTimes[rowIndex] = rowIndex;
      initialValues[0][rowIndex] = rowIndex + 100L;
      initialValues[1][rowIndex] = rowIndex + 200L;
    }
    tvList.putAlignedValues(initialTimes, initialValues, null, 0, initialRowCount, null);
    long ramSizeBeforeOverwrite = tvList.calculateRamSize().getRamSize();

    int tabletRowCount = ARRAY_SIZE + 2;
    int tabletStart = 1;
    int tabletEnd = tabletStart + tabletRowCount;
    long[][] tabletValues = new long[2][tabletEnd + 1];
    long[] tabletTimes = new long[tabletEnd + 1];
    for (int rowOffset = 0; rowOffset < tabletRowCount; rowOffset++) {
      int inputIndex = tabletStart + rowOffset;
      long timestamp = initialRowCount - tabletRowCount + rowOffset;
      tabletTimes[inputIndex] = timestamp;
      tabletValues[0][inputIndex] = timestamp + 1000;
      tabletValues[1][inputIndex] = timestamp + 2000;
    }
    BitMap[] bitMaps = new BitMap[] {new BitMap(tabletEnd + 1), null};
    bitMaps[0].mark(tabletStart + 1);
    TSStatus[] results = new TSStatus[tabletEnd + 1];
    results[tabletStart + 3] = new TSStatus(TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());

    tvList.putAlignedValues(tabletTimes, tabletValues, bitMaps, tabletStart, tabletEnd, results);

    Assert.assertEquals(initialRowCount, tvList.rowCount());
    Assert.assertEquals(ramSizeBeforeOverwrite, tvList.calculateRamSize().getRamSize());
    Assert.assertEquals(100L, tvList.getLongByValueIndex(0, 0));
    int suffixStart = initialRowCount - tabletRowCount;
    Assert.assertEquals(100L + suffixStart - 1, tvList.getLongByValueIndex(suffixStart - 1, 0));
    Assert.assertEquals(1000L + suffixStart, tvList.getLongByValueIndex(suffixStart, 0));
    Assert.assertEquals(100L + suffixStart + 1, tvList.getLongByValueIndex(suffixStart + 1, 0));
    Assert.assertEquals(100L + suffixStart + 3, tvList.getLongByValueIndex(suffixStart + 3, 0));
    Assert.assertEquals(1000L + ARRAY_SIZE, tvList.getLongByValueIndex(ARRAY_SIZE, 0));
    Assert.assertEquals(2000L + suffixStart, tvList.getLongByValueIndex(suffixStart, 1));
  }

  // A matching suffix can materialize a column in the open block after sparse appends. The block
  // frontier must advance so readers keep the new values visible and the skipped row remains null.
  @Test
  public void testAlignedTabletOverwriteMaterializesPreviouslyAbsentOpenBlockColumn() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT64, TSDataType.INT64));
    long[] initialTimes = new long[ARRAY_SIZE];
    long[][] initialValues = new long[][] {new long[ARRAY_SIZE], new long[ARRAY_SIZE]};
    for (int rowIndex = 0; rowIndex < ARRAY_SIZE; rowIndex++) {
      initialTimes[rowIndex] = rowIndex;
      initialValues[0][rowIndex] = rowIndex + 100L;
      initialValues[1][rowIndex] = rowIndex + 200L;
    }
    tvList.putAlignedValues(initialTimes, initialValues, null, 0, ARRAY_SIZE, null);

    long[] appendedTimes = new long[] {ARRAY_SIZE, ARRAY_SIZE + 1L, ARRAY_SIZE + 2L};
    long[][] appendedValues = new long[][] {{300L, 301L, 302L}};
    tvList.putAlignedValues(
        appendedTimes, appendedValues, null, new int[] {0}, 0, appendedTimes.length, null);

    long[] overwriteTimes = new long[] {ARRAY_SIZE + 1L, ARRAY_SIZE + 2L};
    long[][] overwriteValues = new long[][] {{1001L, 1002L}};
    tvList.putAlignedValues(
        overwriteTimes, overwriteValues, null, new int[] {1}, 0, overwriteTimes.length, null);

    Assert.assertEquals(ARRAY_SIZE + 3, tvList.rowCount());
    Assert.assertTrue(tvList.isNullValue(ARRAY_SIZE, 1));
    Assert.assertFalse(tvList.isNullValue(ARRAY_SIZE + 1, 1));
    Assert.assertFalse(tvList.isNullValue(ARRAY_SIZE + 2, 1));
    Assert.assertEquals(1001L, tvList.getLongByValueIndex(ARRAY_SIZE + 1, 1));
    Assert.assertEquals(1002L, tvList.getLongByValueIndex(ARRAY_SIZE + 2, 1));

    tvList.materializeOpenBlockForRead();

    Assert.assertFalse(tvList.isNullValue(ARRAY_SIZE + 1, 1));
    Assert.assertEquals(1001L, tvList.getLongByValueIndex(ARRAY_SIZE + 1, 1));
    tvList.clear();
  }

  // Extended-column bitmap-null writes must stay null after open-block materialization.
  @Test
  public void testOverwriteMaterializesNullBitmapForExtendedColumn() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(new ArrayList<>(Collections.singletonList(TSDataType.INT64)));
    int rowCount = ARRAY_SIZE + 5;
    long[] times = new long[rowCount];
    long[] initialValues = new long[rowCount];
    for (int row = 0; row < rowCount; row++) {
      times[row] = row;
      initialValues[row] = row;
    }
    tvList.putAlignedValues(times, new Object[] {initialValues}, null, 0, rowCount, null);
    tvList.extendColumn(TSDataType.INT64);

    long[] overwriteValues = new long[rowCount];
    Arrays.fill(overwriteValues, 7L);
    BitMap newColumnBitMap = new BitMap(rowCount);
    newColumnBitMap.mark(rowCount - 1);
    tvList.putAlignedValuesWithMemoryDelta(
        times,
        new Object[] {overwriteValues, overwriteValues},
        new BitMap[] {null, newColumnBitMap},
        null,
        0,
        rowCount,
        null);

    Assert.assertFalse(tvList.isNullValue(rowCount - 2, 1));
    Assert.assertTrue(tvList.isNullValue(rowCount - 1, 1));

    tvList.materializeOpenBlockForRead();
    Assert.assertTrue(tvList.isNullValue(rowCount - 1, 1));
    tvList.clear();
  }

  // Binary suffix replacement returns only the old payloads it replaces and keeps the per-column
  // memory tracker equal to the Binary objects still referenced by the TVList.
  @Test
  public void testAlignedBinaryOverwriteReturnsReclaimedTextDataBytes() {
    AlignedTVList tvList = AlignedTVList.newAlignedList(List.of(TSDataType.TEXT));
    Binary[] oldValues =
        new Binary[] {
          new Binary("old-0", TSFileConfig.STRING_CHARSET),
          new Binary("old-1", TSFileConfig.STRING_CHARSET),
          new Binary("old-2", TSFileConfig.STRING_CHARSET),
          new Binary("old-3", TSFileConfig.STRING_CHARSET)
        };
    long[] times = new long[] {0, 1, 2, 3};
    tvList.putAlignedValues(times, new Object[] {oldValues}, null, 0, times.length, null);

    Binary[] newValues =
        new Binary[] {
          new Binary("new-0", TSFileConfig.STRING_CHARSET),
          new Binary("new-1", TSFileConfig.STRING_CHARSET),
          new Binary("new-2", TSFileConfig.STRING_CHARSET),
          new Binary("new-3", TSFileConfig.STRING_CHARSET)
        };
    BitMap[] bitMaps = new BitMap[] {new BitMap(times.length)};
    bitMaps[0].mark(2);
    TSStatus[] results = new TSStatus[times.length];
    results[3] = new TSStatus(TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());

    long reclaimedBinaryBytes =
        tvList.putAlignedValuesWithMemoryDelta(
            times, new Object[] {newValues}, bitMaps, null, 0, times.length, results);

    Assert.assertEquals(
        MemUtils.getBinarySize(oldValues[0]) + MemUtils.getBinarySize(oldValues[1]),
        reclaimedBinaryBytes);
    Assert.assertEquals(oldValues[2], tvList.getBinaryByValueIndex(2, 0));
    Assert.assertEquals(oldValues[3], tvList.getBinaryByValueIndex(3, 0));
    Assert.assertEquals(
        MemUtils.getBinarySize(newValues[0])
            + MemUtils.getBinarySize(newValues[1])
            + MemUtils.getBinarySize(oldValues[2])
            + MemUtils.getBinarySize(oldValues[3]),
        tvList.memoryBinaryChunkSize[0]);
    Assert.assertEquals(times.length, tvList.rowCount());
  }

  @Test
  public void testPrecomputedBinaryBytesMatchPerValueAccounting() {
    long[] times = new long[] {10, 20, 30, 40, 50};
    Binary[] values =
        new Binary[] {
          new Binary("aaaa", TSFileConfig.STRING_CHARSET),
          new Binary("bb", TSFileConfig.STRING_CHARSET),
          new Binary("c", TSFileConfig.STRING_CHARSET),
          new Binary("dddddd", TSFileConfig.STRING_CHARSET),
          new Binary("eeeee", TSFileConfig.STRING_CHARSET)
        };
    BitMap[] bitMaps = new BitMap[] {new BitMap(times.length)};
    bitMaps[0].mark(1);
    TSStatus[] results = new TSStatus[times.length];
    results[3] = new TSStatus(TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());

    // The reference path scans the column while appending.
    AlignedTVList scanned = AlignedTVList.newAlignedList(new ArrayList<>(List.of(TSDataType.TEXT)));
    long[] scannedBytes =
        scanned.computeAppendedBinaryBytes(
            new Object[] {values}, bitMaps, null, 0, times.length, results);
    scanned.putAlignedValuesWithMemoryDelta(
        times, new Object[] {values}, bitMaps, null, 0, times.length, results, null, scannedBytes);
    long expected =
        MemUtils.getBinarySize(values[0])
            + MemUtils.getBinarySize(values[2])
            + MemUtils.getBinarySize(values[4]);

    Assert.assertEquals(1, scannedBytes.length);
    Assert.assertEquals(expected, scannedBytes[0]);
    Assert.assertEquals(expected, scanned.memoryBinaryChunkSize[0]);

    // The same pass driven by the caller must add the identical retained payload bytes.
    AlignedTVList shared = AlignedTVList.newAlignedList(new ArrayList<>(List.of(TSDataType.TEXT)));
    long[] sharedBytes =
        shared.computeAppendedBinaryBytes(
            new Object[] {values}, bitMaps, null, 0, times.length, results);
    shared.putAlignedValuesWithMemoryDelta(
        times, new Object[] {values}, bitMaps, null, 0, times.length, results, null, sharedBytes);

    Assert.assertEquals(expected, shared.memoryBinaryChunkSize[0]);
    // Marked and failed cells are stored as null but remain rows.
    Assert.assertNull(shared.getBinaryByValueIndex(1, 0));
    Assert.assertNull(shared.getBinaryByValueIndex(3, 0));
    Assert.assertEquals(values[2], shared.getBinaryByValueIndex(2, 0));
    Assert.assertEquals(times.length, shared.rowCount());
  }

  // Equal endpoints with a different interior timestamp must append because every timestamp is
  // checked before selecting the in-place path.
  @Test
  public void testAlignedTabletWithInteriorTimestampMismatchAppends() {
    AlignedTVList tvList = AlignedTVList.newAlignedList(List.of(TSDataType.INT64));
    long[] initialTimes = new long[] {10, 20, 30};
    long[][] initialValues = new long[][] {{1, 2, 3}};
    tvList.putAlignedValues(initialTimes, initialValues, null, 0, initialTimes.length, null);

    long[] tabletTimes = new long[] {10, 21, 30};
    long[][] tabletValues = new long[][] {{4, 5, 6}};
    tvList.putAlignedValuesWithMemoryDelta(
        tabletTimes, tabletValues, null, null, 0, tabletTimes.length, null);

    Assert.assertEquals(6, tvList.rowCount());
    Assert.assertEquals(4L, tvList.getLongByValueIndex(3, 0));
    Assert.assertEquals(5L, tvList.getLongByValueIndex(4, 0));
    Assert.assertEquals(6L, tvList.getLongByValueIndex(5, 0));
  }

  // Matching sorted timestamps with a non-identity physical mapping are appended so the mapping
  // stays unchanged and the existing values remain intact.
  @Test
  public void testAlignedTabletAppendsWhenSortedRowsHavePhysicalIndexMapping() {
    AlignedTVList tvList = AlignedTVList.newAlignedList(List.of(TSDataType.INT64));
    int rowCount = ARRAY_SIZE + 3;
    long[] insertionTimes = new long[rowCount];
    long[][] insertionValues = new long[1][rowCount];
    for (int rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      insertionTimes[rowIndex] = rowCount - rowIndex;
      insertionValues[0][rowIndex] = rowIndex;
    }
    tvList.putAlignedValues(insertionTimes, insertionValues, null, 0, rowCount, null);
    tvList.sort();
    Assert.assertNotNull(tvList.getIndices());

    long[] sortedTabletTimes = new long[rowCount];
    long[][] sortedTabletValues = new long[1][rowCount];
    for (int rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      sortedTabletTimes[rowIndex] = tvList.getTime(rowIndex);
      sortedTabletValues[0][rowIndex] = sortedTabletTimes[rowIndex] + 2000L;
    }

    tvList.putAlignedValues(sortedTabletTimes, sortedTabletValues, null, 0, rowCount, null);

    Assert.assertEquals(rowCount * 2, tvList.rowCount());
    for (int rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      int physicalValueIndex = tvList.getValueIndex(rowIndex);
      Assert.assertEquals(rowIndex + 1L, tvList.getTime(rowIndex));
      Assert.assertEquals(
          rowCount - rowIndex - 1L, tvList.getLongByValueIndex(physicalValueIndex, 0));
      int appendedRowIndex = rowCount + rowIndex;
      Assert.assertEquals(rowIndex + 1L, tvList.getTime(appendedRowIndex));
      Assert.assertEquals(
          tvList.getTime(appendedRowIndex) + 2000L,
          tvList.getLongByValueIndex(tvList.getValueIndex(appendedRowIndex), 0));
    }
  }

  @Test
  public void testEmptyInputBitmapsDoNotMaterializeMemTableBitmaps() {
    AlignedTVList tvList = AlignedTVList.newAlignedList(List.of(TSDataType.INT64));
    long[] times = new long[ARRAY_SIZE];
    long[][] values = new long[1][ARRAY_SIZE];
    BitMap[] bitMaps = new BitMap[] {new BitMap(ARRAY_SIZE)};
    TSStatus[] results = new TSStatus[ARRAY_SIZE];
    for (int i = 0; i < ARRAY_SIZE; i++) {
      times[i] = i;
      values[0][i] = i;
    }

    tvList.putAlignedValues(times, values, bitMaps, 0, ARRAY_SIZE, results);

    Assert.assertNull(tvList.getBitMaps());

    Arrays.fill(results, new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    tvList.putAlignedValues(times, values, bitMaps, 0, ARRAY_SIZE, results);

    Assert.assertNull(tvList.getBitMaps());
  }

  @Test
  public void testAllNullBitmapRangeDoesNotMaterializeValuesOrOverwriteExistingBlock() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(
            new ArrayList<>(Arrays.asList(TSDataType.INT64, TSDataType.INT64)));
    // Fill a full block first so the target arrays and bitmap exist.
    long[] times = new long[ARRAY_SIZE];
    long[][] values = new long[2][ARRAY_SIZE];
    for (int i = 0; i < ARRAY_SIZE; i++) {
      times[i] = i;
      values[0][i] = i + 100L;
      values[1][i] = i + 200L;
    }
    tvList.putAlignedValues(times, values, null, 0, ARRAY_SIZE, null);

    // Append a range where every row is marked null: no value should be copied and no value
    // array should be materialized for the partially written column.
    int nullRows = 10;
    long[] nullTimes = new long[nullRows];
    long[][] nullValues = new long[2][nullRows];
    BitMap[] nullBitMaps = {new BitMap(nullRows), new BitMap(nullRows)};
    for (int i = 0; i < nullRows; i++) {
      nullTimes[i] = ARRAY_SIZE + i;
      nullBitMaps[0].mark(i);
      nullBitMaps[1].mark(i);
    }
    tvList.putAlignedValues(nullTimes, nullValues, nullBitMaps, 0, nullRows, null);

    Assert.assertEquals(ARRAY_SIZE + nullRows, tvList.rowCount());
    Assert.assertNull(tvList.getValues().get(0).get(1));
    Assert.assertNull(tvList.getValues().get(1).get(1));
    Assert.assertNull(tvList.getBitMaps());
    for (int i = 0; i < nullRows; i++) {
      Assert.assertTrue(tvList.isNullValue(ARRAY_SIZE + i, 0));
      Assert.assertTrue(tvList.isNullValue(ARRAY_SIZE + i, 1));
    }
    // Existing rows keep their values and bitmap bits.
    for (int i = 0; i < ARRAY_SIZE; i++) {
      Assert.assertFalse(tvList.isNullValue(i, 0));
      Assert.assertEquals(i + 100L, tvList.getLongByValueIndex(i, 0));
    }
  }

  @Test
  public void testMixedBitmapRangeAfterExistingDataKeepsNonNullValues() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(new ArrayList<>(Arrays.asList(TSDataType.INT64)));
    long[] times = new long[ARRAY_SIZE];
    long[][] values = new long[1][ARRAY_SIZE];
    for (int i = 0; i < ARRAY_SIZE; i++) {
      times[i] = i;
      values[0][i] = i;
    }
    tvList.putAlignedValues(times, values, null, 0, ARRAY_SIZE, null);

    int appendedRows = 20;
    long[] appendedTimes = new long[appendedRows];
    long[][] appendedValues = new long[1][appendedRows];
    BitMap[] bitMaps = {new BitMap(appendedRows)};
    for (int i = 0; i < appendedRows; i++) {
      appendedTimes[i] = ARRAY_SIZE + i;
      appendedValues[0][i] = 1000L + i;
      if (i % 2 == 0) {
        bitMaps[0].mark(i);
      }
    }
    tvList.putAlignedValues(appendedTimes, appendedValues, bitMaps, 0, appendedRows, null);

    for (int i = 0; i < appendedRows; i++) {
      int row = ARRAY_SIZE + i;
      if (i % 2 == 0) {
        Assert.assertTrue(tvList.isNullValue(row, 0));
      } else {
        Assert.assertFalse(tvList.isNullValue(row, 0));
        Assert.assertEquals(1000L + i, tvList.getLongByValueIndex(row, 0));
      }
    }
  }

  @Test
  public void testPrimitiveArraysAreAllocatedOnFirstWrite() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(
            new ArrayList<>(Arrays.asList(TSDataType.INT64, TSDataType.INT64)));
    for (int i = 0; i <= ARRAY_SIZE; i++) {
      tvList.putAlignedValue(i, new Object[] {(long) i, null});
    }

    Assert.assertNotNull(tvList.getValues().get(0).get(0));
    Assert.assertNotNull(tvList.getValues().get(0).get(1));
    Assert.assertNull(tvList.getValues().get(1).get(0));
    Assert.assertNull(tvList.getValues().get(1).get(1));

    tvList.putAlignedValue(ARRAY_SIZE + 1L, new Object[] {null, 1L});

    Assert.assertNull(tvList.getValues().get(1).get(0));
    Assert.assertNotNull(tvList.getValues().get(1).get(1));
    Assert.assertTrue(tvList.isNullValue(0, 1));
    Assert.assertEquals(1, tvList.getLongByValueIndex(ARRAY_SIZE + 1, 1));

    long ramSizeBeforeExtension = tvList.calculateRamSize().getRamSize();
    long containerBeforeExtension = tvList.calculateContainerRamCost(null);
    tvList.extendColumn(TSDataType.INT32);

    Assert.assertNull(tvList.getValues().get(2).get(0));
    Assert.assertNull(tvList.getValues().get(2).get(1));
    Assert.assertNull(tvList.getBitMaps().get(2));
    // extendColumn only adds the N-wide container overhead of the new column; neither a value
    // array nor a bitmap is materialized.
    Assert.assertEquals(
        ramSizeBeforeExtension + tvList.calculateContainerRamCost(null) - containerBeforeExtension,
        tvList.calculateRamSize().getRamSize());

    long ramSizeBeforeExtendedColumnMaterialization = tvList.calculateRamSize().getRamSize();
    tvList.putAlignedValue(ARRAY_SIZE + 2L, new Object[] {null, null, 2});

    Assert.assertNull(tvList.getValues().get(2).get(0));
    Assert.assertNotNull(tvList.getValues().get(2).get(1));
    Assert.assertNull(tvList.getBitMaps().get(2).get(0));
    Assert.assertNotNull(tvList.getBitMaps().get(2).get(1));
    Assert.assertTrue(tvList.getBitMaps().get(2).get(1).isMarked(0));
    Assert.assertTrue(tvList.getBitMaps().get(2).get(1).isMarked(1));
    Assert.assertFalse(tvList.getBitMaps().get(2).get(1).isMarked(2));
    Assert.assertTrue(tvList.isNullValue(0, 2));
    Assert.assertFalse(tvList.isNullValue(ARRAY_SIZE + 2, 2));
    Assert.assertEquals(2, tvList.getIntByValueIndex(ARRAY_SIZE + 2, 2));
    // Only the written block's slot array and bitmap are charged.
    Assert.assertEquals(
        AlignedTVList.primitiveArrayMemCost(TSDataType.INT32)
            + RamUsageEstimator.sizeOfObjectArray(2)
            + AlignedTVList.bitmapRamCost()
            + LazyBlockList.instanceRamCost()
            + 2 * LazyBlockList.materializedInstanceRamCost()
            + RamUsageEstimator.sizeOfObjectArray(2),
        tvList.calculateRamSize().getRamSize() - ramSizeBeforeExtendedColumnMaterialization);
  }

  @Test
  public void testCalculateRamSizeCountsMaterializedPrimitiveArrays() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT64, TSDataType.INT64));
    for (int i = 0; i <= ARRAY_SIZE; i++) {
      tvList.putAlignedValue(i, new Object[] {(long) i, null});
    }

    long ramSizeBeforeMaterialization = tvList.calculateRamSize().getRamSize();
    tvList.putAlignedValue(ARRAY_SIZE + 1L, new Object[] {1L, 1L});

    // Only the second column's slot array and bitmap are charged.
    Assert.assertEquals(
        AlignedTVList.primitiveArrayMemCost(TSDataType.INT64)
            + RamUsageEstimator.sizeOfObjectArray(2)
            + AlignedTVList.bitmapRamCost()
            + AlignedTVList.listRamCostWithReferences(tvList.getBitMaps())
            + LazyBlockList.instanceRamCost()
            + 2 * LazyBlockList.materializedInstanceRamCost()
            + RamUsageEstimator.sizeOfObjectArray(2),
        tvList.calculateRamSize().getRamSize() - ramSizeBeforeMaterialization);

    Assert.assertEquals(
        tvList.calculateRamSize().getRamSize(), tvList.clone().calculateRamSize().getRamSize());
    Assert.assertEquals(
        tvList.calculateRamSize().getRamSize(),
        tvList.cloneForFlushSort().calculateRamSize().getRamSize());

    AlignedTVList projectedTvList =
        (AlignedTVList) tvList.getTvListByColumnIndex(List.of(1), List.of(TSDataType.INT64), false);
    Assert.assertEquals(
        (long) projectedTvList.getValues().get(0).size()
                * projectedTvList.alignedTvListArrayMemCostWithoutPrimitiveArrays()
            + AlignedTVList.primitiveArrayMemCost(TSDataType.INT64)
            + AlignedTVList.bitmapRamCost()
            + projectedTvList.calculateContainerRamCost(null),
        projectedTvList.calculateRamSize().getRamSize());

    tvList.clear();
    // clear() keeps the N-wide containers for reuse, so only the retained (empty) container
    // baseline remains charged; no per-block, materialized-array or bitmap payload is left.
    Assert.assertEquals(
        tvList.calculateContainerRamCost(null), tvList.calculateRamSize().getRamSize());
  }

  @Test
  public void testCalculateRamSizeExcludesUnallocatedPrimitiveArrays() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT64, TSDataType.INT64));
    for (int i = 0; i <= ARRAY_SIZE; i++) {
      tvList.putAlignedValue(i, new Object[] {(long) i, null});
    }

    int blockCount = tvList.getValues().get(0).size();
    // The second column is never materialized (only nulls were written), so only the first
    // column's primitive arrays are charged; the N-wide container baseline is added once.
    long expectedRamSize =
        (long) blockCount * tvList.alignedTvListArrayMemCostWithoutPrimitiveArrays()
            + (long) blockCount * AlignedTVList.primitiveArrayMemCost(TSDataType.INT64)
            + tvList.calculateContainerRamCost(null);

    Assert.assertEquals(expectedRamSize, tvList.calculateRamSize().getRamSize());
    Assert.assertNull(tvList.getBitMaps());
  }

  @Test
  public void testBatchDoesNotAllocateAllNullPrimitiveArray() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT64, TSDataType.INT64));
    long[] times = new long[ARRAY_SIZE];
    long[][] values = new long[2][ARRAY_SIZE];
    BitMap[] bitMaps = new BitMap[] {null, new BitMap(ARRAY_SIZE)};
    bitMaps[1].markAll();
    for (int i = 0; i < ARRAY_SIZE; i++) {
      times[i] = i;
      values[0][i] = i;
      values[1][i] = i;
    }

    tvList.putAlignedValues(times, values, bitMaps, 0, ARRAY_SIZE, null);

    Assert.assertNotNull(tvList.getValues().get(0).get(0));
    Assert.assertNull(tvList.getValues().get(1).get(0));
    Assert.assertNull(tvList.getBitMaps());
    Assert.assertTrue(tvList.isNullValue(ARRAY_SIZE - 1, 1));
  }

  @Test
  public void testImplicitNullBlocksAndAllValueDeletedMap() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT64, TSDataType.INT64));
    for (int i = 0; i <= ARRAY_SIZE; i++) {
      tvList.putAlignedValue(i, new Object[] {null, null});
    }

    Assert.assertNull(tvList.getBitMaps());
    Assert.assertNull(tvList.getValues().get(0).get(0));
    Assert.assertNull(tvList.getValues().get(0).get(1));
    Assert.assertNull(tvList.getValues().get(1).get(0));
    Assert.assertNull(tvList.getValues().get(1).get(1));
    BitMap allValueDeletedMap = tvList.getAllValueColDeletedMap();
    for (int i = 0; i <= ARRAY_SIZE; i++) {
      Assert.assertTrue(allValueDeletedMap.isMarked(i));
    }

    tvList.putAlignedValue(ARRAY_SIZE + 1L, new Object[] {1L, null});
    tvList.putAlignedValue(ARRAY_SIZE + 2L, new Object[] {null, 2L});

    Assert.assertNull(tvList.getBitMaps().get(0).get(0));
    Assert.assertNull(tvList.getBitMaps().get(1).get(0));
    Assert.assertNotNull(tvList.getBitMaps().get(0).get(1));
    Assert.assertNotNull(tvList.getBitMaps().get(1).get(1));
    allValueDeletedMap = tvList.getAllValueColDeletedMap();
    for (int i = 0; i <= ARRAY_SIZE; i++) {
      Assert.assertTrue(allValueDeletedMap.isMarked(i));
    }
    Assert.assertFalse(allValueDeletedMap.isMarked(ARRAY_SIZE + 1));
    Assert.assertFalse(allValueDeletedMap.isMarked(ARRAY_SIZE + 2));
  }

  @Test
  public void testDeletingImplicitNullColumnDoesNotMaterializeBitmaps() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT64, TSDataType.INT64));
    for (int i = 0; i < ARRAY_SIZE; i++) {
      tvList.putAlignedValue(i, new Object[] {(long) i, null});
    }

    Assert.assertEquals(0, (int) tvList.delete(0, ARRAY_SIZE - 1L, 1).left);
    Assert.assertNull(tvList.getBitMaps());
    tvList.deleteColumn(1);
    Assert.assertNull(tvList.getBitMaps());

    tvList.deleteColumn(0);
    Assert.assertNotNull(tvList.getBitMaps().get(0).get(0));
    Assert.assertNull(tvList.getBitMaps().get(1));
    for (int i = 0; i < ARRAY_SIZE; i++) {
      Assert.assertTrue(tvList.isNullValue(i, 0));
      Assert.assertTrue(tvList.isNullValue(i, 1));
    }
  }

  @Test
  public void testAllValueDeletedMapMatchesPerColumnNullState() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(
            Arrays.asList(TSDataType.INT64, TSDataType.INT64, TSDataType.INT64));
    int rowCount = ARRAY_SIZE * 2 + 7;
    for (int row = 0; row < rowCount; row++) {
      tvList.putAlignedValue(
          row,
          new Object[] {
            row % 3 == 0 ? null : (long) row,
            row % 5 == 0 ? null : (long) row,
            row < ARRAY_SIZE || row % 7 == 0 ? null : (long) row
          });
    }

    BitMap allValueDeletedMap = tvList.getAllValueColDeletedMap();
    for (int row = 0; row < rowCount; row++) {
      boolean allNull = true;
      for (int column = 0; column < 3; column++) {
        allNull &= tvList.isNullValue(row, column);
      }
      Assert.assertEquals(allNull, allValueDeletedMap != null && allValueDeletedMap.isMarked(row));
    }
  }

  @Test
  public void testHasAnyNonNullValueMatchesAllValueDeletedMap() {
    // Every implicit-null shape must agree with the row bitmap: all-null rows only.
    AlignedTVList allNull =
        AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT64, TSDataType.INT64));
    for (int i = 0; i <= ARRAY_SIZE; i++) {
      allNull.putAlignedValue(i, new Object[] {null, null});
    }
    Assert.assertFalse(allNull.hasAnyNonNullValue());
    Assert.assertTrue(allNull.getAllValueColDeletedMap().isAllMarked());

    allNull.putAlignedValue(ARRAY_SIZE + 1L, new Object[] {1L, null});
    Assert.assertTrue(allNull.hasAnyNonNullValue());

    // Mixed nulls across columns and an implicitly null open-block tail.
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(
            Arrays.asList(TSDataType.INT64, TSDataType.TEXT, TSDataType.INT64));
    int rowCount = ARRAY_SIZE * 2 + 7;
    for (int row = 0; row < rowCount; row++) {
      tvList.putAlignedValue(
          row,
          new Object[] {
            row % 3 == 0 ? null : (long) row,
            row % 5 == 0 ? null : new Binary("v" + row, TSFileConfig.STRING_CHARSET),
            row < ARRAY_SIZE || row % 7 == 0 ? null : (long) row
          });
    }
    BitMap allValueDeletedMap = tvList.getAllValueColDeletedMap();
    Assert.assertEquals(
        allValueDeletedMap != null && !allValueDeletedMap.isAllMarked(),
        tvList.hasAnyNonNullValue());

    // Deleting every value leaves no non-null cell even though the rows remain.
    tvList.delete(tvList.getTime(0), tvList.getTime(rowCount - 1));
    for (int row = 0; row < rowCount; row++) {
      for (int column = 0; column < 3; column++) {
        Assert.assertTrue(tvList.isNullValue(row, column));
      }
    }
    Assert.assertFalse(tvList.hasAnyNonNullValue());
    Assert.assertTrue(tvList.getAllValueColDeletedMap().isAllMarked());
  }

  @Test
  public void testNullPrimitiveArrayCanBeClonedAndSerialized() throws IOException {
    // Entirely null blocks must remain lazy during cloning and retain WAL placeholders.
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(Arrays.asList(TSDataType.TEXT, TSDataType.INT64));
    for (int i = 0; i <= ARRAY_SIZE; i++) {
      tvList.putAlignedValue(i, new Object[] {null, null});
    }
    tvList.putAlignedValue(
        ARRAY_SIZE + 1L, new Object[] {new Binary("value", TSFileConfig.STRING_CHARSET), 1L});

    AlignedTVList clonedTvList = tvList.clone();
    Assert.assertNull(clonedTvList.getValues().get(0).get(0));
    Assert.assertNull(clonedTvList.getValues().get(1).get(0));
    Assert.assertEquals("[null, null]", clonedTvList.getAlignedValue(0).toString());
    Assert.assertEquals("[value, 1]", clonedTvList.getAlignedValue(ARRAY_SIZE + 1).toString());

    WALByteBufferForTest walBuffer =
        new WALByteBufferForTest(ByteBuffer.allocate(tvList.serializedSize()));
    tvList.serializeToWAL(walBuffer);
    Assert.assertEquals(tvList.serializedSize(), walBuffer.getBuffer().position());
    AlignedTVList deserializedTvList =
        AlignedTVList.deserialize(
            new DataInputStream(new ByteArrayInputStream(walBuffer.getBuffer().array())));

    Assert.assertEquals(tvList.rowCount(), deserializedTvList.rowCount());
    Assert.assertEquals("[null, null]", deserializedTvList.getAlignedValue(0).toString());
    Assert.assertEquals(
        "[value, 1]", deserializedTvList.getAlignedValue(ARRAY_SIZE + 1).toString());
  }

  @Test
  public void testNullBlocksSerializeForAllScalarTypes() throws IOException {
    // Cover every WAL scalar writer with an unmaterialized block and a later real value.
    List<TSDataType> dataTypes =
        Arrays.asList(
            TSDataType.BOOLEAN,
            TSDataType.INT32,
            TSDataType.DATE,
            TSDataType.INT64,
            TSDataType.TIMESTAMP,
            TSDataType.FLOAT,
            TSDataType.DOUBLE,
            TSDataType.TEXT,
            TSDataType.STRING,
            TSDataType.BLOB,
            TSDataType.OBJECT);
    Binary binary = new Binary("value", TSFileConfig.STRING_CHARSET);
    Object[] rowValues = {true, 7, 20260908, 9L, 10L, 1.25F, 2.5D, binary, binary, binary, binary};
    AlignedTVList list = AlignedTVList.newAlignedList(dataTypes);
    for (int row = 0; row <= ARRAY_SIZE; row++) {
      list.putAlignedValue(row, new Object[dataTypes.size()]);
    }
    list.putAlignedValue(ARRAY_SIZE + 1L, rowValues);
    AlignedTVList cloned = list.clone();
    for (int column = 0; column < dataTypes.size(); column++) {
      Assert.assertNull(cloned.getValues().get(column).get(0));
    }

    WALByteBufferForTest buffer =
        new WALByteBufferForTest(ByteBuffer.allocate(list.serializedSize()));
    list.serializeToWAL(buffer);
    Assert.assertEquals(list.serializedSize(), buffer.getBuffer().position());
    DataInputStream stream =
        new DataInputStream(new ByteArrayInputStream(buffer.getBuffer().array()));
    AlignedTVList restored = AlignedTVList.deserialize(stream);
    Assert.assertEquals(-1, stream.read());
    Assert.assertEquals(list.rowCount(), restored.rowCount());
    for (int row = 0; row <= ARRAY_SIZE; row++) {
      for (int column = 0; column < dataTypes.size(); column++) {
        Assert.assertTrue(restored.isNullValue(row, column));
      }
    }
    Assert.assertEquals(
        list.getAlignedValue(ARRAY_SIZE + 1).toString(),
        restored.getAlignedValue(ARRAY_SIZE + 1).toString());
  }

  // A delete may precede many appends. Older snapshots only stored the bytes covering the
  // rows present at deletion, so later rows must be restored as live.
  @Test
  public void testRestoreShortTimeDeletionBitmap() throws IOException {
    int rows = 203;
    AlignedTVList list = AlignedTVList.newAlignedList(Collections.singletonList(TSDataType.INT64));
    for (int row = 0; row < rows; row++) {
      list.putAlignedValue(row, new Object[] {(long) row});
      if (row == 2) {
        list.deleteTime(1, 1);
      }
    }
    WALByteBufferForTest buffer =
        new WALByteBufferForTest(ByteBuffer.allocate(list.serializedSize()));
    list.serializeToWAL(buffer);
    ByteBuffer snapshot = buffer.getBuffer();
    Assert.assertEquals(list.serializedSize(), snapshot.position());
    // Locate the deletion bitmap after the vector header, times, values and null flags.
    int lengthOffset = 3 * Byte.BYTES + 2 * Integer.BYTES + rows * (2 * Long.BYTES + Byte.BYTES);
    Assert.assertEquals(1, snapshot.get(lengthOffset - 1));
    int length = snapshot.getInt(lengthOffset);
    Assert.assertEquals(snapshot.position(), lengthOffset + Integer.BYTES + length);
    // Reproduce the single-byte bitmap of a legacy snapshot even if the writer pads it.
    snapshot.putInt(lengthOffset, 1);
    DataInputStream stream =
        new DataInputStream(
            new ByteArrayInputStream(snapshot.array(), 0, lengthOffset + Integer.BYTES + 1));
    AlignedTVList restored = AlignedTVList.deserialize(stream);
    Assert.assertEquals(-1, stream.read());
    for (int row = 0; row < rows; row++) {
      Assert.assertEquals(row == 1, restored.isTimeDeleted(row));
    }
    Assert.assertEquals(rows - 1, restored.deleteTime(0, rows - 1));
    Assert.assertTrue(restored.isAllDeleted());
    Assert.assertEquals(BitMap.getSizeOfBytes(rows), length);
  }

  // Sorting reverses the order across two blocks. WAL must align values, sparse nulls and a
  // time deletion with their timestamps, including the missing first physical Binary block.
  @Test
  public void testSortedSnapshotPreservesValuesAndDeletions() throws IOException {
    AlignedTVList list =
        AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT32, TSDataType.TEXT));
    Binary text = new Binary("last", TSFileConfig.STRING_CHARSET);
    for (int row = 0; row <= ARRAY_SIZE; row++) {
      list.putAlignedValue(ARRAY_SIZE - row, new Object[] {row, row == ARRAY_SIZE ? text : null});
    }
    list.deleteTime(1, 1);
    list.sort();
    WALByteBufferForTest buffer =
        new WALByteBufferForTest(ByteBuffer.allocate(list.serializedSize()));
    list.serializeToWAL(buffer);
    Assert.assertEquals(list.serializedSize(), buffer.getBuffer().position());
    DataInputStream stream =
        new DataInputStream(new ByteArrayInputStream(buffer.getBuffer().array()));
    AlignedTVList restored = AlignedTVList.deserialize(stream);
    Assert.assertEquals(-1, stream.read());
    Assert.assertEquals(ARRAY_SIZE + 1, restored.rowCount());
    for (int row = 0; row <= ARRAY_SIZE; row++) {
      Assert.assertEquals(row, restored.getTime(row));
      Assert.assertEquals(row == 1, restored.isTimeDeleted(row));
      Assert.assertEquals(row == 1, restored.isNullValue(row, 0));
      if (row != 1) {
        Assert.assertEquals(ARRAY_SIZE - row, restored.getIntByValueIndex(row, 0));
      }
      Assert.assertEquals(row != 0, restored.isNullValue(row, 1));
    }
    Assert.assertEquals(text, restored.getBinaryByValueIndex(0, 1));
  }

  @Test
  public void testSerializedSizeIncludesDeletedTimeBitmap() throws IOException {
    AlignedTVList list = AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT64));
    for (int i = 0; i < ARRAY_SIZE + 3; i++) {
      list.putAlignedValue(i, new Object[] {(long) i});
    }
    list.deleteTime(1, ARRAY_SIZE);
    // Exact allocation used by WAL must include both values and the deleted-time bitmap.
    WALByteBufferForTest buffer =
        new WALByteBufferForTest(ByteBuffer.allocate(list.serializedSize()));
    list.serializeToWAL(buffer);
    Assert.assertEquals(list.serializedSize(), buffer.getBuffer().position());
    DataInputStream stream =
        new DataInputStream(new ByteArrayInputStream(buffer.getBuffer().array()));
    AlignedTVList restored = AlignedTVList.deserialize(stream);
    Assert.assertEquals(-1, stream.read());
    Assert.assertEquals(list.rowCount(), restored.rowCount());
    Assert.assertEquals(
        list.getAlignedValue(ARRAY_SIZE + 2).toString(),
        restored.getAlignedValue(ARRAY_SIZE + 2).toString());
    for (int i = 0; i < list.rowCount(); i++) {
      Assert.assertEquals(list.isTimeDeleted(i), restored.isTimeDeleted(i));
    }
  }

  @Test
  public void testClone() {
    List<TSDataType> dataTypes = new ArrayList<>();
    BitMap[] bitMaps = new BitMap[5];
    for (int i = 0; i < 5; i++) {
      dataTypes.add(TSDataType.INT64);
      bitMaps[i] = new BitMap(1001);
    }
    AlignedTVList tvList = AlignedTVList.newAlignedList(dataTypes);
    long[][] vectorArray = new long[5][1001];
    List<Long> timeList = new ArrayList<>();
    for (int i = 1000; i >= 0; i--) {
      timeList.add((long) i);
      for (int j = 0; j < 5; j++) {
        vectorArray[j][i] = (long) i;
        if (i % 100 == 0) {
          bitMaps[j].mark(i);
        }
      }
    }

    tvList.putAlignedValues(
        ArrayUtils.toPrimitive(timeList.toArray(new Long[0])), vectorArray, bitMaps, 0, 1000, null);

    AlignedTVList clonedTvList = tvList.clone();
    for (long i = 0; i < tvList.rowCount; i++) {
      Assert.assertEquals(tvList.getTime((int) i), clonedTvList.getTime((int) i));
      Assert.assertEquals(
          tvList.getAlignedValue((int) i).toString(),
          clonedTvList.getAlignedValue((int) i).toString());
      for (int column = 0; i < 5; i++) {
        Assert.assertEquals(
            tvList.isNullValue((int) i, column), clonedTvList.isNullValue((int) i, column));
      }
    }

    for (int i = 0; i < dataTypes.size(); i++) {
      Assert.assertEquals(tvList.memoryBinaryChunkSize[i], clonedTvList.memoryBinaryChunkSize[i]);
    }
  }

  @Test
  public void testCalculateChunkSize() {
    List<TSDataType> dataTypes = new ArrayList<>();
    dataTypes.add(TSDataType.INT32);
    dataTypes.add(TSDataType.TEXT);
    AlignedTVList tvList = AlignedTVList.newAlignedList(dataTypes);

    for (int i = 0; i < 10; i++) {
      Object[] value = new Object[2];
      value[0] = i;
      value[1] = new Binary(String.valueOf(i), TSFileConfig.STRING_CHARSET);
      tvList.putAlignedValue(i, value);
    }

    Assert.assertEquals(tvList.memoryBinaryChunkSize[0], 0);
    Assert.assertEquals(tvList.memoryBinaryChunkSize[1], 360);

    Object[] vectorArray = new Object[2];
    BitMap[] bitMaps = new BitMap[2];

    vectorArray[0] = new int[10];
    vectorArray[1] = new Binary[10];
    bitMaps[0] = new BitMap(10);
    bitMaps[1] = new BitMap(10);

    List<Long> timeList = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      timeList.add((long) i + 10);
      ((int[]) vectorArray[0])[i] = i;
      ((Binary[]) vectorArray[1])[i] = new Binary(String.valueOf(i), TSFileConfig.STRING_CHARSET);

      if (i % 2 == 0) {
        bitMaps[1].mark(i);
      }
    }

    tvList.putAlignedValues(
        ArrayUtils.toPrimitive(timeList.toArray(new Long[0])), vectorArray, bitMaps, 0, 10, null);
    Assert.assertEquals(tvList.memoryBinaryChunkSize[1], 540);

    tvList.delete(5, 15);
    Assert.assertEquals(tvList.memoryBinaryChunkSize[1], 540);

    tvList.deleteColumn(0);
    Assert.assertEquals(tvList.memoryBinaryChunkSize.length, 2);
    Assert.assertEquals(tvList.memoryBinaryChunkSize[0], 0);

    tvList.extendColumn(TSDataType.INT32);
    Assert.assertEquals(tvList.memoryBinaryChunkSize.length, 3);
    Assert.assertEquals(tvList.memoryBinaryChunkSize[0], 0);

    tvList.extendColumn(TSDataType.TEXT);
    Assert.assertEquals(tvList.memoryBinaryChunkSize.length, 4);
    Assert.assertEquals(tvList.memoryBinaryChunkSize[0], 0);
    Assert.assertEquals(tvList.memoryBinaryChunkSize[1], 540);

    tvList.delete(4, 6);
    Assert.assertEquals(tvList.memoryBinaryChunkSize.length, 4);
    Assert.assertEquals(tvList.memoryBinaryChunkSize[0], 0);
    Assert.assertEquals(tvList.memoryBinaryChunkSize[1], 540);

    tvList.clear();
    Assert.assertEquals(tvList.memoryBinaryChunkSize[0], 0);
    Assert.assertEquals(tvList.memoryBinaryChunkSize[1], 0);
  }

  @Test
  public void testMovesUnclonedColumns() {
    List<TSDataType> dataTypes = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      dataTypes.add(TSDataType.INT64);
    }
    AlignedTVList tvList = AlignedTVList.newAlignedList(dataTypes);
    tvList.putAlignedValue(0, new Object[] {1L, 2L, null});

    Set<Integer> columnsToClone = Collections.singleton(1);
    long retainedRamSize = tvList.calculateRamSize(columnsToClone).getRamSize();
    AlignedTVList.PartialClonePlan partialClonePlan = tvList.preparePartialClone(columnsToClone);
    AlignedTVList clonedTvList = partialClonePlan.getCloneList();

    Assert.assertNotNull(tvList.getValues().get(0));
    Assert.assertNotNull(tvList.getValues().get(2));
    Assert.assertEquals(1L, tvList.getLongByValueIndex(0, 0));
    Assert.assertTrue(tvList.isNullValue(0, 2));
    Assert.assertEquals(2L, clonedTvList.getLongByValueIndex(0, 1));

    partialClonePlan.commit();

    Assert.assertNull(tvList.getValues().get(0));
    // Both non-retained columns were moved out of the source, including the never-written one.
    Assert.assertNull(tvList.getValues().get(2));
    Assert.assertTrue(tvList.isNullValue(0, 0));
    Assert.assertTrue(tvList.isNullValue(0, 2));
    Assert.assertEquals(1L, clonedTvList.getLongByValueIndex(0, 0));
    Assert.assertEquals(2L, clonedTvList.getLongByValueIndex(0, 1));
    Assert.assertTrue(clonedTvList.isNullValue(0, 2));
    Assert.assertEquals(retainedRamSize, tvList.calculateRamSize().getRamSize());
  }

  @Test
  public void testPartialRamSizeScalesWithRetainedColumns() {
    int columnCount = 256;
    List<TSDataType> dataTypes = new ArrayList<>(columnCount);
    Object[] values = new Object[columnCount];
    for (int i = 0; i < columnCount; i++) {
      dataTypes.add(TSDataType.INT64);
      values[i] = (long) i;
    }

    AlignedTVList tvList = AlignedTVList.newAlignedList(dataTypes);
    tvList.putAlignedValue(1, values);
    Set<Integer> retainedColumns = Collections.singleton(0);
    long retainedRamSize = tvList.calculateRamSize(retainedColumns).getRamSize();
    long fullRamSize = tvList.calculateRamSize().getRamSize();

    // The N-wide container baseline is retained regardless of how many columns are cloned, so
    // exclude it to verify that the per-column payload scales with the retained column count:
    // keeping 1 of 256 columns must cost far less than the full list.
    long retainedPayload = retainedRamSize - tvList.calculateContainerRamCost(retainedColumns);
    long fullPayload = fullRamSize - tvList.calculateContainerRamCost(null);
    Assert.assertTrue(retainedPayload < fullPayload / 64);

    AlignedTVList.PartialClonePlan plan = tvList.preparePartialClone(retainedColumns);
    plan.commit();
    Assert.assertEquals(retainedRamSize, tvList.calculateRamSize().getRamSize());
  }

  @Test
  public void testPartialReservationMatchesCleanupCalculation() {
    for (boolean createIndices : new boolean[] {false, true}) {
      for (boolean retainValueColumn : new boolean[] {false, true}) {
        AlignedTVList tvList =
            AlignedTVList.newAlignedList(
                new ArrayList<>(
                    Arrays.asList(TSDataType.INT64, TSDataType.INT64, TSDataType.INT64)));
        for (int i = 0; i <= ARRAY_SIZE; i++) {
          long time = createIndices ? ARRAY_SIZE - i : i;
          tvList.putAlignedValue(
              time, new Object[] {(long) i, i % 2 == 0 ? null : (long) i, (long) i});
        }
        if (createIndices) {
          Assert.assertFalse(tvList.isSorted());
          tvList.sort();
          Assert.assertNotNull(tvList.getIndices());
        } else {
          Assert.assertNull(tvList.getIndices());
        }

        Set<Integer> retainedColumns =
            retainValueColumn ? Collections.singleton(1) : Collections.emptySet();
        long reservedMemoryBytes = tvList.calculateRamSize(retainedColumns).getRamSize();
        tvList.setReservedMemoryBytes(reservedMemoryBytes);

        AlignedTVList.PartialClonePlan plan = tvList.preparePartialClone(retainedColumns);
        plan.commit();

        long cleanupMemoryBytes = tvList.calculateRamSize().getRamSize();
        String scenario =
            String.format(
                "createIndices=%s, retainValueColumn=%s", createIndices, retainValueColumn);
        Assert.assertEquals(scenario, reservedMemoryBytes, cleanupMemoryBytes);
        Assert.assertEquals(scenario, tvList.getReservedMemoryBytes(), cleanupMemoryBytes);
      }
    }
  }

  @Test
  public void testPartialCloneFailureLeavesSourceUntouched() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(
            Arrays.asList(TSDataType.INT64, TSDataType.INT64, TSDataType.INT64));
    // Materialize the first column before writing a null so master creates its lazy bitmap.
    tvList.putAlignedValue(0, new Object[] {1L, 2L, 3L});
    tvList.putAlignedValue(1, new Object[] {null, 4L, 5L});

    List<Object> firstColumnValues = tvList.getValues().get(0);
    List<Object> secondColumnValues = tvList.getValues().get(1);
    List<Object> thirdColumnValues = tvList.getValues().get(2);
    List<BitMap> firstColumnBitMaps = tvList.getBitMaps().get(0);
    Object invalidThirdColumnArray = new int[ARRAY_SIZE];
    thirdColumnValues.set(0, invalidThirdColumnArray);

    Set<Integer> columnsToClone = new HashSet<>(Arrays.asList(0, 1, 2));
    Assert.assertThrows(ClassCastException.class, () -> tvList.preparePartialClone(columnsToClone));

    Assert.assertSame(firstColumnValues, tvList.getValues().get(0));
    Assert.assertSame(secondColumnValues, tvList.getValues().get(1));
    Assert.assertSame(thirdColumnValues, tvList.getValues().get(2));
    Assert.assertSame(invalidThirdColumnArray, tvList.getValues().get(2).get(0));
    Assert.assertSame(firstColumnBitMaps, tvList.getBitMaps().get(0));
    Assert.assertTrue(tvList.isNullValue(1, 0));
    Assert.assertEquals(2L, tvList.getLongByValueIndex(0, 1));
  }

  @Test
  public void testReleaseNonQueryColumnsWithBitmaps() {
    List<TSDataType> dataTypes = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      dataTypes.add(TSDataType.INT64);
    }
    AlignedTVList tvList = AlignedTVList.newAlignedList(dataTypes);
    for (int i = 0; i < 100; i++) {
      Object[] values = new Object[3];
      values[0] = (long) i;
      // Alternate non-null and null values so the lazily allocated value array and bitmap both
      // exist in every block.
      values[1] = i % 2 == 0 ? (long) i : null;
      values[2] = (long) (i * 100);
      tvList.putAlignedValue(i, values);
    }

    // Verify bitmaps were created for column 1
    Assert.assertNotNull(tvList.getBitMaps());
    Assert.assertNotNull(tvList.getBitMaps().get(1));

    // Keep only column 0 and 2, release column 1
    Set<Integer> columnsToKeep = new HashSet<>(Arrays.asList(0, 2));
    tvList.releaseNonQueryColumns(columnsToKeep);

    // Verify column 1 is released
    Assert.assertNull(tvList.getValues().get(1));
    Assert.assertNull(tvList.getBitMaps().get(1));

    // Verify columns 0 and 2 are intact
    Assert.assertFalse(tvList.getValues().get(0).isEmpty());
    Assert.assertFalse(tvList.getValues().get(2).isEmpty());
    for (int i = 0; i < 100; i++) {
      Assert.assertEquals((long) i, tvList.getLongByValueIndex(i, 0));
      Assert.assertEquals((long) (i * 100), tvList.getLongByValueIndex(i, 2));
    }
  }

  @Test
  public void testAccountedRamSizeLifecycleOnDeserializeAndClear() throws IOException {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT64, TSDataType.INT32));
    Assert.assertFalse(tvList.isRamSizeAccounted());
    tvList.putAlignedValue(10L, new Object[] {1L, 2});
    tvList.putAlignedValue(5L, new Object[] {3L, 4});

    ByteBuffer buffer = ByteBuffer.allocate(tvList.serializedSize());
    tvList.serializeToWAL(new WALByteBufferForTest(buffer));
    buffer.flip();

    AlignedTVList restored =
        AlignedTVList.deserialize(
            new DataInputStream(new ByteArrayInputStream(buffer.array(), 0, buffer.limit())));
    Assert.assertTrue(restored.isRamSizeAccounted());
    Assert.assertEquals(restored.getArrayRamSize(), restored.getAccountedArrayRamSize());
    Assert.assertEquals(restored.getStructureRamSize(), restored.getAccountedStructureRamSize());

    Assert.assertThrows(
        IllegalArgumentException.class, () -> restored.setAccountedRamSize(-1L, 0L));
    Assert.assertThrows(
        IllegalArgumentException.class, () -> restored.setAccountedRamSize(0L, -1L));

    restored.setAccountedRamSize(128L, 256L);
    Assert.assertTrue(restored.isRamSizeAccounted());
    Assert.assertEquals(128L, restored.getAccountedArrayRamSize());
    Assert.assertEquals(256L, restored.getAccountedStructureRamSize());

    restored.clear();
    Assert.assertFalse(restored.isRamSizeAccounted());
    Assert.assertEquals(0L, restored.getAccountedArrayRamSize());
    Assert.assertEquals(0L, restored.getAccountedStructureRamSize());
    tvList.clear();
  }

  @Test
  public void testAccountedRamSizePreservedAcrossCloneAndPartialClone() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(Arrays.asList(TSDataType.INT64, TSDataType.INT32));
    tvList.putAlignedValue(10L, new Object[] {1L, 2});
    tvList.putAlignedValue(5L, new Object[] {3L, 4});

    // Unaccounted TVList stays unaccounted across clone.
    AlignedTVList unaccountedClone = tvList.clone();
    Assert.assertFalse(unaccountedClone.isRamSizeAccounted());
    unaccountedClone.clear();

    // Accounted TVList carries its reconciled MemTable baseline onto both full and partial clones.
    tvList.setAccountedRamSize(512L, 1024L);
    AlignedTVList fullClone = tvList.clone();
    Assert.assertTrue(fullClone.isRamSizeAccounted());
    Assert.assertEquals(512L, fullClone.getAccountedArrayRamSize());
    Assert.assertEquals(1024L, fullClone.getAccountedStructureRamSize());

    AlignedTVList.PartialClonePlan plan = tvList.preparePartialClone(Collections.singleton(0));
    plan.commit();
    AlignedTVList partialClone = plan.getCloneList();
    Assert.assertTrue(partialClone.isRamSizeAccounted());
    Assert.assertEquals(512L, partialClone.getAccountedArrayRamSize());
    Assert.assertEquals(1024L, partialClone.getAccountedStructureRamSize());

    fullClone.clear();
    partialClone.clear();
    tvList.clear();
  }

  @Test
  public void testSparseAlignedValuesMapColumnsBitmapsAndResults() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(
            new ArrayList<>(Arrays.asList(TSDataType.INT64, TSDataType.BOOLEAN, TSDataType.TEXT)));
    int rowCount = ARRAY_SIZE + 2;
    long[] times = new long[rowCount];
    long[] first = new long[rowCount];
    Binary[] third = new Binary[rowCount];
    BitMap thirdBitmap = new BitMap(rowCount);
    for (int i = 0; i < rowCount; i++) {
      times[i] = i;
      first[i] = i * 10L;
      third[i] = new Binary("v" + i, TSFileConfig.STRING_CHARSET);
    }
    thirdBitmap.mark(1);
    thirdBitmap.mark(ARRAY_SIZE + 1);
    TSStatus[] results = new TSStatus[rowCount];
    results[ARRAY_SIZE] = new TSStatus(TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());

    tvList.putAlignedValues(
        times,
        new Object[] {first, third},
        new BitMap[] {null, thirdBitmap},
        new int[] {0, 2},
        0,
        rowCount,
        results);

    Assert.assertEquals(rowCount, tvList.rowCount());
    for (int i = 0; i < rowCount; i++) {
      if (i == ARRAY_SIZE) {
        // A failed row is masked in every column written by this call.
        Assert.assertTrue(tvList.isNullValue(i, 0));
      } else {
        Assert.assertEquals(i * 10L, tvList.getLongByValueIndex(i, 0));
      }
      Assert.assertTrue(tvList.isNullValue(i, 1));
      if (i == 1 || i == ARRAY_SIZE || i == ARRAY_SIZE + 1) {
        Assert.assertTrue(tvList.isNullValue(i, 2));
      } else {
        Assert.assertEquals("v" + i, tvList.getBinaryByValueIndex(i, 2).toString());
      }
    }
    tvList.clear();
  }

  @Test
  public void testStructureRamCostCacheTracksStructuralChanges() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(
            new ArrayList<>(Arrays.asList(TSDataType.INT64, TSDataType.INT32)));
    assertStructureRamCostMatches(tvList);

    tvList.putAlignedValue(0, new Object[] {1L, 2});
    assertStructureRamCostMatches(tvList);

    tvList.extendColumn(TSDataType.TEXT);
    assertStructureRamCostMatches(tvList);

    // Materialize a bitmap container for both existing columns.
    tvList.putAlignedValue(1, new Object[] {null, null, null});
    assertStructureRamCostMatches(tvList);

    // Cross a block boundary to change the value-column container sizes.
    for (int i = 2; i <= ARRAY_SIZE; i++) {
      tvList.putAlignedValue(i, new Object[] {(long) i, i, null});
    }
    Assert.assertFalse(tvList.getValues().get(0).isEmpty());
    assertStructureRamCostMatches(tvList);

    tvList.releaseNonQueryColumns(Collections.singleton(0));
    assertStructureRamCostMatches(tvList);

    tvList.clear();
    assertStructureRamCostMatches(tvList);
  }

  private static void assertStructureRamCostMatches(AlignedTVList tvList) {
    long expected = tvList.calculateContainerRamCost(null);
    Assert.assertEquals(expected, tvList.getStructureRamSize());
    // The second call exercises the cached path.
    Assert.assertEquals(expected, tvList.getStructureRamSize());
  }

  @Test
  public void testAllNullRowIsReportedAsNull() {
    // An all-null row must be null even without an untouched column.
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(new ArrayList<>(Collections.singletonList(TSDataType.INT64)));
    tvList.putAlignedValue(0, new Object[] {1L}, new int[] {0});
    tvList.putAlignedValue(1, new Object[0], new int[0]);
    Assert.assertFalse(tvList.isNullValue(0, 0));
    Assert.assertTrue(tvList.isNullValue(1, 0));
    Assert.assertEquals(2, tvList.rowCount());
    tvList.clear();
  }

  @Test
  public void testNullCellsAreNeverMaterializedAsDefaultValues() {
    // An unwritten block stays null, not a zero-filled array.
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(
            new ArrayList<>(Arrays.asList(TSDataType.INT64, TSDataType.INT64)));
    for (int row = 0; row < ARRAY_SIZE; row++) {
      tvList.putAlignedValue(row, new Object[] {(long) row, null});
    }
    // Column 1 never got a value in block 0: the slot is null, not a zero-filled array.
    Assert.assertNull(tvList.getValues().get(1).get(0));
    Assert.assertTrue(tvList.getBitMaps() == null || tvList.getBitMaps().get(1) == null);
    for (int row = 0; row < ARRAY_SIZE; row++) {
      Assert.assertTrue(tvList.isNullValue(row, 1));
    }

    // The first real value in block 1 materializes only that block; block 0 stays null.
    tvList.putAlignedValue(ARRAY_SIZE, new Object[] {(long) ARRAY_SIZE, 7L});
    Assert.assertNull(tvList.getValues().get(1).get(0));
    Assert.assertNotNull(tvList.getValues().get(1).get(1));
    Assert.assertFalse(tvList.isNullValue(ARRAY_SIZE, 1));
    Assert.assertTrue(tvList.isNullValue(ARRAY_SIZE - 1, 1));

    // An explicit null is recorded in the bitmap and must not be read back as a value.
    tvList.putAlignedValue(ARRAY_SIZE + 1L, new Object[] {(long) ARRAY_SIZE + 1, null});
    Assert.assertTrue(tvList.isNullValue(ARRAY_SIZE + 1, 1));
    Assert.assertTrue(tvList.getBitMaps().get(1).get(1).isMarked(1));
    Assert.assertFalse(tvList.isNullValue(ARRAY_SIZE, 1));

    // The flush snapshot must report exactly the same nulls.
    tvList.materializeOpenBlockForRead();
    Assert.assertNull(tvList.getValues().get(1).get(0));
    for (int row = 0; row < ARRAY_SIZE; row++) {
      Assert.assertTrue(tvList.isNullValue(row, 1));
    }
    Assert.assertFalse(tvList.isNullValue(ARRAY_SIZE, 1));
    Assert.assertTrue(tvList.isNullValue(ARRAY_SIZE + 1, 1));
    tvList.clear();
  }

  @Test
  public void testStructureRamCostTracksLazyIndicesAfterSort() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(new ArrayList<>(Collections.singletonList(TSDataType.INT64)));
    // Sorting materializes indices and the moved-segment bitmap.
    long[] times = {5, 3, 4, 1, 2};
    for (long time : times) {
      tvList.putAlignedValue(time, new Object[] {time});
    }
    assertStructureRamCostMatches(tvList);
    long beforeSort = tvList.getStructureRamSize();

    tvList.sort();
    assertStructureRamCostMatches(tvList);
    Assert.assertTrue(tvList.getStructureRamSize() >= beforeSort);
    Assert.assertNotNull(tvList.getSegmentMovedMap());

    // Sorting an already sorted list must keep the cached cost valid.
    tvList.sort();
    assertStructureRamCostMatches(tvList);
    tvList.clear();
  }

  @Test
  public void testExtendedColumnsOverManyBlocksPreserveNulls() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(new ArrayList<>(Collections.singletonList(TSDataType.INT64)));
    int rows = ARRAY_SIZE * 3 + 7;
    for (int i = 0; i < rows; i++) {
      tvList.putAlignedValue(i, new Object[] {(long) i});
    }

    int newColumns = 512;
    tvList.extendColumns(Collections.nCopies(newColumns, TSDataType.INT32));

    // Only the last new column is written; the other new columns stay null in every block.
    tvList.putAlignedValue(rows, new Object[] {7}, new int[] {newColumns});
    for (int column = 1; column <= newColumns; column++) {
      Assert.assertNull(tvList.getValues().get(column).get(0));
    }
    Assert.assertEquals(7, tvList.getIntByValueIndex(rows, newColumns));
    for (int column = 1; column < newColumns; column++) {
      Assert.assertTrue(tvList.isNullValue(rows, column));
    }
    tvList.clear();
  }

  @Test
  public void testStructureRamCostIncludesWriteMetadata() {
    int columns = 1024;
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(
            new ArrayList<>(Collections.nCopies(columns, TSDataType.INT64)));

    // Charges the per-column write metadata, not only the legacy arrays.
    long expected =
        AlignedTVList.listRamCostWithReferences(tvList.getTsDataTypes())
            + RamUsageEstimator.sizeOfObjectArray(columns)
            + RamUsageEstimator.sizeOfLongArray(columns)
            + 2L * RamUsageEstimator.sizeOfIntArray(columns)
            + new BitMap(columns).ramBytesUsed()
            + AlignedTVList.listRamCostWithoutReferences(tvList.getTimestamps())
            + AlignedTVList.listRamCostWithReferences(tvList.getValues())
            + (long) columns * LazyBlockList.instanceRamCost();
    Assert.assertEquals(expected, tvList.getStructureRamSize());
    tvList.clear();
  }

  @Test
  public void testTimeDeletionInvalidatesStructureRamCost() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(new ArrayList<>(Collections.nCopies(4, TSDataType.INT64)));
    // Bitmaps already exist, so deleteTime only marks them.
    tvList.putAlignedValue(0, new Object[] {1L, 1L, 1L, 1L});
    tvList.putAlignedValue(1, new Object[] {null, null, null, null});

    long beforeDeletion = tvList.getStructureRamSize();
    Assert.assertEquals(tvList.calculateContainerRamCost(null), beforeDeletion);

    // Creating the time-deleted map must not leave the cached container cost stale.
    tvList.deleteTime(0, 1);
    Assert.assertEquals(tvList.calculateContainerRamCost(null), tvList.getStructureRamSize());
    Assert.assertTrue(tvList.getStructureRamSize() > beforeDeletion);

    // Appending rows grows the map again; the cached cost must follow.
    for (int time = 2; time < 8; time++) {
      tvList.putAlignedValue(time, new Object[] {1L, 1L, 1L, 1L});
    }
    tvList.deleteTime(7, 7);
    Assert.assertEquals(tvList.calculateContainerRamCost(null), tvList.getStructureRamSize());
    tvList.clear();
  }

  @Test
  public void testLazyColumnPrefixIsAccountedOnlyWhenMaterialized() {
    // The lazy wrapper is cheaper than one reference per block.
    int blocks = 64;
    int rows = blocks * ARRAY_SIZE - 1;
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(new ArrayList<>(Collections.singletonList(TSDataType.INT64)));
    for (int i = 0; i < rows; i++) {
      tvList.putAlignedValue(i, new Object[] {(long) i});
    }
    Assert.assertNull(tvList.getBitMaps());

    int extended = 64;
    int columnsAfterExtension = 1 + extended;
    long beforeExtension = tvList.getStructureRamSize();
    tvList.extendColumns(Collections.nCopies(extended, TSDataType.INT32));
    long afterExtension = tvList.getStructureRamSize();

    long expectedExtension =
        3L
                * (RamUsageEstimator.sizeOfObjectArray(columnsAfterExtension)
                    - RamUsageEstimator.sizeOfObjectArray(1))
            + (RamUsageEstimator.sizeOfLongArray(columnsAfterExtension)
                - RamUsageEstimator.sizeOfLongArray(1))
            + (RamUsageEstimator.sizeOfIntArray(columnsAfterExtension)
                - RamUsageEstimator.sizeOfIntArray(1))
            + (RamUsageEstimator.sizeOfIntArray(columnsAfterExtension)
                - RamUsageEstimator.sizeOfIntArray(1))
            + (new BitMap(columnsAfterExtension).ramBytesUsed() - new BitMap(1).ramBytesUsed())
            + (long) extended * LazyBlockList.instanceRamCost();
    // Allow a small per-column slack for the wrapper capacity.
    long extensionGrowth = afterExtension - beforeExtension;
    Assert.assertTrue(extensionGrowth + 1024 >= expectedExtension);
    Assert.assertTrue(extensionGrowth <= expectedExtension + 16L * extended);
    // The lazy wrapper costs less than a dense array of block references at this block count.
    Assert.assertTrue(lazyColumnContainerRamCost() < RamUsageEstimator.sizeOfObjectArray(blocks));
    assertStructureRamCostMatches(tvList);

    long beforeMaterialization = tvList.getStructureRamSize();
    tvList.putAlignedValue(rows, new Object[] {7}, new int[] {extended});
    long afterMaterialization = tvList.getStructureRamSize();

    // Only the written block's bitmap is allocated.
    Assert.assertNull(tvList.getValues().get(extended).get(0));
    Assert.assertNotNull(tvList.getBitMaps());
    long expectedMaterialization = 0;
    expectedMaterialization += AlignedTVList.listRamCostWithReferences(tvList.getBitMaps());
    for (List<BitMap> columnBitMaps : tvList.getBitMaps()) {
      if (columnBitMaps != null) {
        expectedMaterialization += AlignedTVList.listRamCostWithoutReferences(columnBitMaps);
      }
    }
    long materializationGrowth = afterMaterialization - beforeMaterialization;
    Assert.assertTrue(materializationGrowth >= expectedMaterialization);
    Assert.assertTrue(materializationGrowth <= expectedMaterialization + 1024);
    assertStructureRamCostMatches(tvList);
    tvList.clear();
  }

  @Test
  public void testAllValueColDeletedMapDoesNotMaterializeOpenBlockTail() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(
            new ArrayList<>(Arrays.asList(TSDataType.INT64, TSDataType.INT64)));
    tvList.putAlignedValue(0, new Object[] {1L, 2L});
    // The second column has an unmaterialized null tail in the open block.
    tvList.putAlignedValue(1, new Object[] {3L}, new int[] {0});
    Assert.assertNull(tvList.getBitMaps());

    Assert.assertNull(tvList.getAllValueColDeletedMap());

    // The all-null map must not materialize the tail on the query thread.
    Assert.assertNull(tvList.getBitMaps());
    Assert.assertTrue(tvList.isNullValue(1, 1));
  }

  @Test
  public void testAllValueColDeletedMapAfterDeleteAllAndReAdd() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(
            new ArrayList<>(Arrays.asList(TSDataType.INT64, TSDataType.INT64)));
    tvList.putAlignedValue(9, new Object[] {1L, 2L});
    tvList.putAlignedValue(11, new Object[] {3L, 4L});
    // DELETE TIMESERIES, then re-create and write again.
    tvList.deleteColumn(0);
    tvList.deleteColumn(1);
    tvList.extendColumns(new ArrayList<>(Arrays.asList(TSDataType.INT64, TSDataType.INT64)));
    tvList.putAlignedValue(9, new Object[] {5L, 6L}, new int[] {2, 3});
    tvList.putAlignedValue(11, new Object[] {7L}, new int[] {2});

    BitMap allValueDeletedMap = tvList.getAllValueColDeletedMap();
    Assert.assertTrue(allValueDeletedMap.isMarked(0));
    Assert.assertTrue(allValueDeletedMap.isMarked(1));
    Assert.assertFalse(allValueDeletedMap.isMarked(2));
    Assert.assertFalse(allValueDeletedMap.isMarked(3));
  }

  @Test
  public void testAllValueColDeletedMapMatchesSparseWriteNullState() {
    int columnCount = 4;
    List<TSDataType> dataTypes = new ArrayList<>();
    for (int i = 0; i < columnCount; i++) {
      dataTypes.add(TSDataType.INT64);
    }
    AlignedTVList tvList = AlignedTVList.newAlignedList(dataTypes);
    Random random = new Random(20261123L);
    int rowCount = ARRAY_SIZE + 9;
    for (int row = 0; row < rowCount; row++) {
      // Write a random subset, so most rows have implicit nulls.
      int[] destColumns = new int[columnCount];
      Object[] values = new Object[columnCount];
      int writtenColumns = 0;
      for (int column = 0; column < columnCount; column++) {
        if (random.nextBoolean()) {
          destColumns[writtenColumns] = column;
          values[writtenColumns] = (long) row * columnCount + column;
          writtenColumns++;
        }
      }
      if (writtenColumns == 0) {
        // An all-null row.
        for (int column = 0; column < columnCount; column++) {
          destColumns[column] = column;
          values[column] = null;
        }
        writtenColumns = columnCount;
      }
      tvList.putAlignedValue(
          row, Arrays.copyOf(values, writtenColumns), Arrays.copyOf(destColumns, writtenColumns));
    }

    BitMap allValueDeletedMap = tvList.getAllValueColDeletedMap();
    for (int row = 0; row < rowCount; row++) {
      boolean allNull = true;
      for (int column = 0; column < columnCount; column++) {
        allNull &= tvList.isNullValue(row, column);
      }
      Assert.assertEquals(
          "row " + row, allNull, allValueDeletedMap != null && allValueDeletedMap.isMarked(row));
    }
  }

  private static long lazyColumnContainerRamCost() {
    return LazyBlockList.instanceRamCost();
  }

  @Test
  public void testUnwrittenColumnsRetainNoBlockStorage() {
    int wideColumns = 20_000;
    AlignedTVList emptyList = AlignedTVList.newAlignedList(new ArrayList<>());
    AlignedTVList wideList =
        AlignedTVList.newAlignedList(
            new ArrayList<>(Collections.nCopies(wideColumns, TSDataType.INT64)));

    for (int column = 0; column < wideColumns; column += 997) {
      // A column that was never written is an empty container that allocated no slot array.
      List<Object> columnValues = wideList.getValues().get(column);
      Assert.assertTrue(columnValues instanceof LazyBlockList);
      Assert.assertEquals(
          LazyBlockList.instanceRamCost(), ((LazyBlockList<?>) columnValues).ramCost());
      Assert.assertEquals(0, columnValues.size());
    }
    // The wrapper of every column is charged, but not a single slot array.
    long perColumnCost =
        (wideList.calculateContainerRamCost(null) - emptyList.calculateContainerRamCost(null))
            / wideColumns;
    // One wrapper per column plus bookkeeping arrays, no slot array.
    Assert.assertTrue("reported per-column container cost: " + perColumnCost, perColumnCost <= 72);
    emptyList.clear();
    wideList.clear();
  }

  @Test
  public void testUnwrittenColumnKeepsBlockSlotsImplicit() {
    AlignedTVList tvList =
        AlignedTVList.newAlignedList(
            Arrays.asList(TSDataType.INT64, TSDataType.INT64, TSDataType.INT64));
    for (int row = 0; row < ARRAY_SIZE * 3; row++) {
      tvList.putAlignedValue(row, new Object[] {(long) row, null, null});
    }
    for (int column = 1; column < 3; column++) {
      Assert.assertEquals(3, tvList.getValues().get(column).size());
      for (int block = 0; block < 3; block++) {
        Assert.assertNull(tvList.getValues().get(column).get(block));
      }
      // The untouched column is an empty container that allocated no slot array.
      Assert.assertEquals(
          LazyBlockList.instanceRamCost(),
          ((LazyBlockList<?>) tvList.getValues().get(column)).ramCost());
    }
    Assert.assertTrue(tvList.isNullValue(ARRAY_SIZE * 2 + 5, 1));
    assertStructureRamCostMatches(tvList);

    // Writing the column materializes only the slot of the written block.
    tvList.putAlignedValue(ARRAY_SIZE * 3L, new Object[] {1L, 2L, null});
    Assert.assertNotNull(tvList.getValues().get(1).get(3));
    Assert.assertNull(tvList.getValues().get(2).get(3));
    Assert.assertEquals(
        LazyBlockList.instanceRamCost()
            + LazyBlockList.materializedInstanceRamCost()
            + RamUsageEstimator.sizeOfObjectArray(1),
        ((LazyBlockList<?>) tvList.getValues().get(1)).ramCost());
    // The untouched column is still an empty container with no slot array.
    Assert.assertEquals(
        LazyBlockList.instanceRamCost(), ((LazyBlockList<?>) tvList.getValues().get(2)).ramCost());
    Assert.assertNull(tvList.getValues().get(2).get(3));
    assertStructureRamCostMatches(tvList);
    Assert.assertEquals(tvList.getRamSize(null), tvList.getRamSize());
    Assert.assertEquals(tvList.getRamSize(), tvList.clone().getRamSize());
    tvList.clear();
    Assert.assertEquals(0, tvList.getValues().get(0).size());
  }

  @Test
  public void testBlockPreallocationSwitch() {
    final boolean originalValue =
        IoTDBDescriptor.getInstance().getConfig().isEnableTVListBlockPreallocation();
    try {
      IoTDBDescriptor.getInstance().getConfig().setEnableTVListBlockPreallocation(false);
      AlignedTVList lazyList =
          AlignedTVList.newAlignedList(
              new ArrayList<>(Collections.singletonList(TSDataType.INT64)));
      lazyList.putAlignedValue(0, new Object[] {1L});
      // With the switch off the column grows on demand: one slot after the first write.
      Assert.assertEquals(
          LazyBlockList.instanceRamCost()
              + LazyBlockList.materializedInstanceRamCost()
              + RamUsageEstimator.sizeOfObjectArray(1),
          ((LazyBlockList<?>) lazyList.getValues().get(0)).ramCost());

      IoTDBDescriptor.getInstance().getConfig().setEnableTVListBlockPreallocation(true);
      // Nothing is reserved before the first value; the first write reserves the hint.
      AlignedTVList preallocatedList =
          AlignedTVList.newAlignedList(
              new ArrayList<>(Collections.singletonList(TSDataType.INT64)), true, 4);
      Assert.assertEquals(0, preallocatedList.getValues().get(0).size());
      preallocatedList.putAlignedValue(0, new Object[] {null});
      Assert.assertTrue(preallocatedList.isNullValue(0, 0));
      Assert.assertEquals(1, preallocatedList.getValues().get(0).size());
      Assert.assertNull(preallocatedList.getValues().get(0).get(0));
      preallocatedList.putAlignedValue(1, new Object[] {1L});
      Assert.assertEquals(1L, preallocatedList.getLongByValueIndex(1, 0));
      Assert.assertEquals(
          LazyBlockList.instanceRamCost()
              + LazyBlockList.materializedInstanceRamCost()
              + RamUsageEstimator.sizeOfObjectArray(4),
          ((LazyBlockList<?>) preallocatedList.getValues().get(0)).ramCost());
      assertStructureRamCostMatches(preallocatedList);
      lazyList.clear();
      preallocatedList.clear();
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setEnableTVListBlockPreallocation(originalValue);
    }
  }
}
