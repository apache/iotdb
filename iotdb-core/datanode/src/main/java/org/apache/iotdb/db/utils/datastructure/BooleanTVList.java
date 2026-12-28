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

import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.IWALByteBufferView;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALWriteUtils;
import org.apache.iotdb.db.storageengine.rescon.memory.PrimitiveArrayManager;
import org.apache.iotdb.db.utils.BitMapUtils;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.DataInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import static org.apache.iotdb.db.storageengine.rescon.memory.PrimitiveArrayManager.ARRAY_SIZE;
import static org.apache.iotdb.db.storageengine.rescon.memory.PrimitiveArrayManager.TVLIST_SORT_ALGORITHM;
import static org.apache.iotdb.db.utils.ModificationUtils.isPointDeleted;

public abstract class BooleanTVList extends TVList {
  // list of primitive array, add 1 when expanded -> Binary primitive array
  // index relation: arrayIndex -> elementIndex
  protected List<boolean[]> values;

  BooleanTVList() {
    super();
    values = new ArrayList<>();
  }

  public static BooleanTVList newList() {
    switch (TVLIST_SORT_ALGORITHM) {
      case QUICK:
        return new QuickBooleanTVList();
      case BACKWARD:
        return new BackBooleanTVList();
      default:
        return new TimBooleanTVList();
    }
  }

  @Override
  public synchronized TVList cloneForFlushSort() {
    BooleanTVList cloneList = BooleanTVList.newList();
    cloneAs(cloneList);
    cloneList.bitMap = this.bitMap;
    cloneList.values = this.values;
    return cloneList;
  }

  @Override
  public synchronized BooleanTVList clone() {
    BooleanTVList cloneList = BooleanTVList.newList();
    cloneAs(cloneList);
    cloneBitMap(cloneList);
    for (boolean[] valueArray : values) {
      cloneList.values.add(cloneValue(valueArray));
    }
    return cloneList;
  }

  private boolean[] cloneValue(boolean[] array) {
    boolean[] cloneArray = new boolean[array.length];
    System.arraycopy(array, 0, cloneArray, 0, array.length);
    return cloneArray;
  }

  @Override
  public synchronized void putBoolean(long timestamp, boolean value) {
    checkExpansion();
    int arrayIndex = rowCount / ARRAY_SIZE;
    int elementIndex = rowCount % ARRAY_SIZE;
    maxTime = Math.max(maxTime, timestamp);
    minTime = Math.min(minTime, timestamp);
    timestamps.get(arrayIndex)[elementIndex] = timestamp;
    values.get(arrayIndex)[elementIndex] = value;
    if (indices != null) {
      indices.get(arrayIndex)[elementIndex] = rowCount;
    }
    rowCount++;
    if (sorted) {
      if (rowCount > 1 && timestamp < getTime(rowCount - 2)) {
        sorted = false;
      } else {
        seqRowCount++;
      }
    }
  }

  @Override
  public boolean getBoolean(int index) {
    if (index >= rowCount) {
      throw new ArrayIndexOutOfBoundsException(index);
    }
    int valueIndex = getValueIndex(index);
    int arrayIndex = valueIndex / ARRAY_SIZE;
    int elementIndex = valueIndex % ARRAY_SIZE;
    return values.get(arrayIndex)[elementIndex];
  }

  @Override
  protected void clearValue() {
    if (values != null) {
      for (boolean[] dataArray : values) {
        PrimitiveArrayManager.release(dataArray);
      }
      values.clear();
    }
  }

  @Override
  protected void expandValues() {
    if (indices != null) {
      indices.add((int[]) getPrimitiveArraysByType(TSDataType.INT32));
    }
    values.add((boolean[]) getPrimitiveArraysByType(TSDataType.BOOLEAN));
    if (bitMap != null) {
      bitMap.add(null);
    }
  }

  private void preallocateBlocks(BitMap bitMap, boolean hasNull, int start, int end) {
    int rows = end - start;
    int kept = hasNull ? rows - BitMapUtils.countMarked(bitMap, start, rows) : rows;
    int targetBlocks = PrimitiveArrayManager.getArrayRowCount(rowCount + kept);
    ensureTimestampBlocks(targetBlocks);
    ensureValueBlocks(targetBlocks);
  }

  private void ensureValueBlocks(int targetBlocks) {
    int missing = targetBlocks - values.size();
    if (missing > 0) {
      Object[] arrays = PrimitiveArrayManager.allocateBatch(TSDataType.BOOLEAN, missing);
      for (Object array : arrays) {
        values.add((boolean[]) array);
      }
    }
  }

  @Override
  public TimeValuePair getTimeValuePair(int index) {
    return new TimeValuePair(
        getTime(index),
        Type.fromTsDataType(TSDataType.BOOLEAN).getTsPrimitiveType(getBoolean(index)));
  }

  @Override
  protected TimeValuePair getTimeValuePair(
      int index, long time, Integer floatPrecision, TSEncoding encoding) {
    return new TimeValuePair(
        time, Type.fromTsDataType(TSDataType.BOOLEAN).getTsPrimitiveType(getBoolean(index)));
  }

  @Override
  protected void writeValidValuesIntoTsBlock(
      TsBlockBuilder builder,
      int floatPrecision,
      TSEncoding encoding,
      List<TimeRange> deletionList) {
    int[] deleteCursor = {0};
    for (int i = 0; i < rowCount; i++) {
      if (!isNullValue(getValueIndex(i))
          && !isPointDeleted(getTime(i), deletionList, deleteCursor)
          && (i == rowCount - 1 || getTime(i) != getTime(i + 1))) {
        builder.getTimeColumnBuilder().writeLong(getTime(i));
        builder.getColumnBuilder(0).writeBoolean(getBoolean(i));
        builder.declarePosition();
      }
    }
  }

  @Override
  public synchronized void putBooleans(
      long[] time, boolean[] value, BitMap bitMap, int start, int end) {
    boolean hasNull = bitMap != null && !bitMap.isAllUnmarked();
    preallocateBlocks(bitMap, hasNull, start, end);
    checkExpansion();
    if (hasNull) {
      putBooleansWithNullBitmap(time, value, bitMap, start, end);
      return;
    }
    updateMinMaxTimeAndSorted(time, start, end);

    int idx = start;
    while (idx < end) {
      int inputRemaining = end - idx;
      int arrayIdx = rowCount / ARRAY_SIZE;
      int elementIdx = rowCount % ARRAY_SIZE;
      int internalRemaining = ARRAY_SIZE - elementIdx;
      if (internalRemaining >= inputRemaining) {
        System.arraycopy(time, idx, timestamps.get(arrayIdx), elementIdx, inputRemaining);
        System.arraycopy(value, idx, values.get(arrayIdx), elementIdx, inputRemaining);
        if (indices != null) {
          int[] indexes = IntStream.range(rowCount, rowCount + inputRemaining).toArray();
          System.arraycopy(indexes, 0, indices.get(arrayIdx), elementIdx, inputRemaining);
        }
        rowCount += inputRemaining;
        break;
      } else {
        System.arraycopy(time, idx, timestamps.get(arrayIdx), elementIdx, internalRemaining);
        System.arraycopy(value, idx, values.get(arrayIdx), elementIdx, internalRemaining);
        if (indices != null) {
          int[] indexes = IntStream.range(rowCount, rowCount + internalRemaining).toArray();
          System.arraycopy(indexes, 0, indices.get(arrayIdx), elementIdx, internalRemaining);
        }
        idx += internalRemaining;
        rowCount += internalRemaining;
      }
    }
  }

  /**
   * Appends the non-null cells of the input range directly into the destination arrays. The rows
   * marked in the bitmap are skipped without cloning and compacting the input arrays first.
   */
  private void putBooleansWithNullBitmap(
      long[] time, boolean[] value, BitMap bitMap, int start, int end) {
    int oldRowCount = rowCount;
    int localRowCount = rowCount;
    long localMaxTime = maxTime;
    long lastOldTime = oldRowCount == 0 ? 0 : getTime(oldRowCount - 1);
    long inPutMinTime = Long.MAX_VALUE;
    boolean inputSorted = true;
    int inputSeqRowCount = 0;
    int nullCnt = 0;
    long firstKeptTime = 0;
    long prevKeptTime = 0;
    boolean hasKept = false;
    byte[] marked = bitMap.getByteArray();
    int arrayIdx = localRowCount / ARRAY_SIZE;
    int elementIdx = localRowCount % ARRAY_SIZE;
    long[] timeBlock = timestamps.get(arrayIdx);
    boolean[] valueBlock = values.get(arrayIdx);
    int[] indexBlock = indices == null ? null : indices.get(arrayIdx);
    for (int vIdx = start; vIdx < end; vIdx++) {
      if ((marked[vIdx >>> 3] & (1 << (vIdx & 7))) != 0) {
        nullCnt++;
        continue;
      }
      if (elementIdx == ARRAY_SIZE) {
        arrayIdx++;
        elementIdx = 0;
        timeBlock = timestamps.get(arrayIdx);
        valueBlock = values.get(arrayIdx);
        indexBlock = indices == null ? null : indices.get(arrayIdx);
      }
      long timeValue = time[vIdx];
      timeBlock[elementIdx] = timeValue;
      valueBlock[elementIdx] = value[vIdx];
      if (indexBlock != null) {
        indexBlock[elementIdx] = localRowCount;
      }
      elementIdx++;
      localRowCount++;
      if (inputSorted) {
        if (hasKept && prevKeptTime > timeValue) {
          inputSorted = false;
        } else {
          inputSeqRowCount++;
        }
      }
      if (!hasKept) {
        firstKeptTime = timeValue;
        hasKept = true;
      }
      prevKeptTime = timeValue;
    }
    if (inputSorted) {
      if (hasKept) {
        inPutMinTime = firstKeptTime;
        if (prevKeptTime > localMaxTime) {
          localMaxTime = prevKeptTime;
        }
      }
    } else {
      for (int vIdx = start; vIdx < end; vIdx++) {
        if ((marked[vIdx >>> 3] & (1 << (vIdx & 7))) != 0) {
          continue;
        }
        long timeValue = time[vIdx];
        if (timeValue < inPutMinTime) {
          inPutMinTime = timeValue;
        }
        if (timeValue > localMaxTime) {
          localMaxTime = timeValue;
        }
      }
    }
    rowCount = localRowCount;
    maxTime = localMaxTime;
    minTime = Math.min(minTime, inPutMinTime);
    if (sorted && (oldRowCount == 0 || (end - start > nullCnt) && firstKeptTime >= lastOldTime)) {
      seqRowCount += inputSeqRowCount;
    }
    sorted = sorted && inputSorted && (oldRowCount == 0 || inPutMinTime >= lastOldTime);
  }

  @Override
  public Object getValueArray(int arrayIndex) {
    return values.get(arrayIndex);
  }

  @Override
  public TSDataType getDataType() {
    return TSDataType.BOOLEAN;
  }

  @Override
  public int serializedSize() {
    return Byte.BYTES + Integer.BYTES + rowCount * (Long.BYTES + Byte.BYTES + Byte.BYTES);
  }

  @Override
  public void serializeToWAL(IWALByteBufferView buffer) {
    WALWriteUtils.write(TSDataType.BOOLEAN, buffer);
    buffer.putInt(rowCount);
    for (int rowIdx = 0; rowIdx < rowCount; ++rowIdx) {
      buffer.putLong(getTime(rowIdx));
      WALWriteUtils.write(getBoolean(rowIdx), buffer);
      WALWriteUtils.write(isNullValue(getValueIndex(rowIdx)), buffer);
    }
  }

  public static BooleanTVList deserialize(DataInputStream stream) throws IOException {
    BooleanTVList tvList = BooleanTVList.newList();
    int rowCount = stream.readInt();
    long[] times = new long[rowCount];
    boolean[] values = new boolean[rowCount];
    BitMap bitMap = new BitMap(rowCount);
    for (int rowIdx = 0; rowIdx < rowCount; ++rowIdx) {
      times[rowIdx] = stream.readLong();
      values[rowIdx] = ReadWriteIOUtils.readBool(stream);
      if (ReadWriteIOUtils.readBool(stream)) {
        bitMap.mark(rowIdx);
      }
    }
    tvList.putBooleans(times, values, bitMap, 0, rowCount);
    return tvList;
  }

  public static BooleanTVList deserializeWithoutBitMap(DataInputStream stream) throws IOException {
    BooleanTVList tvList = BooleanTVList.newList();
    int rowCount = stream.readInt();
    long[] times = new long[rowCount];
    boolean[] values = new boolean[rowCount];
    for (int rowIdx = 0; rowIdx < rowCount; ++rowIdx) {
      times[rowIdx] = stream.readLong();
      values[rowIdx] = ReadWriteIOUtils.readBool(stream);
    }
    tvList.putBooleans(times, values, null, 0, rowCount);
    return tvList;
  }
}
