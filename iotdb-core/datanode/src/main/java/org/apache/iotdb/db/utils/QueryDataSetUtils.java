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

package org.apache.iotdb.db.utils;

import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.plan.execution.IQueryExecution;
import org.apache.iotdb.db.queryengine.plan.execution.PendingResultFragment;
import org.apache.iotdb.service.rpc.thrift.TSQueryDataSet;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.BytesUtils;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.write.UnSupportedDataTypeException;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** TimeValuePairUtils to convert between thrift format and TsFile format. */
public class QueryDataSetUtils {

  private static final int FLAG = 0x01;

  private static final long ARRAY_HEADER_SIZE = 16;
  private static final long ARRAY_REFERENCE_SIZE = 8;
  private static final long BINARY_INSTANCE_SIZE_ESTIMATE = 32;
  private static final long BITMAP_INSTANCE_SIZE_ESTIMATE = 32;

  private static final TSFileConfig TSFLE_CONFIG = TSFileDescriptor.getInstance().getConfig();

  // default return 8 MB each time
  private static final long MAX_RETURN_SIZE = 8 * 1024 * 1024;

  private QueryDataSetUtils() {}

  public static Pair<TSQueryDataSet, Boolean> convertTsBlockByFetchSize(
      IQueryExecution queryExecution, int fetchSize) throws IOException, IoTDBException {
    fetchSize = fetchSize > 0 ? fetchSize : TSFLE_CONFIG.getMaxTsBlockLineNumber();
    boolean finished = false;
    int columnNum = queryExecution.getOutputValueColumnCount();
    // one time column and each value column has an actual value buffer and a bitmap value to
    // indicate whether it is a null
    int columnNumWithTime = columnNum * 2 + 1;
    DataOutputStream[] dataOutputStreams = new DataOutputStream[columnNumWithTime];
    PublicBAOS[] byteArrayOutputStreams = new PublicBAOS[columnNumWithTime];
    for (int i = 0; i < columnNumWithTime; i++) {
      byteArrayOutputStreams[i] = new PublicBAOS();
      dataOutputStreams[i] = new DataOutputStream(byteArrayOutputStreams[i]);
    }

    int rowCount = 0;

    // used to record a bitmap for every 8 points
    int[] bitmaps = new int[columnNum];
    while (rowCount < fetchSize) {
      Optional<TsBlock> optionalTsBlock = queryExecution.getBatchResult();
      if (!optionalTsBlock.isPresent()) {
        finished = true;
        break;
      }
      TsBlock tsBlock = optionalTsBlock.get();
      if (!tsBlock.isEmpty()) {
        int currentCount = tsBlock.getPositionCount();
        serializeTsBlock(rowCount, currentCount, tsBlock, columnNum, dataOutputStreams, bitmaps);
        rowCount += currentCount;
      }
    }

    fillRemainingBitMap(rowCount, columnNum, dataOutputStreams, bitmaps);

    TSQueryDataSet tsQueryDataSet = new TSQueryDataSet();

    fillTimeColumn(byteArrayOutputStreams, tsQueryDataSet);

    fillValueColumnsAndBitMaps(byteArrayOutputStreams, tsQueryDataSet);

    return new Pair<>(tsQueryDataSet, finished);
  }

  public static TSQueryDataSet convertTsBlockByFetchSize(List<TsBlock> tsBlocks)
      throws IOException {
    TSQueryDataSet tsQueryDataSet = new TSQueryDataSet();

    // one time column and each value column has an actual value buffer and a bitmap value to
    // indicate whether it is a null
    int columnNum = 1;
    int columnNumWithTime = columnNum * 2 + 1;
    DataOutputStream[] dataOutputStreams = new DataOutputStream[columnNumWithTime];
    PublicBAOS[] byteArrayOutputStreams = new PublicBAOS[columnNumWithTime];
    for (int i = 0; i < columnNumWithTime; i++) {
      byteArrayOutputStreams[i] = new PublicBAOS();
      dataOutputStreams[i] = new DataOutputStream(byteArrayOutputStreams[i]);
    }

    int rowCount = 0;

    // used to record a bitmap for every 8 points
    int[] bitmaps = new int[columnNum];
    for (TsBlock tsBlock : tsBlocks) {
      if (tsBlock.isEmpty()) {
        continue;
      }

      int currentCount = tsBlock.getPositionCount();
      serializeTsBlock(rowCount, currentCount, tsBlock, columnNum, dataOutputStreams, bitmaps);
      rowCount += currentCount;
    }
    // feed the remaining bitmap
    int remaining = rowCount % 8;
    for (int k = 0; k < columnNum; k++) {
      if (remaining != 0) {
        DataOutputStream dataBitmapOutputStream = dataOutputStreams[2 * (k + 1)];
        dataBitmapOutputStream.writeByte(bitmaps[k] << (8 - remaining));
      }
    }

    // calculate the time buffer size
    tsQueryDataSet.setTime(wrapBuffer(byteArrayOutputStreams[0]));

    // calculate the bitmap buffer size
    List<ByteBuffer> bitmapList = new ArrayList<>(columnNum);
    List<ByteBuffer> valueList = new ArrayList<>(columnNum);
    for (int i = 1; i < byteArrayOutputStreams.length; i += 2) {
      valueList.add(wrapBuffer(byteArrayOutputStreams[i]));
      bitmapList.add(wrapBuffer(byteArrayOutputStreams[i + 1]));
    }
    tsQueryDataSet.setBitmapList(bitmapList);
    tsQueryDataSet.setValueList(valueList);
    return tsQueryDataSet;
  }

  private static void serializeTsBlock(
      int rowCount,
      int currentCount,
      TsBlock tsBlock,
      int columnNum,
      DataOutputStream[] dataOutputStreams,
      int[] bitmaps)
      throws IOException {
    // serialize time column
    for (int i = 0; i < currentCount; i++) {
      // use columnOutput to write byte array
      dataOutputStreams[0].writeLong(tsBlock.getTimeByIndex(i));
    }

    // serialize each value column and its bitmap
    for (int k = 0; k < columnNum; k++) {
      // get DataOutputStream for current value column and its bitmap
      DataOutputStream dataOutputStream = dataOutputStreams[2 * k + 1];
      DataOutputStream dataBitmapOutputStream = dataOutputStreams[2 * (k + 1)];

      Column column = tsBlock.getColumn(k);
      serializeColumn(rowCount, column, bitmaps, k, dataOutputStream, dataBitmapOutputStream);
    }
  }

  private static void serializeColumn(
      int rowCount,
      Column column,
      int[] bitmaps,
      int columnIndex,
      DataOutputStream dataOutputStream,
      DataOutputStream dataBitmapOutputStream)
      throws IOException {
    for (int i = 0, size = column.getPositionCount(); i < size; i++) {
      rowCount++;
      if (column.isNull(i)) {
        bitmaps[columnIndex] = bitmaps[columnIndex] << 1;
      } else {
        bitmaps[columnIndex] = (bitmaps[columnIndex] << 1) | FLAG;
        column.writeTo(i, dataOutputStream);
      }
      if (rowCount != 0 && rowCount % 8 == 0) {
        dataBitmapOutputStream.writeByte(bitmaps[columnIndex]);
        // we should clear the bitmap every 8 points
        bitmaps[columnIndex] = 0;
      }
    }
  }

  private static void fillRemainingBitMap(
      int rowCount, int columnNum, DataOutputStream[] dataOutputStreams, int[] bitmaps)
      throws IOException {
    // feed the remaining bitmap
    int remaining = rowCount % 8;
    for (int k = 0; k < columnNum; k++) {
      if (remaining != 0) {
        DataOutputStream dataBitmapOutputStream = dataOutputStreams[2 * (k + 1)];
        dataBitmapOutputStream.writeByte(bitmaps[k] << (8 - remaining));
      }
    }
  }

  private static void fillTimeColumn(
      PublicBAOS[] byteArrayOutputStreams, TSQueryDataSet tsQueryDataSet) {
    tsQueryDataSet.setTime(wrapBuffer(byteArrayOutputStreams[0]));
  }

  private static void fillValueColumnsAndBitMaps(
      PublicBAOS[] byteArrayOutputStreams, TSQueryDataSet tsQueryDataSet) {
    int columnNum = byteArrayOutputStreams.length / 2;
    List<ByteBuffer> bitmapList = new ArrayList<>(columnNum);
    List<ByteBuffer> valueList = new ArrayList<>(columnNum);
    for (int i = 1; i < byteArrayOutputStreams.length; i += 2) {
      valueList.add(wrapBuffer(byteArrayOutputStreams[i]));
      bitmapList.add(wrapBuffer(byteArrayOutputStreams[i + 1]));
    }
    tsQueryDataSet.setBitmapList(bitmapList);
    tsQueryDataSet.setValueList(valueList);
  }

  private static ByteBuffer wrapBuffer(PublicBAOS outputStream) {
    return ByteBuffer.wrap(outputStream.getBuf(), 0, outputStream.size());
  }

  /**
   * To fetch required amounts of data and combine them through List
   *
   * @param queryExecution used to get TsBlock from and judge whether there is more data.
   * @param fetchSize wanted row size
   * @return pair.left is serialized TsBlock pair.right indicates if the read finished
   * @throws IoTDBException IoTDBException may be thrown if error happened while getting TsBlock
   *     from IQueryExecution
   */
  public static Pair<List<ByteBuffer>, Boolean> convertQueryResultByFetchSize(
      IQueryExecution queryExecution, int fetchSize) throws IoTDBException {
    fetchSize = fetchSize > 0 ? fetchSize : TSFLE_CONFIG.getMaxTsBlockLineNumber();
    int rowCount = 0;
    long memorySize = 0;
    List<ByteBuffer> res = new ArrayList<>();
    while (rowCount < fetchSize && memorySize < MAX_RETURN_SIZE) {
      Optional<ByteBuffer> optionalByteBuffer = queryExecution.getByteBufferBatchResult();
      if (!optionalByteBuffer.isPresent()) {
        break;
      }
      ByteBuffer byteBuffer = optionalByteBuffer.get();
      int positionCount = readPositionCount(byteBuffer);
      if (positionCount != 0) {
        res.add(byteBuffer);
      }
      rowCount += positionCount;
      memorySize += byteBuffer.limit();
    }
    return new Pair<>(res, !queryExecution.hasNextResult());
  }

  /**
   * Fetches query results with a bounded payload size. A serialized TsBlock larger than {@code
   * maxPayloadSize} is cut into fragments: the response only carries the bytes that fit into the
   * payload, and the remaining bytes are kept in {@link PendingResultFragment} on the query
   * execution, to be sent by the following request carrying the returned offset. The response that
   * completes a pending fragment keeps packing subsequent TsBlocks that are already available while
   * the payload and the fetch size still have room, so a fragmented block does not cost an extra
   * round trip; a block that does not fit into the remaining space is left whole for the next
   * response instead of being fragmented.
   *
   * <p>{@code fetchSize} is a soft bound, like {@link #convertQueryResultByFetchSize(
   * IQueryExecution, int)}: it is checked before pulling each block, so one response can exceed it
   * by up to the rows of the last block it carries.
   */
  public static ResultChunk convertQueryResultByFetchSize(
      IQueryExecution queryExecution, int fetchSize, int requestOffset, int maxPayloadSize)
      throws IoTDBException {
    fetchSize = fetchSize > 0 ? fetchSize : TSFLE_CONFIG.getMaxTsBlockLineNumber();
    List<ByteBuffer> res = new ArrayList<>();
    int remainingPayloadSize = maxPayloadSize;
    int rowCount = 0;
    long memorySize = 0;

    PendingResultFragment pendingFragment = queryExecution.getPendingResultFragment();
    if (pendingFragment == null) {
      // executions without a pending holder (e.g. ConfigExecution) keep the whole-block behavior
      if (requestOffset != 0) {
        throw new IllegalArgumentException(
            String.format(
                DataNodeQueryMessages
                    .EXCEPTION_REQUEST_OFFSET_ARG_IS_INVALID_BECAUSE_NO_RESULT_FRAGMENT_IS_PENDING_C403454F,
                requestOffset));
      }
      Pair<List<ByteBuffer>, Boolean> pair =
          convertQueryResultByFetchSize(queryExecution, fetchSize);
      return ResultChunk.complete(pair.left, pair.right);
    }
    ByteBuffer pendingBlock = pendingFragment.getBlock();
    // whether this response continues a pending fragment; such a response is not delayed by
    // blocks that are still being produced, and it keeps a whole block that does not fit into the
    // remaining payload for the next response instead of fragmenting it
    boolean continuation = false;
    if (pendingBlock != null) {
      continuation = true;
      int nextOffset = pendingFragment.getNextOffset();
      int pendingRowCount = pendingFragment.getRowCount();
      if (requestOffset != nextOffset) {
        throw new IllegalArgumentException(
            String.format(
                DataNodeQueryMessages
                    .EXCEPTION_REQUEST_OFFSET_ARG_DOES_NOT_MATCH_THE_PENDING_RESULT_FRAGMENT_OFFSET_ARG_A1B13DBC,
                requestOffset,
                nextOffset));
      }
      int fragmentSize = Math.min(remainingPayloadSize, pendingBlock.limit() - nextOffset);
      res.add(slice(pendingBlock, nextOffset, fragmentSize));
      if (nextOffset + fragmentSize < pendingBlock.limit()) {
        pendingFragment.reset(pendingBlock, nextOffset + fragmentSize, pendingRowCount);
        // A block held whole starts its fragment in this response, and the client has no
        // reassembly buffer for it yet, so it needs the total length; when a fragment is
        // continued, the client already holds the total length of the response that started it.
        return ResultChunk.fragment(
            res, nextOffset + fragmentSize, nextOffset == 0 ? pendingBlock.limit() : -1, false);
      }
      // The tail completes the fragmented block, but it usually leaves room in this response.
      // The rows of the completed block count against fetchSize, then the response continues with
      // new blocks instead of ending here, so an ordinary block that got fragmented does not cost
      // an extra round trip.
      rowCount = pendingRowCount;
      pendingFragment.clear();
      remainingPayloadSize -= fragmentSize;
      memorySize += fragmentSize;
    } else if (requestOffset != 0) {
      throw new IllegalArgumentException(
          String.format(
              DataNodeQueryMessages
                  .EXCEPTION_REQUEST_OFFSET_ARG_IS_INVALID_BECAUSE_NO_RESULT_FRAGMENT_IS_PENDING_C403454F,
              requestOffset));
    }

    while (rowCount < fetchSize && memorySize < MAX_RETURN_SIZE && remainingPayloadSize > 0) {
      // A continuation already carries the tail the client waits for; blocking here on a block
      // that is still being produced would delay that response, so end it and let the following
      // request wait for the block instead.
      if (continuation && !queryExecution.isResultAvailable()) {
        break;
      }
      Optional<ByteBuffer> optionalByteBuffer = queryExecution.getByteBufferBatchResult();
      if (!optionalByteBuffer.isPresent()) {
        break;
      }
      // make the offsets block-relative regardless of where the buffer comes from
      ByteBuffer byteBuffer = optionalByteBuffer.get().slice();
      int positionCount = readPositionCount(byteBuffer);
      if (positionCount == 0) {
        pendingFragment.clear();
        continue;
      }
      int blockSize = byteBuffer.remaining();
      rowCount += positionCount;
      if (blockSize <= remainingPayloadSize) {
        res.add(byteBuffer);
        remainingPayloadSize -= blockSize;
        memorySize += blockSize;
        pendingFragment.clear();
      } else if (continuation) {
        // The block does not fit into what is left of this response. Keep it whole for the next
        // response instead of fragmenting it: fragmenting it here would leave the next response
        // the same leftover space, and so fragment every following block again. A block larger
        // than a whole payload is fragmented by the next response as usual.
        pendingFragment.reset(byteBuffer, 0, positionCount);
        return ResultChunk.complete(res, false);
      } else {
        res.add(slice(byteBuffer, 0, remainingPayloadSize));
        pendingFragment.reset(byteBuffer, remainingPayloadSize, positionCount);
        return ResultChunk.fragment(res, remainingPayloadSize, blockSize, false);
      }
    }
    return ResultChunk.complete(res, !queryExecution.hasNextResult());
  }

  private static int readPositionCount(ByteBuffer byteBuffer) {
    byteBuffer.mark();
    int valueColumnCount = byteBuffer.getInt();
    for (int i = 0; i < valueColumnCount; i++) {
      byteBuffer.get();
    }
    int positionCount = byteBuffer.getInt();
    byteBuffer.reset();
    return positionCount;
  }

  private static ByteBuffer slice(ByteBuffer buffer, int offset, int length) {
    ByteBuffer duplicate = buffer.duplicate();
    duplicate.position(offset);
    duplicate.limit(offset + length);
    return duplicate.slice();
  }

  /** The bounded-payload result of one query result RPC response. */
  public static class ResultChunk {

    private final List<ByteBuffer> queryResult;
    private final int nextOffset;
    private final int totalLength;
    private final boolean finished;

    private ResultChunk(
        List<ByteBuffer> queryResult, int nextOffset, int totalLength, boolean finished) {
      this.queryResult = queryResult;
      this.nextOffset = nextOffset;
      this.totalLength = totalLength;
      this.finished = finished;
    }

    /** Creates a chunk whose last element is a fragment starting at {@code nextOffset}. */
    public static ResultChunk fragment(
        List<ByteBuffer> queryResult, int nextOffset, int totalLength, boolean finished) {
      return new ResultChunk(queryResult, nextOffset, totalLength, finished);
    }

    public static ResultChunk complete(List<ByteBuffer> queryResult, boolean finished) {
      return new ResultChunk(queryResult, -1, -1, finished);
    }

    public List<ByteBuffer> getQueryResult() {
      return queryResult;
    }

    public boolean hasNextOffset() {
      return nextOffset >= 0;
    }

    public int getNextOffset() {
      return nextOffset;
    }

    public boolean hasTotalLength() {
      return totalLength >= 0;
    }

    public int getTotalLength() {
      return totalLength;
    }

    public boolean isFinished() {
      return finished;
    }
  }

  public static long[] readTimesFromBuffer(ByteBuffer buffer, int size) {
    return readTimesFromBuffer(buffer, size, null);
  }

  public static long[] readTimesFromBuffer(
      ByteBuffer buffer, int size, DecodedSizeBudget decodedSizeBudget) {
    validateBufferSize((long) size * Long.BYTES, buffer.remaining());
    if (decodedSizeBudget != null) {
      decodedSizeBudget.consumeDecodedAllocation(getArrayAllocationSize(size, Long.BYTES));
    }
    long[] times = new long[size];
    int start = buffer.position();
    buffer.asLongBuffer().get(times);
    buffer.position(start + size * Long.BYTES);
    return times;
  }

  public static long[] readTimesFromStream(DataInputStream stream, int size) throws IOException {
    long[] times = new long[size];
    for (int i = 0; i < size; i++) {
      times[i] = stream.readLong();
    }
    return times;
  }

  public static Optional<BitMap[]> readBitMapsFromBuffer(ByteBuffer buffer, int columns, int size) {
    return readBitMapsFromBuffer(buffer, columns, size, null);
  }

  public static Optional<BitMap[]> readBitMapsFromBuffer(
      ByteBuffer buffer, int columns, int size, DecodedSizeBudget decodedSizeBudget) {
    validateRowCount(columns, Integer.MAX_VALUE);
    validateRowCount(size, Integer.MAX_VALUE);
    if (!buffer.hasRemaining()) {
      return Optional.empty();
    }
    validateBufferSize(columns, buffer.remaining());
    ByteBuffer validationBuffer = buffer.duplicate();
    long allocationSize = getArrayAllocationSize(columns, ARRAY_REFERENCE_SIZE);
    for (int i = 0; i < columns; i++) {
      boolean hasBitMap = BytesUtils.byteToBool(validationBuffer.get());
      if (hasBitMap) {
        int bitmapSize = getBitmapSizeInBytes(size);
        validateBufferSize(bitmapSize, validationBuffer.remaining());
        validationBuffer.position(validationBuffer.position() + bitmapSize);
        allocationSize +=
            BITMAP_INSTANCE_SIZE_ESTIMATE + getArrayAllocationSize(bitmapSize, Byte.BYTES);
      }
    }
    if (decodedSizeBudget != null) {
      decodedSizeBudget.consumeDecodedAllocation(allocationSize);
    }
    BitMap[] bitMaps = new BitMap[columns];
    for (int i = 0; i < columns; i++) {
      boolean hasBitMap = BytesUtils.byteToBool(buffer.get());
      if (hasBitMap) {
        byte[] bytes = new byte[getBitmapSizeInBytes(size)];
        buffer.get(bytes);
        bitMaps[i] = new BitMap(size, bytes);
      }
    }
    return Optional.of(bitMaps);
  }

  public static Optional<BitMap[]> readBitMapsFromStream(
      DataInputStream stream, int columns, int size) throws IOException {
    if (stream.available() <= 0) {
      return Optional.empty();
    }
    BitMap[] bitMaps = new BitMap[columns];
    for (int i = 0; i < columns; i++) {
      boolean hasBitMap = BytesUtils.byteToBool(stream.readByte());
      if (hasBitMap) {
        byte[] bytes = new byte[getBitmapSizeInBytes(size)];
        stream.readFully(bytes);
        bitMaps[i] = new BitMap(size, bytes);
      }
    }
    return Optional.of(bitMaps);
  }

  public static Object[] readTabletValuesFromBuffer(
      ByteBuffer buffer, List<Integer> types, int columns, int size) {
    TSDataType[] dataTypes = new TSDataType[types.size()];
    for (int i = 0; i < dataTypes.length; i++) {
      dataTypes[i] = TSDataType.values()[types.get(i)];
    }
    return readTabletValuesFromBuffer(buffer, dataTypes, columns, size);
  }

  /**
   * Deserialize Tablet Values From Buffer
   *
   * @param buffer data values
   * @param columns column number
   * @param size value count in each column
   * @throws UnSupportedDataTypeException if TSDataType is unknown, UnSupportedDataTypeException
   *     will be thrown.
   */
  @SuppressWarnings("squid:S3776") // Suppress high Cognitive Complexity warning
  public static Object[] readTabletValuesFromBuffer(
      ByteBuffer buffer, TSDataType[] types, int columns, int size) {
    return readTabletValuesFromBuffer(buffer, types, columns, size, Long.MAX_VALUE);
  }

  public static Object[] readTabletValuesFromBuffer(
      ByteBuffer buffer, TSDataType[] types, int columns, int size, long maximumDecodedSize) {
    validateTabletRowCount(size, types, maximumDecodedSize);
    return readTabletValuesFromBuffer(
        buffer, types, columns, size, new DecodedSizeBudget(maximumDecodedSize));
  }

  public static Object[] readTabletValuesFromBuffer(
      ByteBuffer buffer,
      TSDataType[] types,
      int columns,
      int size,
      DecodedSizeBudget decodedSizeBudget) {
    return readTabletValuesFromBuffer(buffer, types, columns, size, decodedSizeBudget, null);
  }

  /**
   * Decodes tablet values and, when {@code binaryColumnSizes} is non-null and the finite budget
   * path is taken, records the retained size of every non-empty Binary cell in that array. The
   * caller can then reuse the result instead of walking the decoded binary columns again.
   */
  public static Object[] readTabletValuesFromBuffer(
      ByteBuffer buffer,
      TSDataType[] types,
      int columns,
      int size,
      DecodedSizeBudget decodedSizeBudget,
      long[] binaryColumnSizes) {
    if (columns != types.length) {
      throw new IllegalArgumentException(
          String.format(
              DataNodeMiscMessages.EXCEPTION_INVALID_TABLET_COLUMN_COUNT_ARG_EXPECTED_ARG_31028900,
              columns,
              types.length));
    }
    validateRowCount(size, Integer.MAX_VALUE);

    if (decodedSizeBudget.maximumSize != Long.MAX_VALUE) {
      if (isFixedWidthTablet(types)) {
        return readFixedWidthTabletValuesFromBuffer(buffer, types, size, decodedSizeBudget);
      }
      // RPC requests have a finite budget, so validate and account for each column before its
      // values are allocated. The unlimited overload validates the whole buffer before decoding.
      return readTabletValuesFromBufferWithIncrementalValidation(
          buffer, types, columns, size, decodedSizeBudget, binaryColumnSizes);
    }

    long allocationSize = getArrayAllocationSize(columns, ARRAY_REFERENCE_SIZE);
    ByteBuffer validationBuffer = buffer.duplicate().order(buffer.order());
    for (TSDataType type : types) {
      allocationSize += getTabletColumnAllocationSize(type, size);
      if (type.isBinary()) {
        for (int index = 0; index < size; index++) {
          validateBufferSize(Integer.BYTES, validationBuffer.remaining());
          int binarySize = validationBuffer.getInt();
          validateBufferSize(binarySize, validationBuffer.remaining());
          allocationSize += binarySize;
          validationBuffer.position(validationBuffer.position() + binarySize);
        }
      } else {
        long columnSize = (long) size * getMinimumBytesPerValue(type);
        validateBufferSize(columnSize, validationBuffer.remaining());
        validationBuffer.position(validationBuffer.position() + (int) columnSize);
      }
    }
    decodedSizeBudget.consumeDecodedAllocation(allocationSize);

    Object[] values = new Object[columns];
    for (int i = 0; i < columns; i++) {
      values[i] = readFixedWidthValues(buffer, types[i], size);
    }
    return values;
  }

  private static boolean isFixedWidthTablet(TSDataType[] types) {
    for (TSDataType type : types) {
      switch (type) {
        case BOOLEAN, INT32, INT64, FLOAT, DOUBLE, DATE, TIMESTAMP:
          break;
        default:
          return false;
      }
    }
    return true;
  }

  private static Object[] readFixedWidthTabletValuesFromBuffer(
      ByteBuffer buffer, TSDataType[] types, int size, DecodedSizeBudget decodedSizeBudget) {
    int columns = types.length;
    long allocationSize = getArrayAllocationSize(columns, ARRAY_REFERENCE_SIZE);
    long bufferSize = 0L;
    for (TSDataType type : types) {
      allocationSize += getTabletColumnArrayAllocationSize(type, size);
      bufferSize += (long) size * getMinimumBytesPerValue(type);
    }
    validateBufferSize(bufferSize, buffer.remaining());
    decodedSizeBudget.consumeDecodedAllocation(allocationSize);
    Object[] values = new Object[columns];
    for (int i = 0; i < columns; i++) {
      values[i] = readFixedWidthValues(buffer, types[i], size);
    }
    return values;
  }

  private static Object[] readTabletValuesFromBufferWithIncrementalValidation(
      ByteBuffer buffer,
      TSDataType[] types,
      int columns,
      int size,
      DecodedSizeBudget decodedSizeBudget,
      long[] binaryColumnSizes) {
    decodedSizeBudget.consumeDecodedAllocation(
        getArrayAllocationSize(columns, ARRAY_REFERENCE_SIZE));
    Object[] values = new Object[columns];
    for (int columnIndex = 0; columnIndex < columns; columnIndex++) {
      TSDataType type = types[columnIndex];
      if (type.isBinary()) {
        values[columnIndex] =
            readBinaryValuesFromBuffer(
                buffer, type, size, decodedSizeBudget, binaryColumnSizes, columnIndex);
      } else {
        long allocationSize = getTabletColumnArrayAllocationSize(type, size);
        validateBufferSize((long) size * getMinimumBytesPerValue(type), buffer.remaining());
        decodedSizeBudget.consumeDecodedAllocation(allocationSize);
        values[columnIndex] = readFixedWidthValues(buffer, type, size);
      }
    }
    return values;
  }

  private static final VarHandle BIG_ENDIAN_INT =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);
  private static final VarHandle BIG_ENDIAN_LONG =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
  private static final byte[] EMPTY_BINARY = new byte[0];

  private static long binaryValueSize(int length) {
    return RamUsageEstimator.NUM_BYTES_OBJECT_HEADER
        + RamUsageEstimator.alignObjectSize(
            RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) length);
  }

  private static Object readFixedWidthValues(ByteBuffer buffer, TSDataType type, int size) {
    int start = buffer.position();
    switch (type) {
      case INT32:
      case DATE:
        {
          int[] values = new int[size];
          buffer.asIntBuffer().get(values);
          buffer.position(start + size * Integer.BYTES);
          return values;
        }
      case INT64:
      case TIMESTAMP:
        {
          long[] values = new long[size];
          buffer.asLongBuffer().get(values);
          buffer.position(start + size * Long.BYTES);
          return values;
        }
      case FLOAT:
        {
          float[] values = new float[size];
          buffer.asFloatBuffer().get(values);
          buffer.position(start + size * Float.BYTES);
          return values;
        }
      case DOUBLE:
        {
          double[] values = new double[size];
          buffer.asDoubleBuffer().get(values);
          buffer.position(start + size * Double.BYTES);
          return values;
        }
      case BOOLEAN:
        {
          boolean[] values = new boolean[size];
          if (buffer.hasArray()) {
            byte[] source = buffer.array();
            int offset = buffer.arrayOffset() + start;
            for (int i = 0; i < size; i++) {
              values[i] = source[offset + i] == 1;
            }
          } else {
            for (int i = 0; i < size; i++) {
              values[i] = buffer.get() == 1;
            }
          }
          buffer.position(start + size);
          return values;
        }
      default:
        return TypeServices.StorageEngine.RAW_ARRAY_BYTE_BUFFER_DESERIALIZER_SERVICE
            .call(Type.fromTsDataType(type))
            .apply(buffer, size);
    }
  }

  static Binary[] readBinaryValuesFromBuffer(
      ByteBuffer buffer, TSDataType type, int size, DecodedSizeBudget decodedSizeBudget) {
    return readBinaryValuesFromBuffer(buffer, type, size, decodedSizeBudget, null, -1);
  }

  static Binary[] readBinaryValuesFromBuffer(
      ByteBuffer buffer,
      TSDataType type,
      int size,
      DecodedSizeBudget decodedSizeBudget,
      long[] binaryColumnSizes,
      int columnIndex) {
    // Charge each copied value before allocating it to avoid scanning binary payloads twice.
    long allocationSize =
        getTabletColumnArrayAllocationSize(type, size)
            + (long) size * (BINARY_INSTANCE_SIZE_ESTIMATE + ARRAY_HEADER_SIZE);
    decodedSizeBudget.consumeDecodedAllocation(allocationSize);
    Binary[] values = new Binary[size];
    boolean collectBinaryCost = binaryColumnSizes != null;
    long binaryCost = 0L;
    // Keep both budgets local: each value otherwise re-reads them and pays a bounds check helper
    // call for the length and for the payload. The running charge is committed once per column
    // or as soon as it would exceed the remaining budget, which reports the same failure.
    int remaining = buffer.remaining();
    long budgetRemaining = decodedSizeBudget.remainingDecodedAllocation();
    // The decoded payload of the column is bounded by the bytes left in the buffer. When the
    // remaining buffer fits the budget, the per-value charge cannot fail, so the whole column can
    // be read from the backing array and charged once. This keeps the hot loop to an int load, an
    // allocation and a copy.
    if (buffer.hasArray() && remaining <= budgetRemaining) {
      byte[] source = buffer.array();
      int base = buffer.arrayOffset() + buffer.position();
      int position = base;
      int end = base + remaining;
      for (int rowIndex = 0; rowIndex < size; rowIndex++) {
        if (end - position < Integer.BYTES) {
          validateBufferSize(Integer.BYTES, end - position);
        }
        int binarySize = (int) BIG_ENDIAN_INT.get(source, position);
        position += Integer.BYTES;
        if (binarySize < 0 || binarySize > end - position) {
          validateBufferSize(binarySize, end - position);
        }
        if (binarySize == 0) {
          values[rowIndex] = Binary.EMPTY_VALUE;
        } else if (binarySize == 16) {
          byte[] binaryValue = new byte[16];
          long first = (long) BIG_ENDIAN_LONG.get(source, position);
          long second = (long) BIG_ENDIAN_LONG.get(source, position + Long.BYTES);
          BIG_ENDIAN_LONG.set(binaryValue, 0, first);
          BIG_ENDIAN_LONG.set(binaryValue, Long.BYTES, second);
          position += 16;
          values[rowIndex] = new Binary(binaryValue);
          if (collectBinaryCost) {
            binaryCost += binaryValueSize(16);
          }
        } else if (binarySize == 8) {
          long value = (long) BIG_ENDIAN_LONG.get(source, position);
          byte[] binaryValue = new byte[8];
          BIG_ENDIAN_LONG.set(binaryValue, 0, value);
          position += 8;
          values[rowIndex] = new Binary(binaryValue);
          if (collectBinaryCost) {
            binaryCost += binaryValueSize(8);
          }
        } else if (binarySize == 4) {
          int value = (int) BIG_ENDIAN_INT.get(source, position);
          byte[] binaryValue = new byte[4];
          BIG_ENDIAN_INT.set(binaryValue, 0, value);
          position += 4;
          values[rowIndex] = new Binary(binaryValue);
          if (collectBinaryCost) {
            binaryCost += binaryValueSize(4);
          }
        } else {
          byte[] binaryValue = new byte[binarySize];
          System.arraycopy(source, position, binaryValue, 0, binarySize);
          position += binarySize;
          values[rowIndex] = new Binary(binaryValue);
          if (collectBinaryCost) {
            binaryCost += binaryValueSize(binarySize);
          }
        }
      }
      int consumed = position - base;
      buffer.position(buffer.position() + consumed);
      decodedSizeBudget.consumeDecodedAllocation(consumed - (long) size * Integer.BYTES);
      if (collectBinaryCost) {
        binaryColumnSizes[columnIndex] = binaryCost;
      }
      return values;
    }
    long charged = 0;
    for (int rowIndex = 0; rowIndex < size; rowIndex++) {
      if (remaining < Integer.BYTES) {
        validateBufferSize(Integer.BYTES, remaining);
      }
      int binarySize = buffer.getInt();
      remaining -= Integer.BYTES;
      if (binarySize < 0 || binarySize > remaining) {
        validateBufferSize(binarySize, remaining);
      }
      remaining -= binarySize;
      charged += binarySize;
      if (charged > budgetRemaining) {
        decodedSizeBudget.consumeDecodedAllocation(charged);
      }
      if (binarySize == 0) {
        values[rowIndex] = Binary.EMPTY_VALUE;
      } else {
        byte[] binaryValue = new byte[binarySize];
        buffer.get(binaryValue);
        values[rowIndex] = new Binary(binaryValue);
        if (collectBinaryCost) {
          binaryCost += binaryValueSize(binarySize);
        }
      }
    }
    decodedSizeBudget.consumeDecodedAllocation(charged);
    if (collectBinaryCost) {
      binaryColumnSizes[columnIndex] = binaryCost;
    }
    return values;
  }

  public static void validateTabletRowCount(int size, TSDataType[] types, long maximumDecodedSize) {
    validateRowCount(size, maximumDecodedSize / getMinimumMemoryBytesPerRow(types));
  }

  public static long getMaximumRpcTabletDecodedSize() {
    // Limit decoded data per RPC request. This does not bound aggregate memory from concurrent
    // requests.
    return IoTDBDescriptor.getInstance().getConfig().getThriftMaxFrameSize();
  }

  private static long getMinimumMemoryBytesPerRow(TSDataType[] types) {
    long bytesPerRow = Long.BYTES;
    for (TSDataType type : types) {
      bytesPerRow += getMinimumMemoryBytesPerValue(type);
    }
    return bytesPerRow;
  }

  private static int getMinimumBytesPerValue(TSDataType type) {
    return TypeServices.StorageEngine.TABLET_MINIMUM_SERIALIZED_BYTES_PER_VALUE_SERVICE.call(
        Type.fromTsDataType(type));
  }

  private static long getMinimumMemoryBytesPerValue(TSDataType type) {
    if (type.isBinary()) {
      // Account for each value's reference, Binary wrapper, and empty byte array.
      return ARRAY_REFERENCE_SIZE + BINARY_INSTANCE_SIZE_ESTIMATE + ARRAY_HEADER_SIZE;
    }
    return getMinimumBytesPerValue(type);
  }

  public static void validateRowCount(long size, long maximum) {
    if (size < 0 || size > maximum) {
      throw new IllegalArgumentException(
          String.format(
              DataNodeMiscMessages.EXCEPTION_INVALID_TABLET_ROW_COUNT_ARG_MAXIMUM_ARG_607C841E,
              size,
              maximum));
    }
  }

  public static void validateBufferSize(long size, long available) {
    if (size < 0 || size > available) {
      throw new IllegalArgumentException(
          String.format(
              DataNodeMiscMessages.EXCEPTION_INVALID_TABLET_BUFFER_SIZE_ARG_AVAILABLE_ARG_198A42BC,
              size,
              available));
    }
  }

  private static int getBitmapSizeInBytes(int size) {
    validateRowCount(size, Integer.MAX_VALUE);
    return BitMap.getSizeOfBytes(size);
  }

  private static long getTabletColumnAllocationSize(TSDataType type, int size) {
    long allocationSize = getTabletColumnArrayAllocationSize(type, size);
    if (type.isBinary()) {
      allocationSize += (long) size * (BINARY_INSTANCE_SIZE_ESTIMATE + ARRAY_HEADER_SIZE);
    }
    return allocationSize;
  }

  static long getTabletValuesArrayAllocationSize(int columns) {
    return getArrayAllocationSize(columns, ARRAY_REFERENCE_SIZE);
  }

  static long getTabletColumnArrayAllocationSize(TSDataType type, int size) {
    return getArrayAllocationSize(
        size, type.isBinary() ? ARRAY_REFERENCE_SIZE : getMinimumBytesPerValue(type));
  }

  private static long getArrayAllocationSize(int length, long elementSize) {
    return ARRAY_HEADER_SIZE + (long) length * elementSize;
  }

  public static final class DecodedSizeBudget {
    private final long maximumSize;
    // Compressed input buffers are temporary decode copies, while decoded arrays accumulate.
    // Counting them together would charge twice for the same tablet payload.
    private long uncompressedBufferSize;
    private long decodedAllocationSize;

    public DecodedSizeBudget(long maximumSize) {
      this.maximumSize = maximumSize;
    }

    public long getRemainingSize() {
      return maximumSize - Math.max(uncompressedBufferSize, decodedAllocationSize);
    }

    long remainingDecodedAllocation() {
      return maximumSize - decodedAllocationSize;
    }

    public void consumeUncompressedBuffer(long size) {
      if (size < 0 || size > maximumSize) {
        throw new IllegalArgumentException(
            String.format(
                DataNodeMiscMessages
                    .EXCEPTION_INVALID_TABLET_UNCOMPRESSED_LENGTH_ARG_MAXIMUM_ALLOWED_ARG_59F6680B,
                size,
                maximumSize));
      }
      uncompressedBufferSize = Math.max(uncompressedBufferSize, size);
    }

    public void consumeDecodedAllocation(long size) {
      decodedAllocationSize = addToBudget(decodedAllocationSize, size);
    }

    private long addToBudget(long currentSize, long size) {
      if (size < 0 || size > maximumSize - currentSize) {
        throwAllocationBudgetException(size);
      }
      return currentSize + size;
    }

    private void throwAllocationBudgetException(long size) {
      throw new IllegalArgumentException(
          String.format(
              DataNodeMiscMessages
                  .EXCEPTION_DECODED_TABLET_ALLOCATION_ARG_BYTES_EXCEEDS_REMAINING_BUDGET_ARG_BYTES_E1B36295,
              size,
              maximumSize - Math.max(uncompressedBufferSize, decodedAllocationSize)));
    }
  }

  public static Object[] readTabletValuesFromStream(
      DataInputStream stream, TSDataType[] types, int columns, int size) throws IOException {
    Object[] values = new Object[columns];
    for (int i = 0; i < columns; i++) {
      values[i] =
          TypeServices.StorageEngine.RAW_ARRAY_INPUT_STREAM_DESERIALIZER_SERVICE
              .call(Type.fromTsDataType(types[i]))
              .deserialize(stream, size);
    }
    return values;
  }
}
