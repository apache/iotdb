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

import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.db.protocol.thrift.handler.RPCServiceThriftHandlerMetrics;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.compress.IUnCompressor;
import org.apache.tsfile.encoding.decoder.Decoder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.Pair;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Optional;

public class TabletDecoder {

  private final CompressionType compressionType;
  private final TSDataType[] dataTypes;
  private final List<TSEncoding> columnEncodings;
  private final IUnCompressor unCompressor;
  private final int rowSize;
  private final boolean allValueColumnsPlain;
  // Known limitation: this RPC budget cannot account for decoder-internal arrays and binary
  // dictionary entries that TSFile decoders allocate from encoded block metadata. Bounds for
  // those decoder-internal allocations are deferred to the corresponding TSFile fix.
  private final QueryDataSetUtils.DecodedSizeBudget decodedSizeBudget;

  /**
   * @param compressionType the overall compression
   * @param dataTypes data types of each column
   * @param columnEncodings encoding method of each column, the first column is the time column
   * @param rowSize number of rows
   */
  public TabletDecoder(
      CompressionType compressionType,
      TSDataType[] dataTypes,
      List<TSEncoding> columnEncodings,
      int rowSize) {
    this(compressionType, dataTypes, columnEncodings, rowSize, Long.MAX_VALUE);
  }

  /**
   * @param compressionType the overall compression
   * @param dataTypes data types of each column
   * @param columnEncodings encoding method of each column, the first column is the time column
   * @param rowSize number of rows
   * @param maximumDecodedSize maximum bytes allowed for decoded data, or {@link Long#MAX_VALUE}
   *     when the caller does not impose an RPC allocation budget
   */
  public TabletDecoder(
      CompressionType compressionType,
      TSDataType[] dataTypes,
      List<TSEncoding> columnEncodings,
      int rowSize,
      long maximumDecodedSize) {
    this.compressionType = compressionType;
    this.dataTypes = dataTypes;
    this.columnEncodings = columnEncodings;
    this.unCompressor = IUnCompressor.getUnCompressor(compressionType);
    this.rowSize = rowSize;
    this.decodedSizeBudget = new QueryDataSetUtils.DecodedSizeBudget(maximumDecodedSize);
    this.allValueColumnsPlain = allValueColumnsPlain(dataTypes, columnEncodings);
    QueryDataSetUtils.validateTabletRowCount(rowSize, dataTypes, maximumDecodedSize);
  }

  public long[] decodeTime(ByteBuffer buffer) {
    int compressedSize = buffer.remaining();

    ByteBuffer uncompressedBuffer = uncompress(buffer);
    RPCServiceThriftHandlerMetrics.getInstance()
        .recordUnCompressionSizeTimer(uncompressedBuffer.remaining());
    RPCServiceThriftHandlerMetrics.getInstance().recordCompressionSizeTimer(compressedSize);

    long memoryUsage =
        compressionType == CompressionType.UNCOMPRESSED
            ? uncompressedBuffer.remaining()
            : uncompressedBuffer.remaining() + compressedSize;
    RPCServiceThriftHandlerMetrics.getInstance().recordMemoryUsage(memoryUsage);

    long startDecodeTime = System.nanoTime();
    long[] timeStamps = decodeColumnForTimeStamp(uncompressedBuffer, rowSize);
    RPCServiceThriftHandlerMetrics.getInstance()
        .recordDecodeLatencyTimer((System.nanoTime() - startDecodeTime));
    return timeStamps;
  }

  private ByteBuffer uncompress(ByteBuffer compressedBuffer) {
    long startUncompressTime = System.nanoTime();
    if (compressionType == CompressionType.UNCOMPRESSED) {
      return compressedBuffer;
    }
    if (compressedBuffer.remaining() < Integer.BYTES) {
      QueryDataSetUtils.validateBufferSize(Integer.BYTES, compressedBuffer.remaining());
    }
    try {
      int uncompressedLength = compressedBuffer.getInt(compressedBuffer.limit() - 4);
      long maximumUncompressedLength = decodedSizeBudget.getRemainingSize();
      if (uncompressedLength < 0 || uncompressedLength > maximumUncompressedLength) {
        throw new IllegalArgumentException(
            String.format(
                DataNodeMiscMessages
                    .EXCEPTION_INVALID_TABLET_UNCOMPRESSED_LENGTH_ARG_MAXIMUM_ALLOWED_ARG_59F6680B,
                uncompressedLength,
                maximumUncompressedLength));
      }
      decodedSizeBudget.consume(uncompressedLength);
      byte[] uncompressedBytes = new byte[uncompressedLength];
      unCompressor.uncompress(
          compressedBuffer.array(),
          compressedBuffer.arrayOffset() + compressedBuffer.position(),
          compressedBuffer.remaining() - 4,
          uncompressedBytes,
          0);
      ByteBuffer output = ByteBuffer.wrap(uncompressedBytes);
      RPCServiceThriftHandlerMetrics.getInstance()
          .recordDecompressLatencyTimer(System.nanoTime() - startUncompressTime);
      return output;
    } catch (IOException e) {
      throw new IoTDBRuntimeException(
          DataNodeMiscMessages.MISC_EXCEPTION_FAILED_TO_DECOMPRESS_COMPRESSEDBUFFER_56398D3E,
          e,
          TSStatusCode.INTERNAL_SERVER_ERROR.getStatusCode());
    }
  }

  private long[] decodeColumnForTimeStamp(ByteBuffer buffer, int rowCount) {
    TSDataType dataType = TSDataType.INT64;
    TSEncoding encodingType = columnEncodings.get(0);

    if (encodingType == TSEncoding.PLAIN) {
      return QueryDataSetUtils.readTimesFromBuffer(buffer, rowCount, decodedSizeBudget);
    }

    Decoder decoder = Decoder.getDecoderByType(encodingType, dataType);
    decodedSizeBudget.consume(16L + (long) rowCount * Long.BYTES);
    long[] result = new long[rowCount];
    for (int i = 0; i < rowCount; i++) {
      result[i] = decoder.readLong(buffer);
    }
    return result;
  }

  public Pair<Object[], ByteBuffer> decodeValues(ByteBuffer buffer) {
    int compressedSize = buffer.remaining();
    ByteBuffer uncompressed = uncompress(buffer);
    RPCServiceThriftHandlerMetrics.getInstance()
        .recordUnCompressionSizeTimer(uncompressed.remaining());
    RPCServiceThriftHandlerMetrics.getInstance().recordCompressionSizeTimer(compressedSize);

    long startDecodeTime = System.nanoTime();
    Object[] columns;
    if (allValueColumnsPlain) {
      columns =
          QueryDataSetUtils.readTabletValuesFromBuffer(
              uncompressed, dataTypes, dataTypes.length, rowSize, decodedSizeBudget);
    } else {
      decodedSizeBudget.consume(
          QueryDataSetUtils.getTabletValuesArrayAllocationSize(dataTypes.length));
      columns = new Object[dataTypes.length];
      for (int i = 0; i < dataTypes.length; i++) {
        columns[i] = decodeColumn(uncompressed, i);
      }
    }

    RPCServiceThriftHandlerMetrics.getInstance()
        .recordDecodeLatencyTimer(System.nanoTime() - startDecodeTime);
    return new Pair<>(columns, uncompressed);
  }

  public Optional<BitMap[]> decodeBitMaps(ByteBuffer buffer, int columns, int size) {
    return QueryDataSetUtils.readBitMapsFromBuffer(buffer, columns, size, decodedSizeBudget);
  }

  private static boolean allValueColumnsPlain(
      TSDataType[] dataTypes, List<TSEncoding> columnEncodings) {
    for (int i = 0; i < dataTypes.length; i++) {
      if (columnEncodings.get(i + 1) != TSEncoding.PLAIN || !supportsPlainFastPath(dataTypes[i])) {
        return false;
      }
    }
    return true;
  }

  private static boolean supportsPlainFastPath(TSDataType dataType) {
    return TypeServices.StorageEngine.TABLET_PLAIN_FAST_PATH_SERVICE.call(
        Type.fromTsDataType(dataType));
  }

  private Object decodeColumn(ByteBuffer uncompressed, int columnIndex) {
    TSDataType dataType = dataTypes[columnIndex];
    TSEncoding encoding = columnEncodings.get(columnIndex + 1);

    decodedSizeBudget.consume(
        QueryDataSetUtils.getTabletColumnArrayAllocationSize(dataType, rowSize));
    if (encoding == TSEncoding.PLAIN && dataType.isBinary()) {
      return decodePlainBinaryColumn(uncompressed);
    }
    Decoder decoder = Decoder.getDecoderByType(encoding, dataType);
    return TypeServices.StorageEngine.TABLET_COLUMN_DECODER_SERVICE
        .call(Type.fromTsDataType(dataType))
        .decode(decoder, uncompressed, rowSize, encoding);
  }

  private Binary[] decodePlainBinaryColumn(ByteBuffer buffer) {
    ByteBuffer validationBuffer = buffer.duplicate().order(buffer.order());
    long allocationSize = 0;
    for (int i = 0; i < rowSize; i++) {
      QueryDataSetUtils.validateBufferSize(Integer.BYTES, validationBuffer.remaining());
      int binarySize = validationBuffer.getInt();
      QueryDataSetUtils.validateBufferSize(binarySize, validationBuffer.remaining());
      allocationSize += QueryDataSetUtils.getBinaryValueAllocationSize(binarySize);
      validationBuffer.position(validationBuffer.position() + binarySize);
    }
    decodedSizeBudget.consume(allocationSize);

    Binary[] values = new Binary[rowSize];
    for (int i = 0; i < rowSize; i++) {
      int binarySize = buffer.getInt();
      byte[] binaryValue = new byte[binarySize];
      buffer.get(binaryValue);
      values[i] = new Binary(binaryValue);
    }
    return values;
  }
}
