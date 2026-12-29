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

package org.apache.iotdb.session.rpccompress;

import org.apache.iotdb.session.util.SessionUtils;
import org.apache.iotdb.session.util.TabletValueBuffer;

import org.apache.tsfile.compress.ICompressor;
import org.apache.tsfile.encoding.encoder.Encoder;
import org.apache.tsfile.encoding.encoder.TSEncodingBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class TabletEncoder {
  /** Stateless encoder for the default uncompressed all-PLAIN tablet request. */
  public static final TabletEncoder PLAIN_UNCOMPRESSED =
      new TabletEncoder(
          CompressionType.UNCOMPRESSED, Collections.nCopies(Integer.MAX_VALUE, TSEncoding.PLAIN));

  private final CompressionType compressionType;
  private final List<TSEncoding> encodingList;

  /**
   * @param compressionType compression type
   * @param encodingList the first element is for the time column
   */
  public TabletEncoder(CompressionType compressionType, List<TSEncoding> encodingList) {
    this.compressionType = compressionType;
    this.encodingList = encodingList;
  }

  public ByteBuffer encodeTime(Tablet tablet) {
    if (encodingList.get(0) == TSEncoding.PLAIN) {
      // the same bytes as PlainEncoder (big-endian longs), written in one go
      return compressBuffer(SessionUtils.getTimeBuffer(tablet));
    }
    return encodeTimeNonPlain(tablet);
  }

  /**
   * Encodes the time column into a caller-provided buffer for PLAIN encoding. Other encodings
   * ignore the buffer and allocate their own. The returned buffer aliases {@code reusable}.
   */
  public ByteBuffer encodeTime(Tablet tablet, ByteBuffer reusable) {
    if (encodingList.get(0) == TSEncoding.PLAIN) {
      int rows = tablet.getRowSize();
      if (reusable.capacity() < rows * Long.BYTES) {
        throw new IllegalArgumentException("reusable time buffer is too small");
      }
      reusable.clear();
      reusable.asLongBuffer().put(tablet.getTimestamps(), 0, rows);
      reusable.position(rows * Long.BYTES);
      reusable.flip();
      return compressBuffer(reusable);
    }
    return encodeTimeNonPlain(tablet);
  }

  private ByteBuffer encodeTimeNonPlain(Tablet tablet) {
    Encoder encoder =
        TSEncodingBuilder.getEncodingBuilder(encodingList.get(0)).getEncoder(TSDataType.INT64);
    PublicBAOS baos = new PublicBAOS();
    for (int i = 0; i < tablet.getRowSize(); i++) {
      encoder.encode(tablet.getTimestamp(i), baos);
    }
    try {
      encoder.flush(baos);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }

    ByteBuffer buffer = ByteBuffer.wrap(baos.getBuf(), 0, baos.size());
    return compressBuffer(buffer);
  }

  public ByteBuffer encodeValues(Tablet tablet) {
    List<IMeasurementSchema> schemas = tablet.getSchemas();
    long size = valueStreamSize(tablet, schemas);
    return encodeValues(tablet, schemas, newValueStream(size), size);
  }

  /**
   * Encodes into a caller-provided buffer. The returned {@link ByteBuffer} aliases the buffer, so
   * the caller must not reuse it until the request carrying it has been serialized.
   */
  public ByteBuffer encodeValues(Tablet tablet, TabletValueBuffer baos) {
    List<IMeasurementSchema> schemas = tablet.getSchemas();
    long size = valueStreamSize(tablet, schemas);
    return encodeValues(tablet, schemas, baos, size);
  }

  private ByteBuffer encodeValues(
      Tablet tablet, List<IMeasurementSchema> schemas, TabletValueBuffer baos, long size) {
    baos.setLength(0);
    if (size <= Integer.MAX_VALUE - 8) {
      baos.ensureSize((int) size);
    }
    for (int j = 0, schemasSize = schemas.size(); j < schemasSize; j++) {
      TSDataType dataType = schemas.get(j).getType();
      TSEncoding encoding = encodingList.get(j + 1);
      if (encoding == TSEncoding.PLAIN) {
        if (dataType.isBinary()) {
          // Write the payload directly into the stream buffer.
          encodePlainBinary(tablet, j, baos);
          continue;
        }
        // not through PlainEncoder, which writes INT32 as a var int
        SessionUtils.encodePlainValue(dataType, tablet, j, baos);
      } else {
        Encoder encoder = TSEncodingBuilder.getEncodingBuilder(encoding).getEncoder(dataType);
        SessionUtils.encodeValue(dataType, tablet, j, encoder, baos);
      }
    }

    encodeBitMap(tablet, baos);

    ByteBuffer buffer = ByteBuffer.wrap(baos.getBuf(), 0, baos.size());
    return compressBuffer(buffer);
  }

  /**
   * Allocates the exact size for an all-PLAIN stream; non-PLAIN encodings remain growable, as does
   * a size that does not fit in an array.
   */
  private TabletValueBuffer newValueStream(long size) {
    // stay clear of the VM's array size limit
    return size <= Integer.MAX_VALUE - 8
        ? new TabletValueBuffer((int) size)
        : new TabletValueBuffer();
  }

  /**
   * Computes the exact PLAIN value-stream size, including binary payloads and null bitmaps, so the
   * default uncompressed request is allocated once and does not grow. Non-PLAIN encodings are
   * variable-width and still use the growable buffer fallback.
   */
  private long valueStreamSize(Tablet tablet, List<IMeasurementSchema> schemas) {
    int rows = tablet.getRowSize();
    long size = 0;
    BitMap[] bitMaps = tablet.getBitMaps();
    for (int j = 0, schemasSize = schemas.size(); j < schemasSize; j++) {
      if (encodingList.get(j + 1) == TSEncoding.PLAIN) {
        TSDataType type = schemas.get(j).getType();
        size += type.isBinary()
            ? plainBinarySize(tablet, j, rows, bitMaps)
            : (long) rows * SessionUtils.getPlainRowSize(type);
      }
    }
    if (bitMaps != null) {
      for (BitMap bitMap : bitMaps) {
        boolean columnHasNull = bitMap != null && !bitMap.isAllUnmarked(rows);
        size += 1L + (columnHasNull ? BitMap.getSizeOfBytes(rows) : 0L);
      }
    }
    return size;
  }

  private static long plainBinarySize(
      Tablet tablet, int columnIndex, int rows, BitMap[] bitMaps) {
    Binary[] values = (Binary[]) tablet.getValues()[columnIndex];
    BitMap bitMap = bitMaps == null ? null : bitMaps[columnIndex];
    byte[] bits = bitMap == null || bitMap.isAllUnmarked(rows) ? null : bitMap.getByteArray();
    long size = 0;
    if (bits == null) {
      for (int row = 0; row < rows; row++) {
        Binary value = values[row];
        size += Integer.BYTES + (value == null ? 0 : value.getValues().length);
      }
      return size;
    }
    for (int row = 0; row < rows; row++) {
      boolean isNull = (bits[row >>> 3] & (1 << (row & 7))) != 0 || values[row] == null;
      size += Integer.BYTES + (isNull ? 0 : values[row].getValues().length);
    }
    return size;
  }

  private static final VarHandle BIG_ENDIAN_INT =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);
  private static void encodePlainBinary(Tablet tablet, int columnIndex, TabletValueBuffer out) {
    Binary[] values = (Binary[]) tablet.getValues()[columnIndex];
    int rows = tablet.getRowSize();
    BitMap bitMap = tablet.getBitMaps() == null ? null : tablet.getBitMaps()[columnIndex];
    byte[] bits = bitMap == null || bitMap.isAllUnmarked(rows) ? null : bitMap.getByteArray();
    // Keep the destination array and position in locals: reading them back from the stream for
    // every row costs a virtual call and a field load on a path that is otherwise a memcpy.
    byte[] buffer = out.buffer();
    int position = out.length();
    if (bits == null) {
      for (int row = 0; row < rows; row++) {
        Binary value = values[row];
        byte[] payload = value == null ? EMPTY_PAYLOAD : value.getValues();
        int length = payload.length;
        int required = position + Integer.BYTES + length;
        if (required > buffer.length) {
          out.ensureSize(required);
          buffer = out.buffer();
        }
        BIG_ENDIAN_INT.set(buffer, position, length);
        if (length != 0) {
          System.arraycopy(payload, 0, buffer, position + Integer.BYTES, length);
        }
        position = required;
      }
    } else {
      for (int row = 0; row < rows; row++) {
        boolean isNull = (bits[row >>> 3] & (1 << (row & 7))) != 0 || values[row] == null;
        byte[] payload = isNull ? EMPTY_PAYLOAD : values[row].getValues();
        int length = payload.length;
        int required = position + Integer.BYTES + length;
        if (required > buffer.length) {
          out.ensureSize(required);
          buffer = out.buffer();
        }
        BIG_ENDIAN_INT.set(buffer, position, length);
        if (length != 0) {
          System.arraycopy(payload, 0, buffer, position + Integer.BYTES, length);
        }
        position = required;
      }
    }
    out.setLength(position);
  }

  private static final byte[] EMPTY_PAYLOAD = new byte[0];

  private void encodeBitMap(Tablet tablet, TabletValueBuffer out) {
    BitMap[] bitMaps = tablet.getBitMaps();
    if (bitMaps == null) {
      return;
    }
    int rows = tablet.getRowSize();
    for (BitMap bitMap : bitMaps) {
      boolean columnHasNull = bitMap != null && !bitMap.isAllUnmarked(rows);
      byte[] buffer = out.buffer();
      int position = out.length();
      out.ensureSize(position + 1);
      buffer = out.buffer();
      buffer[position++] = (byte) (columnHasNull ? 1 : 0);
      if (columnHasNull) {
        byte[] truncated = bitMap.getTruncatedByteArray(rows);
        out.ensureSize(position + truncated.length);
        buffer = out.buffer();
        System.arraycopy(truncated, 0, buffer, position, truncated.length);
        position += truncated.length;
      }
      out.setLength(position);
    }
  }

  private ByteBuffer compressBuffer(ByteBuffer buffer) {
    if (compressionType != CompressionType.UNCOMPRESSED) {
      ICompressor compressor = ICompressor.getCompressor(compressionType);
      int uncompressedSize = buffer.remaining();
      int offset = buffer.arrayOffset() + buffer.position();
      try {
        byte[] compressed;
        int compressedLength;
        // getMaxBytesForCompression is a real bound except for GZIP and LZMA2, whose output can
        // outgrow it on data that hardly compresses. Those two size their own output instead; the
        // others write straight into one buffer, which saves an array and a copy.
        if (compressionType == CompressionType.GZIP || compressionType == CompressionType.LZMA2) {
          byte[] output = compressor.compress(buffer.array(), offset, uncompressedSize);
          compressedLength = output.length;
          compressed = Arrays.copyOf(output, compressedLength + 4);
        } else {
          compressed = new byte[compressor.getMaxBytesForCompression(uncompressedSize) + 4];
          compressedLength =
              compressor.compress(buffer.array(), offset, uncompressedSize, compressed);
        }
        buffer = ByteBuffer.wrap(compressed, 0, compressedLength + 4);
        buffer.position(compressedLength);
        buffer.putInt(uncompressedSize);
        buffer.rewind();
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    }
    return buffer;
  }
}
