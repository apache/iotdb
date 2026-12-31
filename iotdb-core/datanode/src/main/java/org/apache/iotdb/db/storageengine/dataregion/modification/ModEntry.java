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
package org.apache.iotdb.db.storageengine.dataregion.modification;

import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.utils.io.BufferSerializable;
import org.apache.iotdb.db.utils.io.StreamSerializable;

import org.apache.tsfile.annotations.TreeModel;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.utils.Accountable;
import org.apache.tsfile.utils.ReadWriteForEncodingUtils;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public abstract class ModEntry
    implements StreamSerializable, BufferSerializable, Comparable<ModEntry>, Accountable {

  private static final int MAX_INITIAL_CAPACITY = 100;
  private static final int STRING_BUFFER_SIZE = 100;

  protected ModType modType;
  protected TimeRange timeRange;

  protected ModEntry(ModType modType) {
    this.modType = modType;
  }

  public int serializedSize() {
    // modType + time range
    return Byte.BYTES + Long.BYTES * 2;
  }

  static int sizeToWriteVarString(final String value) {
    if (value == null) {
      return ReadWriteForEncodingUtils.varIntSize(-1);
    }
    final int byteLength = value.getBytes(TSFileConfig.STRING_CHARSET).length;
    return ReadWriteForEncodingUtils.varIntSize(byteLength) + byteLength;
  }

  @Override
  public long serialize(OutputStream stream) throws IOException {
    stream.write(modType.getTypeNum());
    long size = 1;
    size += ReadWriteIOUtils.write(timeRange.getMin(), stream);
    size += ReadWriteIOUtils.write(timeRange.getMax(), stream);
    return size;
  }

  @Override
  public long serialize(ByteBuffer buffer) {
    buffer.put(modType.getTypeNum());
    long size = 1;
    size += ReadWriteIOUtils.write(timeRange.getMin(), buffer);
    size += ReadWriteIOUtils.write(timeRange.getMax(), buffer);
    return size;
  }

  @Override
  public void deserialize(InputStream stream) throws IOException {
    this.timeRange =
        new TimeRange(ReadWriteIOUtils.readLong(stream), ReadWriteIOUtils.readLong(stream));
  }

  @Override
  public void deserialize(ByteBuffer buffer) {
    this.timeRange =
        new TimeRange(ReadWriteIOUtils.readLong(buffer), ReadWriteIOUtils.readLong(buffer));
  }

  public long getStartTime() {
    return timeRange.getMin();
  }

  public long getEndTime() {
    return timeRange.getMax();
  }

  /**
   * Test if a path can be matched by this modification.
   *
   * @param path a path to be matched.
   * @return true if the path can be matched by this modification, false otherwise.
   */
  @TreeModel
  @Deprecated
  public abstract boolean matches(PartialPath path);

  /**
   * Test if a device and associated time range can be affected by this modification. This deletion
   * does not necessarily delete the time column.
   */
  public abstract boolean affects(IDeviceID deviceID, long startTime, long endTime);

  /**
   * Test if a device can be affected by this modification. This deletion does not necessarily
   * delete the time column.
   */
  public abstract boolean affects(IDeviceID deviceID);

  /** Test if a measurement can be affected by this modification. */
  public abstract boolean affects(String measurementID);

  /** Test if the deletion affects all column (including the time column) of a device. */
  public abstract boolean affectsAll(IDeviceID deviceID);

  public abstract PartialPath keyOfPatternTree();

  public abstract ModEntry clone();

  static String readString(InputStream stream) throws IOException {
    final int length = readVarInt(stream);
    if (length < 0) {
      return null;
    }
    if (length == 0) {
      return "";
    }
    byte[] bytes = new byte[Math.min(length, STRING_BUFFER_SIZE)];
    int read = 0;
    while (read < length) {
      if (read == bytes.length) {
        bytes = Arrays.copyOf(bytes, (int) Math.min((long) length, (long) bytes.length * 2));
      }
      final int count = stream.readNBytes(bytes, read, bytes.length - read);
      if (count == 0) {
        throw new EOFException(
            String.format(
                StorageEngineMessages
                    .INVALID_MODIFICATION_ENTRY_STRING_LENGTH_ARG_EXCEEDS_THE_AVAILABLE_ARG_BYTES_06BBF2EA,
                length,
                read));
      }
      read += count;
    }
    return new String(bytes, 0, length, TSFileConfig.STRING_CHARSET);
  }

  static String readString(ByteBuffer buffer) {
    if (!buffer.hasRemaining()) {
      throw new IllegalArgumentException(
          StorageEngineMessages.UNEXPECTED_END_OF_MODIFICATION_ENTRY_48401408);
    }
    final int length = ReadWriteForEncodingUtils.readVarInt(buffer);
    if (length < 0) {
      return null;
    }
    if (length == 0) {
      return "";
    }
    if (length > buffer.remaining()) {
      throw new IllegalArgumentException(
          String.format(
              StorageEngineMessages
                  .INVALID_MODIFICATION_ENTRY_STRING_LENGTH_ARG_EXCEEDS_THE_AVAILABLE_ARG_BYTES_06BBF2EA,
              length,
              buffer.remaining()));
    }
    final byte[] bytes = new byte[length];
    buffer.get(bytes, 0, length);
    return new String(bytes, TSFileConfig.STRING_CHARSET);
  }

  static IDeviceID readDeviceID(InputStream stream) throws IOException {
    return readDeviceID(stream, readUnsignedVarInt(stream));
  }

  private static IDeviceID readDeviceID(final InputStream stream, final int segmentCount)
      throws IOException {
    if (segmentCount < 0) {
      throw new IOException(
          String.format(
              StorageEngineMessages.INVALID_MODIFICATION_ENTRY_COUNT_ARG_IS_NEGATIVE_817142F9,
              segmentCount));
    }
    if (segmentCount == 0) {
      return IDeviceID.Factory.DEFAULT_FACTORY.create(new String[] {""});
    }
    final List<String> segments = new ArrayList<>(Math.min(segmentCount, MAX_INITIAL_CAPACITY));
    for (int i = 0; i < segmentCount; i++) {
      segments.add(readString(stream));
    }
    return IDeviceID.Factory.DEFAULT_FACTORY.create(segments.toArray(new String[0]));
  }

  static IDeviceID readDeviceID(ByteBuffer buffer) {
    if (!buffer.hasRemaining()) {
      throw new IllegalArgumentException(
          StorageEngineMessages.UNEXPECTED_END_OF_MODIFICATION_ENTRY_48401408);
    }
    final int segmentCount = ReadWriteForEncodingUtils.readUnsignedVarInt(buffer);
    if (segmentCount < 0) {
      throw new IllegalArgumentException(
          String.format(
              StorageEngineMessages.INVALID_MODIFICATION_ENTRY_COUNT_ARG_IS_NEGATIVE_817142F9,
              segmentCount));
    }
    if (segmentCount == 0) {
      return IDeviceID.Factory.DEFAULT_FACTORY.create(new String[] {""});
    }
    final List<String> segments = new ArrayList<>(Math.min(segmentCount, MAX_INITIAL_CAPACITY));
    for (int i = 0; i < segmentCount; i++) {
      segments.add(readString(buffer));
    }
    return IDeviceID.Factory.DEFAULT_FACTORY.create(segments.toArray(new String[0]));
  }

  private static int readVarInt(InputStream stream) throws IOException {
    int value = 0;
    int shift = 0;
    while (true) {
      final int b = stream.read();
      if (b < 0) {
        throw new EOFException(StorageEngineMessages.UNEXPECTED_END_OF_MODIFICATION_ENTRY_48401408);
      }
      value |= (b & 0x7F) << shift;
      if ((b & 0x80) == 0) {
        break;
      }
      shift += 7;
      if (shift > 28) {
        throw new IOException(StorageEngineMessages.INVALID_MODIFICATION_ENTRY_VARINT_1C0920AD);
      }
    }
    int result = value >>> 1;
    if ((value & 1) != 0) {
      result = ~result;
    }
    return result;
  }

  private static int readUnsignedVarInt(InputStream stream) throws IOException {
    int value = 0;
    int shift = 0;
    while (true) {
      final int b = stream.read();
      if (b < 0) {
        throw new EOFException(StorageEngineMessages.UNEXPECTED_END_OF_MODIFICATION_ENTRY_48401408);
      }
      value |= (b & 0x7F) << shift;
      if ((b & 0x80) == 0) {
        return value;
      }
      shift += 7;
      if (shift > 28) {
        throw new IOException(StorageEngineMessages.INVALID_MODIFICATION_ENTRY_VARINT_1C0920AD);
      }
    }
  }

  public static ModEntry createFrom(InputStream stream) throws IOException {
    ModType modType = ModType.deserialize(stream);
    ModEntry entry = modType.newEntry();
    entry.deserialize(stream);
    return entry;
  }

  public static ModEntry createFrom(ByteBuffer buffer) {
    ModType modType = ModType.deserialize(buffer);
    ModEntry entry = modType.newEntry();
    entry.deserialize(buffer);
    return entry;
  }

  public enum ModType {
    TABLE_DELETION((byte) 0x00),
    TREE_DELETION((byte) 0x01);

    private final byte typeNum;

    ModType(byte typeNum) {
      this.typeNum = typeNum;
    }

    public byte getTypeNum() {
      return typeNum;
    }

    public long getSerializedSize() {
      return Byte.BYTES;
    }

    public ModEntry newEntry() {
      ModEntry entry;
      switch (this) {
        case TREE_DELETION:
          entry = new TreeDeletionEntry();
          break;
        case TABLE_DELETION:
          entry = new TableDeletionEntry();
          break;
        default:
          throw new IllegalArgumentException(StorageEngineMessages.UNSUPPORTED_MOD_TYPE + this);
      }
      return entry;
    }

    public static ModType deserialize(ByteBuffer buffer) {
      byte typeNum = buffer.get();
      switch (typeNum) {
        case 0x00:
          return TABLE_DELETION;
        case 0x01:
          return TREE_DELETION;
        default:
          throw new IllegalArgumentException(StorageEngineMessages.UNKNOWN_MOD_TYPE + typeNum);
      }
    }

    public static ModType deserialize(InputStream stream) throws IOException {
      // The ModIterator needs to use this EOFException to determine whether it has finished
      // reading. And we should not use InputStream.available() to make this judgments outside,
      // because calling it frequently will have a certain overhead.
      int typeNum = stream.read();
      if (typeNum == -1) {
        throw new EOFException();
      }
      switch (typeNum) {
        case 0x00:
          return TABLE_DELETION;
        case 0x01:
          return TREE_DELETION;
        default:
          throw new IllegalArgumentException(StorageEngineMessages.UNKNOWN_MOD_TYPE + typeNum);
      }
    }
  }

  public TimeRange getTimeRange() {
    return timeRange;
  }

  public ModType getType() {
    return modType;
  }
}
