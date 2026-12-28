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

package org.apache.iotdb.rpc.subscription.payload.poll;

import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

public class RegionProgress {

  public static final long UNKNOWN_SEEK_EPOCH = -1L;

  private static final int SEEK_EPOCH_EXTENSION_MAGIC = 0x52475045;

  private final Map<WriterId, WriterProgress> writerPositions;

  // Only ACK and poll envelopes carry this metadata. The position itself, including equality
  // and its nested representation in a user-supplied seek, remains writer-based.
  private final transient long seekEpoch;

  public RegionProgress(final Map<WriterId, WriterProgress> writerPositions) {
    this.seekEpoch = UNKNOWN_SEEK_EPOCH;
    this.writerPositions =
        writerPositions == null
            ? Collections.emptyMap()
            : Collections.unmodifiableMap(new LinkedHashMap<>(writerPositions));
  }

  private RegionProgress(final RegionProgress progress, final long seekEpoch) {
    this.writerPositions = progress.writerPositions;
    this.seekEpoch = seekEpoch;
  }

  public RegionProgress withSeekEpoch(final long seekEpoch) {
    return new RegionProgress(this, seekEpoch);
  }

  public long getSeekEpoch() {
    return seekEpoch;
  }

  public Map<WriterId, WriterProgress> getWriterPositions() {
    return writerPositions;
  }

  public void serialize(final DataOutputStream stream) throws IOException {
    serialize(stream, true);
  }

  void serializeWithoutSeekEpoch(final DataOutputStream stream) throws IOException {
    serialize(stream, false);
  }

  private void serialize(final DataOutputStream stream, final boolean writeSeekEpoch)
      throws IOException {
    ReadWriteIOUtils.write(writerPositions.size(), stream);
    for (final Map.Entry<WriterId, WriterProgress> entry : writerPositions.entrySet()) {
      entry.getKey().serialize(stream);
      entry.getValue().serialize(stream);
    }
    // Keep the epoch suffix optional so readers can continue to consume checkpoints written by
    // older clients and DataNodes.
    if (writeSeekEpoch && seekEpoch != UNKNOWN_SEEK_EPOCH) {
      ReadWriteIOUtils.write(SEEK_EPOCH_EXTENSION_MAGIC, stream);
      ReadWriteIOUtils.write(seekEpoch, stream);
    }
  }

  public static RegionProgress deserialize(final ByteBuffer buffer) {
    return deserialize(buffer, true);
  }

  static RegionProgress deserializeWithoutSeekEpoch(final ByteBuffer buffer) {
    return deserialize(buffer, false);
  }

  private static RegionProgress deserialize(final ByteBuffer buffer, final boolean readSeekEpoch) {
    final int size = ReadWriteIOUtils.readInt(buffer);
    final Map<WriterId, WriterProgress> writerPositions = new LinkedHashMap<>(size);
    for (int i = 0; i < size; i++) {
      writerPositions.put(WriterId.deserialize(buffer), WriterProgress.deserialize(buffer));
    }
    if (readSeekEpoch
        && buffer.remaining() >= Integer.BYTES + Long.BYTES
        && buffer.getInt(buffer.position()) == SEEK_EPOCH_EXTENSION_MAGIC) {
      ReadWriteIOUtils.readInt(buffer);
      return new RegionProgress(writerPositions).withSeekEpoch(ReadWriteIOUtils.readLong(buffer));
    }
    return new RegionProgress(writerPositions);
  }

  public static long normalizeSeekEpoch(final long seekEpoch) {
    return seekEpoch == UNKNOWN_SEEK_EPOCH ? 0L : seekEpoch;
  }

  @Override
  public boolean equals(final Object obj) {
    if (this == obj) {
      return true;
    }
    if (!(obj instanceof RegionProgress)) {
      return false;
    }
    final RegionProgress that = (RegionProgress) obj;
    return Objects.equals(writerPositions, that.writerPositions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(writerPositions);
  }

  @Override
  public String toString() {
    return "RegionProgress{" + "writerPositions=" + writerPositions + '}';
  }
}
