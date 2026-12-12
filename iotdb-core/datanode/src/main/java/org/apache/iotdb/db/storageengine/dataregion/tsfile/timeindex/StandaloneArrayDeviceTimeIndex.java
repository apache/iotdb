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

package org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex;

import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.IDeviceID.Deserializer;
import org.apache.tsfile.utils.RamUsageEstimator;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * {@link ArrayDeviceTimeIndex} variant for single-node standalone deployments (with IoTDB Edge,
 * running ConfigNode and DataNode in one JVM, being a special form of standalone deployment).
 *
 * <p>In a standalone deployment with an in-memory SchemaRegion, device segment strings are already
 * resident in memory, and {@link StandaloneDeviceIdCanonicalizer} shares canonical {@link
 * IDeviceID} instances across all {@code TsFileResource} time indexes. Per-file time-index memory
 * estimation therefore excludes shared {@link IDeviceID} and {@link String} payload bytes while
 * preserving identical {@code .resource} serialization format ({@link
 * #ARRAY_DEVICE_TIME_INDEX_TYPE}).
 */
public class StandaloneArrayDeviceTimeIndex extends ArrayDeviceTimeIndex {

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(StandaloneArrayDeviceTimeIndex.class);
  private static final long INTEGER_SIZE = RamUsageEstimator.shallowSizeOfInstance(Integer.class);
  private static final long MAP_NODE_SIZE =
      RamUsageEstimator.alignObjectSize(
          RamUsageEstimator.NUM_BYTES_OBJECT_HEADER
              + Integer.BYTES
              + 3L * RamUsageEstimator.NUM_BYTES_OBJECT_REF);

  public StandaloneArrayDeviceTimeIndex() {
    super();
  }

  public StandaloneArrayDeviceTimeIndex(
      Map<IDeviceID, Integer> deviceToIndex, long[] startTimes, long[] endTimes) {
    super(canonicalizeMap(deviceToIndex), startTimes, endTimes);
  }

  private static Map<IDeviceID, Integer> canonicalizeMap(Map<IDeviceID, Integer> source) {
    if (source == null) {
      return new ConcurrentHashMap<>();
    }
    StandaloneDeviceIdCanonicalizer canonicalizer = StandaloneDeviceIdCanonicalizer.getInstance();
    Map<IDeviceID, Integer> target =
        source instanceof ConcurrentHashMap
            ? new ConcurrentHashMap<>(source.size())
            : new HashMap<>(source.size());
    for (Map.Entry<IDeviceID, Integer> entry : source.entrySet()) {
      target.put(canonicalizer.canonicalize(entry.getKey()), entry.getValue());
    }
    return target;
  }

  private IDeviceID resolveForWrite(IDeviceID deviceId) {
    if (deviceId == null || deviceToIndex.containsKey(deviceId)) {
      return deviceId;
    }
    return StandaloneDeviceIdCanonicalizer.getInstance().canonicalize(deviceId);
  }

  @Override
  public void updateStartTime(IDeviceID deviceId, long time) {
    super.updateStartTime(resolveForWrite(deviceId), time);
  }

  @Override
  public void updateEndTime(IDeviceID deviceId, long time) {
    super.updateEndTime(resolveForWrite(deviceId), time);
  }

  @Override
  public void putStartTime(IDeviceID deviceId, long time) {
    super.putStartTime(resolveForWrite(deviceId), time);
  }

  @Override
  public void putEndTime(IDeviceID deviceId, long time) {
    super.putEndTime(resolveForWrite(deviceId), time);
  }

  @Override
  public StandaloneArrayDeviceTimeIndex deserialize(
      InputStream inputStream, Deserializer deserializer) throws IOException {
    super.deserialize(
        inputStream, StandaloneDeviceIdCanonicalizer.getInstance().wrapDeserializer(deserializer));
    return this;
  }

  @Override
  public StandaloneArrayDeviceTimeIndex deserialize(ByteBuffer buffer) {
    int deviceNum = buffer.getInt();
    startTimes = new long[deviceNum];
    endTimes = new long[deviceNum];

    for (int i = 0; i < deviceNum; i++) {
      startTimes[i] = buffer.getLong();
      endTimes[i] = buffer.getLong();
      minStartTime = Math.min(minStartTime, startTimes[i]);
      maxEndTime = Math.max(maxEndTime, endTimes[i]);
    }

    StandaloneDeviceIdCanonicalizer canonicalizer = StandaloneDeviceIdCanonicalizer.getInstance();
    for (int i = 0; i < deviceNum; i++) {
      IDeviceID deviceID =
          canonicalizer.canonicalize(Deserializer.DEFAULT_DESERIALIZER.deserializeFrom(buffer));
      int index = buffer.getInt();
      deviceToIndex.put(deviceID, index);
    }
    return this;
  }

  @Override
  public long calculateRamSize() {
    int count = deviceToIndex.size();
    boolean concurrent = deviceToIndex instanceof ConcurrentHashMap;
    long requiredSlots = (4L * count - (concurrent ? 0 : 1)) / 3;
    long buckets =
        count == 0 ? 0 : Math.min(1L << 30, Math.max(16L, Long.highestOneBit(requiredSlots) << 1));
    long tableSize = buckets == 0 ? 0 : RamUsageEstimator.sizeOfObjectArray((int) buckets);
    return INSTANCE_SIZE
        + (concurrent
            ? RamUsageEstimator.SHALLOW_SIZE_OF_CONCURRENT_HASHMAP
            : RamUsageEstimator.SHALLOW_SIZE_OF_HASHMAP)
        + tableSize
        + count * MAP_NODE_SIZE
        // Indices are contiguous from zero. Integer.valueOf shares at least the first 128.
        + Math.max(0, count - 128) * INTEGER_SIZE
        + RamUsageEstimator.sizeOf(startTimes)
        + RamUsageEstimator.sizeOf(endTimes);
  }
}
