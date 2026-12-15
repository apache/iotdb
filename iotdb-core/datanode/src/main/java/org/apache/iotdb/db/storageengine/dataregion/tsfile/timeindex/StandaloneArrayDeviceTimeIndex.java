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

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * {@link ArrayDeviceTimeIndex} variant for single-node standalone deployments (with IoTDB Edge,
 * running ConfigNode and DataNode in one JVM, being a special form of standalone deployment).
 *
 * <p>{@link StandaloneDeviceIdCanonicalizer} deduplicates segment {@link String}s and {@link
 * IDeviceID} instances across resident time indexes and charges each canonical entry's heap
 * footprint (including weak-interner table overhead) once to {@code TsFileResourceManager}'s {@code
 * TimeIndex} memory budget until the entry is garbage-collected and expunged. Per-file time-index
 * calculation therefore excludes {@link IDeviceID} bytes so shared devices are not charged multiple
 * times across TsFiles, while preserving identical {@code .resource} serialization format ({@link
 * #ARRAY_DEVICE_TIME_INDEX_TYPE}).
 */
public class StandaloneArrayDeviceTimeIndex extends ArrayDeviceTimeIndex {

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

  @Override
  protected IDeviceID normalizeDeviceId(IDeviceID deviceId) {
    return StandaloneDeviceIdCanonicalizer.getInstance().canonicalize(deviceId);
  }

  @Override
  protected long calculateDeviceIdRamBytes() {
    return 0L;
  }
}
