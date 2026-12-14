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

import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.storageengine.rescon.memory.TsFileResourceManager;

import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.StringArrayDeviceID;
import org.apache.tsfile.utils.RamUsageEstimator;

import java.lang.ref.Reference;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.ToLongFunction;

/**
 * Weak-reference canonicalizer for {@link IDeviceID} instances and their {@link String} segments in
 * single-node standalone deployments (with IoTDB Edge, running ConfigNode and DataNode in one JVM,
 * being a special form of standalone deployment).
 *
 * <p>Deduplicates both individual segment strings across devices and complete {@link IDeviceID}
 * keys across resident {@code TsFileResource} time indexes. Each live canonical segment and {@link
 * IDeviceID} entry (including its {@link WeakReference} and hash-table node overhead) is charged
 * once to {@link TsFileResourceManager}'s {@code TimeIndex} memory budget and released when the
 * entry is garbage-collected and expunged.
 */
public final class StandaloneDeviceIdCanonicalizer {

  private static final long STRING_ARRAY_DEVICE_ID_SHELL_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(StringArrayDeviceID.class);

  static final long INTERNER_ENTRY_OVERHEAD =
      RamUsageEstimator.shallowSizeOfInstance(WeakEntry.class)
          + RamUsageEstimator.SHALLOW_SIZE_OF_CONCURRENT_HASHMAP_ENTRY
          + 2L * RamUsageEstimator.NUM_BYTES_OBJECT_REF;

  private final AtomicLong retainedBytes = new AtomicLong();
  private final WeakInterner<String> segmentInterner =
      new WeakInterner<>(retainedBytes, StandaloneDeviceIdCanonicalizer::estimateSegmentEntryBytes);
  private final WeakInterner<IDeviceID> deviceIdInterner =
      new WeakInterner<>(
          retainedBytes, StandaloneDeviceIdCanonicalizer::estimateDeviceIdEntryBytes);

  private StandaloneDeviceIdCanonicalizer() {
    // singleton
  }

  public static StandaloneDeviceIdCanonicalizer getInstance() {
    return InstanceHolder.INSTANCE;
  }

  public IDeviceID canonicalize(IDeviceID deviceId) {
    if (deviceId == null) {
      return null;
    }
    long drained = drainStaleEntries();
    IDeviceID existing = deviceIdInterner.getIfPresent(deviceId);
    if (existing != null) {
      if (drained != 0L) {
        TsFileResourceManager.getInstance().syncCanonicalDeviceIdMemory();
      }
      return existing;
    }
    long beforeBytes = retainedBytes.get();
    IDeviceID normalized = normalizeSegments(deviceId);
    IDeviceID canonical = deviceIdInterner.intern(normalized);
    if (drained != 0L || retainedBytes.get() != beforeBytes) {
      TsFileResourceManager.getInstance().syncCanonicalDeviceIdMemory();
    }
    return canonical;
  }

  private IDeviceID normalizeSegments(IDeviceID deviceId) {
    if (!(deviceId instanceof StringArrayDeviceID stringArrayDeviceId)) {
      return deviceId;
    }
    String[] segments = stringArrayDeviceId.getSegments();
    String[] canonicalSegments = null;
    for (int i = 0; i < segments.length; i++) {
      String segment = segments[i];
      if (segment == null) {
        continue;
      }
      String canonicalSegment = segmentInterner.intern(segment);
      if (canonicalSegments != null) {
        canonicalSegments[i] = canonicalSegment;
      } else if (!isSameReference(canonicalSegment, segment)) {
        canonicalSegments = new String[segments.length];
        System.arraycopy(segments, 0, canonicalSegments, 0, i);
        canonicalSegments[i] = canonicalSegment;
      }
    }
    return canonicalSegments == null ? deviceId : new StringArrayDeviceID(canonicalSegments);
  }

  private static boolean isSameReference(Object first, Object second) {
    return first == second;
  }

  static long estimateSegmentEntryBytes(String segment) {
    return INTERNER_ENTRY_OVERHEAD + RamUsageEstimator.sizeOf(segment);
  }

  static long estimateDeviceIdEntryBytes(IDeviceID deviceId) {
    if (deviceId instanceof StringArrayDeviceID stringArrayDeviceId) {
      return INTERNER_ENTRY_OVERHEAD
          + STRING_ARRAY_DEVICE_ID_SHELL_SIZE
          + RamUsageEstimator.shallowSizeOf(stringArrayDeviceId.getSegments());
    }
    return INTERNER_ENTRY_OVERHEAD + deviceId.ramBytesUsed();
  }

  public long drainStaleEntries() {
    return deviceIdInterner.expungeStaleEntries() + segmentInterner.expungeStaleEntries();
  }

  public void expungeStaleEntries() {
    if (drainStaleEntries() != 0L) {
      TsFileResourceManager.getInstance().syncCanonicalDeviceIdMemory();
    }
  }

  public long getRetainedBytes() {
    return retainedBytes.get();
  }

  @TestOnly
  public int getCachedDeviceCount() {
    expungeStaleEntries();
    return deviceIdInterner.size();
  }

  @TestOnly
  public int getCachedSegmentCount() {
    expungeStaleEntries();
    return segmentInterner.size();
  }

  @TestOnly
  public void clear() {
    long released = deviceIdInterner.clear() + segmentInterner.clear();
    if (released != 0L) {
      TsFileResourceManager.getInstance().syncCanonicalDeviceIdMemory();
    }
  }

  private static final class InstanceHolder {
    private static final StandaloneDeviceIdCanonicalizer INSTANCE =
        new StandaloneDeviceIdCanonicalizer();

    private InstanceHolder() {
      // holder
    }
  }

  static final class WeakInterner<T> {
    private final ConcurrentHashMap<Object, WeakEntry<T>> map = new ConcurrentHashMap<>();
    private final ReferenceQueue<T> queue = new ReferenceQueue<>();
    private final AtomicLong retainedBytes;
    private final ToLongFunction<T> entrySizeEstimator;

    WeakInterner(AtomicLong retainedBytes, ToLongFunction<T> entrySizeEstimator) {
      this.retainedBytes = retainedBytes;
      this.entrySizeEstimator = entrySizeEstimator;
    }

    T getIfPresent(T sample) {
      WeakEntry<T> entry = map.get(new LookupKey<>(sample));
      return entry == null ? null : entry.get();
    }

    T intern(T sample) {
      T existing = getIfPresent(sample);
      if (existing != null) {
        return existing;
      }
      expungeStaleEntries();
      long entryBytes = entrySizeEstimator.applyAsLong(sample);
      WeakEntry<T> candidate = new WeakEntry<>(sample, sample.hashCode(), entryBytes, queue);
      WeakEntry<T> prev = map.putIfAbsent(candidate, candidate);
      if (prev == null) {
        retainedBytes.addAndGet(entryBytes);
        return sample;
      }
      T target = prev.get();
      return target != null ? target : sample;
    }

    long expungeStaleEntries() {
      long released = 0L;
      Reference<? extends T> ref;
      while ((ref = queue.poll()) != null) {
        if (ref instanceof WeakEntry<?> entry && map.remove(entry, entry)) {
          released += entry.chargedBytes;
        }
      }
      if (released != 0L) {
        retainedBytes.addAndGet(-released);
      }
      return released;
    }

    int size() {
      return map.size();
    }

    long clear() {
      long released = 0L;
      for (WeakEntry<T> entry : map.values()) {
        if (map.remove(entry, entry)) {
          released += entry.chargedBytes;
        }
      }
      while (queue.poll() != null) {
        // drain reference queue
      }
      if (released != 0L) {
        retainedBytes.addAndGet(-released);
      }
      return released;
    }
  }

  private static final class LookupKey<T> {
    private final T value;
    private final int hash;

    LookupKey(T value) {
      this.value = value;
      this.hash = value.hashCode();
    }

    @Override
    public int hashCode() {
      return hash;
    }

    @Override
    public boolean equals(Object obj) {
      if (obj instanceof WeakEntry<?> other) {
        return this.hash == other.hash && value.equals(other.get());
      }
      return false;
    }
  }

  static final class WeakEntry<T> extends WeakReference<T> {
    private final int hash;
    private final long chargedBytes;

    WeakEntry(T referent, int hash, long chargedBytes, ReferenceQueue<T> queue) {
      super(referent, queue);
      this.hash = hash;
      this.chargedBytes = chargedBytes;
    }

    @Override
    public int hashCode() {
      return hash;
    }

    @Override
    public boolean equals(Object obj) {
      if (this == obj) {
        return true;
      }
      T referent = get();
      if (referent != null && obj instanceof WeakEntry<?> other) {
        return this.hash == other.hash && referent.equals(other.get());
      }
      return false;
    }
  }
}
