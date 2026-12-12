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

import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.StringArrayDeviceID;

import java.io.IOException;
import java.io.InputStream;
import java.lang.ref.Reference;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Weak-reference canonicalizer for {@link IDeviceID} instances and their {@link String} segments in
 * single-node standalone deployments (with IoTDB Edge, running ConfigNode and DataNode in one JVM,
 * being a special form of standalone deployment).
 *
 * <p>Deduplicates both individual segment strings across devices and complete {@link IDeviceID}
 * keys across {@code TsFileResource} time indexes, while allowing garbage collection once a deleted
 * device is no longer referenced by any schema region or active {@code TsFileResource}.
 */
public final class StandaloneDeviceIdCanonicalizer {

  private final WeakInterner<String> segmentInterner = new WeakInterner<>();
  private final WeakInterner<IDeviceID> deviceIdInterner = new WeakInterner<>();

  private StandaloneDeviceIdCanonicalizer() {}

  public static StandaloneDeviceIdCanonicalizer getInstance() {
    return InstanceHolder.INSTANCE;
  }

  public IDeviceID canonicalize(IDeviceID deviceId) {
    if (deviceId == null) {
      return null;
    }
    IDeviceID existing = deviceIdInterner.getIfPresent(deviceId);
    if (existing != null) {
      return existing;
    }
    IDeviceID normalized = deviceId;
    if (deviceId instanceof StringArrayDeviceID stringArrayDeviceId) {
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
        } else if (canonicalSegment != segment) {
          canonicalSegments = new String[segments.length];
          System.arraycopy(segments, 0, canonicalSegments, 0, i);
          canonicalSegments[i] = canonicalSegment;
        }
      }
      if (canonicalSegments != null) {
        normalized = new StringArrayDeviceID(canonicalSegments);
      }
    }
    return deviceIdInterner.intern(normalized);
  }

  public IDeviceID.Deserializer wrapDeserializer(IDeviceID.Deserializer delegate) {
    IDeviceID.Deserializer actual =
        delegate == null ? IDeviceID.Deserializer.DEFAULT_DESERIALIZER : delegate;
    return new IDeviceID.Deserializer() {
      @Override
      public IDeviceID deserializeFrom(ByteBuffer byteBuffer) {
        return canonicalize(actual.deserializeFrom(byteBuffer));
      }

      @Override
      public IDeviceID deserializeFrom(InputStream inputStream) throws IOException {
        return canonicalize(actual.deserializeFrom(inputStream));
      }
    };
  }

  @TestOnly
  public void expungeStaleEntries() {
    deviceIdInterner.expungeStaleEntries();
    segmentInterner.expungeStaleEntries();
  }

  @TestOnly
  public int getCachedDeviceCount() {
    deviceIdInterner.expungeStaleEntries();
    return deviceIdInterner.size();
  }

  @TestOnly
  public int getCachedSegmentCount() {
    segmentInterner.expungeStaleEntries();
    return segmentInterner.size();
  }

  @TestOnly
  public void clear() {
    deviceIdInterner.clear();
    segmentInterner.clear();
  }

  private static final class InstanceHolder {
    private static final StandaloneDeviceIdCanonicalizer INSTANCE =
        new StandaloneDeviceIdCanonicalizer();

    private InstanceHolder() {}
  }

  static final class WeakInterner<T> {
    private final ConcurrentHashMap<Object, WeakEntry<T>> map = new ConcurrentHashMap<>();
    private final ReferenceQueue<T> queue = new ReferenceQueue<>();
    private final ThreadLocal<LookupKey<T>> lookupKeyHolder =
        ThreadLocal.withInitial(LookupKey::new);

    T getIfPresent(T sample) {
      LookupKey<T> lookup = lookupKeyHolder.get();
      lookup.set(sample);
      try {
        WeakEntry<T> entry = map.get(lookup);
        return entry == null ? null : entry.get();
      } finally {
        lookup.clear();
      }
    }

    T intern(T sample) {
      if (sample == null) {
        return null;
      }
      T existing = getIfPresent(sample);
      if (existing != null) {
        return existing;
      }
      expungeStaleEntries();
      WeakEntry<T> candidate = new WeakEntry<>(sample, sample.hashCode(), queue);
      while (true) {
        WeakEntry<T> prev = map.putIfAbsent(candidate, candidate);
        if (prev == null) {
          return sample;
        }
        T target = prev.get();
        if (target != null) {
          return target;
        }
        map.remove(prev, prev);
      }
    }

    void expungeStaleEntries() {
      Reference<? extends T> ref;
      while ((ref = queue.poll()) != null) {
        map.remove(ref, ref);
      }
    }

    int size() {
      return map.size();
    }

    void clear() {
      map.clear();
      while (queue.poll() != null) {
        // drain reference queue
      }
    }
  }

  private static final class LookupKey<T> {
    private T value;
    private int hash;

    void set(T sample) {
      this.value = sample;
      this.hash = sample.hashCode();
    }

    void clear() {
      this.value = null;
      this.hash = 0;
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
      if (value == null) {
        return false;
      }
      if (obj instanceof WeakEntry<?> other) {
        return this.hash == other.hash && value.equals(other.get());
      }
      if (obj instanceof LookupKey<?> other) {
        return this.hash == other.hash && value.equals(other.value);
      }
      return false;
    }
  }

  private static final class WeakEntry<T> extends WeakReference<T> {
    private final int hash;

    WeakEntry(T referent, int hash, ReferenceQueue<T> queue) {
      super(referent, queue);
      this.hash = hash;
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
      if (referent == null) {
        return false;
      }
      if (obj instanceof WeakEntry<?> other) {
        return this.hash == other.hash && referent.equals(other.get());
      }
      if (obj instanceof LookupKey<?> other) {
        return this.hash == other.hash && referent.equals(other.value);
      }
      return false;
    }
  }
}
