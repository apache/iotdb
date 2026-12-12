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

import org.apache.iotdb.commons.conf.StandaloneMode;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.rescon.memory.TsFileResourceManager;

import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.StringArrayDeviceID;
import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.OutputStream;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class StandaloneArrayDeviceTimeIndexTest {

  @Rule public TemporaryFolder tempFolder = new TemporaryFolder();

  @Before
  public void setUp() {
    StandaloneDeviceIdCanonicalizer.getInstance().clear();
    TsFileResourceManager.getInstance().clear();
  }

  @After
  public void tearDown() {
    StandaloneMode.setEnabledForTest(false);
    StandaloneDeviceIdCanonicalizer.getInstance().clear();
    TsFileResourceManager.getInstance().clear();
  }

  @Test
  public void testCanonicalizesDeviceIdsAndSharedSegmentsAcrossTsFilesAndDeserialization()
      throws Exception {
    StandaloneMode.enable();
    assertTrue(StandaloneMode.isEnabled());

    StandaloneDeviceIdCanonicalizer canonicalizer = StandaloneDeviceIdCanonicalizer.getInstance();
    assertNull(canonicalizer.canonicalize(null));

    // Custom non-StringArrayDeviceID implementations are also deduplicated by value equality.
    IDeviceID custom1 = new CustomDeviceId("custom_a");
    IDeviceID custom2 = new CustomDeviceId("custom_a");
    assertSame(canonicalizer.canonicalize(custom1), canonicalizer.canonicalize(custom2));

    String prefix1 = new String("root.factory_alpha.line_01");
    String prefix2 = new String("root.factory_alpha.line_01");
    String tagA1 = new String("region_north");
    String tagA2 = new String("region_north");
    String dev1A = new String("sensor_unit_001");
    String dev1B = new String("sensor_unit_001");
    String dev2 = new String("sensor_unit_002");
    assertNotSame(prefix1, prefix2);
    assertNotSame(tagA1, tagA2);
    assertNotSame(dev1A, dev1B);

    IDeviceID firstFileD1 = new StringArrayDeviceID(new String[] {prefix1, null, tagA1, dev1A});
    // Share prefix1 reference directly on first segment, but pass fresh tagA2 on later segment so
    // System.arraycopy(..., 0, i) with i > 0 is also exercised.
    IDeviceID firstFileD2 = new StringArrayDeviceID(new String[] {prefix1, null, tagA2, dev2});
    IDeviceID secondFileD1 = new StringArrayDeviceID(new String[] {prefix2, null, tagA2, dev1B});

    ITimeIndex index1 = TimeIndexLevel.ARRAY_DEVICE_TIME_INDEX.getTimeIndex();
    ITimeIndex index2 = TimeIndexLevel.ARRAY_DEVICE_TIME_INDEX.getTimeIndex();
    assertTrue(index1 instanceof StandaloneArrayDeviceTimeIndex);
    assertTrue(index2 instanceof StandaloneArrayDeviceTimeIndex);

    index1.updateStartTime(firstFileD1, 10L);
    index1.updateEndTime(firstFileD1, 20L);
    index1.updateStartTime(firstFileD2, 15L);
    index1.updateEndTime(firstFileD2, 25L);

    index2.putStartTime(secondFileD1, 30L);
    index2.putEndTime(secondFileD1, 40L);

    IDeviceID storedInIndex1D1 =
        ((ArrayDeviceTimeIndex) index1)
            .getDevices().stream().filter(firstFileD1::equals).findFirst().orElseThrow();
    IDeviceID storedInIndex1D2 =
        ((ArrayDeviceTimeIndex) index1)
            .getDevices().stream().filter(firstFileD2::equals).findFirst().orElseThrow();
    IDeviceID storedInIndex2D1 = ((ArrayDeviceTimeIndex) index2).getDevices().iterator().next();

    // Exact same canonical IDeviceID instance across different TsFile time indexes.
    assertSame(storedInIndex1D1, storedInIndex2D1);
    // Shared prefix/tag String segments across distinct devices are physically the same String.
    assertSame(storedInIndex1D1.segment(0), storedInIndex1D2.segment(0));
    assertNull(storedInIndex1D1.segment(1));
    assertSame(storedInIndex1D1.segment(2), storedInIndex1D2.segment(2));

    // Round-trip via .resource stream serialization preserves binary format and canonicalizes on
    // read.
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    index1.serialize(out);
    byte[] serialized = out.toByteArray();
    assertEquals(ITimeIndex.ARRAY_DEVICE_TIME_INDEX_TYPE, serialized[0]);

    ITimeIndex deserializedFromStream =
        ITimeIndex.createTimeIndex(
            new ByteArrayInputStream(serialized), IDeviceID.Deserializer.DEFAULT_DESERIALIZER);
    assertTrue(deserializedFromStream instanceof StandaloneArrayDeviceTimeIndex);
    IDeviceID streamD1 =
        ((ArrayDeviceTimeIndex) deserializedFromStream)
            .getDevices().stream().filter(firstFileD1::equals).findFirst().orElseThrow();
    assertSame(storedInIndex1D1, streamD1);
    assertEquals(10L, deserializedFromStream.getStartTime(firstFileD1).orElseThrow().longValue());
    assertEquals(20L, deserializedFromStream.getEndTime(firstFileD1).orElseThrow().longValue());

    // Standard mode can also deserialize a .resource file written by
    // StandaloneArrayDeviceTimeIndex.
    StandaloneMode.setEnabledForTest(false);
    ITimeIndex standardDeserialized =
        ITimeIndex.createTimeIndex(
            new ByteArrayInputStream(serialized), IDeviceID.Deserializer.DEFAULT_DESERIALIZER);
    assertEquals(ArrayDeviceTimeIndex.class, standardDeserialized.getClass());
    assertEquals(10L, standardDeserialized.getStartTime(firstFileD1).orElseThrow().longValue());
    assertEquals(25L, standardDeserialized.getEndTime(firstFileD2).orElseThrow().longValue());

    // ByteBuffer deserialization also canonicalizes IDeviceID instances.
    StandaloneMode.setEnabledForTest(true);
    ByteBuffer buffer = ByteBuffer.wrap(serialized, 1, serialized.length - 1);
    ArrayDeviceTimeIndex deserializedFromBuffer =
        new StandaloneArrayDeviceTimeIndex().deserialize(buffer);
    IDeviceID bufferD1 =
        deserializedFromBuffer.getDevices().stream()
            .filter(firstFileD1::equals)
            .findFirst()
            .orElseThrow();
    assertSame(storedInIndex1D1, bufferD1);

    // Map constructors (HashMap, ConcurrentHashMap, null) and TimeIndexLevel factory methods.
    Map<IDeviceID, Integer> rawMap = new HashMap<>();
    rawMap.put(
        new StringArrayDeviceID(
            new String[] {
              new String("root.factory_alpha.line_01"),
              null,
              new String("region_north"),
              new String("sensor_unit_001")
            }),
        0);
    ArrayDeviceTimeIndex fromLevelStandalone =
        TimeIndexLevel.createArrayDeviceTimeIndex(rawMap, new long[] {1L}, new long[] {2L});
    assertTrue(fromLevelStandalone instanceof StandaloneArrayDeviceTimeIndex);
    assertSame(storedInIndex1D1, fromLevelStandalone.getDevices().iterator().next());

    StandaloneMode.setEnabledForTest(false);
    ArrayDeviceTimeIndex fromLevelStandard =
        TimeIndexLevel.createArrayDeviceTimeIndex(rawMap, new long[] {1L}, new long[] {2L});
    assertEquals(ArrayDeviceTimeIndex.class, fromLevelStandard.getClass());

    StandaloneMode.setEnabledForTest(true);
    Map<IDeviceID, Integer> concurrentRaw = new ConcurrentHashMap<>(rawMap);
    StandaloneArrayDeviceTimeIndex fromConcurrent =
        new StandaloneArrayDeviceTimeIndex(concurrentRaw, new long[] {1L}, new long[] {2L});
    assertSame(storedInIndex1D1, fromConcurrent.getDevices().iterator().next());

    StandaloneArrayDeviceTimeIndex fromNullMap =
        new StandaloneArrayDeviceTimeIndex(null, new long[0], new long[0]);
    assertTrue(fromNullMap.getDevices().isEmpty());
  }

  @Test
  public void testRamCalculationExcludesDeviceIdStringPayloadAndIntegratesWithResourceManager()
      throws Exception {
    ArrayDeviceTimeIndex standardShort = new ArrayDeviceTimeIndex();
    StandaloneArrayDeviceTimeIndex standaloneShort = new StandaloneArrayDeviceTimeIndex();
    StandaloneArrayDeviceTimeIndex standaloneLong = new StandaloneArrayDeviceTimeIndex();

    long expectedDeviceIdBytes = 0L;
    for (int i = 0; i < 20; i++) {
      IDeviceID shortDev = new StringArrayDeviceID("root.sg.d" + i);
      IDeviceID longDev =
          new StringArrayDeviceID(
              "root.very_long_database_name_for_standalone_edge_node.area_"
                  + i
                  + ".building_section_alpha.device_identifier_"
                  + i);
      standardShort.updateStartTime(shortDev, i);
      standardShort.updateEndTime(shortDev, i + 100L);
      expectedDeviceIdBytes += shortDev.ramBytesUsed();

      standaloneShort.updateStartTime(shortDev, i);
      standaloneShort.updateEndTime(shortDev, i + 100L);

      standaloneLong.updateStartTime(longDev, i);
      standaloneLong.updateEndTime(longDev, i + 100L);
    }
    standardShort.close();
    standaloneShort.close();
    standaloneLong.close();

    // Standalone size excludes IDeviceID/String bytes and is independent of string lengths.
    assertEquals(
        expectedDeviceIdBytes,
        standardShort.calculateRamSize() - standaloneShort.calculateRamSize());
    assertEquals(standaloneShort.calculateRamSize(), standaloneLong.calculateRamSize());

    // Verify end-to-end TsFileResource serialize/deserialize & TsFileResourceManager accounting.
    StandaloneMode.setEnabledForTest(true);
    TsFileResourceManager resourceManager = TsFileResourceManager.getInstance();
    resourceManager.setTimeIndexMemoryThreshold(Long.MAX_VALUE);

    File tsFile = new File(tempFolder.getRoot(), "1-1-0-0.tsfile");
    assertTrue(tsFile.createNewFile());
    TsFileResource resource = new TsFileResource(tsFile);
    resource.setTimeIndexType(ITimeIndex.ARRAY_DEVICE_TIME_INDEX_TYPE);
    assertTrue(resource.getTimeIndex() instanceof StandaloneArrayDeviceTimeIndex);
    for (int i = 0; i < 10; i++) {
      resource.updateStartTime(new StringArrayDeviceID("root.edge.gateway.dev_" + i), 100L + i);
      resource.updateEndTime(new StringArrayDeviceID("root.edge.gateway.dev_" + i), 200L + i);
    }
    resource.close();
    resource.serialize();

    TsFileResource recovered = new TsFileResource(tsFile);
    recovered.deserialize();
    recovered.close();
    assertTrue(recovered.getTimeIndex() instanceof StandaloneArrayDeviceTimeIndex);

    resourceManager.registerSealedTsFileResource(recovered);
    long chargedBeforeDegrade = resourceManager.getTotalTimeIndexMemCost();
    assertTrue(chargedBeforeDegrade > 0);

    // Degrading to FileTimeIndex and removing releases 100% of charged memory cleanly.
    resourceManager.forceDegradeTsFileResource(recovered);
    assertEquals(1, resourceManager.getDegradedTimeIndexNum());
    assertTrue(resourceManager.getTotalTimeIndexMemCost() < chargedBeforeDegrade);

    resourceManager.removeTsFileResource(recovered);
    assertEquals(0, resourceManager.getTotalTimeIndexMemCost());
  }

  @Test
  public void testWeakCanonicalizerReclaimsUnreferencedDevicesAndHandlesHashCollisions() {
    StandaloneDeviceIdCanonicalizer.WeakInterner<CollidingKey> interner =
        new StandaloneDeviceIdCanonicalizer.WeakInterner<>();
    CollidingKey k1 = new CollidingKey("alpha", 7);
    CollidingKey k1Dup = new CollidingKey("alpha", 7);
    CollidingKey k2SameHash = new CollidingKey("beta", 7);
    assertSame(k1, interner.intern(k1));
    assertSame(k1, interner.intern(k1Dup));
    assertSame(k2SameHash, interner.intern(k2SameHash));

    // Exercise WeakEntry equality edge cases (cleared referent, non-WeakEntry, different hash).
    ReferenceQueue<String> refQueue = new ReferenceQueue<>();
    StandaloneDeviceIdCanonicalizer.WeakEntry<String> entryA =
        new StandaloneDeviceIdCanonicalizer.WeakEntry<>("val", 42, refQueue);
    StandaloneDeviceIdCanonicalizer.WeakEntry<String> entryB =
        new StandaloneDeviceIdCanonicalizer.WeakEntry<>(new String("val"), 42, refQueue);
    StandaloneDeviceIdCanonicalizer.WeakEntry<String> entryDiffHash =
        new StandaloneDeviceIdCanonicalizer.WeakEntry<>("other", 99, refQueue);
    assertEquals(entryA, entryA);
    assertEquals(entryA, entryB);
    assertNotEquals(entryA, entryDiffHash);
    assertFalse(entryA.equals("not_a_weak_entry"));
    entryA.clear();
    assertFalse(entryA.equals(entryB));

    StandaloneDeviceIdCanonicalizer canonicalizer = StandaloneDeviceIdCanonicalizer.getInstance();
    WeakReference<IDeviceID> weakDevice = canonicalizeTransientDevice(canonicalizer);
    assertTrue(canonicalizer.getCachedDeviceCount() >= 1);

    Awaitility.await()
        .atMost(10, TimeUnit.SECONDS)
        .pollInterval(50, TimeUnit.MILLISECONDS)
        .until(
            () -> {
              System.gc();
              canonicalizer.expungeStaleEntries();
              return weakDevice.get() == null
                  && canonicalizer.getCachedDeviceCount() == 0
                  && canonicalizer.getCachedSegmentCount() == 0;
            });
  }

  private static WeakReference<IDeviceID> canonicalizeTransientDevice(
      StandaloneDeviceIdCanonicalizer canonicalizer) {
    IDeviceID transientDevice =
        canonicalizer.canonicalize(
            new StringArrayDeviceID(
                new String[] {
                  new String("transient_table_" + System.nanoTime()),
                  new String("transient_tag_" + System.nanoTime())
                }));
    return new WeakReference<>(transientDevice);
  }

  private static final class CollidingKey {
    private final String name;
    private final int fixedHash;

    private CollidingKey(String name, int fixedHash) {
      this.name = name;
      this.fixedHash = fixedHash;
    }

    @Override
    public int hashCode() {
      return fixedHash;
    }

    @Override
    public boolean equals(Object o) {
      return o instanceof CollidingKey other && Objects.equals(name, other.name);
    }
  }

  private static final class CustomDeviceId implements IDeviceID {
    private final String id;

    private CustomDeviceId(String id) {
      this.id = id;
    }

    @Override
    public int serialize(ByteBuffer byteBuffer) {
      return 0;
    }

    @Override
    public int serialize(OutputStream outputStream) {
      return 0;
    }

    @Override
    public byte[] getBytes() {
      return new byte[0];
    }

    @Override
    public boolean isEmpty() {
      return id.isEmpty();
    }

    @Override
    public String getTableName() {
      return id;
    }

    @Override
    public int segmentNum() {
      return 1;
    }

    @Override
    public Object segment(int i) {
      return i == 0 ? id : null;
    }

    @Override
    public int compareTo(IDeviceID other) {
      return id.compareTo(other.toString());
    }

    @Override
    public long ramBytesUsed() {
      return 32L;
    }

    @Override
    public boolean equals(Object o) {
      return o instanceof CustomDeviceId other && Objects.equals(id, other.id);
    }

    @Override
    public int hashCode() {
      return id.hashCode();
    }

    @Override
    public String toString() {
      return id;
    }
  }
}
