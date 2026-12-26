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
package org.apache.iotdb.db.storageengine.dataregion.tsfile;

import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.modification.TreeDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.v1.Deletion;
import org.apache.iotdb.db.storageengine.dataregion.modification.v1.Modification;
import org.apache.iotdb.db.storageengine.dataregion.modification.v1.ModificationFileV1;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.generator.TsFileNameGenerator;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.ArrayDeviceTimeIndex;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.ITimeIndex;
import org.apache.iotdb.db.utils.constant.TestConstant;

import org.apache.tsfile.external.commons.io.FileUtils;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.IDeviceID.Factory;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@SuppressWarnings("OptionalGetWithoutIsPresent")
public class TsFileResourceTest {
  private final File file =
      new File(
          TsFileNameGenerator.generateNewTsFilePath(TestConstant.BASE_OUTPUT_PATH, 1, 1, 1, 1));
  private final TsFileResource tsFileResource = new TsFileResource(file);
  private final Map<IDeviceID, Integer> deviceToIndex = new HashMap<>();
  private final long[] startTimes = new long[DEVICE_NUM];
  private final long[] endTimes = new long[DEVICE_NUM];
  private static final int DEVICE_NUM = 100;

  @Before
  public void setUp() {
    IntStream.range(0, DEVICE_NUM)
        .forEach(
            i -> deviceToIndex.put(IDeviceID.Factory.DEFAULT_FACTORY.create("root.sg.d" + i), i));
    ArrayDeviceTimeIndex deviceTimeIndex =
        new ArrayDeviceTimeIndex(deviceToIndex, startTimes, endTimes);
    IntStream.range(0, DEVICE_NUM)
        .forEach(
            i -> {
              deviceTimeIndex.updateStartTime(
                  IDeviceID.Factory.DEFAULT_FACTORY.create("root.sg.d" + i), i);
              deviceTimeIndex.updateEndTime(
                  IDeviceID.Factory.DEFAULT_FACTORY.create("root.sg.d" + i), i + 1);
            });
    tsFileResource.setTimeIndex(deviceTimeIndex);
    tsFileResource.setStatusForTest(TsFileResourceStatus.NORMAL);
  }

  @After
  public void tearDown() throws IOException {
    // clean fake file
    if (file.exists()) {
      FileUtils.delete(file);
    }
    File resourceFile = new File(file.getPath() + TsFileResource.RESOURCE_SUFFIX);
    if (resourceFile.exists()) {
      FileUtils.delete(resourceFile);
    }
  }

  @Test(expected = IOException.class)
  public void testDeserializeMissingResource() throws IOException {
    tsFileResource.deserialize();
  }

  @Test
  public void testSerializeAndDeserialize() throws IOException {
    tsFileResource.serialize();
    TsFileResource derTsFileResource = new TsFileResource(file);
    derTsFileResource.deserialize();
    Assert.assertEquals(tsFileResource, derTsFileResource);
  }

  @Test
  public void testCheckAndCompareFileNameWithLongBoundary() throws IOException {
    String minTimeFile = TsFileNameGenerator.generateNewTsFileName(Long.MIN_VALUE, 0, 0, 0);
    String maxTimeFile = TsFileNameGenerator.generateNewTsFileName(Long.MAX_VALUE, 0, 0, 0);

    Assert.assertTrue(TsFileResource.checkAndCompareFileName(minTimeFile, maxTimeFile) < 0);
    Assert.assertTrue(TsFileResource.checkAndCompareFileName(maxTimeFile, minTimeFile) > 0);

    String minVersionFile = TsFileNameGenerator.generateNewTsFileName(0, Long.MAX_VALUE - 1, 0, 0);
    String maxVersionFile = TsFileNameGenerator.generateNewTsFileName(0, Long.MAX_VALUE, 0, 0);

    Assert.assertTrue(TsFileResource.checkAndCompareFileName(minVersionFile, maxVersionFile) < 0);
    Assert.assertTrue(TsFileResource.checkAndCompareFileName(maxVersionFile, minVersionFile) > 0);
  }

  @Test
  public void testCompareFileCreationOrderByDescWithLongBoundaryVersion() {
    TsFileResource minVersionResource =
        new TsFileResource(
            new File(TsFileNameGenerator.generateNewTsFileName(0, Long.MAX_VALUE - 1, 0, 0)));
    TsFileResource maxVersionResource =
        new TsFileResource(
            new File(TsFileNameGenerator.generateNewTsFileName(0, Long.MAX_VALUE, 0, 0)));

    Assert.assertTrue(
        TsFileResource.compareFileCreationOrderByDesc(maxVersionResource, minVersionResource) < 0);
    Assert.assertTrue(
        TsFileResource.compareFileCreationOrderByDesc(minVersionResource, maxVersionResource) > 0);
  }

  @Test
  public void testSerializeDegradedTimeIndex() throws IOException {
    tsFileResource.serialize();
    tsFileResource.degradeTimeIndex();

    tsFileResource.serialize();

    TsFileResource derTsFileResource = new TsFileResource(file);
    derTsFileResource.deserialize();
    Assert.assertEquals(
        ITimeIndex.ARRAY_DEVICE_TIME_INDEX_TYPE, derTsFileResource.getTimeIndexType());
    Assert.assertEquals(deviceToIndex.keySet(), derTsFileResource.getDevices());
  }

  @Test
  public void testSerializeDegradedTimeIndexWithoutResourceFile() throws IOException {
    tsFileResource.serialize();
    tsFileResource.degradeTimeIndex();
    File resourceFile = new File(file.getPath() + TsFileResource.RESOURCE_SUFFIX);
    File tempResourceFile =
        new File(file.getPath() + TsFileResource.RESOURCE_SUFFIX + TsFileResource.TEMP_SUFFIX);
    assertTrue(resourceFile.delete());

    try {
      tsFileResource.serialize();
      fail("Expected IOException when serializing FileTimeIndex without resource file");
    } catch (IOException ignored) {
      // Expected: FileTimeIndex cannot be serialized without the existing resource file.
    }
    assertFalse(resourceFile.exists());
    assertFalse(tempResourceFile.exists());
  }

  @Test
  public void testDegradeAndFileTimeIndex() throws IOException {
    tsFileResource.serialize();
    Assert.assertEquals(ITimeIndex.ARRAY_DEVICE_TIME_INDEX_TYPE, tsFileResource.getTimeIndexType());
    tsFileResource.degradeTimeIndex();
    Assert.assertEquals(ITimeIndex.FILE_TIME_INDEX_TYPE, tsFileResource.getTimeIndexType());
    Assert.assertEquals(deviceToIndex.keySet(), tsFileResource.getDevices());
    for (int i = 0; i < DEVICE_NUM; i++) {
      Assert.assertEquals(
          0,
          ((long)
              tsFileResource.getStartTime(Factory.DEFAULT_FACTORY.create("root.sg1.d" + i)).get()));
      Assert.assertEquals(
          DEVICE_NUM,
          ((long)
              tsFileResource.getEndTime(Factory.DEFAULT_FACTORY.create("root.sg1.d" + i)).get()));
    }
  }

  @Test
  public void testUpgradeModFileAsync()
      throws IllegalPathException, IOException, InterruptedException {
    // write old mod file
    List<Deletion> oldModifications =
        Arrays.asList(
            new Deletion(new MeasurementPath("root.db1.d1.s1"), 0, 100),
            new Deletion(new MeasurementPath("root.db1.*.s1"), 0, 100, 200),
            new Deletion(new MeasurementPath("root.db1.d1.**"), 0, Long.MIN_VALUE, Long.MAX_VALUE));
    try (ModificationFileV1 modificationFileV1 = ModificationFileV1.getNormalMods(tsFileResource)) {
      for (Modification modification : oldModifications) {
        modificationFileV1.write(modification);
      }
    }

    // upgrade asynchronously
    ExecutorService threadPool = Executors.newSingleThreadExecutor();
    long metadataBeforeUpgrade = tsFileResource.calculateMetadataRamSize();
    tsFileResource.upgradeModFile(threadPool);

    // entries should be upgraded
    List<TreeDeletionEntry> newDeletionEntriesExpected =
        oldModifications.stream().map(TreeDeletionEntry::new).collect(Collectors.toList());
    Collection<ModEntry> allDeletionEntriesInFile = tsFileResource.getAllModEntries();
    assertEquals(newDeletionEntriesExpected, allDeletionEntriesInFile);

    // old mod file should be deleted
    ModificationFileV1 modificationFileV1 = ModificationFileV1.getNormalMods(tsFileResource);
    assertFalse(modificationFileV1.exists());

    // new mod file should exist
    assertTrue(tsFileResource.exclusiveModFileExists());

    threadPool.shutdown();
    if (!threadPool.awaitTermination(1, TimeUnit.MINUTES)) {
      fail("Mod file upgrade takes too long");
    }

    assertEquals(
        metadataBeforeUpgrade + tsFileResource.getExclusiveModFile().ramBytesUsed(),
        tsFileResource.calculateMetadataRamSize());
    // writable after upgrade
    try (ModificationFile modFileForWrite = tsFileResource.getModFileForWrite()) {
      TreeDeletionEntry newDeletionEntry =
          new TreeDeletionEntry(new MeasurementPath("root.db1.**"), 100, 1000);
      newDeletionEntriesExpected.add(newDeletionEntry);
      modFileForWrite.write(newDeletionEntry);
    }
    assertEquals(newDeletionEntriesExpected, tsFileResource.getAllModEntries());
  }

  @Test
  public void testUpgradeModFileSync() throws IllegalPathException, IOException {
    // write old mod file
    List<Deletion> oldModifications =
        Arrays.asList(
            new Deletion(new MeasurementPath("root.db1.d1.s1"), 0, 100),
            new Deletion(new MeasurementPath("root.db1.*.s1"), 0, 100, 200),
            new Deletion(new MeasurementPath("root.db1.d1.**"), 0, Long.MIN_VALUE, Long.MAX_VALUE));
    try (ModificationFileV1 modificationFileV1 = ModificationFileV1.getNormalMods(tsFileResource)) {
      for (Modification modification : oldModifications) {
        modificationFileV1.write(modification);
      }
    }

    // upgrade synchronously
    long metadataBeforeUpgrade = tsFileResource.calculateMetadataRamSize();
    tsFileResource.upgradeModFile(null);
    // Local LOAD publishes its own handle after converting a legacy mods file.
    ModificationFile published =
        new ModificationFile(ModificationFile.getExclusiveMods(file), false);
    tsFileResource.setExclusiveModFile(published);
    assertEquals(
        metadataBeforeUpgrade + published.ramBytesUsed(),
        tsFileResource.calculateMetadataRamSize());

    // entries should be upgraded
    List<TreeDeletionEntry> newDeletionEntriesExpected =
        oldModifications.stream().map(TreeDeletionEntry::new).collect(Collectors.toList());
    Collection<ModEntry> allDeletionEntriesInFile = tsFileResource.getAllModEntries();
    assertEquals(newDeletionEntriesExpected, allDeletionEntriesInFile);

    // old mod file should be deleted
    ModificationFileV1 modificationFileV1 = ModificationFileV1.getNormalMods(tsFileResource);
    assertFalse(modificationFileV1.exists());

    // new mod file should exist
    assertTrue(tsFileResource.exclusiveModFileExists());

    // writable after upgrade
    try (ModificationFile modFileForWrite = tsFileResource.getModFileForWrite()) {
      TreeDeletionEntry newDeletionEntry =
          new TreeDeletionEntry(new MeasurementPath("root.db1.**"), 100, 1000);
      newDeletionEntriesExpected.add(newDeletionEntry);
      modFileForWrite.write(newDeletionEntry);
    }
    assertEquals(newDeletionEntriesExpected, tsFileResource.getAllModEntries());
  }

  @Test
  public void testResetCompletedModUpgradeBeforeFirstRead() throws Exception {
    try (ModificationFileV1 legacy = ModificationFileV1.getNormalMods(tsFileResource)) {
      legacy.write(new Deletion(new MeasurementPath("root.db1.d1.s1"), 0, 100));
    }
    long beforeUpgrade = tsFileResource.calculateMetadataRamSize();
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      tsFileResource.upgradeModFile(pool);
      pool.shutdown();
      assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
      tsFileResource.resetModFile();
      assertEquals(beforeUpgrade, tsFileResource.calculateMetadataRamSize());
      assertEquals(1, tsFileResource.getAllModEntries().size());
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  public void testUpgradeModFileAsyncDirectlyWrite()
      throws IllegalPathException, IOException, InterruptedException {
    // write old mod file
    List<Deletion> oldModifications =
        Arrays.asList(
            new Deletion(new MeasurementPath("root.db1.d1.s1"), 0, 100),
            new Deletion(new MeasurementPath("root.db1.*.s1"), 0, 100, 200),
            new Deletion(new MeasurementPath("root.db1.d1.**"), 0, Long.MIN_VALUE, Long.MAX_VALUE));
    try (ModificationFileV1 modificationFileV1 = ModificationFileV1.getNormalMods(tsFileResource)) {
      for (Modification modification : oldModifications) {
        modificationFileV1.write(modification);
      }
    }

    // upgrade asynchronously
    ExecutorService threadPool = Executors.newSingleThreadExecutor();
    tsFileResource.upgradeModFile(threadPool);

    // without read first, still writable
    List<TreeDeletionEntry> newDeletionEntriesExpected =
        oldModifications.stream().map(TreeDeletionEntry::new).collect(Collectors.toList());

    try (ModificationFile modFileForWrite = tsFileResource.getModFileForWrite()) {
      TreeDeletionEntry newDeletionEntry =
          new TreeDeletionEntry(new MeasurementPath("root.db1.**"), 100, 1000);
      newDeletionEntriesExpected.add(newDeletionEntry);
      modFileForWrite.write(newDeletionEntry);
    }
    assertEquals(newDeletionEntriesExpected, tsFileResource.getAllModEntries());

    threadPool.shutdown();
    if (!threadPool.awaitTermination(1, TimeUnit.MINUTES)) {
      fail("Mod file upgrade takes too long");
    }
  }
}
