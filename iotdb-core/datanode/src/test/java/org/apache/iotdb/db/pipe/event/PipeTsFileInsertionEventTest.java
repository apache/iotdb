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

package org.apache.iotdb.db.pipe.event;

import org.apache.iotdb.commons.consensus.index.impl.SimpleProgressIndex;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.utils.FileUtils;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.tsfile.PipeTsFileResourceManager;
import org.apache.iotdb.db.storageengine.dataregion.modification.Deletion;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResourceStatus;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.DeviceTimeIndex;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.ITimeIndex;

import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.PlainDeviceID;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class PipeTsFileInsertionEventTest {

  @Test
  public void testHistoricalModsSurviveOriginalFileRemoval() throws Exception {
    assertHistoricalModsAfterOriginalFileRemoval(true, true);
  }

  @Test
  public void testHistoricalFileWithoutModsSurvivesOriginalFileRemoval() throws Exception {
    assertHistoricalModsAfterOriginalFileRemoval(false, true);
  }

  @Test
  public void testHistoricalModsRemainDisabledAfterOriginalFileRemoval() throws Exception {
    assertHistoricalModsAfterOriginalFileRemoval(true, false);
  }

  private void assertHistoricalModsAfterOriginalFileRemoval(
      final boolean hasMods, final boolean transferMods) throws Exception {
    final File tempDir = Files.createTempDirectory("pipeHistoricalMods").toFile();
    final String pipeName = "historical_mods";
    final long creationTime = 1L;
    final String resourcePipeName =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, creationTime);
    final PipeTsFileResourceManager manager = PipeDataNodeResourceManager.tsfile();
    PipeTsFileInsertionEvent event = null;
    boolean increased = false;
    File pinnedTsFile = null;
    File pinnedModFile = null;
    try {
      final File dataDir = new File(tempDir, "unsequence/root.db/0/0");
      Assert.assertTrue(dataDir.mkdirs());
      final TsFileResource resource =
          createNonEmptyTsFileResource(dataDir, "1-1-0-0.tsfile", 1L, 0);
      resource.setStatusForTest(TsFileResourceStatus.NORMAL);
      final Deletion deletion = new Deletion(new PartialPath("root.db.d0.s1"), 0, 1L, 1L);
      if (hasMods) {
        resource.getModFile().write(deletion);
        resource.getModFile().close();
      }
      manager.pinTsFileResource(resource, transferMods, resourcePipeName);
      pinnedTsFile =
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
              resource.getTsFile(), resourcePipeName);
      pinnedModFile = new File(pinnedTsFile + ModificationFile.FILE_SUFFIX);

      // Compaction removes the original after historical selection has pinned both files.
      Assert.assertTrue(resource.remove());
      Assert.assertFalse(resource.modFileExists());
      Assert.assertEquals(hasMods && transferMods, pinnedModFile.exists());
      event =
          new PipeTsFileInsertionEvent(
              resource,
              null,
              transferMods,
              false,
              true,
              pipeName,
              creationTime,
              null,
              null,
              Long.MIN_VALUE,
              Long.MAX_VALUE);
      increased = event.internallyIncreaseResourceReferenceCount(getClass().getName());
      Assert.assertTrue(increased);
      Assert.assertEquals(hasMods && transferMods, event.isWithMod());
      if (hasMods && transferMods) {
        Assert.assertEquals(pinnedModFile, event.getModFile());
        try (final ModificationFile mods = new ModificationFile(event.getModFile().getPath())) {
          Assert.assertEquals(
              Collections.singletonList(deletion), new ArrayList<>(mods.getModifications()));
        }
      } else {
        Assert.assertNull(event.getModFile());
      }
    } finally {
      if (increased) {
        event.internallyDecreaseResourceReferenceCount(getClass().getName());
      } else if (event != null) {
        event.close();
      }
      if (pinnedModFile != null) {
        manager.decreaseFileReference(pinnedModFile, resourcePipeName);
      }
      if (pinnedTsFile != null) {
        manager.decreaseFileReference(pinnedTsFile, resourcePipeName);
      }
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test(timeout = 60000)
  public void testRealtimeEventCanSkipWaitingForClosedStatusAfterTsFileSealed() throws Exception {
    final File tempDir = Files.createTempDirectory("pipeTsFileSealed").toFile();

    try {
      final TsFileResource resource =
          createNonEmptyTsFileResource(tempDir, "realtime.tsfile", 1L, 1);
      Assert.assertFalse(resource.isClosed());
      Assert.assertFalse(resource.isEmpty());

      final PipeTsFileInsertionEvent sourceEvent = new PipeTsFileInsertionEvent(resource, false);
      Assert.assertTrue(sourceEvent.waitForTsFileClose());

      final PipeTsFileInsertionEvent copiedEvent =
          sourceEvent.shallowCopySelfAndBindPipeTaskMetaForProgressReport(
              "pipe", 1L, null, null, Long.MIN_VALUE, Long.MAX_VALUE);
      Assert.assertTrue(copiedEvent.waitForTsFileClose());

      copiedEvent.close();
      sourceEvent.close();
    } finally {
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test(timeout = 60000)
  public void testUnclosedRealtimeTsFileIsNotSkippedAsEmpty() throws Exception {
    final TsFileResource resource = new TsFileResource(new File("1-1-0-0.tsfile"));
    resource.setTimeIndex(new DeviceTimeIndex());
    resource.setStatusForTest(TsFileResourceStatus.UNCLOSED);
    final SimpleProgressIndex progressIndex = new SimpleProgressIndex(1, 1);
    resource.updateProgressIndex(progressIndex);
    final PipeTsFileInsertionEvent event = new PipeTsFileInsertionEvent(resource, false);
    final ExecutorService executor = Executors.newSingleThreadExecutor();

    try {
      Assert.assertTrue(resource.isEmpty());
      Assert.assertEquals(progressIndex, event.forceGetProgressIndex());

      final CountDownLatch waitingStarted = new CountDownLatch(1);
      final Future<Boolean> closeFuture =
          executor.submit(
              () -> {
                waitingStarted.countDown();
                return event.waitForTsFileClose();
              });
      Assert.assertTrue(waitingStarted.await(5, TimeUnit.SECONDS));
      Assert.assertThrows(
          TimeoutException.class, () -> closeFuture.get(300, TimeUnit.MILLISECONDS));

      final PlainDeviceID deviceID = new PlainDeviceID("root.db.d1");
      resource.updateStartTime(deviceID, 102);
      resource.updateEndTime(deviceID, 102);
      resource.setStatusForTest(TsFileResourceStatus.NORMAL);

      Assert.assertTrue(closeFuture.get(5, TimeUnit.SECONDS));
      Assert.assertFalse(resource.isEmpty());
    } finally {
      executor.shutdownNow();
      event.close();
    }
  }

  @Test(timeout = 60000)
  public void testClosingTsFileDuringEmptyCheckDoesNotCacheTransientEmpty() throws Exception {
    final TsFileResource resource = Mockito.spy(new TsFileResource(new File("1-1-0-0.tsfile")));
    resource.setTimeIndex(new DeviceTimeIndex());
    resource.setStatusForTest(TsFileResourceStatus.UNCLOSED);
    final CountDownLatch endTimeRead = new CountDownLatch(1);
    final CountDownLatch continueEmptyCheck = new CountDownLatch(1);
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    Mockito.doAnswer(
            invocation -> {
              final long endTime = (long) invocation.callRealMethod();
              endTimeRead.countDown();
              Assert.assertTrue(continueEmptyCheck.await(5, TimeUnit.SECONDS));
              return endTime;
            })
        .when(resource)
        .getFileEndTime();

    try {
      final Future<Boolean> emptyCheck = executor.submit(resource::isEmpty);
      Assert.assertTrue(endTimeRead.await(5, TimeUnit.SECONDS));

      final PlainDeviceID deviceID = new PlainDeviceID("root.db.d1");
      resource.updateStartTime(deviceID, 102);
      resource.updateEndTime(deviceID, 102);
      resource.setStatusForTest(TsFileResourceStatus.NORMAL);
      continueEmptyCheck.countDown();

      Assert.assertTrue(emptyCheck.get(5, TimeUnit.SECONDS));
      Assert.assertFalse(resource.isEmpty());
    } finally {
      continueEmptyCheck.countDown();
      executor.shutdownNow();
    }
  }

  private TsFileResource createNonEmptyTsFileResource(
      final File tempDir, final String fileName, final long flushOrderId, final int dataRegionId)
      throws IOException {
    final File file = new File(tempDir, fileName);
    Assert.assertTrue(file.createNewFile());

    final TsFileResource resource = new TsFileResource(file);
    resource.updateProgressIndex(new SimpleProgressIndex(1, flushOrderId));
    final ITimeIndex timeIndex = new DeviceTimeIndex();
    final IDeviceID deviceID = new PlainDeviceID("root.db.d" + dataRegionId);
    timeIndex.putStartTime(deviceID, 1);
    timeIndex.putEndTime(deviceID, 1);
    resource.setTimeIndex(timeIndex);
    return resource;
  }
}
