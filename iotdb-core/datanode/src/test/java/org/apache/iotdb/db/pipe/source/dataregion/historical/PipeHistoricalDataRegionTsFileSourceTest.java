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

package org.apache.iotdb.db.pipe.source.dataregion.historical;

import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.HybridProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.IoTProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.RecoverProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.SimpleProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.StateProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.TimePartitionProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.TimeWindowStateProgressIndex;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeRuntimeMetaVersion;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant;
import org.apache.iotdb.commons.pipe.config.constant.SystemConstant;
import org.apache.iotdb.commons.pipe.config.plugin.env.PipeTaskSourceRuntimeEnvironment;
import org.apache.iotdb.commons.pipe.datastructure.pattern.PrefixPipePattern;
import org.apache.iotdb.commons.pipe.event.ProgressReportEvent;
import org.apache.iotdb.commons.utils.FileUtils;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.task.connection.PipeEventCollector;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.tsfile.PipeTsFileResourceManager;
import org.apache.iotdb.db.storageengine.dataregion.modification.Deletion;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResourceStatus;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.timeindex.FileTimeIndex;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.apache.tsfile.file.metadata.PlainDeviceID;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.PublicBAOS;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class PipeHistoricalDataRegionTsFileSourceTest {

  @Test
  @SuppressWarnings("unchecked")
  public void testHistoricalSourceSuppliesPinnedModsAfterOriginalFileRemoval() throws Exception {
    final File tempDir = Files.createTempDirectory("pipeHistoricalSourceMods").toFile();
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    final String pipeName = "historical_source_mods";
    final long creationTime = 1L;
    final String resourcePipeName =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, creationTime);
    final PipeTsFileResourceManager manager = PipeDataNodeResourceManager.tsfile();
    PipeTsFileInsertionEvent event = null;
    try {
      final PipeParameters parameters =
          new PipeParameters(
              new HashMap<>(
                  Collections.singletonMap(
                      PipeSourceConstant.SOURCE_MODS_ENABLE_KEY, Boolean.TRUE.toString())));
      source.validate(new PipeParameterValidator(parameters));
      source.customize(
          parameters,
          () ->
              new PipeTaskSourceRuntimeEnvironment(
                  pipeName, creationTime, 0, new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 0)));
      Assert.assertEquals(resourcePipeName, getPrivateField(source, "pipeNameWithCreationTime"));

      final File dataDir = new File(tempDir, "unsequence/root.db/0/0");
      Assert.assertTrue(dataDir.mkdirs());
      final TsFileResource resource =
          createClosedTsFileResourceWithDevices(dataDir, "1-1-0-0.tsfile", "root.db.d0");
      resource.getModFile().write(new Deletion(new PartialPath("root.db.d0.s1"), 0, 0, 1));
      resource.getModFile().close();
      Assert.assertTrue(manager.pinTsFileResource(resource, true, resourcePipeName));
      ((Set<TsFileResource>) getPrivateField(source, "resourcesWithPinnedTsFile")).add(resource);
      ((Set<TsFileResource>) getPrivateField(source, "resourcesWithPinnedModFile")).add(resource);
      ((Set<TsFileResource>) getPrivateField(source, "filteredTsFileResources")).add(resource);
      setPrivateField(source, "pendingQueue", new ArrayDeque<>(Collections.singleton(resource)));
      setPrivateField(source, "hasBeenStarted", true);
      setPrivateField(source, "sloppyPattern", true);
      setPrivateField(source, "sloppyTimeRange", true);

      Assert.assertTrue(resource.remove());
      event = (PipeTsFileInsertionEvent) source.supply();
      Assert.assertNotNull(event);
      Assert.assertTrue(event.isWithMod());
      final File pinnedTsFile =
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
              resource.getTsFile(), resourcePipeName);
      Assert.assertEquals(pinnedTsFile, event.getTsFile());
      Assert.assertEquals(
          new File(pinnedTsFile + ModificationFile.FILE_SUFFIX), event.getModFile());
      Assert.assertEquals(1, manager.getFileReferenceCount(event.getModFile(), resourcePipeName));
      Assert.assertTrue(event.getModFile().exists());
    } finally {
      source.close();
      if (event != null) {
        event.clearReferenceCount(getClass().getName());
      }
      manager.cleanPipeTsFileDir(resourcePipeName);
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testHistoricalExtractionUsesCapturedSnapshotAfterReplacement() throws Exception {
    final File tempDir = Files.createTempDirectory("pipeHistoricalSnapshotRefresh").toFile();
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    final String pipeName = "historical_snapshot_refresh";
    final long creationTime = 1L;
    final String resourcePipeName =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, creationTime);
    final PipeTsFileResourceManager resourceManager = PipeDataNodeResourceManager.tsfile();
    try {
      final File dataDir = new File(tempDir, "sequence/root.db/0/0");
      Assert.assertTrue(dataDir.mkdirs());
      final TsFileResource staleResource =
          createClosedTsFileResource(dataDir, "1-1-0-0.tsfile", new SimpleProgressIndex(0, 1));
      final TsFileResource refreshedResource =
          createClosedTsFileResource(dataDir, "2-1-0-0.tsfile", new SimpleProgressIndex(0, 2));
      setPrivateField(source, "isHistoricalSourceEnabled", true);
      setPrivateField(source, "shouldExtractInsertion", true);
      setPrivateField(source, "isDbNameCoveredByPattern", true);
      setPrivateField(source, "pipeName", pipeName);
      setPrivateField(source, "creationTime", creationTime);
      setPrivateField(source, "dataRegionId", 1);
      setPrivateField(source, "pipeNameWithCreationTime", resourcePipeName);
      setPrivateField(source, "startIndex", MinimumProgressIndex.INSTANCE);

      final Method extractTsFiles =
          PipeHistoricalDataRegionTsFileSource.class.getDeclaredMethod(
              "extractTsFiles", List.class, List.class, long.class);
      extractTsFiles.setAccessible(true);
      extractTsFiles.invoke(
          source,
          Collections.singletonList(staleResource),
          Collections.emptyList(),
          System.currentTimeMillis());

      final Set<TsFileResource> filteredResources =
          (Set<TsFileResource>) getPrivateField(source, "filteredTsFileResources");
      Assert.assertTrue(filteredResources.contains(staleResource));
      Assert.assertFalse(filteredResources.contains(refreshedResource));
      Assert.assertEquals(1, source.getPendingQueueSize());

      final File stalePinnedFile =
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
              staleResource.getTsFile(), resourcePipeName);
      final File refreshedPinnedFile =
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
              refreshedResource.getTsFile(), resourcePipeName);
      Assert.assertEquals(
          1, resourceManager.getFileReferenceCount(stalePinnedFile, resourcePipeName));
      Assert.assertEquals(
          0, resourceManager.getFileReferenceCount(refreshedPinnedFile, resourcePipeName));

      source.close();
      Assert.assertEquals(
          0, resourceManager.getFileReferenceCount(stalePinnedFile, resourcePipeName));
    } finally {
      source.close();
      resourceManager.cleanPipeTsFileDir(resourcePipeName);
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testHistoricalExtractionIgnoresResourcesAppendedAfterSnapshot() throws Exception {
    final File tempDir = Files.createTempDirectory("pipeHistoricalSnapshotAppend").toFile();
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    final String pipeName = "historical_snapshot_append";
    final long creationTime = 1L;
    final String resourcePipeName =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, creationTime);
    final PipeTsFileResourceManager resourceManager = PipeDataNodeResourceManager.tsfile();
    try {
      final File dataDir = new File(tempDir, "sequence/root.db/0/0");
      Assert.assertTrue(dataDir.mkdirs());
      final TsFileResource originalResource =
          createClosedTsFileResource(dataDir, "1-1-0-0.tsfile", new SimpleProgressIndex(0, 1));
      final TsFileResource appendedResource =
          createClosedTsFileResource(dataDir, "2-1-0-0.tsfile", new SimpleProgressIndex(0, 2));
      setPrivateField(source, "isHistoricalSourceEnabled", true);
      setPrivateField(source, "shouldExtractInsertion", true);
      setPrivateField(source, "isDbNameCoveredByPattern", true);
      setPrivateField(source, "pipeName", pipeName);
      setPrivateField(source, "creationTime", creationTime);
      setPrivateField(source, "dataRegionId", 1);
      setPrivateField(source, "pipeNameWithCreationTime", resourcePipeName);
      setPrivateField(source, "startIndex", MinimumProgressIndex.INSTANCE);

      final Method extractTsFiles =
          PipeHistoricalDataRegionTsFileSource.class.getDeclaredMethod(
              "extractTsFiles", List.class, List.class, long.class);
      extractTsFiles.setAccessible(true);
      extractTsFiles.invoke(
          source,
          Collections.singletonList(originalResource),
          Collections.emptyList(),
          System.currentTimeMillis());

      final Set<TsFileResource> filteredResources =
          (Set<TsFileResource>) getPrivateField(source, "filteredTsFileResources");
      Assert.assertTrue(filteredResources.contains(originalResource));
      Assert.assertFalse(filteredResources.contains(appendedResource));
      Assert.assertEquals(1, source.getPendingQueueSize());

      final File originalPinnedFile =
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
              originalResource.getTsFile(), resourcePipeName);
      final File appendedPinnedFile =
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
              appendedResource.getTsFile(), resourcePipeName);
      Assert.assertEquals(
          1, resourceManager.getFileReferenceCount(originalPinnedFile, resourcePipeName));
      Assert.assertEquals(
          0, resourceManager.getFileReferenceCount(appendedPinnedFile, resourcePipeName));

      source.close();
      Assert.assertEquals(
          0, resourceManager.getFileReferenceCount(originalPinnedFile, resourcePipeName));
      Assert.assertEquals(
          0, resourceManager.getFileReferenceCount(appendedPinnedFile, resourcePipeName));
    } finally {
      source.close();
      resourceManager.cleanPipeTsFileDir(resourcePipeName);
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testHistoricalExtractionUsesOriginalResourcesAfterPartitionChange() throws Exception {
    final File tempDir = Files.createTempDirectory("pipeHistoricalSnapshotSecondChange").toFile();
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    final String pipeName = "historical_snapshot_second_change";
    final long creationTime = 1L;
    final String resourcePipeName =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, creationTime);
    final PipeTsFileResourceManager resourceManager = PipeDataNodeResourceManager.tsfile();
    try {
      final File dataDir = new File(tempDir, "sequence/root.db/0/0");
      Assert.assertTrue(dataDir.mkdirs());
      final TsFileResource originalResource =
          createClosedTsFileResource(dataDir, "1-1-0-0.tsfile", new SimpleProgressIndex(0, 1));
      final TsFileResource refreshedResource =
          createClosedTsFileResource(dataDir, "2-1-0-0.tsfile", new SimpleProgressIndex(0, 2));
      setPrivateField(source, "isHistoricalSourceEnabled", true);
      setPrivateField(source, "shouldExtractInsertion", true);
      setPrivateField(source, "isDbNameCoveredByPattern", true);
      setPrivateField(source, "pipeName", pipeName);
      setPrivateField(source, "creationTime", creationTime);
      setPrivateField(source, "dataRegionId", 1);
      setPrivateField(source, "pipeNameWithCreationTime", resourcePipeName);
      setPrivateField(source, "startIndex", MinimumProgressIndex.INSTANCE);

      final Method extractTsFiles =
          PipeHistoricalDataRegionTsFileSource.class.getDeclaredMethod(
              "extractTsFiles", List.class, List.class, long.class);
      extractTsFiles.setAccessible(true);
      extractTsFiles.invoke(
          source,
          Collections.singletonList(originalResource),
          Collections.emptyList(),
          System.currentTimeMillis());

      final Set<TsFileResource> filteredResources =
          (Set<TsFileResource>) getPrivateField(source, "filteredTsFileResources");
      Assert.assertTrue(filteredResources.contains(originalResource));
      Assert.assertFalse(filteredResources.contains(refreshedResource));
      Assert.assertEquals(1, source.getPendingQueueSize());

      final File originalPinnedFile =
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
              originalResource.getTsFile(), resourcePipeName);
      final File refreshedPinnedFile =
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
              refreshedResource.getTsFile(), resourcePipeName);
      Assert.assertEquals(
          1, resourceManager.getFileReferenceCount(originalPinnedFile, resourcePipeName));
      Assert.assertEquals(
          0, resourceManager.getFileReferenceCount(refreshedPinnedFile, resourcePipeName));

      source.close();
      Assert.assertEquals(
          0, resourceManager.getFileReferenceCount(originalPinnedFile, resourcePipeName));
    } finally {
      source.close();
      resourceManager.cleanPipeTsFileDir(resourcePipeName);
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testHistoricalExtractionContinuesWhenUnclosedTsFilePinFails() throws Exception {
    final File tempDir = Files.createTempDirectory("pipeHistoricalUnclosedPinFailure").toFile();
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    final String pipeName = "historical_unclosed_pin_failure";
    final long creationTime = 1L;
    final String resourcePipeName =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, creationTime);
    final AtomicBoolean failPathResolution = new AtomicBoolean(true);
    final AtomicBoolean observeNextReadLock = new AtomicBoolean(false);
    final AtomicBoolean retryReadLockObserved = new AtomicBoolean(false);
    PipeTsFileInsertionEvent event = null;
    try {
      final File dataDir = new File(tempDir, "sequence/root.db/0/0");
      Assert.assertTrue(dataDir.mkdirs());
      final File tsFile = new File(dataDir, "1-1-0-0.tsfile");
      Assert.assertTrue(tsFile.createNewFile());
      final TsFileResource resource =
          Mockito.spy(
              new TsFileResource(
                  new CanonicalPathFailingFile(tsFile.getPath(), failPathResolution)));
      Mockito.doAnswer(
              invocation -> {
                if (observeNextReadLock.get()) {
                  retryReadLockObserved.set(true);
                }
                return invocation.callRealMethod();
              })
          .when(resource)
          .readLock();
      resource.setStatusForTest(TsFileResourceStatus.UNCLOSED);
      resource.updateProgressIndex(new SimpleProgressIndex(0, 1));
      setPrivateField(source, "isHistoricalSourceEnabled", true);
      setPrivateField(source, "shouldExtractInsertion", true);
      setPrivateField(source, "isDbNameCoveredByPattern", true);
      setPrivateField(source, "pipeName", pipeName);
      setPrivateField(source, "creationTime", creationTime);
      setPrivateField(source, "dataRegionId", 1);
      setPrivateField(source, "pipeTaskMeta", new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1));
      setPrivateField(source, "pipeNameWithCreationTime", resourcePipeName);
      setPrivateField(source, "startIndex", MinimumProgressIndex.INSTANCE);
      setPrivateField(source, "hasBeenStarted", true);
      setPrivateField(source, "shouldOrderHistoricalTsFileByQueryPriority", false);

      final Method extractTsFiles =
          PipeHistoricalDataRegionTsFileSource.class.getDeclaredMethod(
              "extractTsFiles", List.class, List.class, long.class);
      extractTsFiles.setAccessible(true);
      extractTsFiles.invoke(
          source,
          Collections.singletonList(resource),
          Collections.emptyList(),
          System.currentTimeMillis());

      Assert.assertEquals(1, source.getPendingQueueSize());
      Assert.assertTrue(
          ((Set<TsFileResource>) getPrivateField(source, "filteredTsFileResources"))
              .contains(resource));
      Assert.assertFalse(
          ((Set<TsFileResource>) getPrivateField(source, "resourcesWithPinnedTsFile"))
              .contains(resource));

      failPathResolution.set(false);
      observeNextReadLock.set(true);
      event = (PipeTsFileInsertionEvent) source.supply();
      Assert.assertTrue(retryReadLockObserved.get());
      Assert.assertNotNull(event);
      Assert.assertEquals(0, source.getPendingQueueSize());
      Assert.assertFalse(
          ((Set<TsFileResource>) getPrivateField(source, "filteredTsFileResources"))
              .contains(resource));
      Assert.assertFalse(
          ((Set<TsFileResource>) getPrivateField(source, "resourcesWithPinnedTsFile"))
              .contains(resource));
      final File pinnedTsFile =
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
              resource.getTsFile(), resourcePipeName);
      Assert.assertEquals(
          1,
          PipeDataNodeResourceManager.tsfile()
              .getFileReferenceCount(pinnedTsFile, resourcePipeName));
    } finally {
      if (event != null) {
        event.clearReferenceCount(PipeHistoricalDataRegionTsFileSource.class.getName());
      }
      source.close();
      PipeDataNodeResourceManager.tsfile().cleanPipeTsFileDir(resourcePipeName);
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testHistoricalSupplySkipsDeletedAndMissingUnpinnedTsFiles() throws Exception {
    final File tempDir = Files.createTempDirectory("pipeHistoricalDeletedUnpinnedFiles").toFile();
    final File dataDir = new File(tempDir, "sequence/root.db/0/0");
    Assert.assertTrue(dataDir.mkdirs());
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    final String pipeName = "historical_deleted_unpinned_files";
    final long creationTime = 1L;
    final String resourcePipeName =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, creationTime);
    final AtomicBoolean failPathResolution = new AtomicBoolean(true);
    ProgressReportEvent deletedProgressEvent = null;
    ProgressReportEvent missingProgressEvent = null;
    try {
      final File deletedTsFile = new File(dataDir, "1-1-0-0.tsfile");
      final File missingTsFile = new File(dataDir, "2-1-0-0.tsfile");
      Assert.assertTrue(deletedTsFile.createNewFile());
      Assert.assertTrue(missingTsFile.createNewFile());
      final TsFileResource deletedResource =
          new TsFileResource(
              new CanonicalPathFailingFile(deletedTsFile.getPath(), failPathResolution));
      final TsFileResource missingResource =
          new TsFileResource(
              new CanonicalPathFailingFile(missingTsFile.getPath(), failPathResolution));
      deletedResource.setStatusForTest(TsFileResourceStatus.UNCLOSED);
      deletedResource.updateProgressIndex(new SimpleProgressIndex(0, 1));
      missingResource.setStatusForTest(TsFileResourceStatus.UNCLOSED);
      missingResource.updateProgressIndex(new SimpleProgressIndex(0, 2));

      setPrivateField(source, "isHistoricalSourceEnabled", true);
      setPrivateField(source, "shouldExtractInsertion", true);
      setPrivateField(source, "isDbNameCoveredByPattern", true);
      setPrivateField(source, "pipeName", pipeName);
      setPrivateField(source, "creationTime", creationTime);
      setPrivateField(source, "dataRegionId", 1);
      setPrivateField(source, "pipeTaskMeta", new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1));
      setPrivateField(source, "pipeNameWithCreationTime", resourcePipeName);
      setPrivateField(source, "startIndex", MinimumProgressIndex.INSTANCE);
      setPrivateField(source, "hasBeenStarted", true);
      setPrivateField(source, "shouldOrderHistoricalTsFileByQueryPriority", false);

      final Method extractTsFiles =
          PipeHistoricalDataRegionTsFileSource.class.getDeclaredMethod(
              "extractTsFiles", List.class, List.class, long.class);
      extractTsFiles.setAccessible(true);
      extractTsFiles.invoke(
          source,
          Arrays.asList(deletedResource, missingResource),
          Collections.emptyList(),
          System.currentTimeMillis());

      final Set<TsFileResource> filteredResources =
          (Set<TsFileResource>) getPrivateField(source, "filteredTsFileResources");
      Assert.assertEquals(2, source.getPendingQueueSize());
      Assert.assertTrue(filteredResources.contains(deletedResource));
      Assert.assertTrue(filteredResources.contains(missingResource));

      failPathResolution.set(false);
      deletedResource.setStatusForTest(TsFileResourceStatus.NORMAL);
      missingResource.setStatusForTest(TsFileResourceStatus.NORMAL);
      Assert.assertTrue(deletedResource.remove());
      Files.delete(missingResource.getTsFile().toPath());
      Assert.assertTrue(deletedResource.isDeleted());
      Assert.assertFalse(missingResource.isDeleted());

      deletedProgressEvent = (ProgressReportEvent) source.supply();
      Assert.assertTrue(deletedProgressEvent instanceof ProgressReportEvent);
      Assert.assertEquals(1, source.getPendingQueueSize());
      Assert.assertFalse(filteredResources.contains(deletedResource));
      Assert.assertTrue(filteredResources.contains(missingResource));

      missingProgressEvent = (ProgressReportEvent) source.supply();
      Assert.assertTrue(missingProgressEvent instanceof ProgressReportEvent);
      Assert.assertEquals(0, source.getPendingQueueSize());
      Assert.assertFalse(filteredResources.contains(missingResource));
    } finally {
      failPathResolution.set(false);
      if (deletedProgressEvent != null) {
        deletedProgressEvent.clearReferenceCount(
            PipeHistoricalDataRegionTsFileSource.class.getName());
      }
      if (missingProgressEvent != null) {
        missingProgressEvent.clearReferenceCount(
            PipeHistoricalDataRegionTsFileSource.class.getName());
      }
      source.close();
      PipeDataNodeResourceManager.tsfile().cleanPipeTsFileDir(resourcePipeName);
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  public void testHistoricalExtractionUsesCapturedSnapshotAfterRepeatedChanges() throws Exception {
    assertHistoricalExtractionWhenSnapshotChanges(false);
  }

  @Test
  public void testMissingTsFilePinFailureRollsBackPreviouslyPinnedResources() throws Exception {
    assertHistoricalExtractionWhenSnapshotChanges(true);
  }

  @SuppressWarnings("unchecked")
  private void assertHistoricalExtractionWhenSnapshotChanges(final boolean missingSecondResource)
      throws Exception {
    final File tempDir = Files.createTempDirectory("pipeHistoricalRepeatedRefresh").toFile();
    final File dataDir = new File(tempDir, "sequence/root.db/0/0");
    Assert.assertTrue(dataDir.mkdirs());
    final String pipeName = "historical_snapshot_change";
    final long creationTime = System.nanoTime();
    final String resourcePipeName =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, creationTime);
    final PipeTsFileResourceManager resourceManager = PipeDataNodeResourceManager.tsfile();
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    try {
      final TsFileResource initialResource =
          createClosedTsFileResource(dataDir, "1-1-0-0.tsfile", new SimpleProgressIndex(0, 1));
      final TsFileResource refreshedResource =
          createClosedTsFileResource(dataDir, "2-1-0-0.tsfile", new SimpleProgressIndex(0, 2));
      if (missingSecondResource) {
        Files.delete(refreshedResource.getTsFile().toPath());
      }

      setPrivateField(source, "isHistoricalSourceEnabled", true);
      setPrivateField(source, "shouldExtractInsertion", true);
      setPrivateField(source, "isDbNameCoveredByPattern", true);
      setPrivateField(source, "pipeName", pipeName);
      setPrivateField(source, "creationTime", creationTime);
      setPrivateField(source, "dataRegionId", 1);
      setPrivateField(source, "pipeNameWithCreationTime", resourcePipeName);
      setPrivateField(source, "startIndex", MinimumProgressIndex.INSTANCE);

      final Method extractTsFiles =
          PipeHistoricalDataRegionTsFileSource.class.getDeclaredMethod(
              "extractTsFiles", List.class, List.class, long.class);
      extractTsFiles.setAccessible(true);
      if (missingSecondResource) {
        final InvocationTargetException extractionException =
            Assert.assertThrows(
                InvocationTargetException.class,
                () ->
                    extractTsFiles.invoke(
                        source,
                        Arrays.asList(initialResource, refreshedResource),
                        Collections.emptyList(),
                        System.currentTimeMillis()));
        Assert.assertTrue(extractionException.getCause() instanceof PipeException);
        Assert.assertEquals(
            String.format(
                DataNodePipeMessages
                    .EXCEPTION_PIPE_ARG_ARG_TIME_PARTITION_ARG_CONTAINS_A_MISSING_TSFILE_DURING_HISTORICAL_EXTRACTION_129A5982,
                pipeName,
                creationTime,
                refreshedResource.getTimePartition()),
            extractionException.getCause().getMessage());
      } else {
        extractTsFiles.invoke(
            source,
            Arrays.asList(initialResource, refreshedResource),
            Collections.emptyList(),
            System.currentTimeMillis());
      }

      final Set<TsFileResource> selectedResources =
          (Set<TsFileResource>) getPrivateField(source, "filteredTsFileResources");
      final File initialPinnedFile =
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
              initialResource.getTsFile(), resourcePipeName);
      final File refreshedPinnedFile =
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
              refreshedResource.getTsFile(), resourcePipeName);
      if (missingSecondResource) {
        Assert.assertEquals(
            0, resourceManager.getFileReferenceCount(initialPinnedFile, resourcePipeName));
        Assert.assertEquals(
            0, resourceManager.getFileReferenceCount(refreshedPinnedFile, resourcePipeName));
        Assert.assertTrue(selectedResources.isEmpty());
        Assert.assertNull(getPrivateField(source, "pendingQueue"));
      } else {
        Assert.assertEquals(
            1, resourceManager.getFileReferenceCount(initialPinnedFile, resourcePipeName));
        Assert.assertEquals(
            1, resourceManager.getFileReferenceCount(refreshedPinnedFile, resourcePipeName));
        Assert.assertTrue(selectedResources.contains(initialResource));
        Assert.assertTrue(selectedResources.contains(refreshedResource));
        Assert.assertEquals(2, source.getPendingQueueSize());
        source.close();
        Assert.assertEquals(
            0, resourceManager.getFileReferenceCount(initialPinnedFile, resourcePipeName));
        Assert.assertEquals(
            0, resourceManager.getFileReferenceCount(refreshedPinnedFile, resourcePipeName));
      }
    } finally {
      source.close();
      resourceManager.cleanPipeTsFileDir(resourcePipeName);
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  public void testClosingTsFileKeepsTimeFiltering() throws Exception {
    // A closing sequence file can temporarily look wholly inside the extraction window even
    // though the eventual file also contains rows outside it.
    assertSuppliedTsFileTimeFiltering(false, 0, Long.MIN_VALUE, false, true);
  }

  @Test
  public void testClosedTsFileTimeFiltering() throws Exception {
    assertSuppliedTsFileTimeFiltering(true, -10, 10, false, false);
    assertSuppliedTsFileTimeFiltering(true, -20, 20, false, true);
  }

  @Test
  public void testClosingTsFileHonorsLooseTimeRange() throws Exception {
    assertSuppliedTsFileTimeFiltering(false, 0, Long.MIN_VALUE, true, false);
  }

  @Test
  public void testHistoricalTsFileReferenceFailureRetriesWithoutAdvancingProgress()
      throws Exception {
    assertHistoricalTsFileReferenceFailure(true);
  }

  @Test
  public void testHistoricalTsFileReferenceFailureReleasesPinOnClose() throws Exception {
    assertHistoricalTsFileReferenceFailure(false);
  }

  @SuppressWarnings("unchecked")
  private void assertHistoricalTsFileReferenceFailure(final boolean retry) throws Exception {
    final File tempDir = Files.createTempDirectory("pipeHistoricalReferenceFailure").toFile();
    final String pipeName = "historical_reference_retry";
    final String resourcePipeName =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, 1L);
    final PipeTsFileResourceManager manager = PipeDataNodeResourceManager.tsfile();
    final List<PipeTsFileInsertionEvent> createdEvents = new ArrayList<>();
    final PipeHistoricalDataRegionTsFileSource source =
        new PipeHistoricalDataRegionTsFileSource() {
          @Override
          PipeTsFileInsertionEvent createTsFileInsertionEvent(final TsFileResource resource) {
            final PipeTsFileInsertionEvent event =
                Mockito.spy(super.createTsFileInsertionEvent(resource));
            createdEvents.add(event);
            return event;
          }
        };
    final AtomicBoolean failPathResolution = new AtomicBoolean();
    PipeTsFileInsertionEvent event = null;
    try {
      final File partitionDir = new File(tempDir, "sequence/root.db/2147483645/0");
      Assert.assertTrue(partitionDir.mkdirs());
      final TsFileResource resource = createTsFileResource(partitionDir, "1-1-0-0.tsfile");
      resource.setFile(new CanonicalPathFailingFile(resource.getTsFilePath(), failPathResolution));
      resource.setStatusForTest(TsFileResourceStatus.NORMAL);
      resource.updateProgressIndex(new SimpleProgressIndex(0, 1));

      setPrivateField(source, "pipeName", pipeName);
      setPrivateField(source, "creationTime", 1L);
      setPrivateField(source, "pipeNameWithCreationTime", resourcePipeName);
      setPrivateField(source, "dataRegionId", 2147483645);
      setPrivateField(source, "hasBeenStarted", true);
      setPrivateField(source, "shouldExtractInsertion", true);
      setPrivateField(source, "shouldOrderHistoricalTsFileByQueryPriority", true);
      setPrivateField(source, "isDbNameCoveredByPattern", true);
      final Set<TsFileResource> selectedResources =
          (Set<TsFileResource>) getPrivateField(source, "filteredTsFileResources");
      selectedResources.add(resource);
      final Set<TsFileResource> progressReportResources =
          (Set<TsFileResource>) getPrivateField(source, "historicalProgressReportResources");
      progressReportResources.add(resource);
      setPrivateField(
          source,
          "pendingQueue",
          new ArrayDeque<TsFileResource>(Collections.singletonList(resource)));
      setPrivateField(source, "pendingQueueSize", 1);

      manager.pinTsFileResource(resource, false, resourcePipeName);
      ((Set<TsFileResource>) getPrivateField(source, "resourcesWithPinnedTsFile")).add(resource);
      final File pinnedFile =
          PipeTsFileResourceManager.getHardlinkOrCopiedFileInPipeDir(
              resource.getTsFile(), resourcePipeName);
      failPathResolution.set(true);
      Assert.assertThrows(PipeException.class, source::supply);
      Assert.assertEquals(1, source.getPendingQueueSize());
      Assert.assertTrue(selectedResources.contains(resource));
      Assert.assertTrue(progressReportResources.contains(resource));
      Assert.assertNull(getPrivateField(source, "pendingHistoricalProgressIndexToReport"));
      Assert.assertEquals(1, manager.getFileReferenceCount(pinnedFile, resourcePipeName));
      Assert.assertEquals(1, createdEvents.size());
      Mockito.verify(createdEvents.get(0)).close();

      failPathResolution.set(false);
      if (retry) {
        event = (PipeTsFileInsertionEvent) source.supply();
        Assert.assertNotNull(event);
        Assert.assertEquals(2, createdEvents.size());
        final Field resourceField = PipeTsFileInsertionEvent.class.getDeclaredField("resource");
        resourceField.setAccessible(true);
        Assert.assertSame(resource, resourceField.get(event));
        Assert.assertEquals(0, source.getPendingQueueSize());
        Assert.assertFalse(selectedResources.contains(resource));
        Assert.assertEquals(pinnedFile, event.getTsFile());
        Assert.assertEquals(1, manager.getFileReferenceCount(pinnedFile, resourcePipeName));
        final Event progressEvent = source.supply();
        Assert.assertTrue(progressEvent instanceof ProgressReportEvent);
        Assert.assertEquals(
            new TimePartitionProgressIndex(
                resource.getTimePartition(), resource.getMaxProgressIndex()),
            ((ProgressReportEvent) progressEvent).getProgressIndex());
      } else {
        source.close();
        Assert.assertEquals(0, manager.getFileReferenceCount(pinnedFile, resourcePipeName));
      }
    } finally {
      failPathResolution.set(false);
      if (event != null) {
        event.clearReferenceCount(getClass().getName());
      }
      source.close();
      manager.cleanPipeTsFileDir(pipeName);
      manager.cleanPipeTsFileDir(resourcePipeName);
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @SuppressWarnings("unchecked")
  private void assertSuppliedTsFileTimeFiltering(
      final boolean closed,
      final long fileStartTime,
      final long fileEndTime,
      final boolean looseTimeRange,
      final boolean shouldParseTime)
      throws Exception {
    final File tempDir = Files.createTempDirectory("pipeHistoricalClosingTimeFilter").toFile();
    final String pipeName = "closing_time_filter";
    final String resourcePipeName =
        PipeTsFileResourceManager.getPipeTsFileResourcePipeName(pipeName, 1L);
    final PipeTsFileResourceManager manager = PipeDataNodeResourceManager.tsfile();
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    PipeTsFileInsertionEvent event = null;
    try {
      final File partitionDir = new File(tempDir, "sequence/root.db/2147483646/0");
      Assert.assertTrue(partitionDir.mkdirs());
      final TsFileResource resource = createTsFileResource(partitionDir, "1-1-0-0.tsfile");
      final PlainDeviceID device = new PlainDeviceID("root.db.device1");
      resource.updateStartTime(device, fileStartTime);
      resource.updateEndTime(device, fileEndTime);
      resource.setStatusForTest(
          closed ? TsFileResourceStatus.NORMAL : TsFileResourceStatus.UNCLOSED);

      setPrivateField(source, "pipeName", pipeName);
      setPrivateField(source, "creationTime", 1L);
      setPrivateField(source, "pipeNameWithCreationTime", resourcePipeName);
      setPrivateField(source, "dataRegionId", 2147483646);
      setPrivateField(source, "hasBeenStarted", true);
      setPrivateField(source, "isDbNameCoveredByPattern", true);
      setPrivateField(source, "historicalDataExtractionStartTime", -10L);
      setPrivateField(source, "historicalDataExtractionEndTime", 10L);
      setPrivateField(source, "sloppyTimeRange", looseTimeRange);
      ((Set<TsFileResource>) getPrivateField(source, "filteredTsFileResources")).add(resource);
      setPrivateField(
          source,
          "pendingQueue",
          new ArrayDeque<TsFileResource>(Collections.singletonList(resource)));
      manager.pinTsFileResource(resource, false, resourcePipeName);

      event = (PipeTsFileInsertionEvent) source.supply();
      Assert.assertNotNull(event);
      // The collector must not send this entire file without filtering after its close completes.
      Assert.assertEquals(shouldParseTime, event.shouldParseTime());
      Assert.assertEquals(!shouldParseTime, PipeEventCollector.canSkipParsing4TsFileEvent(event));
      if (!closed && !looseTimeRange) {
        resource.updateStartTime(device, -20);
        resource.updateEndTime(device, 20);
        resource.setStatusForTest(TsFileResourceStatus.NORMAL);
        Assert.assertTrue(event.shouldParseTime());
        Assert.assertFalse(PipeEventCollector.canSkipParsing4TsFileEvent(event));
      }
    } finally {
      if (event != null) {
        event.clearReferenceCount(getClass().getName());
      }
      source.close();
      manager.cleanPipeTsFileDir(pipeName);
      manager.cleanPipeTsFileDir(resourcePipeName);

      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  public void testGlobalTimeRangeRespectsHistoryEnable() throws Exception {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(PipeSourceConstant.SOURCE_START_TIME_KEY, "1000");
    attributes.put(PipeSourceConstant.SOURCE_HISTORY_ENABLE_KEY, Boolean.FALSE.toString());

    final PipeHistoricalDataRegionTsFileSource realtimeOnlySource =
        new PipeHistoricalDataRegionTsFileSource();
    realtimeOnlySource.validate(
        new PipeParameterValidator(new PipeParameters(new HashMap<>(attributes))));

    Assert.assertFalse((Boolean) getPrivateField(realtimeOnlySource, "isHistoricalSourceEnabled"));
    Assert.assertEquals(
        1000L,
        ((Long) getPrivateField(realtimeOnlySource, "historicalDataExtractionStartTime"))
            .longValue());

    final PipeHistoricalDataRegionTsFileSource defaultSource =
        new PipeHistoricalDataRegionTsFileSource();
    attributes.remove(PipeSourceConstant.SOURCE_HISTORY_ENABLE_KEY);
    defaultSource.validate(
        new PipeParameterValidator(new PipeParameters(new HashMap<>(attributes))));

    Assert.assertTrue((Boolean) getPrivateField(defaultSource, "isHistoricalSourceEnabled"));

    final PipeHistoricalDataRegionTsFileSource restartedSource =
        new PipeHistoricalDataRegionTsFileSource();
    attributes.put(PipeSourceConstant.SOURCE_HISTORY_ENABLE_KEY, Boolean.FALSE.toString());
    attributes.put(SystemConstant.RESTART_OR_NEWLY_ADDED_KEY, Boolean.TRUE.toString());
    restartedSource.validate(
        new PipeParameterValidator(new PipeParameters(new HashMap<>(attributes))));

    Assert.assertTrue((Boolean) getPrivateField(restartedSource, "isHistoricalSourceEnabled"));
  }

  @Test
  public void testMayTsFileContainUnprocessedDataUsesEqualOrAfterCoverage() throws Exception {
    final File tempDir = Files.createTempDirectory("pipeHistoricalProgressCoverage").toFile();

    try {
      assertMayTsFileContainUnprocessedData(
          tempDir,
          "superset.tsfile",
          hybridProgressIndex(
              iotProgressIndex(1, 100L, 2, 200L),
              new RecoverProgressIndex(-1, new SimpleProgressIndex(0, 10))),
          hybridProgressIndex(
              iotProgressIndex(1, 100L),
              new RecoverProgressIndex(-1, new SimpleProgressIndex(0, 9))),
          false);

      assertMayTsFileContainUnprocessedData(
          tempDir,
          "missing-dimension.tsfile",
          hybridProgressIndex(iotProgressIndex(1, 100L)),
          hybridProgressIndex(
              iotProgressIndex(1, 90L),
              new RecoverProgressIndex(-1, new SimpleProgressIndex(0, 10))),
          true);

      assertMayTsFileContainUnprocessedData(
          tempDir,
          "larger-iot.tsfile",
          hybridProgressIndex(
              iotProgressIndex(1, 100L, 2, 200L),
              new RecoverProgressIndex(-1, new SimpleProgressIndex(0, 10))),
          hybridProgressIndex(
              iotProgressIndex(1, 101L),
              new RecoverProgressIndex(-1, new SimpleProgressIndex(0, 10))),
          true);

      final ProgressIndex recoverProgressIndex =
          new RecoverProgressIndex(-1, new SimpleProgressIndex(0, 10));
      assertMayTsFileContainUnprocessedData(
          tempDir,
          "old-sequence-recover.tsfile",
          hybridProgressIndex(recoverProgressIndex, iotProgressIndex(1, 100L)),
          recoverProgressIndex,
          false);
    } finally {
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  public void testHistoricalTsFileQueryPriorityOrderDefaultsToTrue() {
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();

    source.validate(new PipeParameterValidator(new PipeParameters(new HashMap<>())));

    Assert.assertTrue(
        (Boolean) getPrivateField(source, "shouldOrderHistoricalTsFileByQueryPriority"));
  }

  @Test
  public void testHistoricalTsFileQueryPriorityOrderMatchesQueryCoverage() throws Exception {
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    final File tempDir = Files.createTempDirectory("pipeHistoricalTsFileOrder").toFile();

    try {
      final TsFileResource seqLowerVersionNewerFileTimestamp =
          createTsFileResource(tempDir, "300-1-0-0.tsfile");
      seqLowerVersionNewerFileTimestamp.setSeq(true);
      final TsFileResource seqSameVersionOlderFileTimestamp =
          createTsFileResource(tempDir, "100-2-0-0.tsfile");
      seqSameVersionOlderFileTimestamp.setSeq(true);
      final TsFileResource seqSameVersionNewerFileTimestamp =
          createTsFileResource(tempDir, "200-2-0-0.tsfile");
      seqSameVersionNewerFileTimestamp.setSeq(true);
      final TsFileResource seqHigherVersionOlderFileTimestamp =
          createTsFileResource(tempDir, "50-3-0-0.tsfile");
      seqHigherVersionOlderFileTimestamp.setSeq(true);
      final TsFileResource unseqLowerVersionOldestFileTimestamp =
          createTsFileResource(tempDir, "1-1-0-0.tsfile");
      unseqLowerVersionOldestFileTimestamp.setSeq(false);

      setPrivateField(source, "shouldOrderHistoricalTsFileByQueryPriority", true);
      setPrivateField(source, "shouldExtractInsertion", true);
      setPrivateField(source, "startIndex", MinimumProgressIndex.INSTANCE);

      final List<TsFileResource> resources =
          new ArrayList<>(
              Arrays.asList(
                  unseqLowerVersionOldestFileTimestamp,
                  seqHigherVersionOlderFileTimestamp,
                  seqSameVersionNewerFileTimestamp,
                  seqSameVersionOlderFileTimestamp,
                  seqLowerVersionNewerFileTimestamp));
      sortExtractedResources(source, resources);

      Assert.assertEquals(
          Arrays.asList(
              seqLowerVersionNewerFileTimestamp,
              seqSameVersionOlderFileTimestamp,
              seqSameVersionNewerFileTimestamp,
              seqHigherVersionOlderFileTimestamp,
              unseqLowerVersionOldestFileTimestamp),
          resources);
    } finally {
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  public void testHistoricalTsFileQueryPriorityOrderCanBeDisabled() throws Exception {
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    final PipeParameters parameters =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(
                    PipeSourceConstant.SOURCE_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_KEY,
                    Boolean.FALSE.toString());
              }
            });
    final File tempDir = Files.createTempDirectory("pipeHistoricalTsFileProgressOrder").toFile();

    try {
      source.validate(new PipeParameterValidator(parameters));
      final TsFileResource earlierProgressIndex = createTsFileResource(tempDir, "300-1-0-0.tsfile");
      earlierProgressIndex.updateProgressIndex(new SimpleProgressIndex(0, 1));
      final TsFileResource laterProgressIndex = createTsFileResource(tempDir, "100-1-0-0.tsfile");
      laterProgressIndex.updateProgressIndex(new SimpleProgressIndex(0, 2));

      setPrivateField(source, "shouldExtractInsertion", true);
      setPrivateField(source, "startIndex", MinimumProgressIndex.INSTANCE);

      final List<TsFileResource> resources =
          new ArrayList<>(Arrays.asList(laterProgressIndex, earlierProgressIndex));
      sortExtractedResources(source, resources);

      Assert.assertFalse(
          (Boolean) getPrivateField(source, "shouldOrderHistoricalTsFileByQueryPriority"));
      Assert.assertEquals(Arrays.asList(earlierProgressIndex, laterProgressIndex), resources);
    } finally {
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  public void testHistoricalTsFileQueryPriorityOrderCanBeDisabledByExtractorKey() {
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    final PipeParameters parameters =
        new PipeParameters(
            new HashMap<String, String>() {
              {
                put(
                    PipeSourceConstant.EXTRACTOR_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_KEY,
                    Boolean.FALSE.toString());
              }
            });

    source.validate(new PipeParameterValidator(parameters));

    Assert.assertFalse(
        (Boolean) getPrivateField(source, "shouldOrderHistoricalTsFileByQueryPriority"));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testQueryPriorityOrderProgressOnlyCoversSelectedResources() throws Exception {
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    final File tempDir = Files.createTempDirectory("pipeHistoricalTsFileSelectedProgress").toFile();

    try {
      final TsFileResource selectedResource = createTsFileResource(tempDir, "100-1-0-0.tsfile");
      selectedResource.updateProgressIndex(new SimpleProgressIndex(0, 1));
      final TsFileResource filteredResource = createTsFileResource(tempDir, "200-1-0-0.tsfile");
      filteredResource.updateProgressIndex(new SimpleProgressIndex(0, 100));

      ((Set<TsFileResource>) getPrivateField(source, "filteredTsFileResources"))
          .add(selectedResource);

      final List<TsFileResource> resources =
          new ArrayList<>(Arrays.asList(filteredResource, selectedResource));
      prepareResourcesForHistoricalTsFileQueryPriorityOrder(source, resources);

      Assert.assertEquals(Arrays.asList(selectedResource), resources);
      Assert.assertEquals(
          new SimpleProgressIndex(0, 1), getPrivateField(source, "maxHistoricalProgressIndex"));
      Assert.assertTrue(
          (Boolean) getPrivateField(source, "shouldReportMaxHistoricalProgressIndex"));
    } finally {
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  public void testQueryPriorityOrderPreparesIncrementalSafeProgressReports() throws Exception {
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    final File tempDir =
        Files.createTempDirectory("pipeHistoricalTsFileIncrementalProgress").toFile();

    try {
      final TsFileResource progress1 = createTsFileResource(tempDir, "1.tsfile");
      progress1.updateProgressIndex(new SimpleProgressIndex(0, 1));
      final TsFileResource progress2 = createTsFileResource(tempDir, "2.tsfile");
      progress2.updateProgressIndex(new SimpleProgressIndex(0, 2));
      final TsFileResource progress4 = createTsFileResource(tempDir, "4.tsfile");
      progress4.updateProgressIndex(new SimpleProgressIndex(0, 4));
      final TsFileResource progress3 = createTsFileResource(tempDir, "3.tsfile");
      progress3.updateProgressIndex(new SimpleProgressIndex(0, 3));
      final TsFileResource progress5 = createTsFileResource(tempDir, "5.tsfile");
      progress5.updateProgressIndex(new SimpleProgressIndex(0, 5));

      final List<TsFileResource> resources =
          new ArrayList<>(Arrays.asList(progress1, progress2, progress4, progress3, progress5));
      prepareProgressReportResourcesForHistoricalTsFileQueryPriorityOrder(source, resources);

      Assert.assertEquals(
          new HashSet<>(Arrays.asList(progress1, progress2, progress3, progress5)),
          getPrivateField(source, "historicalProgressReportResources"));
    } finally {
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  public void testQueryPriorityOrderPreparesSafeProgressReportsByTimePartition() throws Exception {
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    final File tempDir =
        Files.createTempDirectory("pipeHistoricalTsFilePartitionProgress").toFile();

    try {
      final TsFileResource partition0Progress100 =
          createTsFileResource(tempDir, 0L, "100-1-0-0.tsfile");
      partition0Progress100.updateProgressIndex(new SimpleProgressIndex(0, 100));
      final TsFileResource partition1Progress20 =
          createTsFileResource(tempDir, 1L, "20-1-0-0.tsfile");
      partition1Progress20.updateProgressIndex(new SimpleProgressIndex(0, 20));
      final List<TsFileResource> resources =
          new ArrayList<>(Arrays.asList(partition0Progress100, partition1Progress20));
      prepareProgressReportResourcesForHistoricalTsFileQueryPriorityOrder(source, resources);

      Assert.assertEquals(
          new HashSet<>(Arrays.asList(partition0Progress100, partition1Progress20)),
          getPrivateField(source, "historicalProgressReportResources"));
    } finally {
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  public void testQueryPriorityOrderReportsProgressAfterAllHistoricalResources() {
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    final ProgressIndex expectedProgressIndex = new SimpleProgressIndex(0, 10);

    setPrivateField(source, "hasBeenStarted", true);
    setPrivateField(source, "pipeName", "pipe");
    setPrivateField(source, "creationTime", 1L);
    setPrivateField(source, "dataRegionId", 1);
    setPrivateField(source, "pipeTaskMeta", new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1));
    setPrivateField(source, "pendingQueue", new ArrayDeque<TsFileResource>());
    setPrivateField(source, "maxHistoricalProgressIndex", expectedProgressIndex);
    setPrivateField(source, "shouldReportMaxHistoricalProgressIndex", true);

    final Event event = source.supply();

    Assert.assertTrue(event instanceof ProgressReportEvent);
    Assert.assertEquals(expectedProgressIndex, ((ProgressReportEvent) event).getProgressIndex());
    Assert.assertFalse((Boolean) getPrivateField(source, "shouldReportMaxHistoricalProgressIndex"));
  }

  @Test
  public void testRatisFilesWithoutPipeProgressAreNotCoveredByCheckpoint() throws Exception {
    final String originalConsensus =
        IoTDBDescriptor.getInstance().getConfig().getDataRegionConsensusProtocolClass();
    final File tempDir = Files.createTempDirectory("pipeHistoricalRatisCoverage").toFile();
    try {
      IoTDBDescriptor.getInstance()
          .getConfig()
          .setDataRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS);
      assertMayTsFileContainUnprocessedData(
          tempDir,
          "unknown-initial.tsfile",
          MinimumProgressIndex.INSTANCE,
          MinimumProgressIndex.INSTANCE,
          true);
      assertMayTsFileContainUnprocessedData(
          tempDir,
          "unknown-recovery.tsfile",
          new SimpleProgressIndex(0, 100),
          MinimumProgressIndex.INSTANCE,
          true);
      assertMayTsFileContainUnprocessedData(
          tempDir,
          "indexed-covered.tsfile",
          new SimpleProgressIndex(0, 100),
          new SimpleProgressIndex(0, 50),
          false);
      IoTDBDescriptor.getInstance()
          .getConfig()
          .setDataRegionConsensusProtocolClass(ConsensusFactory.IOT_CONSENSUS);
      assertMayTsFileContainUnprocessedData(
          tempDir,
          "other-consensus.tsfile",
          MinimumProgressIndex.INSTANCE,
          MinimumProgressIndex.INSTANCE,
          false);
    } finally {
      IoTDBDescriptor.getInstance()
          .getConfig()
          .setDataRegionConsensusProtocolClass(originalConsensus);
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  public void testMayTsFileContainUnprocessedDataUsesTimePartitionProgressCoverage()
      throws Exception {
    final File tempDir = Files.createTempDirectory("pipeHistoricalPartitionCoverage").toFile();

    try {
      final ProgressIndex startIndex =
          new TimePartitionProgressIndex(0L, new SimpleProgressIndex(0, 100));
      assertMayTsFileContainUnprocessedData(
          tempDir,
          0L,
          "partition-covered.tsfile",
          startIndex,
          new SimpleProgressIndex(0, 50),
          false);
      assertMayTsFileContainUnprocessedData(
          tempDir,
          1L,
          "partition-uncovered.tsfile",
          startIndex,
          new SimpleProgressIndex(0, 50),
          true);

      final ProgressIndex hybridStartIndex =
          hybridProgressIndex(
              startIndex, new RecoverProgressIndex(-1, new SimpleProgressIndex(0, 1)));
      assertMayTsFileContainUnprocessedData(
          tempDir,
          0L,
          "hybrid-partition-covered.tsfile",
          hybridStartIndex,
          new SimpleProgressIndex(0, 80),
          false);
    } finally {
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  public void testTsFileResourceCoveredByPattern() throws Exception {
    final File tempDir = Files.createTempDirectory("pipeHistoricalPatternCoverage").toFile();

    try {
      final PipeHistoricalDataRegionTsFileSource source =
          new PipeHistoricalDataRegionTsFileSource();
      final Method method =
          PipeHistoricalDataRegionTsFileSource.class.getDeclaredMethod(
              "isTsFileResourceCoveredByPattern", TsFileResource.class);
      method.setAccessible(true);

      final TsFileResource resource =
          createClosedTsFileResourceWithDevices(
              tempDir, "covered-pattern.tsfile", "root.sg.d1", "root.sg.d2");

      setPrivateField(source, "pipePattern", new PrefixPipePattern("root.sg"));
      Assert.assertTrue((Boolean) method.invoke(source, resource));

      setPrivateField(source, "pipePattern", new PrefixPipePattern("root.sg.d1"));
      Assert.assertFalse((Boolean) method.invoke(source, resource));
      Assert.assertFalse(
          (Boolean)
              method.invoke(
                  source,
                  createClosedTsFileResource(
                      tempDir, "empty-device.tsfile", new SimpleProgressIndex(0, 1))));
    } finally {
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  public void testFilterAndSortTsFilesUsingRestoredWindowStateProgressIndex() throws Exception {
    final File tempDir = Files.createTempDirectory("pipeHistoricalWindowStateOrder").toFile();

    try {
      final TimeWindowStateProgressIndex windowStateProgressIndex =
          new TimeWindowStateProgressIndex(
              Map.of(
                  "root.sg.d.completed", new Pair<Long, ByteBuffer>(100L, null),
                  "root.sg.d.open", new Pair<>(200L, ByteBuffer.wrap(new byte[] {1}))));
      final ProgressIndex wrappedProgressIndex =
          new StateProgressIndex(
              1L,
              Collections.emptyMap(),
              hybridProgressIndex(windowStateProgressIndex, new SimpleProgressIndex(0, 10)));
      final PipeTaskMeta restoredTaskMeta =
          roundTripTaskMeta(new PipeTaskMeta(wrappedProgressIndex, 1));

      final TsFileResource beforeWatermark =
          createClosedTsFileResource(tempDir, "50-1-0-0.tsfile", new SimpleProgressIndex(0, 11));
      final TsFileResource atWatermark =
          createClosedTsFileResource(tempDir, "90-1-0-0.tsfile", new SimpleProgressIndex(0, 2));
      final TsFileResource afterWatermark =
          createClosedTsFileResource(tempDir, "95-1-0-0.tsfile", new SimpleProgressIndex(0, 1));
      final PlainDeviceID device = new PlainDeviceID("root.sg.d");
      beforeWatermark.updateStartTime(device, 50L);
      beforeWatermark.updateEndTime(device, 99L);
      atWatermark.updateStartTime(device, 90L);
      atWatermark.updateEndTime(device, 100L);
      afterWatermark.updateStartTime(device, 95L);
      afterWatermark.updateEndTime(device, 101L);

      final PipeHistoricalDataRegionTsFileSource source =
          new PipeHistoricalDataRegionTsFileSource();
      final PipeParameters parameters =
          new PipeParameters(
              Map.of(
                  PipeSourceConstant.SOURCE_INCLUSION_KEY,
                  "data.insert",
                  PipeSourceConstant.SOURCE_HISTORY_TSFILE_ORDER_BY_QUERY_PRIORITY_KEY,
                  "false"));
      source.validate(new PipeParameterValidator(parameters));
      source.customize(
          parameters, () -> new PipeTaskSourceRuntimeEnvironment("test", 123, 1, restoredTaskMeta));
      final ProgressIndex restoredStartIndex =
          (ProgressIndex) getPrivateField(source, "startIndex");
      Assert.assertNotNull(
          restoredStartIndex
              .getProgressIndexByType(TimeWindowStateProgressIndex.class)
              .orElse(null));

      assertMayTsFileContainUnprocessedData(restoredStartIndex, beforeWatermark, false);
      assertMayTsFileContainUnprocessedData(restoredStartIndex, atWatermark, true);
      assertMayTsFileContainUnprocessedData(restoredStartIndex, afterWatermark, true);
      final List<TsFileResource> resources =
          new ArrayList<>(Arrays.asList(afterWatermark, atWatermark));
      sortExtractedResources(source, resources);

      Assert.assertEquals(Arrays.asList(atWatermark, afterWatermark), resources);
    } finally {
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  public void testMissingTsFileResourceDoesNotBlockHistoricalExtraction() throws Exception {
    final File tempDir = Files.createTempDirectory("pipeHistoricalMissingResource").toFile();

    try {
      final PipeHistoricalDataRegionTsFileSource source =
          new PipeHistoricalDataRegionTsFileSource();
      final TsFileResource resource = createTsFileResource(tempDir, "missing-resource.tsfile");
      resource.setTimeIndex(new FileTimeIndex());

      setPrivateField(source, "pipeName", "pipe");
      setPrivateField(source, "dataRegionId", 1);
      setPrivateField(source, "pipePattern", new PrefixPipePattern("root.**"));

      final Method mayOverlapMethod =
          PipeHistoricalDataRegionTsFileSource.class.getDeclaredMethod(
              "mayTsFileResourceOverlappedWithPattern", TsFileResource.class);
      mayOverlapMethod.setAccessible(true);
      Assert.assertTrue((Boolean) mayOverlapMethod.invoke(source, resource));

      final Method coveredMethod =
          PipeHistoricalDataRegionTsFileSource.class.getDeclaredMethod(
              "isTsFileResourceCoveredByPattern", TsFileResource.class);
      coveredMethod.setAccessible(true);
      Assert.assertFalse((Boolean) coveredMethod.invoke(source, resource));
    } finally {
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  private static class CanonicalPathFailingFile extends File {

    private final AtomicBoolean failPathResolution;

    private CanonicalPathFailingFile(final String path, final AtomicBoolean failPathResolution) {
      super(path);
      this.failPathResolution = failPathResolution;
    }

    @Override
    public File getParentFile() {
      final File parent = super.getParentFile();
      return parent == null
          ? null
          : new CanonicalPathFailingFile(parent.getPath(), failPathResolution);
    }

    @Override
    public String getCanonicalPath() throws IOException {
      if (failPathResolution.get()) {
        throw new IOException("mock path resolution failure");
      }
      return super.getCanonicalPath();
    }
  }

  private static void assertMayTsFileContainUnprocessedData(
      final File tempDir,
      final String fileName,
      final ProgressIndex startIndex,
      final ProgressIndex resourceProgressIndex,
      final boolean expected)
      throws Exception {
    assertMayTsFileContainUnprocessedData(
        startIndex, createClosedTsFileResource(tempDir, fileName, resourceProgressIndex), expected);
  }

  private static void assertMayTsFileContainUnprocessedData(
      final File tempDir,
      final long timePartitionId,
      final String fileName,
      final ProgressIndex startIndex,
      final ProgressIndex resourceProgressIndex,
      final boolean expected)
      throws Exception {
    assertMayTsFileContainUnprocessedData(
        startIndex,
        createClosedTsFileResource(tempDir, timePartitionId, fileName, resourceProgressIndex),
        expected);
  }

  private static void assertMayTsFileContainUnprocessedData(
      final ProgressIndex startIndex, final TsFileResource resource, final boolean expected)
      throws Exception {
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    setPrivateField(source, "pipeName", "pipe");
    setPrivateField(source, "dataRegionId", 1);
    setPrivateField(source, "startIndex", startIndex);

    final Method method =
        PipeHistoricalDataRegionTsFileSource.class.getDeclaredMethod(
            "mayTsFileContainUnprocessedData", TsFileResource.class);
    method.setAccessible(true);
    Assert.assertEquals(expected, method.invoke(source, resource));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testPendingTsFileInsertionCountExcludesProgressReportResources() throws Exception {
    final TestablePipeHistoricalDataRegionTsFileSource source =
        new TestablePipeHistoricalDataRegionTsFileSource();
    final Event expectedEvent = new Event() {};
    final File tempDir = Files.createTempDirectory("pipeHistoricalPendingTsFileCount").toFile();

    try {
      final TsFileResource progressReportResource =
          createTsFileResource(tempDir, "progress.tsfile");
      progressReportResource.updateProgressIndex(new SimpleProgressIndex(0, 1));
      final TsFileResource insertionResource = createTsFileResource(tempDir, "insertion.tsfile");
      insertionResource.updateProgressIndex(new SimpleProgressIndex(0, 2));
      final List<TsFileResource> pendingResources =
          Arrays.asList(progressReportResource, insertionResource);
      final Set<TsFileResource> insertionCandidates =
          (Set<TsFileResource>) getPrivateField(source, "filteredTsFileResources");
      insertionCandidates.add(insertionResource);

      source.setSuppliedEvent(expectedEvent);
      setPrivateField(source, "hasBeenStarted", true);
      setPrivateField(source, "pipeName", "pipe");
      setPrivateField(source, "creationTime", 1L);
      setPrivateField(source, "dataRegionId", 1);
      setPrivateField(source, "pipeTaskMeta", new PipeTaskMeta(MinimumProgressIndex.INSTANCE, 1));
      setPrivateField(source, "pendingQueue", new ArrayDeque<>(pendingResources));
      setPrivateField(source, "pendingQueueSize", pendingResources.size());
      setPrivateField(
          source,
          "pendingTsFileInsertionEventCount",
          PipeHistoricalDataRegionTsFileSource.countPendingTsFileInsertionEvents(
              pendingResources, insertionCandidates));

      Assert.assertEquals(2, source.getPendingQueueSize());
      Assert.assertEquals(1, source.getPendingTsFileInsertionEventCount());
      Assert.assertTrue(source.supply() instanceof ProgressReportEvent);
      Assert.assertEquals(1, source.getPendingQueueSize());
      Assert.assertEquals(1, source.getPendingTsFileInsertionEventCount());
      Assert.assertSame(expectedEvent, source.supply());
      Assert.assertEquals(0, source.getPendingQueueSize());
      Assert.assertEquals(0, source.getPendingTsFileInsertionEventCount());
    } finally {
      FileUtils.deleteFileOrDirectory(tempDir);
    }
  }

  @Test
  public void testCloseClearsPendingTsFileInsertionCount() throws Exception {
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    setPrivateField(source, "pendingQueue", new ArrayDeque<TsFileResource>());
    setPrivateField(source, "pendingQueueSize", 1);
    setPrivateField(source, "pendingTsFileInsertionEventCount", 1);
    setPrivateField(source, "isTerminateSignalSent", true);

    source.close();

    Assert.assertEquals(0, source.getPendingQueueSize());
    Assert.assertEquals(0, source.getPendingTsFileInsertionEventCount());
  }

  @Test
  public void testPendingCountGettersDoNotWaitForSourceMonitor() throws Exception {
    final PipeHistoricalDataRegionTsFileSource source = new PipeHistoricalDataRegionTsFileSource();
    final ExecutorService executorService = Executors.newFixedThreadPool(2);

    try {
      synchronized (source) {
        final Future<Integer> pendingQueueSize =
            executorService.submit(source::getPendingQueueSize);
        final Future<Integer> pendingTsFileInsertionEventCount =
            executorService.submit(source::getPendingTsFileInsertionEventCount);

        Assert.assertEquals(Integer.valueOf(0), pendingQueueSize.get(5, TimeUnit.SECONDS));
        Assert.assertEquals(
            Integer.valueOf(0), pendingTsFileInsertionEventCount.get(5, TimeUnit.SECONDS));
      }
    } finally {
      executorService.shutdownNow();
    }
  }

  private static class TestablePipeHistoricalDataRegionTsFileSource
      extends PipeHistoricalDataRegionTsFileSource {

    private Event suppliedEvent;

    private void setSuppliedEvent(final Event suppliedEvent) {
      this.suppliedEvent = suppliedEvent;
    }

    @Override
    protected Event supplyTsFileEvent(final TsFileResource resource) {
      return suppliedEvent;
    }
  }

  private static TsFileResource createTsFileResource(final File tempDir, final String fileName)
      throws IOException {
    final File file = new File(tempDir, fileName);
    Assert.assertTrue(file.createNewFile());
    return new TsFileResource(file);
  }

  private static TsFileResource createTsFileResource(
      final File tempDir, final long timePartitionId, final String fileName) throws IOException {
    final File regionDir = new File(tempDir, "1");
    final File partitionDir = new File(regionDir, String.valueOf(timePartitionId));
    Assert.assertTrue(partitionDir.exists() || partitionDir.mkdirs());
    return createTsFileResource(partitionDir, fileName);
  }

  private static TsFileResource createClosedTsFileResource(
      final File tempDir, final String fileName, final ProgressIndex progressIndex)
      throws Exception {
    final File file = new File(tempDir, fileName);
    Assert.assertTrue(file.createNewFile());

    final TsFileResource resource = new TsFileResource(file);
    resource.setStatusForTest(TsFileResourceStatus.NORMAL);
    resource.updateProgressIndex(progressIndex);
    return resource;
  }

  private static TsFileResource createClosedTsFileResource(
      final File tempDir,
      final long timePartitionId,
      final String fileName,
      final ProgressIndex progressIndex)
      throws IOException {
    final TsFileResource resource = createTsFileResource(tempDir, timePartitionId, fileName);
    resource.setStatusForTest(TsFileResourceStatus.NORMAL);
    resource.updateProgressIndex(progressIndex);
    return resource;
  }

  private static TsFileResource createClosedTsFileResourceWithDevices(
      final File tempDir, final String fileName, final String... devices) throws Exception {
    final TsFileResource resource =
        createClosedTsFileResource(tempDir, fileName, new SimpleProgressIndex(0, 1));
    for (final String device : devices) {
      final PlainDeviceID deviceID = new PlainDeviceID(device);
      resource.updateStartTime(deviceID, 0);
      resource.updateEndTime(deviceID, 1);
    }
    return resource;
  }

  private static ProgressIndex hybridProgressIndex(
      final ProgressIndex firstProgressIndex, final ProgressIndex... progressIndexes) {
    ProgressIndex result = new HybridProgressIndex(firstProgressIndex);
    for (final ProgressIndex progressIndex : progressIndexes) {
      result = result.updateToMinimumEqualOrIsAfterProgressIndex(progressIndex);
    }
    return result;
  }

  private static PipeTaskMeta roundTripTaskMeta(final PipeTaskMeta taskMeta) throws IOException {
    try (final PublicBAOS output = new PublicBAOS()) {
      taskMeta.serialize(output);
      return PipeTaskMeta.deserialize(
          PipeRuntimeMetaVersion.VERSION_2, ByteBuffer.wrap(output.getBuf(), 0, output.size()));
    }
  }

  private static IoTProgressIndex iotProgressIndex(
      final int firstPeerId, final long firstSearchIndex, final long... peerIdAndSearchIndexPairs) {
    final Map<Integer, Long> peerId2SearchIndex = new HashMap<>();
    peerId2SearchIndex.put(firstPeerId, firstSearchIndex);
    for (int i = 0; i < peerIdAndSearchIndexPairs.length; i += 2) {
      peerId2SearchIndex.put((int) peerIdAndSearchIndexPairs[i], peerIdAndSearchIndexPairs[i + 1]);
    }
    return new IoTProgressIndex(peerId2SearchIndex);
  }

  private static void sortExtractedResources(
      final PipeHistoricalDataRegionTsFileSource source, final List<TsFileResource> resources)
      throws ReflectiveOperationException {
    final Method method =
        PipeHistoricalDataRegionTsFileSource.class.getDeclaredMethod(
            "sortExtractedResources", List.class);
    method.setAccessible(true);
    method.invoke(source, resources);
  }

  private static void prepareResourcesForHistoricalTsFileQueryPriorityOrder(
      final PipeHistoricalDataRegionTsFileSource source, final List<TsFileResource> resources)
      throws ReflectiveOperationException {
    final Method method =
        PipeHistoricalDataRegionTsFileSource.class.getDeclaredMethod(
            "prepareResourcesForHistoricalTsFileQueryPriorityOrder", List.class);
    method.setAccessible(true);
    method.invoke(source, resources);
  }

  private static void prepareProgressReportResourcesForHistoricalTsFileQueryPriorityOrder(
      final PipeHistoricalDataRegionTsFileSource source, final List<TsFileResource> resources)
      throws ReflectiveOperationException {
    final Method method =
        PipeHistoricalDataRegionTsFileSource.class.getDeclaredMethod(
            "prepareProgressReportResourcesForHistoricalTsFileQueryPriorityOrder", List.class);
    method.setAccessible(true);
    method.invoke(source, resources);
  }

  private static Object getPrivateField(
      final PipeHistoricalDataRegionTsFileSource source, final String fieldName) {
    try {
      final Field field = PipeHistoricalDataRegionTsFileSource.class.getDeclaredField(fieldName);
      field.setAccessible(true);
      return field.get(source);
    } catch (final ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }

  private static void setPrivateField(
      final PipeHistoricalDataRegionTsFileSource source,
      final String fieldName,
      final Object value) {
    try {
      final Field field = PipeHistoricalDataRegionTsFileSource.class.getDeclaredField(fieldName);
      field.setAccessible(true);
      field.set(source, value);
    } catch (final ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }
}
