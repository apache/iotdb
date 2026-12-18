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

package org.apache.iotdb.db.storageengine.load.active;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.cluster.NodeStatus;
import org.apache.iotdb.commons.concurrent.IoTThreadFactory;
import org.apache.iotdb.commons.concurrent.threadpool.WrappedThreadPoolExecutor;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.rpc.TSStatusCode;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ActiveLoadTsFileLoaderTest {

  private final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  private File tempDir;
  private String originalFailDir;
  private long originalFailDirMaxSizeInBytes;
  private NodeStatus originalNodeStatus;
  private int originalDataNodeId;

  @Before
  public void setUp() throws Exception {
    tempDir = Files.createTempDirectory("active-load-retry").toFile();
    originalFailDir = config.getLoadActiveListeningFailDir();
    originalFailDirMaxSizeInBytes = config.getLoadActiveListeningFailDirMaxSizeInBytes();
    originalNodeStatus = CommonDescriptor.getInstance().getConfig().getNodeStatus();
    originalDataNodeId = config.getDataNodeId();
    config.setDataNodeId(1);
    CommonDescriptor.getInstance().getConfig().setNodeStatus(NodeStatus.Running);
    config.setLoadActiveListeningFailDir(new File(tempDir, "failed").getAbsolutePath());
  }

  @After
  public void tearDown() {
    config.setLoadActiveListeningFailDir(originalFailDir);
    config.setLoadActiveListeningFailDirMaxSizeInBytes(originalFailDirMaxSizeInBytes);
    CommonDescriptor.getInstance().getConfig().setNodeStatus(originalNodeStatus);
    config.setDataNodeId(originalDataNodeId);
    deleteRecursively(tempDir);
  }

  @Test
  public void testTemporaryUnavailableStatusDoesNotMoveFileToFailDir() throws Exception {
    final ActiveLoadTsFileLoader loader = new ActiveLoadTsFileLoader();
    final File tsFile = createTsFileWithCompanionFiles("retry.tsfile");
    final ActiveLoadPendingQueue.ActiveLoadEntry entry =
        new ActiveLoadPendingQueue.ActiveLoadEntry(
            tsFile.getAbsolutePath(), tempDir.getAbsolutePath(), false);

    invokeInitFailDirIfNecessary(loader);
    invokeHandleLoadFailure(
        loader,
        entry,
        new TSStatus(TSStatusCode.LOAD_TEMPORARY_UNAVAILABLE_EXCEPTION.getStatusCode())
            .setMessage("load conversion is temporarily unavailable"));

    Assert.assertTrue(tsFile.exists());
    Assert.assertTrue(new File(tsFile.getAbsolutePath() + TsFileResource.RESOURCE_SUFFIX).exists());
    Assert.assertTrue(new File(tsFile.getAbsolutePath() + ModificationFile.FILE_SUFFIX).exists());
    Assert.assertFalse(new File(config.getLoadActiveListeningFailDir(), tsFile.getName()).exists());
  }

  @Test
  public void testPipeLoadWithoutPersistedUserIdentityIsRejected() throws Exception {
    final Map<String, String> legacyPipeAttributes =
        ActiveLoadPathHelper.buildAttributes(
            null, null, null, null, null, true, AuthorityChecker.SUPER_USER);
    final File pipeGeneratedDir =
        ActiveLoadPathHelper.resolveTargetDir(tempDir, legacyPipeAttributes);
    Assert.assertTrue(pipeGeneratedDir.mkdirs());
    final File tsFile = new File(pipeGeneratedDir, "legacy-pipe.tsfile");
    Assert.assertTrue(tsFile.createNewFile());
    final ActiveLoadPendingQueue.ActiveLoadEntry entry =
        new ActiveLoadPendingQueue.ActiveLoadEntry(
            tsFile.getAbsolutePath(), tempDir.getAbsolutePath(), true);
    final IClientSession session = mock(IClientSession.class);
    final ActiveLoadTsFileLoader loader = new ActiveLoadTsFileLoader();
    final Method method =
        ActiveLoadTsFileLoader.class.getDeclaredMethod(
            "loadTsFile", ActiveLoadPendingQueue.ActiveLoadEntry.class, IClientSession.class);
    method.setAccessible(true);

    final TSStatus status = (TSStatus) method.invoke(loader, entry, session);

    Assert.assertEquals(TSStatusCode.NOT_LOGIN.getStatusCode(), status.getCode());
    verify(session, never()).setUsername(anyString());
  }

  @Test
  public void testUnmarkedLegacyPipeLoadWithConversionTaskIdIsRejected() throws Exception {
    final String conversionTaskId = "legacy-unmarked-pipe-task";
    final Map<String, String> legacyPipeAttributes =
        ActiveLoadPathHelper.buildAttributes(
            null,
            null,
            null,
            null,
            null,
            null,
            false,
            AuthorityChecker.SUPER_USER,
            conversionTaskId);
    final File taskDir =
        new File(
            ActiveLoadPathHelper.resolvePipeTransferTargetDir(tempDir, legacyPipeAttributes),
            ActiveLoadPathHelper.formatPipeTaskTransferDirectoryName(conversionTaskId));
    Assert.assertTrue(taskDir.mkdirs());
    final File tsFile = new File(taskDir, "legacy-unmarked-pipe.tsfile");
    Assert.assertTrue(tsFile.createNewFile());
    final Map<String, String> persistedAttributes =
        ActiveLoadPathHelper.parseAttributes(tsFile, tempDir);
    Assert.assertEquals(
        conversionTaskId,
        persistedAttributes.get(ActiveLoadPathHelper.PIPE_CONVERSION_TASK_ID_KEY));
    Assert.assertEquals(
        AuthorityChecker.SUPER_USER, persistedAttributes.get(ActiveLoadPathHelper.USER_KEY));
    Assert.assertFalse(
        persistedAttributes.containsKey(ActiveLoadPathHelper.PIPE_AUTHENTICATED_USER_KEY));
    final ActiveLoadPendingQueue.ActiveLoadEntry entry =
        new ActiveLoadPendingQueue.ActiveLoadEntry(
            tsFile.getAbsolutePath(),
            tempDir.getAbsolutePath(),
            false,
            persistedAttributes.get(ActiveLoadPathHelper.PIPE_CONVERSION_TASK_ID_KEY));
    final IClientSession session = mock(IClientSession.class);
    final ActiveLoadTsFileLoader loader = new ActiveLoadTsFileLoader();
    final Method method =
        ActiveLoadTsFileLoader.class.getDeclaredMethod(
            "loadTsFile", ActiveLoadPendingQueue.ActiveLoadEntry.class, IClientSession.class);
    method.setAccessible(true);

    final TSStatus status = (TSStatus) method.invoke(loader, entry, session);

    Assert.assertEquals(TSStatusCode.NOT_LOGIN.getStatusCode(), status.getCode());
    verify(session, never()).setUsername(anyString());
  }

  @Test
  public void testLegacyPipeLoadWithoutPipeFlagsOrTaskIdIsRejected() throws Exception {
    final Map<String, String> legacyPipeAttributes =
        ActiveLoadPathHelper.buildAttributes(
            null, null, null, null, null, null, false, AuthorityChecker.SUPER_USER);
    final File targetDir =
        ActiveLoadPathHelper.resolvePipeTransferTargetDir(tempDir, legacyPipeAttributes);
    Assert.assertTrue(targetDir.mkdirs());
    final File tsFile = new File(targetDir, "legacy-unmarked-pipe.tsfile");
    Assert.assertTrue(tsFile.createNewFile());
    final ActiveLoadPendingQueue.ActiveLoadEntry entry =
        new ActiveLoadPendingQueue.ActiveLoadEntry(
            tsFile.getAbsolutePath(), tempDir.getAbsolutePath(), false);
    final IClientSession session = mock(IClientSession.class);
    final ActiveLoadTsFileLoader loader = new ActiveLoadTsFileLoader();
    final Method method =
        ActiveLoadTsFileLoader.class.getDeclaredMethod(
            "loadTsFile", ActiveLoadPendingQueue.ActiveLoadEntry.class, IClientSession.class);
    method.setAccessible(true);

    final TSStatus status = (TSStatus) method.invoke(loader, entry, session);

    Assert.assertEquals(TSStatusCode.NOT_LOGIN.getStatusCode(), status.getCode());
    verify(session, never()).setUsername(anyString());
  }

  @Test
  public void testLegacyRawPipeUserSegmentDoesNotFallBackToRoot() throws Exception {
    final File targetDir = new File(tempDir, "user-root");
    Assert.assertTrue(targetDir.mkdirs());
    final File tsFile = new File(targetDir, "legacy-raw-pipe.tsfile");
    Assert.assertTrue(tsFile.createNewFile());
    final ActiveLoadPendingQueue.ActiveLoadEntry entry =
        new ActiveLoadPendingQueue.ActiveLoadEntry(
            tsFile.getAbsolutePath(), tempDir.getAbsolutePath(), false);
    final IClientSession session = mock(IClientSession.class);
    final ActiveLoadTsFileLoader loader = new ActiveLoadTsFileLoader();
    final Method method =
        ActiveLoadTsFileLoader.class.getDeclaredMethod(
            "loadTsFile", ActiveLoadPendingQueue.ActiveLoadEntry.class, IClientSession.class);
    method.setAccessible(true);

    final TSStatus status = (TSStatus) method.invoke(loader, entry, session);

    Assert.assertEquals(TSStatusCode.NOT_LOGIN.getStatusCode(), status.getCode());
    verify(session, never()).setUsername(anyString());
  }

  @Test
  public void testPermanentFailureStatusMovesFileToFailDir() throws Exception {
    final ActiveLoadTsFileLoader loader = new ActiveLoadTsFileLoader();
    final File tsFile = createTsFileWithCompanionFiles("failed.tsfile");
    final ActiveLoadPendingQueue.ActiveLoadEntry entry =
        new ActiveLoadPendingQueue.ActiveLoadEntry(
            tsFile.getAbsolutePath(), tempDir.getAbsolutePath(), false);

    invokeInitFailDirIfNecessary(loader);
    invokeHandleLoadFailure(
        loader,
        entry,
        new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode()).setMessage("permanent error"));

    final File failDir = new File(config.getLoadActiveListeningFailDir());
    Assert.assertFalse(tsFile.exists());
    final File[] failedGroups = failDir.listFiles(File::isDirectory);
    Assert.assertNotNull(failedGroups);
    Assert.assertEquals(1, failedGroups.length);
    final File failedGroup = failedGroups[0];
    Assert.assertTrue(new File(failedGroup, tsFile.getName()).exists());
    Assert.assertTrue(
        new File(failedGroup, tsFile.getName() + TsFileResource.RESOURCE_SUFFIX).exists());
    Assert.assertTrue(
        new File(failedGroup, tsFile.getName() + ModificationFile.FILE_SUFFIX).exists());
    Assert.assertTrue(new File(failedGroup, tsFile.getName() + ".load-failure").exists());
    final Properties failureInfo = new Properties();
    try (java.io.InputStream inputStream =
        Files.newInputStream(new File(failedGroup, tsFile.getName() + ".load-failure").toPath())) {
      failureInfo.load(inputStream);
    }
    Assert.assertEquals(tsFile.getAbsolutePath(), failureInfo.getProperty("activeLoadFile"));
    Assert.assertEquals(tempDir.getAbsolutePath(), failureInfo.getProperty("pendingDir"));
    Assert.assertEquals("false", failureInfo.getProperty("generatedByPipe"));
    Assert.assertEquals("false", failureInfo.getProperty("tableModel"));
  }

  @Test
  public void testFailureDirectoryMaxSizeKeepsNewestGroup() throws Exception {
    final File failDir = new File(config.getLoadActiveListeningFailDir());
    final File oldGroup = new File(failDir, "active-load-old");
    final File newestGroup = new File(failDir, "pipe-structure-newest");
    Files.createDirectories(oldGroup.toPath());
    Files.createDirectories(newestGroup.toPath());
    Files.write(new File(oldGroup, "old.tsfile").toPath(), new byte[4]);
    Files.write(new File(newestGroup, "new.tsfile").toPath(), new byte[12]);
    Files.setLastModifiedTime(oldGroup.toPath(), FileTime.fromMillis(1));
    Files.setLastModifiedTime(newestGroup.toPath(), FileTime.fromMillis(2));
    config.setLoadActiveListeningFailDirMaxSizeInBytes(10);

    Assert.assertTrue(ActiveLoadTsFileLoader.enforceFailureDirectoryMaxSize(failDir, newestGroup));

    Assert.assertFalse(oldGroup.exists());
    Assert.assertTrue(newestGroup.exists());
    Assert.assertEquals(12, Files.size(new File(newestGroup, "new.tsfile").toPath()));
  }

  @Test
  public void testFailureDirectoryMaxSizeKeepsSingleOversizedGroup() throws Exception {
    final File failDir = new File(config.getLoadActiveListeningFailDir());
    final File onlyGroup = new File(failDir, "pipe-structure-only");
    Files.createDirectories(onlyGroup.toPath());
    Files.write(new File(onlyGroup, "only.tsfile").toPath(), new byte[12]);
    config.setLoadActiveListeningFailDirMaxSizeInBytes(1);

    Assert.assertTrue(ActiveLoadTsFileLoader.enforceFailureDirectoryMaxSize(failDir, onlyGroup));

    Assert.assertTrue(onlyGroup.isDirectory());
    Assert.assertEquals(12, Files.size(new File(onlyGroup, "only.tsfile").toPath()));
  }

  @Test
  public void testCopyFailureFilePreservesArchiveAfterSourceDeletion() throws Exception {
    final File source = new File(tempDir, "source.tsfile");
    final File archived = new File(tempDir, "archived.tsfile");
    final byte[] contents = new byte[] {1, 2, 3};
    Files.write(source.toPath(), contents);

    ActiveLoadTsFileLoader.copyFailureFile(source.toPath(), archived.toPath());
    Files.delete(source.toPath());

    Assert.assertArrayEquals(contents, Files.readAllBytes(archived.toPath()));
  }

  @Test
  public void testCopyFailureFileRemainsIndependentWhenSourceChanges() throws Exception {
    final File source = new File(tempDir, "source.tsfile");
    final File archived = new File(tempDir, "archived.tsfile");
    final byte[] originalContents = new byte[] {1, 2, 3};
    final byte[] replacementContents = new byte[] {4, 5, 6};
    Files.write(source.toPath(), originalContents);

    ActiveLoadTsFileLoader.copyFailureFile(source.toPath(), archived.toPath());
    Files.write(source.toPath(), replacementContents);

    Assert.assertArrayEquals(originalContents, Files.readAllBytes(archived.toPath()));
    Assert.assertNotEquals(-1L, Files.mismatch(source.toPath(), archived.toPath()));
  }

  @Test
  public void testOversizedNewestFailureGroupStillDeletesSourceFiles() throws Exception {
    final ActiveLoadTsFileLoader loader = new ActiveLoadTsFileLoader();
    final File failDir = new File(config.getLoadActiveListeningFailDir());
    final File oldGroup = new File(failDir, "active-load-old");
    Files.createDirectories(oldGroup.toPath());
    Files.write(new File(oldGroup, "old.tsfile").toPath(), new byte[4]);
    config.setLoadActiveListeningFailDirMaxSizeInBytes(1);
    invokeInitFailDirIfNecessary(loader);

    final File tsFile = createTsFileWithCompanionFiles("oversized-failed.tsfile");
    invokeHandleLoadFailure(
        loader,
        new ActiveLoadPendingQueue.ActiveLoadEntry(
            tsFile.getAbsolutePath(), tempDir.getAbsolutePath(), false, null),
        new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode()).setMessage("permanent error"));

    Assert.assertFalse(oldGroup.exists());
    final File[] failedGroups = failDir.listFiles(File::isDirectory);
    Assert.assertNotNull(failedGroups);
    Assert.assertEquals(1, failedGroups.length);
    Assert.assertTrue(new File(failedGroups[0], tsFile.getName()).exists());
    for (final String suffix :
        new String[] {"", TsFileResource.RESOURCE_SUFFIX, ModificationFile.FILE_SUFFIX}) {
      Assert.assertFalse(new File(tsFile.getAbsolutePath() + suffix).exists());
    }
  }

  @Test
  public void testPruningFailureStillDeletesPublishedSourceFiles() throws Exception {
    final ActiveLoadTsFileLoader loader =
        new ActiveLoadTsFileLoader() {
          @Override
          boolean enforceFailureDirectoryMaxSizeBeforeSourceCleanup(
              final File failDirectory, final File newestGroup) {
            return false;
          }
        };
    invokeInitFailDirIfNecessary(loader);

    final File tsFile = createTsFileWithCompanionFiles("pruning-failed.tsfile");
    invokeHandleLoadFailure(
        loader,
        new ActiveLoadPendingQueue.ActiveLoadEntry(
            tsFile.getAbsolutePath(), tempDir.getAbsolutePath(), false, null),
        new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode()).setMessage("permanent error"));

    Assert.assertFalse(tsFile.exists());
    Assert.assertFalse(
        new File(tsFile.getAbsolutePath() + TsFileResource.RESOURCE_SUFFIX).exists());
    Assert.assertFalse(new File(tsFile.getAbsolutePath() + ModificationFile.FILE_SUFFIX).exists());
    final File[] failedGroups =
        new File(config.getLoadActiveListeningFailDir()).listFiles(File::isDirectory);
    Assert.assertNotNull(failedGroups);
    Assert.assertEquals(1, failedGroups.length);
    Assert.assertTrue(new File(failedGroups[0], tsFile.getName()).exists());
  }

  @Test
  public void testFailureDirectoryMaxSizeIsEnforcedDuringInitialization() throws Exception {
    final ActiveLoadTsFileLoader loader = new ActiveLoadTsFileLoader();
    final File failDir = new File(config.getLoadActiveListeningFailDir());
    final File oldGroup = new File(failDir, "active-load-old");
    final File newestGroup = new File(failDir, "pipe-structure-newest");
    Files.createDirectories(oldGroup.toPath());
    Files.createDirectories(newestGroup.toPath());
    Files.write(new File(oldGroup, "old.tsfile").toPath(), new byte[8]);
    Files.write(new File(newestGroup, "new.tsfile").toPath(), new byte[8]);
    Files.setLastModifiedTime(oldGroup.toPath(), FileTime.fromMillis(1));
    Files.setLastModifiedTime(newestGroup.toPath(), FileTime.fromMillis(2));
    config.setLoadActiveListeningFailDirMaxSizeInBytes(10);

    invokeInitFailDirIfNecessary(loader);

    Assert.assertFalse(oldGroup.exists());
    Assert.assertTrue(newestGroup.exists());
    Assert.assertEquals(8, Files.size(new File(newestGroup, "new.tsfile").toPath()));
  }

  @Test
  public void testPruningFailureGroupMakesSourceEligibleForLoading() throws Exception {
    final ActiveLoadTsFileLoader loader = new ActiveLoadTsFileLoader();
    final File oldTsFile = createTsFileWithCompanionFiles("pruned-failed.tsfile");
    final File oldGroup = writePublishedFailureGroup(oldTsFile, "active-load-pruned");
    Assert.assertTrue(loader.isFilePendingOrLoading(oldTsFile));

    config.setLoadActiveListeningFailDirMaxSizeInBytes(1);
    final File newTsFile = createTsFileWithCompanionFiles("new-failed.tsfile");
    invokeInitFailDirIfNecessary(loader);
    invokeHandleLoadFailure(
        loader,
        new ActiveLoadPendingQueue.ActiveLoadEntry(
            newTsFile.getAbsolutePath(), tempDir.getAbsolutePath(), false, null),
        new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode()).setMessage("permanent error"));

    Assert.assertFalse(oldGroup.exists());
    Assert.assertFalse(loader.isFilePendingOrLoading(oldTsFile));
  }

  @Test
  public void testPruningPipeStructureGroupMakesSourceEligibleForLoading() throws Exception {
    final ActiveLoadTsFileLoader loader = new ActiveLoadTsFileLoader();
    final File oldTsFile = createTsFileWithCompanionFiles("pruned-pipe-structure.tsfile");
    final File oldGroup = writePublishedFailureGroup(oldTsFile, "active-load-pruned");
    Assert.assertTrue(loader.isFilePendingOrLoading(oldTsFile));

    final File newestGroup =
        new File(config.getLoadActiveListeningFailDir(), "pipe-structure-newest");
    Assert.assertTrue(newestGroup.mkdirs());
    Files.write(new File(newestGroup, "new.tsfile").toPath(), new byte[] {1});
    config.setLoadActiveListeningFailDirMaxSizeInBytes(1);

    Assert.assertTrue(
        loader.enforceFailureDirectoryMaxSizeWithIndexInvalidation(
            new File(config.getLoadActiveListeningFailDir()), newestGroup));

    Assert.assertFalse(oldGroup.exists());
    Assert.assertTrue(newestGroup.isDirectory());
    Assert.assertFalse(loader.isFilePendingOrLoading(oldTsFile));
  }

  @Test
  public void testFailureDirectoryMaxSizeZeroIsUnlimited() throws Exception {
    final File failDir = new File(config.getLoadActiveListeningFailDir());
    final File newestGroup = new File(failDir, "active-load-newest");
    Files.createDirectories(newestGroup.toPath());
    Files.write(new File(newestGroup, "new.tsfile").toPath(), new byte[12]);
    config.setLoadActiveListeningFailDirMaxSizeInBytes(0);

    Assert.assertTrue(ActiveLoadTsFileLoader.enforceFailureDirectoryMaxSize(failDir, newestGroup));

    Assert.assertTrue(newestGroup.exists());
  }

  @Test
  public void testFailurePublicationPreservesSourcesWhenFailDirectoryIsUnavailable()
      throws Exception {
    final ActiveLoadTsFileLoader loader = new ActiveLoadTsFileLoader();
    final File tsFile = createTsFileWithCompanionFiles("unpublished.tsfile");
    final ActiveLoadPendingQueue.ActiveLoadEntry entry =
        new ActiveLoadPendingQueue.ActiveLoadEntry(
            tsFile.getAbsolutePath(), tempDir.getAbsolutePath(), false);
    invokeInitFailDirIfNecessary(loader);
    final File failDir = new File(config.getLoadActiveListeningFailDir());
    Files.delete(failDir.toPath());
    Assert.assertTrue(failDir.createNewFile());

    invokeHandleLoadFailure(
        loader,
        entry,
        new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode()).setMessage("permanent error"));
    for (final String suffix :
        new String[] {"", TsFileResource.RESOURCE_SUFFIX, ModificationFile.FILE_SUFFIX}) {
      Assert.assertTrue(
          "An unpublished group must retain every source",
          new File(tsFile.getAbsolutePath() + suffix).exists());
    }
    Assert.assertFalse(
        "Publication failure must remain retryable", loader.isFilePendingOrLoading(tsFile));

    Files.delete(failDir.toPath());
    Assert.assertTrue(failDir.mkdir());
    invokeHandleLoadFailure(
        loader,
        entry,
        new TSStatus(TSStatusCode.LOAD_FILE_ERROR.getStatusCode()).setMessage("permanent error"));
    Assert.assertFalse(tsFile.exists());
    Assert.assertEquals(1, failDir.listFiles(File::isDirectory).length);
  }

  @Test
  public void testStopClearsPendingFilesForRestart() throws Exception {
    final ActiveLoadTsFileLoader loader = new ActiveLoadTsFileLoader();
    final Field pendingQueueField = ActiveLoadTsFileLoader.class.getDeclaredField("pendingQueue");
    pendingQueueField.setAccessible(true);
    final ActiveLoadPendingQueue pendingQueue =
        (ActiveLoadPendingQueue) pendingQueueField.get(loader);
    final String tsFilePath = new File(tempDir, "pending.tsfile").getAbsolutePath();
    Assert.assertTrue(pendingQueue.enqueue(tsFilePath, tempDir.getAbsolutePath(), false));
    Assert.assertTrue(loader.isFilePendingOrLoading(new File(tsFilePath)));

    // A loader restart reuses this queue. Stale pending membership otherwise makes the scanner
    // believe the on-disk TsFile is already scheduled and it will never enqueue it again.
    loader.stop();

    Assert.assertFalse(loader.isFilePendingOrLoading(new File(tsFilePath)));
    Assert.assertTrue(pendingQueue.isEmpty());
  }

  @Test
  public void testFailedFileIsNotRequeuedUntilPendingStateIsCleared() {
    final ActiveLoadPendingQueue pendingQueue = new ActiveLoadPendingQueue();
    final String tsFilePath = new File(tempDir, "failed-pending.tsfile").getAbsolutePath();
    Assert.assertTrue(pendingQueue.enqueue(tsFilePath, tempDir.getAbsolutePath(), false));
    Assert.assertNotNull(pendingQueue.dequeueFromPending());

    pendingQueue.markFileFailed(tsFilePath);
    pendingQueue.removeFromLoading(tsFilePath);

    Assert.assertTrue(pendingQueue.isFilePendingOrLoading(tsFilePath));
    Assert.assertFalse(pendingQueue.enqueue(tsFilePath, tempDir.getAbsolutePath(), false));
    pendingQueue.clearPending();
    Assert.assertFalse(pendingQueue.isFilePendingOrLoading(tsFilePath));
  }

  @Test
  public void testPublishedFailureGroupSuppressesUnchangedSourceAfterLoaderRestart()
      throws Exception {
    final File tsFile = createTsFileWithCompanionFiles("restart-failed.tsfile");
    final File resourceFile = new File(tsFile.getAbsolutePath() + TsFileResource.RESOURCE_SUFFIX);
    Files.writeString(resourceFile.toPath(), "original resource");
    final File failedGroup = writePublishedFailureGroup(tsFile, "active-load-recovered");

    final ActiveLoadTsFileLoader restartedLoader = new ActiveLoadTsFileLoader();
    Assert.assertTrue(
        "A published failure group must prevent an unchanged active source from being loaded again",
        restartedLoader.isFilePendingOrLoading(tsFile));

    final FileTime originalModifiedTime = Files.getLastModifiedTime(resourceFile.toPath());
    Files.writeString(resourceFile.toPath(), "replaced resource");
    Files.setLastModifiedTime(resourceFile.toPath(), originalModifiedTime);
    final File publishedResource = new File(failedGroup, resourceFile.getName());
    Assert.assertNotEquals(-1L, Files.mismatch(resourceFile.toPath(), publishedResource.toPath()));
    Assert.assertEquals(publishedResource.length(), resourceFile.length());
    Assert.assertEquals(originalModifiedTime, Files.getLastModifiedTime(resourceFile.toPath()));
    Assert.assertFalse(
        "A same-sized replacement preserving mtime must be eligible for loading",
        restartedLoader.isFilePendingOrLoading(tsFile));
  }

  @Test
  public void testFailureIndexRetriesWhenFailDirectoryBecomesAvailable() throws Exception {
    final File tsFile = createTsFileWithCompanionFiles("late-fail-dir.tsfile");
    final File failDir = new File(config.getLoadActiveListeningFailDir());
    final ActiveLoadTsFileLoader restartedLoader = new ActiveLoadTsFileLoader();

    Assert.assertFalse("The fail directory is absent at the first scan", failDir.exists());
    Assert.assertFalse(restartedLoader.isFilePendingOrLoading(tsFile));

    Assert.assertTrue(failDir.mkdirs());
    writePublishedFailureGroup(tsFile, "active-load-late");

    Assert.assertTrue(
        "A failed index scan must retry after the fail directory becomes available",
        restartedLoader.isFilePendingOrLoading(tsFile));
  }

  private File writePublishedFailureGroup(final File tsFile, final String groupName)
      throws Exception {
    final File failedGroup = new File(config.getLoadActiveListeningFailDir(), groupName);
    Assert.assertTrue(failedGroup.mkdirs());
    for (final String suffix :
        new String[] {"", TsFileResource.RESOURCE_SUFFIX, ModificationFile.FILE_SUFFIX}) {
      final File sourceFile = new File(tsFile.getAbsolutePath() + suffix);
      Files.copy(sourceFile.toPath(), new File(failedGroup, sourceFile.getName()).toPath());
    }
    final Properties failureInfo = new Properties();
    failureInfo.setProperty("activeLoadFile", tsFile.getAbsolutePath());
    try (java.io.OutputStream outputStream =
        Files.newOutputStream(new File(failedGroup, tsFile.getName() + ".load-failure").toPath())) {
      failureInfo.store(outputStream, "test failure metadata");
    }
    return failedGroup;
  }

  @Test
  public void testPendingEntryRetainsConversionTaskId() {
    final ActiveLoadPendingQueue pendingQueue = new ActiveLoadPendingQueue();
    final String tsFilePath = new File(tempDir, "task.tsfile").getAbsolutePath();
    Assert.assertTrue(
        pendingQueue.enqueue(tsFilePath, tempDir.getAbsolutePath(), true, "conversion-task"));

    final ActiveLoadPendingQueue.ActiveLoadEntry entry = pendingQueue.dequeueFromPending();
    Assert.assertNotNull(entry);
    Assert.assertEquals("conversion-task", entry.getConversionTaskId());
    pendingQueue.removeFromLoading(tsFilePath);
  }

  @Test
  public void testFileQueuedDuringLastEmptyPollIsProcessed() throws Exception {
    assertLastEmptyPollHandoff(false);
  }

  @Test
  public void testStopDoesNotRestartRetiringWorker() throws Exception {
    assertLastEmptyPollHandoff(true);
  }

  private void assertLastEmptyPollHandoff(final boolean stop) throws Exception {
    final long originalInterval = config.getLoadActiveListeningCheckIntervalSeconds();
    final int originalMaxThreads = config.getLoadActiveListeningMaxThreadNum();
    final ActiveLoadTsFileLoader loader = new ActiveLoadTsFileLoader();
    final CountDownLatch lastEmptyPoll = new CountDownLatch(1);
    final CountDownLatch releasePoll = new CountDownLatch(1);
    final AtomicInteger emptyPolls = new AtomicInteger();
    final AtomicReference<Throwable> workerFailure = new AtomicReference<>();
    final WrappedThreadPoolExecutor executor =
        new WrappedThreadPoolExecutor(
            1,
            1,
            0,
            TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(),
            new IoTThreadFactory("active-load-retirement-test"),
            "active-load-retirement-test") {
          @Override
          protected void afterExecute(final Runnable task, final Throwable failure) {
            if (failure != null) {
              workerFailure.compareAndSet(null, failure);
            }
            super.afterExecute(task, failure);
          }
        };
    executorReference(loader).set(executor);
    final ActiveLoadPendingQueue pendingQueue =
        new ActiveLoadPendingQueue() {
          @Override
          public ActiveLoadEntry dequeueFromPending() {
            final ActiveLoadEntry entry = super.dequeueFromPending();
            // Interval zero gives two empty polls. Pause after the last dequeue has released
            // the queue lock, so enqueue races with retirement rather than an ordinary poll.
            if (entry == null && emptyPolls.incrementAndGet() == 2) {
              lastEmptyPoll.countDown();
              try {
                Assert.assertTrue(releasePoll.await(30, TimeUnit.SECONDS));
              } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
              }
            }
            return entry;
          }
        };
    final Field queueField = ActiveLoadTsFileLoader.class.getDeclaredField("pendingQueue");
    queueField.setAccessible(true);
    queueField.set(loader, pendingQueue);
    config.setLoadActiveListeningCheckIntervalSeconds(0);
    config.setLoadActiveListeningMaxThreadNum(1);
    try {
      // Missing files exercise scheduling and failure cleanup without starting a database.
      loader.tryTriggerTsFileLoad(
          new File(tempDir, "first.tsfile").getAbsolutePath(),
          tempDir.getAbsolutePath(),
          false,
          null);
      Assert.assertTrue(lastEmptyPoll.await(30, TimeUnit.SECONDS));
      Assert.assertEquals(1, executor.getActiveCount());
      final File next = new File(tempDir, "next.tsfile");
      loader.tryTriggerTsFileLoad(next.getAbsolutePath(), tempDir.getAbsolutePath(), false, null);
      Assert.assertTrue(loader.isFilePendingOrLoading(next));
      if (stop) {
        loader.stop();
        Assert.assertNull(executorReference(loader).get());
        Assert.assertTrue(executor.isTerminated());
        Assert.assertTrue(pendingQueue.isEmpty());
      } else {
        releasePoll.countDown();
        Awaitility.await()
            .atMost(10, TimeUnit.SECONDS)
            .untilAsserted(() -> Assert.assertFalse(loader.isFilePendingOrLoading(next)));
        Assert.assertTrue(pendingQueue.isEmpty());
      }
    } finally {
      releasePoll.countDown();
      loader.stop();
      config.setLoadActiveListeningCheckIntervalSeconds(originalInterval);
      config.setLoadActiveListeningMaxThreadNum(originalMaxThreads);
      Assert.assertNull(String.valueOf(workerFailure.get()), workerFailure.get());
    }
  }

  @Test
  public void testConcurrentEnqueuesCountTasksThatHaveNotStarted() throws Exception {
    final int originalMaxThreads = config.getLoadActiveListeningMaxThreadNum();
    final ActiveLoadTsFileLoader loader = new ActiveLoadTsFileLoader();
    final WrappedThreadPoolExecutor executor = mock(WrappedThreadPoolExecutor.class);
    // Submitted tasks remain queued: getActiveCount() alone would schedule too many workers.
    when(executor.getActiveCount()).thenReturn(0);
    when(executor.getCorePoolSize()).thenReturn(2);
    when(executor.awaitTermination(30, TimeUnit.SECONDS)).thenReturn(true);
    executorReference(loader).set(executor);
    config.setLoadActiveListeningMaxThreadNum(2);
    final ExecutorService producers = Executors.newFixedThreadPool(4);
    try {
      final List<Future<?>> enqueues = new ArrayList<>();
      for (int i = 0; i < 8; i++) {
        final File source = new File(tempDir, "queued-" + i + ".tsfile");
        enqueues.add(
            producers.submit(
                () ->
                    loader.tryTriggerTsFileLoad(
                        source.getAbsolutePath(), tempDir.getAbsolutePath(), false, null)));
      }
      for (final Future<?> enqueue : enqueues) {
        enqueue.get(10, TimeUnit.SECONDS);
      }
      verify(executor, times(2)).execute(any(Runnable.class));
    } finally {
      producers.shutdownNow();
      loader.stop();
      config.setLoadActiveListeningMaxThreadNum(originalMaxThreads);
      Assert.assertTrue(producers.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @SuppressWarnings("unchecked")
  private AtomicReference<WrappedThreadPoolExecutor> executorReference(
      final ActiveLoadTsFileLoader loader) throws Exception {
    final Field field = ActiveLoadTsFileLoader.class.getDeclaredField("activeLoadExecutor");
    field.setAccessible(true);
    return (AtomicReference<WrappedThreadPoolExecutor>) field.get(loader);
  }

  private File createTsFileWithCompanionFiles(final String fileName) throws Exception {
    final File tsFile = new File(tempDir, fileName);
    Assert.assertTrue(tsFile.createNewFile());
    Assert.assertTrue(
        new File(tsFile.getAbsolutePath() + TsFileResource.RESOURCE_SUFFIX).createNewFile());
    Assert.assertTrue(
        new File(tsFile.getAbsolutePath() + ModificationFile.FILE_SUFFIX).createNewFile());
    return tsFile;
  }

  private void invokeInitFailDirIfNecessary(final ActiveLoadTsFileLoader loader) throws Exception {
    final Method method = ActiveLoadTsFileLoader.class.getDeclaredMethod("initFailDirIfNecessary");
    method.setAccessible(true);
    method.invoke(loader);
  }

  private void invokeHandleLoadFailure(
      final ActiveLoadTsFileLoader loader,
      final ActiveLoadPendingQueue.ActiveLoadEntry entry,
      final TSStatus status)
      throws Exception {
    final Method method =
        ActiveLoadTsFileLoader.class.getDeclaredMethod(
            "handleLoadFailure", ActiveLoadPendingQueue.ActiveLoadEntry.class, TSStatus.class);
    method.setAccessible(true);
    method.invoke(loader, entry, status);
  }

  private static void deleteRecursively(final File file) {
    if (file == null || !file.exists()) {
      return;
    }
    final File[] children = file.listFiles();
    if (children != null) {
      for (final File child : children) {
        deleteRecursively(child);
      }
    }
    Assert.assertTrue(file.delete());
  }
}
