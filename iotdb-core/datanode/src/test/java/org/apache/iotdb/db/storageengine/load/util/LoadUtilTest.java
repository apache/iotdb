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

package org.apache.iotdb.db.storageengine.load.util;

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.DiskSpaceInsufficientException;
import org.apache.iotdb.commons.utils.JVMCommonUtils;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.modification.v1.ModificationFileV1;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.load.active.ActiveLoadPathHelper;
import org.apache.iotdb.db.storageengine.load.disk.ILoadDiskSelector;

import org.apache.tsfile.write.writer.TsFileIOWriter;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest(JVMCommonUtils.class)
public class LoadUtilTest {

  private final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  private String[] originalListeningDirs;
  private boolean originalRequireUserIdentity;
  private File tempDir;
  private File sourceDir;
  private File targetDir;

  @Before
  public void setUp() throws Exception {
    tempDir = Files.createTempDirectory("load-util").toFile();
    sourceDir = new File(tempDir, "source");
    targetDir = new File(tempDir, "target");
    Assert.assertTrue(sourceDir.mkdirs());
    Assert.assertTrue(targetDir.mkdirs());
    originalListeningDirs = config.getLoadActiveListeningDirs();
    originalRequireUserIdentity = config.isLoadRequireUserIdentity();
    config.setLoadActiveListeningDirs(new String[] {targetDir.getAbsolutePath()});
    LoadUtil.updateLoadDiskSelector();
  }

  @After
  public void tearDown() {
    config.setLoadActiveListeningDirs(originalListeningDirs);
    config.setLoadRequireUserIdentity(originalRequireUserIdentity);
    LoadUtil.updateLoadDiskSelector();
    deleteRecursively(tempDir);
  }

  @Test
  public void testSelectActiveLoadDirectoryFollowsReloadedListeningDirs() throws Exception {
    Assert.assertEquals(
        targetDir.getAbsolutePath(), LoadUtil.selectActiveLoadDirectory().getAbsolutePath());

    final File reloadedDir = new File(tempDir, "reloaded");
    Assert.assertTrue(reloadedDir.mkdirs());
    config.setLoadActiveListeningDirs(new String[] {reloadedDir.getAbsolutePath()});
    LoadUtil.updateLoadDiskSelector();

    Assert.assertEquals(
        reloadedDir.getAbsolutePath(), LoadUtil.selectActiveLoadDirectory().getAbsolutePath());
  }

  @Test
  public void testTransferFileLinksTheSourceInsteadOfCopyingIt() throws Exception {
    final File source = new File(sourceDir, "link-me.tsfile");
    Files.write(source.toPath(), "the payload".getBytes(StandardCharsets.UTF_8));
    final File target = new File(targetDir, "link-me.tsfile");

    LoadUtil.transferFile(source, target, true);

    Assert.assertTrue(target.isFile());
    Assert.assertArrayEquals(
        Files.readAllBytes(source.toPath()), Files.readAllBytes(target.toPath()));
    // A link, not a copy: both paths name the same file on disk, and deleting one keeps the other.
    Assert.assertTrue(
        "the transfer must link the source when the file system allows it",
        Files.isSameFile(source.toPath(), target.toPath()));
    Assert.assertTrue(source.delete());
    Assert.assertTrue(target.isFile());
  }

  @Test
  public void testAsyncLoadValidatesCompleteBatchBeforeTransfer() throws Exception {
    final File validTsFile = createCompletedTsFile("valid.tsfile");
    final File invalidTsFile = new File(sourceDir, "invalid.tsfile");
    Files.write(invalidTsFile.toPath(), "invalid".getBytes(StandardCharsets.UTF_8));

    Assert.assertFalse(
        LoadUtil.loadTsFileAsyncToActiveDir(Arrays.asList(validTsFile, invalidTsFile), null, true));
    Assert.assertTrue(validTsFile.exists());
    Assert.assertTrue(invalidTsFile.exists());
    Assert.assertEquals(0, targetDir.listFiles().length);
  }

  @Test
  public void testPipeAsyncLoadReportsInvalidTsFileAndKeepsSources() throws Exception {
    final File invalidTsFile = new File(sourceDir, "invalid.tsfile");
    final File resourceFile =
        new File(invalidTsFile.getAbsolutePath() + TsFileResource.RESOURCE_SUFFIX);
    Files.write(invalidTsFile.toPath(), "invalid".getBytes(StandardCharsets.UTF_8));
    Files.write(resourceFile.toPath(), "resource".getBytes(StandardCharsets.UTF_8));

    try {
      LoadUtil.loadFilesToActiveDir(
          null,
          Arrays.asList(resourceFile.getAbsolutePath(), invalidTsFile.getAbsolutePath()),
          true);
      Assert.fail("Expected invalid TsFile error");
    } catch (final IOException e) {
      Assert.assertEquals(
          String.format(
              DataNodeQueryMessages.THE_FILE_S_IS_NOT_A_VALID_TSFILE_PLEASE_CHECK_THE_INPUT_FILE,
              invalidTsFile.getAbsolutePath()),
          e.getMessage());
    }

    Assert.assertTrue(invalidTsFile.exists());
    Assert.assertTrue(resourceFile.exists());
    Assert.assertEquals(0, targetDir.listFiles().length);
  }

  @Test
  public void testPipeAsyncLoadUsesSelectedDiskThresholdAcrossMultipleDisks() throws Exception {
    final File healthyPendingDir = new File(tempDir, "healthy-pending");
    final File lowSpacePendingDir = new File(tempDir, "low-space-pending");
    Assert.assertTrue(healthyPendingDir.mkdirs());
    Assert.assertTrue(lowSpacePendingDir.mkdirs());
    config.setLoadActiveListeningDirs(
        new String[] {healthyPendingDir.getAbsolutePath(), lowSpacePendingDir.getAbsolutePath()});
    final File tsFile = createCompletedTsFile("multi-disk.tsfile");
    final Map<String, String> attributes =
        new HashMap<>(Collections.singletonMap(ActiveLoadPathHelper.USER_KEY, "pipe"));
    PowerMockito.mockStatic(JVMCommonUtils.class);
    PowerMockito.when(JVMCommonUtils.hasSpace(anyString())).thenReturn(true);
    final double minimumFreeRatio =
        CommonDescriptor.getInstance().getConfig().getDiskSpaceWarningThreshold() + 0.05;
    PowerMockito.when(JVMCommonUtils.getDiskFreeRatio(healthyPendingDir.getAbsolutePath()))
        .thenReturn(minimumFreeRatio + 0.05);
    PowerMockito.when(JVMCommonUtils.getDiskFreeRatio(lowSpacePendingDir.getAbsolutePath()))
        .thenReturn(minimumFreeRatio - 0.01);
    final String originalStrategy = config.getLoadDiskSelectStrategy();
    config.setLoadDiskSelectStrategy(
        ILoadDiskSelector.LoadDiskSelectorType.MIN_IO_FIRST.getValue());
    LoadUtil.updateLoadDiskSelector();

    try {
      Assert.assertTrue(
          LoadUtil.loadFilesToActiveDir(
              attributes, Collections.singletonList(tsFile.getAbsolutePath()), true));
      Assert.assertFalse(tsFile.exists());
      Assert.assertNotNull(findTsFile(healthyPendingDir));
      Assert.assertNull(findTsFile(lowSpacePendingDir));
    } finally {
      config.setLoadDiskSelectStrategy(originalStrategy);
      PowerMockito.when(JVMCommonUtils.hasSpace(anyString())).thenReturn(true);
    }
  }

  @Test
  public void testPipeAsyncLoadRejectsWhenAllListeningDisksAreBelowThreshold() throws Exception {
    final File firstLowSpacePendingDir = new File(tempDir, "first-low-space-pending");
    final File secondLowSpacePendingDir = new File(tempDir, "second-low-space-pending");
    Assert.assertTrue(firstLowSpacePendingDir.mkdirs());
    Assert.assertTrue(secondLowSpacePendingDir.mkdirs());
    config.setLoadActiveListeningDirs(
        new String[] {
          firstLowSpacePendingDir.getAbsolutePath(), secondLowSpacePendingDir.getAbsolutePath()
        });
    final File tsFile = createCompletedTsFile("all-disks-low.tsfile");
    final Map<String, String> attributes =
        new HashMap<>(Collections.singletonMap(ActiveLoadPathHelper.USER_KEY, "pipe"));
    PowerMockito.mockStatic(JVMCommonUtils.class);
    PowerMockito.when(JVMCommonUtils.hasSpace(anyString())).thenReturn(true);
    final double minimumFreeRatio =
        CommonDescriptor.getInstance().getConfig().getDiskSpaceWarningThreshold() + 0.05;
    PowerMockito.when(JVMCommonUtils.getDiskFreeRatio(firstLowSpacePendingDir.getAbsolutePath()))
        .thenReturn(minimumFreeRatio);
    PowerMockito.when(JVMCommonUtils.getDiskFreeRatio(secondLowSpacePendingDir.getAbsolutePath()))
        .thenReturn(minimumFreeRatio - 0.01);
    final String originalStrategy = config.getLoadDiskSelectStrategy();
    config.setLoadDiskSelectStrategy(
        ILoadDiskSelector.LoadDiskSelectorType.MIN_IO_FIRST.getValue());
    LoadUtil.updateLoadDiskSelector();

    try {
      LoadUtil.loadFilesToActiveDir(
          attributes, Collections.singletonList(tsFile.getAbsolutePath()), true);
      Assert.fail("Expected insufficient disk space");
    } catch (DiskSpaceInsufficientException expected) {
      Assert.assertTrue(tsFile.exists());
    } finally {
      config.setLoadDiskSelectStrategy(originalStrategy);
      PowerMockito.when(JVMCommonUtils.hasSpace(anyString())).thenReturn(true);
    }
  }

  @Test
  public void testTransferFilesKeepsSameNamedGroupsIsolatedAndDeletesSourcesAfterHandoff()
      throws Exception {
    final List<File> sourceFiles = createTsFileAndCompanions();
    LoadUtil.transferFilesToActiveDir(targetDir, sourceFiles, true);

    for (final File sourceFile : sourceFiles) {
      Files.write(
          sourceFile.toPath(), ("second-" + sourceFile.getName()).getBytes(StandardCharsets.UTF_8));
    }
    LoadUtil.transferFilesToActiveDir(targetDir, sourceFiles, true);

    final File[] transferDirs = targetDir.listFiles(File::isDirectory);
    Assert.assertNotNull(transferDirs);
    Assert.assertEquals(2, transferDirs.length);
    for (final File sourceFile : sourceFiles) {
      Assert.assertFalse(sourceFile.exists());
    }

    final Set<String> transferredPrefixes = new HashSet<>();
    for (final File transferDir : transferDirs) {
      final File tsFile = new File(transferDir, "1-0-0-0.tsfile");
      final String tsFileContent =
          new String(Files.readAllBytes(tsFile.toPath()), StandardCharsets.UTF_8);
      final String prefix = tsFileContent.startsWith("second-") ? "second-" : "";
      transferredPrefixes.add(prefix);
      for (final File sourceFile : sourceFiles) {
        final File transferredFile = new File(transferDir, sourceFile.getName());
        Assert.assertTrue(transferredFile.exists());
        Assert.assertArrayEquals(
            (prefix + sourceFile.getName()).getBytes(StandardCharsets.UTF_8),
            Files.readAllBytes(transferredFile.toPath()));
      }
    }
    Assert.assertEquals(new HashSet<>(Arrays.asList("", "second-")), transferredPrefixes);
  }

  @Test
  public void testTransferFailureDoesNotDeleteSources() throws Exception {
    final List<File> sourceFiles = createTsFileAndCompanions();
    // A regular file cannot contain the temporary transfer directory, forcing handoff to fail
    // before ownership of any source file can be released.
    final File invalidTargetDir = new File(tempDir, "target-file");
    Assert.assertTrue(invalidTargetDir.createNewFile());

    try {
      LoadUtil.transferFilesToActiveDir(invalidTargetDir, sourceFiles, true);
      Assert.fail("Expected IOException");
    } catch (final IOException ignored) {
      // expected
    }

    for (final File sourceFile : sourceFiles) {
      Assert.assertTrue(sourceFile.exists());
    }
  }

  @Test
  public void testDeterministicTransferFailsWhenSourceAndTargetAreMissing() throws Exception {
    final List<File> sourceFiles = createTsFileAndCompanions();
    for (final File sourceFile : sourceFiles) {
      Assert.assertTrue(sourceFile.delete());
    }

    try {
      LoadUtil.transferFilesToActiveDir(targetDir, sourceFiles, true, "missing-task");
      Assert.fail("Expected IOException");
    } catch (final IOException ignored) {
      // A missing source and missing deterministic target cannot prove a durable handoff.
    }
  }

  @Test
  public void testDeterministicTransferIsIdempotentAfterSourcesAreDeleted() throws Exception {
    final List<File> sourceFiles = createTsFileAndCompanions();
    LoadUtil.transferFilesToActiveDir(targetDir, sourceFiles, true, "retry-task");

    final File transferDir =
        new File(targetDir, ActiveLoadPathHelper.formatPipeTaskTransferDirectoryName("retry-task"));
    Assert.assertTrue(transferDir.isDirectory());
    LoadUtil.transferFilesToActiveDir(targetDir, sourceFiles, true, "retry-task");

    final File[] transferDirs = targetDir.listFiles(File::isDirectory);
    Assert.assertNotNull(transferDirs);
    Assert.assertEquals(1, transferDirs.length);
    Assert.assertEquals(transferDir.getAbsolutePath(), transferDirs[0].getAbsolutePath());
    for (final File sourceFile : sourceFiles) {
      Assert.assertFalse(sourceFile.exists());
    }
  }

  @Test
  public void testDeterministicTransferUsesTaskIdentityWhenFileNameChanges() throws Exception {
    final List<File> firstSourceFiles = createTsFileAndCompanions("1-0-0-0.tsfile");
    LoadUtil.transferFilesToActiveDir(targetDir, firstSourceFiles, true, "stable-task");

    final List<File> retrySourceFiles = createTsFileAndCompanions("2-0-0-0.tsfile");
    LoadUtil.transferFilesToActiveDir(targetDir, retrySourceFiles, true, "stable-task");

    final File transferDir =
        new File(
            targetDir, ActiveLoadPathHelper.formatPipeTaskTransferDirectoryName("stable-task"));
    Assert.assertTrue(new File(transferDir, "1-0-0-0.tsfile").exists());
    Assert.assertFalse(new File(transferDir, "2-0-0-0.tsfile").exists());
    for (final File sourceFile : retrySourceFiles) {
      Assert.assertFalse(sourceFile.exists());
    }
  }

  @Test
  public void testIncompleteDeterministicTargetIsNotDeleted() throws Exception {
    final List<File> sourceFiles = createTsFileAndCompanions();
    final File transferDir =
        new File(
            targetDir, ActiveLoadPathHelper.formatPipeTaskTransferDirectoryName("partial-task"));
    Assert.assertTrue(transferDir.mkdirs());
    Assert.assertTrue(new File(transferDir, sourceFiles.get(0).getName()).createNewFile());

    try {
      LoadUtil.transferFilesToActiveDir(targetDir, sourceFiles, true, "partial-task");
      Assert.fail("Expected IOException");
    } catch (final IOException ignored) {
      // Do not remove a target which may already be visible to active load.
    }
    Assert.assertTrue(transferDir.exists());
    for (final File sourceFile : sourceFiles) {
      Assert.assertTrue(sourceFile.exists());
    }
  }

  @Test
  public void testDeterministicTargetWithOnlyTsFileIsIncomplete() throws Exception {
    final List<File> sourceFiles = createTsFileAndCompanions();
    final File transferDir =
        new File(targetDir, ActiveLoadPathHelper.formatPipeTaskTransferDirectoryName("partial-ts"));
    Assert.assertTrue(transferDir.mkdirs());
    final File tsFile = sourceFiles.get(sourceFiles.size() - 1);
    Files.copy(tsFile.toPath(), new File(transferDir, tsFile.getName()).toPath());

    try {
      LoadUtil.transferFilesToActiveDir(targetDir, sourceFiles, true, "partial-ts");
      Assert.fail("Expected IOException");
    } catch (final IOException ignored) {
      // expected
    }
    for (final File sourceFile : sourceFiles) {
      Assert.assertTrue(sourceFile.exists());
    }
  }

  @Test
  public void testLoadToActiveDirRequiresTheUserWhenConfigured() throws Exception {
    config.setLoadRequireUserIdentity(true);
    final File tsFile = createCompletedTsFile("without-user.tsfile");

    try {
      LoadUtil.loadFilesToActiveDir(
          new HashMap<>(), Collections.singletonList(tsFile.getAbsolutePath()), false);
      Assert.fail("The load must be rejected when no user is logged in");
    } catch (final IOException e) {
      Assert.assertEquals(
          StorageEngineMessages
              .EXCEPTION_FAILED_TO_DETERMINE_THE_USER_THAT_LOADS_THE_TSFILE_E47F7207,
          e.getMessage());
    }

    Assert.assertTrue("The source must be kept", tsFile.isFile());
    Assert.assertEquals(0, targetDir.listFiles().length);
  }

  @Test
  public void testLoadToActiveDirUsesTheDefaultUserWhenNotConfigured() throws Exception {
    config.setLoadRequireUserIdentity(false);
    final File tsFile = createCompletedTsFile("default-user.tsfile");

    Assert.assertTrue(
        LoadUtil.loadFilesToActiveDir(
            new HashMap<>(), Collections.singletonList(tsFile.getAbsolutePath()), false));

    final File loadedTsFile = findTsFile(targetDir);
    Assert.assertNotNull(loadedTsFile);
    Assert.assertEquals(
        AuthorityChecker.SUPER_USER,
        ActiveLoadPathHelper.parseAttributes(loadedTsFile, targetDir)
            .get(ActiveLoadPathHelper.USER_KEY));
  }

  private static File findTsFile(final File dir) {
    final File[] files = dir.listFiles();
    if (files == null) {
      return null;
    }
    for (final File file : files) {
      if (file.isDirectory()) {
        final File nested = findTsFile(file);
        if (nested != null) {
          return nested;
        }
      } else if (file.getName().endsWith(".tsfile")) {
        return file;
      }
    }
    return null;
  }

  private List<File> createTsFileAndCompanions() throws Exception {
    return createTsFileAndCompanions("1-0-0-0.tsfile");
  }

  private List<File> createTsFileAndCompanions(final String tsFileName) throws Exception {
    final File tsFile = new File(sourceDir, tsFileName);
    final File resourceFile = new File(tsFile.getAbsolutePath() + TsFileResource.RESOURCE_SUFFIX);
    final File modsV1File = new File(tsFile.getAbsolutePath() + ModificationFileV1.FILE_SUFFIX);
    final File modsV2File = new File(tsFile.getAbsolutePath() + ModificationFile.FILE_SUFFIX);
    final List<File> sourceFiles = Arrays.asList(resourceFile, modsV1File, modsV2File, tsFile);
    for (final File sourceFile : sourceFiles) {
      Files.write(sourceFile.toPath(), sourceFile.getName().getBytes(StandardCharsets.UTF_8));
    }
    return sourceFiles;
  }

  private File createCompletedTsFile(final String fileName) throws Exception {
    final File tsFile = new File(sourceDir, fileName);
    try (final TsFileIOWriter writer = new TsFileIOWriter(tsFile)) {
      writer.endFile();
    }
    return tsFile;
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
