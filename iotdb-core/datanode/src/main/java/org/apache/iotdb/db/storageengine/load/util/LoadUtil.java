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
import org.apache.iotdb.commons.disk.FolderManager;
import org.apache.iotdb.commons.disk.strategy.DirectoryStrategyType;
import org.apache.iotdb.commons.exception.DiskSpaceInsufficientException;
import org.apache.iotdb.commons.utils.FileUtils;
import org.apache.iotdb.commons.utils.JVMCommonUtils;
import org.apache.iotdb.commons.utils.RetryUtils;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.load.LoadFileException;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.protocol.session.IClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.modification.v1.ModificationFileV1;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.load.active.ActiveLoadPathHelper;
import org.apache.iotdb.db.storageengine.load.disk.ILoadDiskSelector;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

public class LoadUtil {

  private static final Logger LOGGER = LoggerFactory.getLogger(LoadUtil.class);

  private static final double PIPE_ASYNC_LOAD_DISK_SPACE_SAFETY_MARGIN = 0.05;

  private static volatile ILoadDiskSelector loadDiskSelector = updateLoadDiskSelector();

  public static boolean loadTsFileAsyncToActiveDir(
      final List<File> tsFiles,
      final Map<String, String> loadAttributes,
      final boolean isDeleteAfterLoad) {
    if (tsFiles == null || tsFiles.isEmpty()) {
      return true;
    }

    try {
      // Validate the complete batch before moving any source file. Otherwise a later malformed
      // file could leave earlier files queued in the active-load directory.
      for (final File file : tsFiles) {
        if (file != null && !isValidTsFile(file)) {
          return false;
        }
      }
      for (File file : tsFiles) {
        if (!loadTsFilesToActiveDir(loadAttributes, file, isDeleteAfterLoad)) {
          return false;
        }
      }
    } catch (Exception e) {
      LOGGER.warn(StorageEngineMessages.FAIL_TO_LOAD_TSFILE_TO_ACTIVE_DIR, e);
      return false;
    }

    return true;
  }

  public static String getTsFilePath(final String filePathWithResourceOrModsTail) {
    if (filePathWithResourceOrModsTail.endsWith(TsFileResource.RESOURCE_SUFFIX)) {
      return filePathWithResourceOrModsTail.substring(
          0, filePathWithResourceOrModsTail.length() - TsFileResource.RESOURCE_SUFFIX.length());
    }

    if (filePathWithResourceOrModsTail.endsWith(ModificationFileV1.FILE_SUFFIX)) {
      return filePathWithResourceOrModsTail.substring(
          0, filePathWithResourceOrModsTail.length() - ModificationFileV1.FILE_SUFFIX.length());
    }

    if (filePathWithResourceOrModsTail.endsWith(ModificationFile.FILE_SUFFIX)) {
      return filePathWithResourceOrModsTail.substring(
          0, filePathWithResourceOrModsTail.length() - ModificationFile.FILE_SUFFIX.length());
    }

    return filePathWithResourceOrModsTail;
  }

  public static String getTsFileModsV1Path(final String tsFilePath) {
    return tsFilePath + ModificationFileV1.FILE_SUFFIX;
  }

  public static String getTsFileModsV2Path(final String tsFilePath) {
    return tsFilePath + ModificationFile.FILE_SUFFIX;
  }

  public static String getTsFileResourcePath(final String tsFilePath) {
    return tsFilePath + TsFileResource.RESOURCE_SUFFIX;
  }

  private static boolean loadTsFilesToActiveDir(
      final Map<String, String> loadAttributes, final File file, final boolean isDeleteAfterLoad)
      throws IOException {
    if (file == null) {
      return true;
    }

    // Validate before moving the source so ordinary or malformed files remain in place.
    if (!isValidTsFile(file)) {
      return false;
    }

    final File targetFilePath;
    try {
      targetFilePath =
          loadDiskSelector.selectTargetDirectory(file.getParentFile(), file.getName(), false, 0);
    } catch (Exception e) {
      LOGGER.warn(StorageEngineMessages.FAIL_TO_LOAD_DISK_SPACE, file.getAbsolutePath(), e);
      return false;
    }

    if (targetFilePath == null) {
      LOGGER.warn(StorageEngineMessages.LOAD_ACTIVE_LISTENING_DIR_NOT_SET);
      return false;
    }
    final Map<String, String> attributes = appendCurrentUserIfAbsent(loadAttributes);
    final File targetDir =
        ActiveLoadPathHelper.resolvePipeTransferTargetDir(targetFilePath, attributes);

    transferFilesToActiveDir(
        targetDir,
        Arrays.asList(
            new File(getTsFileResourcePath(file.getAbsolutePath())),
            new File(getTsFileModsV1Path(file.getAbsolutePath())),
            new File(getTsFileModsV2Path(file.getAbsolutePath())),
            file),
        isDeleteAfterLoad,
        attributes.get(ActiveLoadPathHelper.PIPE_CONVERSION_TASK_ID_KEY));
    return true;
  }

  private static boolean isValidTsFile(final File file) {
    if (!file.isFile() || !file.getName().endsWith(TsFileConstant.TSFILE_SUFFIX)) {
      return false;
    }
    try (final TsFileSequenceReader reader =
        new TsFileSequenceReader(file.getAbsolutePath(), false)) {
      return TSFileConfig.MAGIC_STRING.equals(reader.readHeadMagic())
          && TSFileConfig.MAGIC_STRING.equals(reader.readTailMagic());
    } catch (Exception e) {
      return false;
    }
  }

  private static Map<String, String> appendCurrentUserIfAbsent(
      final Map<String, String> loadAttributes) throws IOException {
    final Map<String, String> attributes =
        Objects.nonNull(loadAttributes)
            ? new LinkedHashMap<>(loadAttributes)
            : new LinkedHashMap<>();
    if (!attributes.containsKey(ActiveLoadPathHelper.USER_KEY)) {
      final IClientSession session = SessionManager.getInstance().getCurrSession();
      final String username = Objects.isNull(session) ? null : session.getUsername();
      if (IoTDBDescriptor.getInstance().getConfig().isLoadRequireUserIdentity()) {
        if (Objects.isNull(session)
            || !session.isLogin()
            || Objects.isNull(username)
            || username.isEmpty()) {
          throw new IOException(
              StorageEngineMessages
                  .EXCEPTION_FAILED_TO_DETERMINE_THE_USER_THAT_LOADS_THE_TSFILE_E47F7207);
        }
        attributes.put(ActiveLoadPathHelper.USER_KEY, username);
      } else {
        attributes.put(
            ActiveLoadPathHelper.USER_KEY,
            Objects.isNull(username) || username.isEmpty()
                ? AuthorityChecker.SUPER_USER
                : username);
      }
    }
    return attributes;
  }

  public static boolean loadFilesToActiveDir(
      final Map<String, String> loadAttributes,
      final List<String> files,
      final boolean isDeleteAfterLoad)
      throws IOException, DiskSpaceInsufficientException {
    if (files == null || files.isEmpty()) {
      return true;
    }

    final File targetFilePath;
    final double minimumFreeRatio = getActiveLoadMinimumFreeRatio();
    try {
      final File file = new File(files.get(0));
      targetFilePath =
          loadDiskSelector.selectTargetDirectory(
              file.getParentFile(), file.getName(), false, 0, minimumFreeRatio);
    } catch (DiskSpaceInsufficientException e) {
      throw e;
    } catch (Exception e) {
      LOGGER.warn(StorageEngineMessages.FAIL_TO_LOAD_DISK_SPACE, files.get(0), e);
      return false;
    }

    if (targetFilePath == null) {
      LOGGER.warn(StorageEngineMessages.LOAD_ACTIVE_LISTENING_DIR_NOT_SET);
      return false;
    }
    final Map<String, String> attributes = appendCurrentUserIfAbsent(loadAttributes);
    final File targetDir =
        ActiveLoadPathHelper.resolvePipeTransferTargetDir(targetFilePath, attributes);

    final List<File> sourceFiles = new ArrayList<>(files.size());
    for (final String file : files) {
      final File sourceFile = new File(file);
      sourceFiles.add(sourceFile);
    }
    // The main TsFile must be valid before any TsFile or sidecar is transferred. Pipe acknowledges
    // this method immediately, so deferring validation to the active loader is too late.
    for (final File sourceFile : sourceFiles) {
      if (isTsFile(sourceFile) && !isValidTsFile(sourceFile)) {
        throw new IOException(
            String.format(
                DataNodeQueryMessages.THE_FILE_S_IS_NOT_A_VALID_TSFILE_PLEASE_CHECK_THE_INPUT_FILE,
                sourceFile.getAbsolutePath()));
      }
    }
    if (JVMCommonUtils.getDiskFreeRatio(targetFilePath.getAbsolutePath()) <= minimumFreeRatio) {
      throw new DiskSpaceInsufficientException(
          Collections.singletonList(targetFilePath.getAbsolutePath()));
    }
    sourceFiles.sort(Comparator.comparing(LoadUtil::isTsFile));
    transferFilesToActiveDir(
        targetDir,
        sourceFiles,
        isDeleteAfterLoad,
        attributes.get(ActiveLoadPathHelper.PIPE_CONVERSION_TASK_ID_KEY));
    return true;
  }

  /**
   * Selects an active loading directory with the current load disk selector and the free-space
   * margin of {@link #loadFilesToActiveDir}, without a source file. Callers that prepare a file for
   * a hand-over use it to place that file next to an active loading directory, so they follow hot
   * reloads of {@code load_active_listening_dirs} and the configured disk strategy instead of a
   * directory captured at startup.
   *
   * @return the selected directory, or null when no active loading directory is set
   * @throws DiskSpaceInsufficientException when no active loading directory has enough free space
   */
  public static File selectActiveLoadDirectory()
      throws DiskSpaceInsufficientException, LoadFileException {
    return loadDiskSelector.selectTargetDirectory(
        null, null, false, 0, getActiveLoadMinimumFreeRatio());
  }

  private static double getActiveLoadMinimumFreeRatio() {
    return CommonDescriptor.getInstance().getConfig().getDiskSpaceWarningThreshold()
        + PIPE_ASYNC_LOAD_DISK_SPACE_SAFETY_MARGIN;
  }

  static void transferFilesToActiveDir(
      final File targetDir, final List<File> sourceFiles, final boolean isDeleteAfterLoad)
      throws IOException {
    transferFilesToActiveDir(targetDir, sourceFiles, isDeleteAfterLoad, null);
  }

  static void transferFilesToActiveDir(
      final File targetDir,
      final List<File> sourceFiles,
      final boolean isDeleteAfterLoad,
      final String deterministicDirectoryName)
      throws IOException {
    final File transferDir =
        new File(
            targetDir,
            deterministicDirectoryName == null
                ? UUID.randomUUID().toString()
                : ActiveLoadPathHelper.formatPipeTaskTransferDirectoryName(
                    deterministicDirectoryName));
    final List<File> existingSourceFiles = new ArrayList<>(sourceFiles.size());
    for (final File sourceFile : sourceFiles) {
      if (sourceFile.exists()) {
        existingSourceFiles.add(sourceFile);
      }
    }

    if (deterministicDirectoryName != null && transferDir.exists()) {
      if (!isExistingTaskComplete(transferDir, sourceFiles)) {
        throw new IOException(StorageEngineMessages.FAIL_TO_LOAD_TSFILE_TO_ACTIVE_DIR);
      }
      if (isDeleteAfterLoad) {
        deleteSourceFiles(existingSourceFiles);
      }
      return;
    }
    if (existingSourceFiles.isEmpty()) {
      if (deterministicDirectoryName != null) {
        // A retry is successful only when either the source or the published deterministic target
        // proves that the handoff completed. Reporting success for two missing paths would make
        // the receiver claim ownership of a task whose TsFile was lost.
        throw new IOException(StorageEngineMessages.FAIL_TO_LOAD_TSFILE_TO_ACTIVE_DIR);
      }
      return;
    }

    final File stagingDir =
        new File(
            targetDir,
            ActiveLoadPathHelper.formatTransferStagingDirectoryName(UUID.randomUUID().toString()));
    try {
      Files.createDirectories(stagingDir.toPath());
      for (final File sourceFile : existingSourceFiles) {
        final File targetFile = new File(stagingDir, sourceFile.getName());
        RetryUtils.retryOnException(
            () -> {
              transferFile(sourceFile, targetFile, isDeleteAfterLoad);
              return null;
            });
      }
      try {
        publishTransferDirectory(stagingDir, transferDir);
      } catch (final IOException e) {
        // Another retry may have published the same deterministic task between the existence
        // check above and this rename. Reuse that complete handoff instead of overwriting it.
        if (deterministicDirectoryName == null
            || !isExistingTaskComplete(transferDir, sourceFiles)) {
          throw e;
        }
      }
    } catch (final IOException | RuntimeException e) {
      if (stagingDir.exists()) {
        FileUtils.deleteFileOrDirectoryWithRetry(stagingDir);
      }
      throw e;
    }

    if (stagingDir.exists()) {
      FileUtils.deleteFileOrDirectoryWithRetry(stagingDir);
    }
    if (isDeleteAfterLoad) {
      deleteSourceFiles(existingSourceFiles);
    }
  }

  private static boolean isExistingTaskComplete(
      final File transferDir, final List<File> sourceFiles) {
    // A task directory becomes visible only after its populated staging directory is published.
    // Missing or empty paths cannot prove a durable handoff; completed tasks are recognized by the
    // conversion task manager before the transfer reaches this fallback check.
    if (!transferDir.isDirectory()) {
      return false;
    }

    final File[] targetFiles = transferDir.listFiles(File::isFile);
    if (targetFiles == null || targetFiles.length == 0) {
      return false;
    }

    final List<File> existingSourceFiles =
        sourceFiles.stream().filter(File::isFile).collect(Collectors.toList());
    if (existingSourceFiles.isEmpty()) {
      // Sources are removed after a successful handoff. An atomically published directory with a
      // TsFile is therefore sufficient evidence on a retry where the sender regenerated its file
      // name (the stable task id, rather than the name, is the identity).
      return Arrays.stream(targetFiles).anyMatch(LoadUtil::isTsFile);
    }

    if (targetFiles.length != existingSourceFiles.size()) {
      return false;
    }

    final boolean[] matched = new boolean[targetFiles.length];
    for (final File sourceFile : existingSourceFiles) {
      boolean found = false;
      for (int i = 0; i < targetFiles.length; i++) {
        if (!matched[i]
            && isTsFile(sourceFile) == isTsFile(targetFiles[i])
            && sourceFile.length() == targetFiles[i].length()) {
          matched[i] = true;
          found = true;
          break;
        }
      }
      if (!found) {
        return false;
      }
    }
    return true;
  }

  private static void publishTransferDirectory(final File stagingDir, final File transferDir)
      throws IOException {
    try {
      Files.move(stagingDir.toPath(), transferDir.toPath(), StandardCopyOption.ATOMIC_MOVE);
    } catch (final AtomicMoveNotSupportedException e) {
      // Both directories are created below the same target directory, so the provider's regular
      // rename is still a single directory-entry publication when atomic moves are unavailable.
      Files.move(stagingDir.toPath(), transferDir.toPath());
    }
  }

  /**
   * Links {@code sourceFile} to {@code targetFile} when the file system allows it, and copies the
   * bytes when it does not.
   */
  public static void transferFile(
      final File sourceFile, final File targetFile, final boolean useHardLink) throws IOException {
    Exception linkException = null;
    if (useHardLink) {
      try {
        Files.createLink(targetFile.toPath(), sourceFile.toPath());
        return;
      } catch (final IOException | UnsupportedOperationException | SecurityException e) {
        linkException = e;
      }
    }

    try {
      Files.copy(
          sourceFile.toPath(),
          targetFile.toPath(),
          StandardCopyOption.REPLACE_EXISTING,
          StandardCopyOption.COPY_ATTRIBUTES);
    } catch (final IOException e) {
      if (linkException != null) {
        e.addSuppressed(linkException);
      }
      throw e;
    }
  }

  private static void deleteSourceFiles(final List<File> sourceFiles) {
    for (final File sourceFile : sourceFiles) {
      try {
        RetryUtils.retryOnException(
            () -> {
              Files.deleteIfExists(sourceFile.toPath());
              return null;
            });
      } catch (final Exception e) {
        LOGGER.warn(StorageEngineMessages.FAILED_TO_DELETE_FILE_OR_DIR, sourceFile, e);
      }
    }
  }

  private static boolean isTsFile(final File file) {
    return file.getName().endsWith(TsFileConstant.TSFILE_SUFFIX);
  }

  public static ILoadDiskSelector updateLoadDiskSelector() {
    final String[] dirs = IoTDBDescriptor.getInstance().getConfig().getLoadActiveListeningDirs();
    FolderManager folderManager = null;
    DiskSpaceInsufficientException exception = null;

    try {
      folderManager =
          new FolderManager(
              Arrays.asList(dirs),
              DirectoryStrategyType.SEQUENCE_STRATEGY,
              LoadUtil::reportDiskFull);
    } catch (DiskSpaceInsufficientException e) {
      // It should be noted that if this exception is not ignored, the entire process may fail to
      // start.
      exception = e;
      LOGGER.warn(StorageEngineMessages.FAILED_LOAD_ACTIVE_LISTENING_DIRS, e);
    }

    final FolderManager finalFolderManager = folderManager;
    final DiskSpaceInsufficientException finalException = exception;
    final AtomicInteger nextLoadDirectoryIndex = new AtomicInteger();
    final ILoadDiskSelector.DiskDirectorySelector selector =
        new ILoadDiskSelector.DiskDirectorySelector() {
          @Override
          public File selectDirectory(
              final File sourceDirectory, final String fileName, final int tierLevel)
              throws DiskSpaceInsufficientException {
            return selectDirectory(sourceDirectory, fileName, tierLevel, 0.0);
          }

          @Override
          public File selectDirectory(
              final File sourceDirectory,
              final String fileName,
              final int tierLevel,
              final double minimumFreeRatio)
              throws DiskSpaceInsufficientException {
            if (finalException != null) {
              throw finalException;
            }
            if (minimumFreeRatio <= 0) {
              return new File(finalFolderManager.getNextFolder());
            }
            final int firstDirectoryIndex =
                nextLoadDirectoryIndex.getAndUpdate(index -> (index + 1) % dirs.length);
            for (int i = 0; i < dirs.length; i++) {
              final String folder = dirs[(firstDirectoryIndex + i) % dirs.length];
              if (JVMCommonUtils.getDiskFreeRatio(folder) > minimumFreeRatio) {
                return new File(folder);
              }
            }
            throw new DiskSpaceInsufficientException(Arrays.asList(dirs));
          }
        };
    ILoadDiskSelector loadDiskSelector =
        ILoadDiskSelector.initDiskSelector(
            IoTDBDescriptor.getInstance().getConfig().getLoadDiskSelectStrategy(), dirs, selector);

    LoadUtil.loadDiskSelector = loadDiskSelector;
    return loadDiskSelector;
  }

  private static void reportDiskFull() {
    CommonDescriptor.getInstance()
        .getConfig()
        .setReadOnlyForDiskFull(
            LoadUtil.class,
            () ->
                Arrays.stream(
                        IoTDBDescriptor.getInstance().getConfig().getLoadActiveListeningDirs())
                    .anyMatch(JVMCommonUtils::hasSpaceWithoutRetry));
  }
}
