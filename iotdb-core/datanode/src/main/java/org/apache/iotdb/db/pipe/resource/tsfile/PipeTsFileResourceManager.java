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

package org.apache.iotdb.db.pipe.resource.tsfile;

import org.apache.iotdb.commons.utils.FileUtils;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeHardlinkOrCopiedFileDirStartupCleaner;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;

import com.sun.jna.platform.win32.Kernel32;
import com.sun.jna.platform.win32.WinBase;
import com.sun.jna.platform.win32.WinNT;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.external.commons.lang3.SystemUtils;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class PipeTsFileResourceManager {

  private static final Logger LOGGER = LoggerFactory.getLogger(PipeTsFileResourceManager.class);

  // This is used to hold the assigner pinned tsFiles.
  // Also, it is used to provide metadata cache of the tsFile, and is shared by all the pipe's
  // tsFiles.
  private final Map<String, PipeTsFilePublicResource>
      hardlinkOrCopiedFileToTsFilePublicResourceMap = new ConcurrentHashMap<>();

  // PipeName -> TsFilePath -> PipeTsFileResource
  private final Map<String, Map<String, PipeTsFileResource>>
      hardlinkOrCopiedFileToPipeTsFileResourceMap = new ConcurrentHashMap<>();
  // PipeName -> the pipe directories that hold the pipe's files, a pipe may span multiple disks
  private final Map<String, Set<String>> pipeNameToPipeTsFileDirPathMap = new ConcurrentHashMap<>();
  private final Set<String> pipeTsFileResourcePipeNameSetUnderDeletion =
      ConcurrentHashMap.newKeySet();
  private final PipeTsFileResourceSegmentLock segmentLock = new PipeTsFileResourceSegmentLock();

  public static String getPipeTsFileResourcePipeName(
      final @Nullable String pipeName, final long creationTime) {
    return Objects.isNull(pipeName) ? null : pipeName + "_" + creationTime;
  }

  public File increaseFileReference(
      final File file, final boolean isTsFile, final @Nullable String pipeName) throws IOException {
    return increaseFileReference(file, isTsFile, pipeName, null, null);
  }

  /**
   * Returns the hardlink or copied file of {@code file} in the pipe directory of {@code pipeName},
   * creating it and increasing its reference count if it does not exist yet. A {@code null} pipe
   * name means the public pipe file shared by the dataRegion -> assigner pipeline.
   *
   * <p>TsFiles are hardlinked, or copied if the hardlink can not be created, while .resource and
   * .mod files are always copied.
   *
   * @param sourceFile the file to hardlink or copy, or {@code null} to use {@code file}
   * @param resource the source resource of {@code file}, or {@code null} if it is already final
   * @throws IOException if the hardlink or the copy can not be created
   */
  private File increaseFileReference(
      final File file,
      final boolean isTsFile,
      final @Nullable String pipeName,
      final @Nullable File sourceFile,
      final @Nullable TsFileResource resource)
      throws IOException {
    // The file is already a pipe file, so only its reference count has to be increased.
    if (increaseReferenceIfExists(file, pipeName, isTsFile)) {
      return file;
    }

    // The pipe file may exist without being tracked, e.g. left by a previous process.
    final File hardlinkOrCopiedFile =
        Objects.isNull(sourceFile) ? getHardlinkOrCopiedFileInPipeDir(file, pipeName) : file;

    if (increaseReferenceIfExists(hardlinkOrCopiedFile, pipeName, isTsFile)) {
      return getResourceMap(pipeName).get(hardlinkOrCopiedFile.getPath()).getFile();
    }

    // Create the pipe file and the resource that tracks its reference count.
    final File source = Objects.isNull(sourceFile) ? file : sourceFile;
    final File resultFile;

    segmentLock.lock(hardlinkOrCopiedFile);
    try {
      final PipeTsFileResource existingResource =
          getResourceMap(pipeName).get(hardlinkOrCopiedFile.getPath());
      if (existingResource != null) {
        existingResource.increaseReferenceCount();
        resultFile = existingResource.getFile();
      } else {
        resultFile =
            isTsFile
                ? createHardLinkOrCopy(source, hardlinkOrCopiedFile, resource)
                : FileUtils.copyFileAtomically(source, hardlinkOrCopiedFile);

        // Track the new pipe file, and record its directory so that dropping the pipe cleans up.
        if (Objects.nonNull(pipeName)) {
          registerPipeTsFileDirPath(pipeName, hardlinkOrCopiedFile.getParentFile());
          final PipeTsFileResource pipeFileResource = new PipeTsFileResource(resultFile);
          if (hasRetainedLink(resultFile)) {
            pipeFileResource.retainForManualIntervention();
          }
          hardlinkOrCopiedFileToPipeTsFileResourceMap
              .computeIfAbsent(pipeName, k -> new ConcurrentHashMap<>())
              .put(resultFile.getPath(), pipeFileResource);
        } else {
          hardlinkOrCopiedFileToTsFilePublicResourceMap.put(
              resultFile.getPath(), new PipeTsFilePublicResource(resultFile));
        }
      }
    } finally {
      segmentLock.unlock(hardlinkOrCopiedFile);
    }
    try {
      increasePublicReference(resultFile, pipeName, isTsFile);
    } catch (final IOException | RuntimeException e) {
      // The private reference must not outlive a failed public reference increase.
      rollbackFileReference(resultFile, pipeName, e);
      throw e;
    }
    return resultFile;
  }

  private boolean increaseReferenceIfExists(
      final File file, final @Nullable String pipeName, final boolean isTsFile) throws IOException {
    segmentLock.lock(file);
    try {
      final String path = file.getPath();
      final PipeTsFileResource resource = getResourceMap(pipeName).get(path);
      if (resource != null) {
        resource.increaseReferenceCount();
      } else {
        return false;
      }
    } finally {
      segmentLock.unlock(file);
    }
    try {
      increasePublicReference(file, pipeName, isTsFile);
    } catch (final IOException | RuntimeException e) {
      // A private reference must not outlive a failed public reference, otherwise every failed
      // retry pins the pipe file for good.
      rollbackFileReference(file, pipeName, e);
      throw e;
    }
    return true;
  }

  private void rollbackFileReference(
      final File file, final @Nullable String pipeName, final Exception originalException) {
    try {
      decreaseFileReference(file, pipeName, false);
    } catch (final RuntimeException rollbackException) {
      originalException.addSuppressed(rollbackException);
    }
  }

  private void increasePublicReference(
      final File file, final @Nullable String pipeName, final boolean isTsFile) throws IOException {
    if (Objects.isNull(pipeName)) {
      return;
    }
    // Increase the assigner's file to avoid hard-link or memory cache cleaning
    // Note that it does not exist for historical files
    increaseFileReference(new File(getCommonFilePath(file)), isTsFile, null, file, null);
  }

  public static File getHardlinkOrCopiedFileInPipeDir(
      final File file, final @Nullable String pipeName) throws IOException {
    return PipeTsFileDirPathResolver.getHardlinkOrCopiedFileInPipeDir(file, pipeName);
  }

  public void registerPipeTsFileDirPath(final String pipeName, final File pipeTsFileDir) {
    pipeNameToPipeTsFileDirPathMap
        .computeIfAbsent(pipeName, k -> ConcurrentHashMap.newKeySet())
        .add(pipeTsFileDir.toPath().toAbsolutePath().normalize().toString());
  }

  public boolean retainTsFileForManualIntervention(
      final File pipeTsFile, final @Nullable String pipeName) throws IOException {
    if (pipeName == null || !pipeTsFile.getName().endsWith(".tsfile")) {
      return false;
    }

    segmentLock.lock(pipeTsFile);
    try {
      final PipeTsFileResource resource = getResourceMap(pipeName).get(pipeTsFile.getPath());
      final Path file = pipeTsFile.toPath().toAbsolutePath();
      final Path pipeDir = file.getParent();
      if (resource == null
          || pipeTsFileResourcePipeNameSetUnderDeletion.contains(pipeName)
          || !pipeName.equals(pipeDir.getFileName().toString())
          || !Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
        return false;
      }

      final Path marker = getRetainedLink(file);
      final Path markerDir = marker.getParent();
      forceDirectory(pipeDir);
      try {
        Files.createDirectory(markerDir);
      } catch (final FileAlreadyExistsException exists) {
        if (!Files.isDirectory(markerDir, LinkOption.NOFOLLOW_LINKS)) {
          throw exists;
        }
      }

      boolean created = false;
      try {
        try {
          Files.createLink(marker, file);
          created = true;
        } catch (final FileAlreadyExistsException exists) {
          if (!hasRetainedLink(pipeTsFile)) {
            throw exists;
          }
        }
        try (final FileChannel markerChannel =
            FileChannel.open(marker, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
          markerChannel.force(true);
        }
        for (Path directory = markerDir; directory != null; directory = directory.getParent()) {
          forceDirectory(directory);
          if (SystemUtils.IS_OS_WINDOWS && directory.equals(pipeDir)) {
            break;
          }
        }
        if (!hasRetainedLink(pipeTsFile)) {
          if (created) {
            Files.deleteIfExists(marker);
          }
          return false;
        }
      } catch (final IOException | RuntimeException failure) {
        if (created) {
          try {
            Files.deleteIfExists(marker);
          } catch (final IOException | SecurityException rollbackFailure) {
            failure.addSuppressed(rollbackFailure);
          }
        }
        throw failure;
      }

      resource.retainForManualIntervention();
      return true;
    } finally {
      segmentLock.unlock(pipeTsFile);
    }
  }

  private static Path getRetainedLink(final Path file) {
    return file.getParent()
        .resolve(PipeTsFileResource.MANUAL_INTERVENTION_MARKER_DIR)
        .resolve(file.getFileName());
  }

  private static boolean hasRetainedLink(final File file) throws IOException {
    final Path path = file.toPath().toAbsolutePath();
    final Path marker = getRetainedLink(path);
    return Files.isDirectory(marker.getParent(), LinkOption.NOFOLLOW_LINKS)
        && Files.isRegularFile(marker, LinkOption.NOFOLLOW_LINKS)
        && Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
        && Files.isSameFile(path, marker);
  }

  protected void forceDirectory(final Path directory) throws IOException {
    forceDirectoryMetadata(directory);
  }

  public static void forceDirectoryMetadata(final Path directory) throws IOException {
    if (SystemUtils.IS_OS_WINDOWS) {
      final WinNT.HANDLE directoryHandle =
          Kernel32.INSTANCE.CreateFile(
              directory.toString(),
              WinNT.GENERIC_WRITE,
              WinNT.FILE_SHARE_READ | WinNT.FILE_SHARE_WRITE | WinNT.FILE_SHARE_DELETE,
              null,
              WinNT.OPEN_EXISTING,
              WinNT.FILE_FLAG_BACKUP_SEMANTICS,
              null);
      if (WinBase.INVALID_HANDLE_VALUE.equals(directoryHandle)) {
        throw new IOException(
            String.format(
                DataNodePipeMessages
                    .EXCEPTION_FAILED_TO_SYNC_DIRECTORY_METADATA_FOR_ARG_WINDOWS_ERROR_ARG_9BBEA82F,
                directory,
                Kernel32.INSTANCE.GetLastError()));
      }

      final boolean flushSucceeded;
      final int errorCode;
      try {
        flushSucceeded = Kernel32.INSTANCE.FlushFileBuffers(directoryHandle);
        errorCode = flushSucceeded ? 0 : Kernel32.INSTANCE.GetLastError();
      } finally {
        Kernel32.INSTANCE.CloseHandle(directoryHandle);
      }
      if (!flushSucceeded) {
        throw new IOException(
            String.format(
                DataNodePipeMessages
                    .EXCEPTION_FAILED_TO_SYNC_DIRECTORY_METADATA_FOR_ARG_WINDOWS_ERROR_ARG_9BBEA82F,
                directory,
                errorCode));
      }
      return;
    }

    try (final FileChannel directoryChannel =
        FileChannel.open(directory, StandardOpenOption.READ)) {
      directoryChannel.force(true);
    }
  }

  /**
   * Given a hardlink or copied file, decrease its reference count, if the reference count is 0,
   * delete the file. if the given file is not a hardlink or copied file, do nothing.
   *
   * @param hardlinkOrCopiedFile the copied or hard-linked file
   */
  public void decreaseFileReference(
      final File hardlinkOrCopiedFile, final @Nullable String pipeName) {
    decreaseFileReference(hardlinkOrCopiedFile, pipeName, true);
  }

  private void decreaseFileReference(
      final File hardlinkOrCopiedFile,
      final @Nullable String pipeName,
      final boolean decreasePublicReference) {
    segmentLock.lock(hardlinkOrCopiedFile);
    try {
      final String filePath = hardlinkOrCopiedFile.getPath();
      final PipeTsFileResource resource = getResourceMap(pipeName).get(filePath);
      if (resource != null
          && resource.decreaseReferenceCount(shouldDeleteFileWhenNoReference(pipeName))) {
        getResourceMap(pipeName).remove(filePath);
      }
    } finally {
      segmentLock.unlock(hardlinkOrCopiedFile);
    }

    // Decrease the assigner's file to clear hard-link and memory cache
    // Note that it does not exist for historical files
    if (decreasePublicReference) {
      decreasePublicReferenceIfExists(hardlinkOrCopiedFile, pipeName);
    }
  }

  private void decreasePublicReferenceIfExists(final File file, final @Nullable String pipeName) {
    if (Objects.isNull(pipeName)) {
      return;
    }
    // Increase the assigner's file to avoid hard-link or memory cache cleaning
    // Note that it does not exist for historical files
    decreaseFileReference(new File(getCommonFilePath(file)), null);
  }

  private boolean shouldDeleteFileWhenNoReference(
      final @Nullable String pipeTsFileResourcePipeName) {
    return Objects.isNull(pipeTsFileResourcePipeName)
        || !pipeTsFileResourcePipeNameSetUnderDeletion.contains(pipeTsFileResourcePipeName);
  }

  public void markPipeTsFileDirUnderDeletion(final @Nonnull String pipeTsFileResourcePipeName) {
    pipeTsFileResourcePipeNameSetUnderDeletion.add(pipeTsFileResourcePipeName);
  }

  public void unmarkPipeTsFileDirUnderDeletion(final @Nonnull String pipeTsFileResourcePipeName) {
    pipeTsFileResourcePipeNameSetUnderDeletion.remove(pipeTsFileResourcePipeName);
  }

  public void cleanPipeTsFileDir(final @Nonnull String pipeTsFileResourcePipeName) {
    final Set<String> pipeTsFileDirPaths =
        pipeNameToPipeTsFileDirPathMap.remove(pipeTsFileResourcePipeName);
    hardlinkOrCopiedFileToPipeTsFileResourceMap.remove(pipeTsFileResourcePipeName);

    if (Objects.isNull(pipeTsFileDirPaths)) {
      pipeTsFileResourcePipeNameSetUnderDeletion.remove(pipeTsFileResourcePipeName);
      return;
    }

    // The files of one pipe may be scattered on multiple disks, clean every directory of the pipe.
    for (final String pipeTsFileDirPath : pipeTsFileDirPaths) {
      PipeDataNodeHardlinkOrCopiedFileDirStartupCleaner.submitStalePipeDirForPeriodicalCleanup(
          new File(pipeTsFileDirPath));
    }
    pipeTsFileResourcePipeNameSetUnderDeletion.remove(pipeTsFileResourcePipeName);
  }

  // Warning: Shall not be called by the assigner
  private String getCommonFilePath(final @Nonnull File file) {
    // If the parent or grandparent is null then this is testing scenario
    // Skip the "pipeName" of this file
    return Objects.isNull(file.getParentFile())
            || Objects.isNull(file.getParentFile().getParentFile())
        ? file.getPath()
        : file.getParentFile().getParent() + File.separator + file.getName();
  }

  /**
   * Get the reference count of the file.
   *
   * @param hardlinkOrCopiedFile the copied or hardlinked file
   * @return the reference count of the file
   */
  @TestOnly
  public int getFileReferenceCount(
      final File hardlinkOrCopiedFile, final @Nullable String pipeName) {
    segmentLock.lock(hardlinkOrCopiedFile);
    try {
      final PipeTsFileResource resource =
          Objects.nonNull(pipeName)
              ? hardlinkOrCopiedFileToPipeTsFileResourceMap
                  .computeIfAbsent(pipeName, pipe -> new ConcurrentHashMap<>())
                  .get(hardlinkOrCopiedFile.getPath())
              : hardlinkOrCopiedFileToTsFilePublicResourceMap.get(
                  getCommonFilePath(hardlinkOrCopiedFile));
      return resource != null ? resource.getReferenceCount() : 0;
    } finally {
      segmentLock.unlock(hardlinkOrCopiedFile);
    }
  }

  /**
   * Cache maps of the TsFile for further use.
   *
   * @return {@code true} if the maps are successfully put into cache or already cached. {@code
   *     false} if they can not be cached.
   */
  public boolean cacheObjectsIfAbsent(final File hardlinkOrCopiedTsFile) throws IOException {
    segmentLock.lock(hardlinkOrCopiedTsFile);
    try {
      if (hardlinkOrCopiedTsFile.getParentFile() == null
          || hardlinkOrCopiedTsFile.getParentFile().getParentFile() == null) {
        return false;
      }
      final PipeTsFilePublicResource resource =
          hardlinkOrCopiedFileToTsFilePublicResourceMap.get(
              getCommonFilePath(hardlinkOrCopiedTsFile));
      return resource != null && resource.cacheObjectsIfAbsent(hardlinkOrCopiedTsFile);
    } finally {
      segmentLock.unlock(hardlinkOrCopiedTsFile);
    }
  }

  public Map<IDeviceID, List<String>> getDeviceMeasurementsMapFromCache(
      final File hardlinkOrCopiedTsFile) throws IOException {
    segmentLock.lock(hardlinkOrCopiedTsFile);
    try {
      final PipeTsFilePublicResource resource =
          hardlinkOrCopiedFileToTsFilePublicResourceMap.get(
              getCommonFilePath(hardlinkOrCopiedTsFile));
      return resource == null ? null : resource.tryGetDeviceMeasurementsMap(hardlinkOrCopiedTsFile);
    } finally {
      segmentLock.unlock(hardlinkOrCopiedTsFile);
    }
  }

  public Map<IDeviceID, Boolean> getDeviceIsAlignedMapFromCache(
      final File hardlinkOrCopiedTsFile, final boolean cacheOtherMetadata) throws IOException {
    segmentLock.lock(hardlinkOrCopiedTsFile);
    try {
      final PipeTsFilePublicResource resource =
          hardlinkOrCopiedFileToTsFilePublicResourceMap.get(
              getCommonFilePath(hardlinkOrCopiedTsFile));
      return resource == null
          ? null
          : resource.tryGetDeviceIsAlignedMap(cacheOtherMetadata, hardlinkOrCopiedTsFile);
    } finally {
      segmentLock.unlock(hardlinkOrCopiedTsFile);
    }
  }

  public Map<String, TSDataType> getMeasurementDataTypeMapFromCache(
      final File hardlinkOrCopiedTsFile) throws IOException {
    segmentLock.lock(hardlinkOrCopiedTsFile);
    try {
      final PipeTsFilePublicResource resource =
          hardlinkOrCopiedFileToTsFilePublicResourceMap.get(
              getCommonFilePath(hardlinkOrCopiedTsFile));
      return resource == null
          ? null
          : resource.tryGetMeasurementDataTypeMap(hardlinkOrCopiedTsFile);
    } finally {
      segmentLock.unlock(hardlinkOrCopiedTsFile);
    }
  }

  /** Returns the shared public resource map when {@code pipeName} is null. */
  public Map<String, ? extends PipeTsFileResource> getResourceMap(final @Nullable String pipeName) {
    return Objects.nonNull(pipeName)
        ? hardlinkOrCopiedFileToPipeTsFileResourceMap.computeIfAbsent(
            pipeName, k -> new ConcurrentHashMap<>())
        : hardlinkOrCopiedFileToTsFilePublicResourceMap;
  }

  /** Returns whether a companion mod-file reference was acquired. */
  public boolean pinTsFileResource(
      final TsFileResource resource, final boolean withMods, final @Nullable String pipeName)
      throws IOException {
    final File pinnedTsFile =
        increaseFileReference(resource.getTsFile(), true, pipeName, null, resource);
    try {
      if (withMods && resource.getExclusiveModFile().exists()) {
        increaseFileReference(resource.getExclusiveModFile().getFile(), false, pipeName);
        return true;
      }
      return false;
    } catch (final IOException | RuntimeException e) {
      // Pinning is a two-file operation.  Do not leave the TsFile pinned when the mod file cannot
      // be pinned (for example, when the pipe directory is temporarily unavailable).
      try {
        decreaseFileReference(pinnedTsFile, pipeName);
      } catch (final RuntimeException rollbackException) {
        e.addSuppressed(rollbackException);
      }
      throw e;
    }
  }

  public void unpinTsFileResource(
      final TsFileResource resource, final @Nullable String pipeName, final boolean pinnedModFile)
      throws IOException {
    Exception firstException = null;
    try {
      decreaseFileReference(
          getHardlinkOrCopiedFileInPipeDir(resource.getTsFile(), pipeName), pipeName);
    } catch (final IOException | RuntimeException e) {
      firstException = e;
    }

    // Clean up the mod file even if the TsFile failed, and only if it was pinned: compaction can
    // remove the original mod file.
    if (pinnedModFile) {
      try {
        decreaseFileReference(
            getHardlinkOrCopiedFileInPipeDir(resource.getExclusiveModFile().getFile(), pipeName),
            pipeName);
      } catch (final IOException | RuntimeException e) {
        if (firstException == null) {
          firstException = e;
        } else {
          firstException.addSuppressed(e);
        }
      }
    }

    if (firstException != null) {
      if (firstException instanceof IOException) {
        throw (IOException) firstException;
      }
      throw (RuntimeException) firstException;
    }
  }

  /**
   * Hardlinks the source file into the pipe directory, or copies it if the hardlink can not be
   * created, e.g. across disks. A TsFile which is not closed yet is never copied, because the copy
   * would be truncated: the pin fails instead, and the TsFile is extracted after it is closed.
   *
   * @param resource the source resource of the file, or {@code null} if the file is already final
   */
  private static File createHardLinkOrCopy(
      final File sourceFile,
      final File hardlinkOrCopiedFile,
      final @Nullable TsFileResource resource)
      throws IOException {
    if (sourceFile.getAbsoluteFile().equals(hardlinkOrCopiedFile.getAbsoluteFile())
        && !hardlinkOrCopiedFile.isFile()) {
      // The pipe file of this scope is gone, e.g. after drop pipe moved its directory aside.
      throw new IOException(
          String.format(
              DataNodePipeMessages
                  .EXCEPTION_FAILED_TO_PIN_THE_PIPE_FILE_ARG_BECAUSE_IT_DOES_NOT_EXIST_1741B8E4,
              hardlinkOrCopiedFile.getPath()));
    }

    // An unclosed TsFile may still be flushing. Copying it would pin a truncated file, so only a
    // hardlink is acceptable. The same path is an existing pipe file and is returned as is.
    if (Objects.nonNull(resource)
        && !resource.isClosed()
        && !sourceFile.getAbsoluteFile().equals(hardlinkOrCopiedFile.getAbsoluteFile())) {
      try {
        return FileUtils.createHardLink(sourceFile, hardlinkOrCopiedFile);
      } catch (final IOException | UnsupportedOperationException linkFailure) {
        final IOException unclosedException =
            new IOException(
                String.format(
                    DataNodePipeMessages
                        .EXCEPTION_FAILED_TO_PIN_THE_TSFILE_ARG_BY_CREATING_A_HARDLINK_AND_THE_TSFILE_CAN_NOT_BE_COPIED_BECAUSE_IT_IS_NOT_CLOSED_YET_4E346D68,
                    sourceFile.getPath()));
        unclosedException.addSuppressed(linkFailure);
        throw unclosedException;
      }
    }

    return FileUtils.createHardLinkOrCopy(sourceFile, hardlinkOrCopiedFile);
  }

  public int getLinkedTsFileCount(final @Nonnull String pipeName) {
    return hardlinkOrCopiedFileToPipeTsFileResourceMap
        .computeIfAbsent(pipeName, pipe -> new ConcurrentHashMap<>())
        .size();
  }

  public long getTotalLinkedTsFileSize(final @Nonnull String pipeName) {
    return hardlinkOrCopiedFileToPipeTsFileResourceMap
        .computeIfAbsent(pipeName, pipe -> new ConcurrentHashMap<>())
        .values()
        .stream()
        .mapToLong(
            resource -> {
              try {
                return resource.getFileSize();
              } catch (Exception e) {
                LOGGER.warn(DataNodePipeMessages.FAILED_TO_GET_FILE_SIZE_OF_LINKED, resource, e);
                return 0;
              }
            })
        .sum();
  }
}
