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

package org.apache.iotdb.db.pipe.resource;

import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.resource.snapshot.PipeSnapshotResourceManager;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.resource.tsfile.PipeTsFileResource;
import org.apache.iotdb.db.pipe.resource.tsfile.PipeTsFileResourceManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

public class PipeDataNodeHardlinkOrCopiedFileDirStartupCleaner {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(PipeDataNodeHardlinkOrCopiedFileDirStartupCleaner.class);
  private static final String STALE_PIPE_DIR_SUFFIX = ".startup-cleaning-";
  private static final String DROPPED_RETENTION_DIR_NAME = ".manual-intervention-dropped";
  private static final Pattern STALE_PIPE_SCOPE_DIR_NAME =
      Pattern.compile(".+" + Pattern.quote(STALE_PIPE_DIR_SUFFIX) + "[0-9]+-[0-9]+");
  private static final String PERIODICAL_CLEANUP_JOB_ID =
      "PipeDataNodeHardlinkOrCopiedFileDirStartupCleaner#cleanTsFileDir()";
  private static final long DELETE_MAX_PATH_COUNT_PER_ROUND = 100_000L;
  private static final long DELETE_MAX_TIME_PER_ROUND_MS = 1_000L;
  private static final PeriodicalStalePipeDirCleaner PERIODICAL_STALE_PIPE_DIR_CLEANER =
      new PeriodicalStalePipeDirCleaner();
  private static final AtomicBoolean PERIODICAL_CLEANUP_JOB_REGISTERED = new AtomicBoolean(false);

  /**
   * Delete the data directory and all of its subdirectories that contain the
   * PipeConfig.PIPE_TSFILE_DIR_NAME directory.
   */
  public static void clean(final PeriodicalJobRegistrar periodicalJobRegistrar) {
    cleanTsFileDir(periodicalJobRegistrar);
    cleanSnapshotDir();
  }

  private static void cleanTsFileDir(final PeriodicalJobRegistrar periodicalJobRegistrar) {
    final String pipeHardlinkBaseDirName = PipeConfig.getInstance().getPipeHardlinkBaseDirName();
    final String pipeHardlinkTsFileDirName =
        PipeConfig.getInstance().getPipeHardlinkTsFileDirName();
    final List<File> stalePipeDirs = new ArrayList<>();
    for (final File pipeBaseDir : getPipeBaseDirs(pipeHardlinkBaseDirName)) {
      // Stale pipe dirs left by an older version, e.g., <dataDir>/pipe.startup-cleaning-...
      collectInterruptedStalePipeDirs(
          pipeBaseDir.getParentFile(), pipeHardlinkBaseDirName, stalePipeDirs);
      // Stale tsfile dirs under the pipe base dir, e.g., <pipeDir>/tsfile.startup-cleaning-...
      collectInterruptedStalePipeDirs(pipeBaseDir, pipeHardlinkTsFileDirName, stalePipeDirs);

      final File pipeTsFileDir = new File(pipeBaseDir, pipeHardlinkTsFileDirName);
      if (pipeTsFileDir.isDirectory()) {
        moveAsideAndCollect(pipeTsFileDir, stalePipeDirs, PipeDataNodeResourceManager.tsfile());
      }
    }
    PERIODICAL_STALE_PIPE_DIR_CLEANER.addStalePipeDirs(stalePipeDirs);
    registerPeriodicalCleanupJob(periodicalJobRegistrar);
  }

  /** Returns the pipe base directory of every local data dir, i.e. one per disk. */
  private static Set<File> getPipeBaseDirs(final String pipeHardlinkBaseDirName) {
    final Set<File> pipeBaseDirs = new LinkedHashSet<>();
    for (final String dataDir : IoTDBDescriptor.getInstance().getConfig().getLocalDataDirs()) {
      pipeBaseDirs.add(new File(new File(dataDir), pipeHardlinkBaseDirName));
    }
    return pipeBaseDirs;
  }

  private static void collectInterruptedStalePipeDirs(
      final @Nullable File dir, final String movedDirName, final List<File> stalePipeDirs) {
    if (Objects.isNull(dir)) {
      return;
    }
    // Only the directories this cleaner has moved aside are matched, not any similar name.
    final String stalePipeDirNamePrefix = movedDirName + STALE_PIPE_DIR_SUFFIX;
    final File[] stalePipeDirFiles =
        dir.listFiles(
            file -> file.isDirectory() && file.getName().startsWith(stalePipeDirNamePrefix));
    if (stalePipeDirFiles == null) {
      return;
    }

    for (final File stalePipeDir : stalePipeDirFiles) {
      LOGGER.info(
          DataNodePipeMessages.PIPE_STALE_HARDLINK_DIR_FOUND_REGISTERING_PERIODICAL_DELETE,
          stalePipeDir);
      stalePipeDirs.add(stalePipeDir);
    }
  }

  static void moveAsideAndCollect(
      final File pipeDir,
      final List<File> stalePipeDirs,
      final PipeTsFileResourceManager resourceManager) {
    final File[] children = pipeDir.listFiles();
    if (children == null && pipeDir.isDirectory()) {
      LOGGER.warn(
          DataNodePipeMessages.PIPE_HARDLINK_DIR_MOVE_FAILED_SKIPPING_PERIODICAL_DELETE,
          pipeDir,
          new IOException(pipeDir.getPath()));
      return;
    }
    if (children != null) {
      final List<File> manuallyRetainedPipeDirs = new ArrayList<>();
      for (final File child : children) {
        if (STALE_PIPE_SCOPE_DIR_NAME.matcher(child.getName()).matches()) {
          continue;
        }
        try {
          if (!isPathOfType(child.toPath(), true) || !hasManualInterventionMarker(child)) {
            continue;
          }
        } catch (final IOException | SecurityException e) {
          LOGGER.warn(
              DataNodePipeMessages.PIPE_HARDLINK_DIR_MOVE_FAILED_SKIPPING_PERIODICAL_DELETE,
              child,
              e);
        }
        manuallyRetainedPipeDirs.add(child);
        resourceManager.registerPipeTsFileDirPath(child.getName(), child);
      }

      if (!manuallyRetainedPipeDirs.isEmpty()) {
        moveUnretainedChildrenAside(pipeDir, children, manuallyRetainedPipeDirs, stalePipeDirs);
        return;
      }
    }

    try {
      final File stalePipeDir = moveAside(pipeDir);
      LOGGER.info(
          DataNodePipeMessages.PIPE_HARDLINK_DIR_FOUND_MOVED_TO_PERIODICAL_DELETE,
          pipeDir,
          stalePipeDir);
      stalePipeDirs.add(stalePipeDir);
    } catch (final IOException e) {
      LOGGER.warn(DataNodePipeMessages.PIPE_HARDLINK_DIR_MOVE_FAILED_DELETING_SYNC, pipeDir, e);
      org.apache.iotdb.commons.utils.FileUtils.deleteFileOrDirectory(pipeDir, true);
      LOGGER.info(
          DataNodePipeMessages.PIPE_HARDLINK_DIR_FOUND_DELETING_IT_RESULT,
          pipeDir,
          !pipeDir.exists());
    }
  }

  private static boolean hasManualInterventionMarker(final File pipeTsFileDir) throws IOException {
    final Path pipeDir = pipeTsFileDir.toPath();
    final Path markerDir = pipeDir.resolve(PipeTsFileResource.MANUAL_INTERVENTION_MARKER_DIR);
    if (!isPathOfType(markerDir, true)) {
      return false;
    }
    try (final DirectoryStream<Path> markers = Files.newDirectoryStream(markerDir, "*.tsfile")) {
      for (final Path marker : markers) {
        final Path pipeFile = pipeDir.resolve(marker.getFileName());
        if (isPathOfType(marker, false)
            && isPathOfType(pipeFile, false)
            && Files.isSameFile(marker, pipeFile)) {
          return true;
        }
      }
    }
    return false;
  }

  private static boolean isPathOfType(final Path path, final boolean directory) throws IOException {
    try {
      final BasicFileAttributes attributes =
          Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
      return directory ? attributes.isDirectory() : attributes.isRegularFile();
    } catch (final NoSuchFileException ignored) {
      return false;
    }
  }

  private static void moveUnretainedChildrenAside(
      final File pipeDir,
      final File[] children,
      final List<File> manuallyRetainedPipeDirs,
      final List<File> stalePipeDirs) {
    File stalePipeDir = null;
    try {
      stalePipeDir = createStalePipeDir(pipeDir);
    } catch (final IOException e) {
      LOGGER.warn(
          DataNodePipeMessages.PIPE_HARDLINK_DIR_MOVE_FAILED_SKIPPING_PERIODICAL_DELETE,
          pipeDir,
          e);
    }
    for (final File child : children) {
      if (manuallyRetainedPipeDirs.contains(child)) {
        continue;
      }
      if (stalePipeDir != null) {
        try {
          Files.move(child.toPath(), new File(stalePipeDir, child.getName()).toPath());
          continue;
        } catch (final IOException e) {
          LOGGER.warn(DataNodePipeMessages.PIPE_HARDLINK_DIR_MOVE_FAILED_DELETING_SYNC, child, e);
        }
      }
      final CleanupRoundResult result = deleteQuietlyWithThrottle(child);
      if (!result.finished) {
        stalePipeDirs.add(child);
      }
      LOGGER.info(
          DataNodePipeMessages.PIPE_HARDLINK_DIR_FOUND_DELETING_IT_RESULT, child, result.finished);
    }
    if (stalePipeDir != null) {
      stalePipeDirs.add(stalePipeDir);
    }
  }

  private static File createStalePipeDir(final File pipeDir) throws IOException {
    final File parentDir = pipeDir.getParentFile();
    if (Objects.isNull(parentDir)) {
      throw new IOException(
          DataNodePipeMessages.EXCEPTION_FAILED_TO_GET_PARENT_DIR_OF_8CE21C1D + pipeDir);
    }

    final long timestamp = System.currentTimeMillis();
    for (int i = 0; ; ++i) {
      final File stalePipeDir =
          new File(parentDir, pipeDir.getName() + STALE_PIPE_DIR_SUFFIX + timestamp + "-" + i);
      try {
        return Files.createDirectory(stalePipeDir.toPath()).toFile();
      } catch (final FileAlreadyExistsException ignored) {
        continue;
      }
    }
  }

  private static File moveAside(final File pipeDir) throws IOException {
    final File parentDir = pipeDir.getParentFile();
    if (Objects.isNull(parentDir)) {
      throw new IOException(
          DataNodePipeMessages.EXCEPTION_FAILED_TO_GET_PARENT_DIR_OF_8CE21C1D + pipeDir);
    }

    final long timestamp = System.currentTimeMillis();
    for (int i = 0; ; ++i) {
      final File stalePipeDir =
          new File(parentDir, pipeDir.getName() + STALE_PIPE_DIR_SUFFIX + timestamp + "-" + i);
      if (!stalePipeDir.exists()) {
        Files.move(pipeDir.toPath(), stalePipeDir.toPath());
        return stalePipeDir;
      }
    }
  }

  private static void registerPeriodicalCleanupJob(
      final PeriodicalJobRegistrar periodicalJobRegistrar) {
    if (!PERIODICAL_CLEANUP_JOB_REGISTERED.compareAndSet(false, true)) {
      return;
    }

    periodicalJobRegistrar.register(
        PERIODICAL_CLEANUP_JOB_ID,
        PERIODICAL_STALE_PIPE_DIR_CLEANER::cleanOneRound,
        PipeConfig.getInstance().getPipeSubtaskExecutorCronHeartbeatEventIntervalSeconds());
  }

  public static void submitStalePipeDirForPeriodicalCleanup(final File stalePipeDir) {
    if (stalePipeDir != null && !tryMoveDroppedPipeDir(stalePipeDir)) {
      retireManualInterventionMarker(stalePipeDir);
      PERIODICAL_STALE_PIPE_DIR_CLEANER.pendingDroppedPipeDirs.offer(stalePipeDir);
    }
  }

  private static void retireManualInterventionMarker(final File pipeDir) {
    final Path scope = pipeDir.toPath();
    final Path marker = scope.resolve(PipeTsFileResource.MANUAL_INTERVENTION_MARKER_DIR);
    try {
      Files.move(marker, scope.resolve(DROPPED_RETENTION_DIR_NAME));
    } catch (final NoSuchFileException ignored) {
      return;
    } catch (final IOException | SecurityException | UnsupportedOperationException failure) {
      LOGGER.warn(
          DataNodePipeMessages.PIPE_HARDLINK_DIR_MOVE_FAILED_SKIPPING_PERIODICAL_DELETE,
          marker,
          failure);
      return;
    }

    try {
      PipeTsFileResourceManager.forceDirectoryMetadata(scope);
    } catch (final IOException | SecurityException | UnsupportedOperationException failure) {
      LOGGER.warn(
          DataNodePipeMessages.PIPE_HARDLINK_DIR_MOVE_FAILED_SKIPPING_PERIODICAL_DELETE,
          marker,
          failure);
    }
  }

  private static boolean tryMoveDroppedPipeDir(final File stalePipeDir) {
    final File stalePipeDirToDelete;
    if (stalePipeDir.isDirectory()) {
      try {
        stalePipeDirToDelete = moveAside(stalePipeDir);
        LOGGER.info(
            DataNodePipeMessages.PIPE_HARDLINK_DIR_FOUND_MOVED_TO_PERIODICAL_DELETE,
            stalePipeDir,
            stalePipeDirToDelete);
      } catch (final IOException e) {
        LOGGER.warn(
            DataNodePipeMessages.PIPE_HARDLINK_DIR_MOVE_FAILED_SKIPPING_PERIODICAL_DELETE,
            stalePipeDir,
            e);
        return false;
      }
    } else {
      return !Files.exists(stalePipeDir.toPath(), LinkOption.NOFOLLOW_LINKS);
    }

    LOGGER.info(
        DataNodePipeMessages.PIPE_STALE_HARDLINK_DIR_FOUND_REGISTERING_PERIODICAL_DELETE,
        stalePipeDirToDelete);
    PERIODICAL_STALE_PIPE_DIR_CLEANER.addStalePipeDir(stalePipeDirToDelete);
    return true;
  }

  private static CleanupRoundResult deleteQuietlyWithThrottle(final File stalePipeDir) {
    if (!stalePipeDir.exists()) {
      return CleanupRoundResult.finished();
    }

    final AtomicBoolean deleteResult = new AtomicBoolean(true);
    final AtomicLong deletedPathCount = new AtomicLong(0);
    final long deadlineNanos = System.nanoTime() + DELETE_MAX_TIME_PER_ROUND_MS * 1_000_000L;
    try {
      Files.walkFileTree(
          stalePipeDir.toPath(),
          new SimpleFileVisitor<Path>() {
            @Override
            public FileVisitResult preVisitDirectory(
                final Path dir, final BasicFileAttributes attrs) {
              return shouldStop(deletedPathCount, deadlineNanos)
                  ? FileVisitResult.TERMINATE
                  : FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFile(final Path file, final BasicFileAttributes attrs) {
              return deletePath(file, deleteResult, deletedPathCount, deadlineNanos);
            }

            @Override
            public FileVisitResult visitFileFailed(final Path file, final IOException exc) {
              deleteResult.set(false);
              return deletePath(file, deleteResult, deletedPathCount, deadlineNanos);
            }

            @Override
            public FileVisitResult postVisitDirectory(final Path dir, final IOException exc) {
              if (exc != null) {
                deleteResult.set(false);
              }
              return deletePath(dir, deleteResult, deletedPathCount, deadlineNanos);
            }
          });
    } catch (final IOException e) {
      deleteResult.set(false);
    }

    return new CleanupRoundResult(
        deletedPathCount.get(), deleteResult.get() && !stalePipeDir.exists(), deleteResult.get());
  }

  private static FileVisitResult deletePath(
      final Path path,
      final AtomicBoolean deleteResult,
      final AtomicLong deletedPathCount,
      final long deadlineNanos) {
    if (shouldStop(deletedPathCount, deadlineNanos)) {
      return FileVisitResult.TERMINATE;
    }

    try {
      if (Files.deleteIfExists(path)) {
        deletedPathCount.incrementAndGet();
      }
    } catch (final IOException e) {
      deleteResult.set(false);
    }
    return shouldStop(deletedPathCount, deadlineNanos)
        ? FileVisitResult.TERMINATE
        : FileVisitResult.CONTINUE;
  }

  private static boolean shouldStop(final AtomicLong deletedPathCount, final long deadlineNanos) {
    return Thread.currentThread().isInterrupted()
        || deletedPathCount.get() >= DELETE_MAX_PATH_COUNT_PER_ROUND
        || System.nanoTime() >= deadlineNanos;
  }

  @FunctionalInterface
  public interface PeriodicalJobRegistrar {

    void register(String id, Runnable periodicalJob, long intervalInSeconds);
  }

  private static class PeriodicalStalePipeDirCleaner {

    private final ConcurrentLinkedQueue<File> pendingDroppedPipeDirs =
        new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<File> stalePipeDirs = new ConcurrentLinkedQueue<>();
    private File currentStalePipeDir;

    private void addStalePipeDir(final File stalePipeDir) {
      stalePipeDirs.offer(stalePipeDir);
    }

    private void addStalePipeDirs(final List<File> stalePipeDirs) {
      stalePipeDirs.forEach(this::addStalePipeDir);
    }

    private void cleanOneRound() {
      final File pendingDroppedPipeDir = pendingDroppedPipeDirs.poll();
      if (pendingDroppedPipeDir != null && !tryMoveDroppedPipeDir(pendingDroppedPipeDir)) {
        pendingDroppedPipeDirs.offer(pendingDroppedPipeDir);
      }
      long deletedPathCount = 0;
      while (true) {
        if (currentStalePipeDir == null) {
          currentStalePipeDir = stalePipeDirs.poll();
        }
        if (currentStalePipeDir == null) {
          return;
        }

        final CleanupRoundResult result = deleteQuietlyWithThrottle(currentStalePipeDir);
        deletedPathCount += result.deletedPathCount;

        if (result.finished) {
          LOGGER.info(
              DataNodePipeMessages.PIPE_HARDLINK_DIR_PERIODICAL_DELETE_FINISHED,
              currentStalePipeDir,
              result.success);
          currentStalePipeDir = null;
          continue;
        }

        if (deletedPathCount > 0 || !result.success) {
          LOGGER.info(
              DataNodePipeMessages.PIPE_HARDLINK_DIR_PERIODICAL_DELETE_PROGRESS,
              deletedPathCount,
              currentStalePipeDir,
              result.success);
        }
        if (!result.success) {
          stalePipeDirs.offer(currentStalePipeDir);
          currentStalePipeDir = null;
        }
        return;
      }
    }
  }

  private static class CleanupRoundResult {

    private final long deletedPathCount;
    private final boolean finished;
    private final boolean success;

    private CleanupRoundResult(
        final long deletedPathCount, final boolean finished, final boolean success) {
      this.deletedPathCount = deletedPathCount;
      this.finished = finished;
      this.success = success;
    }

    private static CleanupRoundResult finished() {
      return new CleanupRoundResult(0, true, true);
    }
  }

  private static void cleanSnapshotDir() {
    final File iotConsensusV2Dir =
        new File(
            IoTDBDescriptor.getInstance().getConfig().getConsensusDir()
                + File.separator
                + PipeSnapshotResourceManager.PIPE_SNAPSHOT_DIR_NAME);
    if (iotConsensusV2Dir.isDirectory()) {
      LOGGER.info(DataNodePipeMessages.PIPE_SNAPSHOT_DIR_FOUND_DELETING_IT, iotConsensusV2Dir);
      org.apache.iotdb.commons.utils.FileUtils.deleteFileOrDirectory(iotConsensusV2Dir);
    }
  }

  private PipeDataNodeHardlinkOrCopiedFileDirStartupCleaner() {
    // util class
  }
}
