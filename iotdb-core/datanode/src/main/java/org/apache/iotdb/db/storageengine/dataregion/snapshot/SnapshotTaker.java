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

package org.apache.iotdb.db.storageengine.dataregion.snapshot;

import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.utils.FileUtils;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.DirectoryNotLegalException;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.flush.CompressionRatio;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.load.LoadTsFileManager;
import org.apache.iotdb.db.storageengine.load.LoadTsFileSnapshot;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * SnapshotTaker takes data snapshot for a DataRegion in one time. It does so by creating hard link
 * for files or copying them. SnapshotTaker supports two different ways of snapshot: Full Snapshot
 * and Incremental Snapshot. The former takes a snapshot for all files in an empty directory, and
 * the latter takes a snapshot based on the snapshot that took before.
 */
public class SnapshotTaker {
  private static final Logger LOGGER = LoggerFactory.getLogger(SnapshotTaker.class);
  private final DataRegion dataRegion;
  private SnapshotLogger snapshotLogger;
  private List<TsFileResource> seqFiles;
  private List<TsFileResource> unseqFiles;

  public SnapshotTaker(DataRegion dataRegion) {
    this.dataRegion = dataRegion;
  }

  public boolean takeFullSnapshot(String snapshotDirPath, boolean flushBeforeSnapshot)
      throws DirectoryNotLegalException, IOException {
    File snapshotDir = new File(snapshotDirPath);
    String snapshotId = snapshotDir.getName();
    return takeFullSnapshot(snapshotDirPath, snapshotId, snapshotId, flushBeforeSnapshot);
  }

  public boolean takeFullSnapshot(
      String snapshotDirPath,
      String tempSnapshotId,
      String finalSnapshotId,
      boolean flushBeforeSnapshot)
      throws DirectoryNotLegalException, IOException {
    File snapshotDir = new File(snapshotDirPath);
    if (snapshotDir.exists()
        && snapshotDir.listFiles() != null
        && Objects.requireNonNull(snapshotDir.listFiles()).length > 0) {
      // the directory should be empty or not exists
      throw new DirectoryNotLegalException(
          String.format(
              StorageEngineMessages.STORAGE_EXCEPTION_S_ALREADY_EXISTS_AND_IS_NOT_EMPTY_CF0BD6A4,
              snapshotDirPath));
    }

    if (!snapshotDir.exists() && !snapshotDir.mkdirs()) {
      throw new IOException(String.format(StorageEngineMessages.FAILED_TO_CREATE_DIR, snapshotDir));
    }

    File snapshotLog = new File(snapshotDir, SnapshotLogger.SNAPSHOT_LOG_NAME);
    try {
      snapshotLogger = new SnapshotLogger(snapshotLog);
      boolean success;
      snapshotLogger.logSnapshotId(finalSnapshotId);

      final Map<String, File> loadTerminalHistory;
      try {
        synchronized (dataRegion) {
          // Prevent lazy manager creation while selecting the LOAD and data snapshot boundary.
          final LoadTsFileManager loadManager =
              dataRegion.getLoadTsFileManagerIfPresent().orElse(null);
          if (loadManager != null) {
            loadManager.lockSnapshotBoundary();
          }
          try {
            loadTerminalHistory = LoadTsFileSnapshot.captureTerminalHistory(dataRegion);
            readLockTheFile();
            if (flushBeforeSnapshot) {
              dataRegion.writeLock("snapshotTaker");
              try {
                dataRegion.syncCloseAllWorkingTsFileProcessors();
              } finally {
                dataRegion.writeUnlock();
              }
            }
            // A COMMIT after data-file selection must not remove staging before it is copied.
            // Its pieces may predate the new replica's sync channel and never be replayed there.
            success = LoadTsFileSnapshot.snapshot(dataRegion, snapshotDir, loadTerminalHistory);
          } finally {
            if (loadManager != null) {
              loadManager.unlockSnapshotBoundary();
            }
          }
        }
        success = success && createSnapshot(seqFiles, tempSnapshotId);
        success = success && createSnapshot(unseqFiles, tempSnapshotId);
        success = success && snapshotCompressionRatio(snapshotDirPath);
      } finally {
        readUnlockTheFile();
      }

      if (!success) {
        LOGGER.warn(
            StorageEngineMessages.FAILED_TO_TAKE_SNAPSHOT_CLEAN_UP,
            dataRegion.getDatabaseName(),
            dataRegion.getDataRegionIdString());
        cleanUpWhenFail(finalSnapshotId);
      } else {
        snapshotLogger.logEnd();
        LOGGER.info(
            StorageEngineMessages.SUCCESSFULLY_TAKE_SNAPSHOT,
            dataRegion.getDatabaseName(),
            dataRegion.getDataRegionIdString(),
            snapshotDir.getParentFile().getAbsolutePath() + File.separator + finalSnapshotId);
      }

      return success;
    } catch (Exception e) {
      LOGGER.error(
          StorageEngineMessages.EXCEPTION_TAKING_SNAPSHOT,
          dataRegion.getDatabaseName(),
          dataRegion.getDataRegionIdString(),
          e);
      return false;
    } finally {
      try {
        snapshotLogger.close();
      } catch (Exception e) {
        LOGGER.error(StorageEngineMessages.FAILED_TO_CLOSE_SNAPSHOT_LOGGER, e);
      }
    }
  }

  private boolean snapshotCompressionRatio(String snapshotDir) {
    File compressionRatioFile =
        CompressionRatio.getInstance().getCompressionRatioFile(dataRegion.getDataRegionIdString());
    if (compressionRatioFile != null) {
      LOGGER.info(
          StorageEngineMessages.SNAPSHOTTING_COMPRESSION_RATIO, compressionRatioFile.getName());
      try {
        File snapshotFile = new File(snapshotDir, compressionRatioFile.getName());
        if (snapshotFile.createNewFile()) {
          // write one byte so that it will not be skipped
          Files.write(snapshotFile.toPath(), new byte[1]);
          LOGGER.info(
              StorageEngineMessages.SNAPSHOT_COMPRESSION_RATIO_IN_DIR,
              compressionRatioFile.getName(),
              snapshotDir);
          return true;
        }
      } catch (IOException ignored) {
        LOGGER.warn(
            StorageEngineMessages.CANNOT_SNAPSHOT_COMPRESSION_RATIO,
            compressionRatioFile.getName(),
            snapshotDir);
      }
      return false;
    }
    return true;
  }

  public boolean cleanSnapshot() {
    return clearSnapshotOfDataRegion(this.dataRegion);
  }

  public static boolean clearSnapshotOfDataRegion(DataRegion dataRegion) {
    String[] dataDirs = IoTDBDescriptor.getInstance().getConfig().getDataDirs();
    boolean allSuccess = true;
    for (String dataDir : dataDirs) {
      StringBuilder pathBuilder = new StringBuilder(dataDir);
      pathBuilder.append(File.separator).append(IoTDBConstant.SNAPSHOT_FOLDER_NAME);
      pathBuilder.append(File.separator).append(dataRegion.getDatabaseName());
      pathBuilder
          .append(IoTDBConstant.FILE_NAME_SEPARATOR)
          .append(dataRegion.getDataRegionIdString());
      try {
        String path = pathBuilder.toString();
        if (new File(path).exists()) {
          FileUtils.recursivelyDeleteFolder(path);
        }
      } catch (IOException e) {
        allSuccess = false;
        LOGGER.warn(StorageEngineMessages.CLEAR_SNAPSHOT_DIR_FAIL, pathBuilder, e);
      }
    }
    return allSuccess;
  }

  private void readLockTheFile() {
    TsFileManager manager = dataRegion.getTsFileManager();
    manager.readLock();
    try {
      seqFiles = manager.getTsFileList(true);
      unseqFiles = manager.getTsFileList(false);
      for (TsFileResource resource : seqFiles) {
        resource.readLock();
      }
      for (TsFileResource resource : unseqFiles) {
        resource.readLock();
      }
    } finally {
      manager.readUnlock();
    }
  }

  private void readUnlockTheFile() {
    for (TsFileResource resource : seqFiles) {
      resource.readUnlock();
    }
    for (TsFileResource resource : unseqFiles) {
      resource.readUnlock();
    }
  }

  private boolean createSnapshot(List<TsFileResource> resources, String snapshotId) {
    try {
      // Closing empty files can delete resources after readLockTheFile() captured them.
      // Remove them from subsequent snapshot processing and balance their captured read locks.
      resources.removeIf(
          resource -> {
            if (resource.isDeleted()) {
              resource.readUnlock();
              return true;
            }
            return false;
          });
      for (TsFileResource resource : resources) {
        if (!resource.isClosed()) {
          LOGGER.error(StorageEngineMessages.CANNOT_SNAPSHOT_UNCLOSED_TSFILE, resource);
          return false;
        }
        File tsFile = resource.getTsFile();
        File snapshotTsFile = getSnapshotFilePathForTsFile(tsFile, snapshotId);
        File snapshotResourceFile =
            new File(snapshotTsFile.getAbsolutePath() + TsFileResource.RESOURCE_SUFFIX);
        File snapshotDir = snapshotTsFile.getParentFile();
        // create hard link for tsfile, resource, mods
        createHardLink(snapshotTsFile, tsFile);

        if (resource.exclusiveModFileExists()) {
          copyFile(
              ModificationFile.getExclusiveMods(snapshotTsFile),
              ModificationFile.getExclusiveMods(tsFile));
        }

        if (resource.sharedModFileExists()) {
          File sharedModFile = resource.getSharedModFile().getFile();
          File snapshotSharedModFile = new File(snapshotDir, sharedModFile.getName());
          if (!snapshotSharedModFile.exists()) {
            copyFile(snapshotSharedModFile, sharedModFile);
          }

          // rewrite the resource in snapshot to update the mod file path
          ModificationFile sharedModFileTemp = resource.getSharedModFile();
          resource.setSharedModFile(new ModificationFile(snapshotSharedModFile, false), false);
          resource.serialize(snapshotResourceFile.getAbsolutePath());
          resource.setSharedModFile(sharedModFileTemp, false);
        } else {
          createHardLink(
              snapshotResourceFile,
              new File(tsFile.getAbsolutePath() + TsFileResource.RESOURCE_SUFFIX));
        }
      }
      return true;
    } catch (IOException e) {
      LOGGER.error(
          StorageEngineMessages.LOG_FAILED_TO_CREATE_SNAPSHOT_FOR_DATABASE_ARG_REGION_ARG_1A7C8DEA,
          dataRegion.getDatabaseName(),
          dataRegion.getDataRegionIdString(),
          e);
      return false;
    }
  }

  private void createHardLink(File target, File source) throws IOException {
    if (!target.getParentFile().exists()) {
      LOGGER.error(StorageEngineMessages.HARD_LINK_TARGET_DIR_NOT_EXIST, target.getParentFile());
    }
    if (!checkHardLinkSourceFile(source, 10)) {
      throw new FileNotFoundException(source.getAbsolutePath());
    }
    Files.deleteIfExists(target.toPath());
    SnapshotFileUtils.createLinkOrCopy(target.toPath(), source.toPath());
    snapshotLogger.logFile(source);
  }

  /** For "source file not exists" problem (jira787) debugging */
  private boolean checkHardLinkSourceFile(File source, int retry) {
    while (!source.exists() && retry > 0) {
      LOGGER.warn(StorageEngineMessages.HARD_LINK_SOURCE_FILE_RETRY, source, retry);
      try {
        Thread.sleep(TimeUnit.SECONDS.toMillis(1));
      } catch (InterruptedException ignore) {
        Thread.currentThread().interrupt();
      }
      retry--;
    }
    if (!source.exists()) {
      File parent = source.getParentFile();
      LOGGER.error(StorageEngineMessages.HARD_LINK_SOURCE_FILE_NOT_EXIST, source);
      String tryMsg = StorageEngineMessages.TRY_SHOW_FILES_IN_PARENT_DIR;
      if (parent == null) {
        tryMsg += StorageEngineMessages.CANNOT_SHOW_FILES_PARENT_DIR_NULL;
      } else {
        tryMsg += Arrays.toString(parent.listFiles());
      }
      LOGGER.error(tryMsg);
      return false;
    }
    return true;
  }

  private void copyFile(File target, File source) throws IOException {
    if (!target.getParentFile().exists()) {
      LOGGER.error(StorageEngineMessages.COPY_TARGET_DIR_NOT_EXIST, target.getParentFile());
    }
    if (!source.exists()) {
      LOGGER.error(StorageEngineMessages.COPY_SOURCE_FILE_NOT_EXIST, source);
    }
    Files.deleteIfExists(target.toPath());
    Files.copy(source.toPath(), target.toPath());
    snapshotLogger.logFile(source);
  }

  /**
   * Construct the snapshot file path for a given tsfile, and will create the dir. Eg, given a
   * tsfile in /data/iotdb/data/sequence/root.testsg/1/0/1-1-0-0.tsfile, with snapshotId "sm123",
   * the snapshot location will be /data/iotdb/data/snapshot/sm123/root.testsg/1/0/1-1-0-0.tsfile
   *
   * @param tsFile tsfile to be taken a snapshot
   * @param snapshotId the id for current snapshot
   * @return the File object of the snapshot file, and its parent directory will be created
   * @throws IOException
   */
  public File getSnapshotFilePathForTsFile(File tsFile, String snapshotId) throws IOException {
    // ... data (un)sequence databaseName dataRegionId timePartition tsFileName
    String[] splittedPath =
        tsFile.getAbsolutePath().split(File.separator.equals("\\") ? "\\\\" : File.separator);
    // snapshot dir will be like
    // ... data snapshot snapshotId (un)sequence databaseName dataRegionId timePartition
    StringBuilder stringBuilder = new StringBuilder();
    int i = 0;
    // build the prefix part of data dir
    for (; i < splittedPath.length - 5; ++i) {
      stringBuilder.append(splittedPath[i]);
      stringBuilder.append(File.separator);
    }
    stringBuilder.append(IoTDBConstant.SNAPSHOT_FOLDER_NAME);
    stringBuilder.append(File.separator);
    stringBuilder.append(dataRegion.getDatabaseName());
    stringBuilder.append(IoTDBConstant.FILE_NAME_SEPARATOR);
    stringBuilder.append(dataRegion.getDataRegionIdString());
    stringBuilder.append(File.separator);
    stringBuilder.append(snapshotId);
    stringBuilder.append(File.separator);
    // the content in here will be
    // ... data snapshot snapshotId

    // build the rest part for the dir
    for (; i < splittedPath.length - 1; ++i) {
      stringBuilder.append(splittedPath[i]);
      stringBuilder.append(File.separator);
    }
    File dir = new File(stringBuilder.toString());
    if (!dir.exists() && !dir.mkdirs()) {
      throw new IOException(StorageEngineMessages.CANNOT_CREATE_DIRECTORY + dir.getAbsolutePath());
    }
    return new File(dir, tsFile.getName());
  }

  private void cleanUpWhenFail(String snapshotId) {
    LOGGER.info(StorageEngineMessages.CLEANING_UP_SNAPSHOT_DIR, snapshotId);
    for (String dataDir : IoTDBDescriptor.getInstance().getConfig().getLocalDataDirs()) {
      File dataDirForThisSnapshot =
          new File(
              dataDir
                  + File.separator
                  + IoTDBConstant.SNAPSHOT_FOLDER_NAME
                  + File.separator
                  + snapshotId);
      if (dataDirForThisSnapshot.exists()) {
        try {
          FileUtils.recursivelyDeleteFolder(dataDirForThisSnapshot.getAbsolutePath());
        } catch (IOException e) {
          LOGGER.error(
              StorageEngineMessages.FAILED_DELETE_FOLDER_CLEANING_UP,
              dataDirForThisSnapshot.getAbsolutePath());
        }
      }
    }
  }
}
