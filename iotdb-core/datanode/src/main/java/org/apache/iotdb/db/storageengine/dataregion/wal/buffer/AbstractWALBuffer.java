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

package org.apache.iotdb.db.storageengine.dataregion.wal.buffer;

import org.apache.iotdb.commons.file.SystemFileFactory;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.storageengine.dataregion.wal.WALManager;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALWriter;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileStatus;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;

public abstract class AbstractWALBuffer implements IWALBuffer {
  private static final Logger logger = LoggerFactory.getLogger(AbstractWALBuffer.class);

  // WALNode identifier of this buffer
  protected final String identifier;
  // directory to store .wal files
  protected final String logDirectory;

  // WAL rolls increase these counters while cleanup can decrease them on another thread.
  // Each update must be atomic to avoid losing changes to this node's byte and file counts.
  protected final AtomicLong diskUsage = new AtomicLong();
  protected final AtomicLong fileNum = new AtomicLong();

  // current wal file version id
  protected volatile long currentWALFileVersion;
  // current search index
  protected volatile long currentSearchIndex;

  // current wal file log writer
  // it's safe to use volatile here to make this reference thread-safe.
  @SuppressWarnings("squid:S3077")
  protected volatile WALWriter currentWALFileWriter;

  // Only the sync thread accesses this state. Once sealed, the old WAL must never be written or
  // closed again, even if renaming it or creating its successor fails because the disk is full.
  private File pendingRollFile;
  private WALFileStatus pendingRollStatus;
  private long pendingRollSearchIndex;

  protected AbstractWALBuffer(
      String identifier, String logDirectory, long startFileVersion, long startSearchIndex)
      throws IOException {
    this.identifier = identifier;
    this.logDirectory = logDirectory;
    File logDirFile = SystemFileFactory.INSTANCE.getFile(logDirectory);
    if (!logDirFile.exists() && logDirFile.mkdirs()) {
      logger.info(
          StorageEngineMessages.CREATE_FOLDER_FOR_WAL_NODE_BUFFER, logDirectory, identifier);
    }
    // update info
    File[] walFiles = WALFileUtils.listAllWALFiles(logDirFile);
    addDiskUsage(Arrays.stream(walFiles).mapToLong(File::length).sum());
    addFileNum(walFiles.length);
    currentSearchIndex = startSearchIndex;
    currentWALFileWriter =
        new WALWriter(
            SystemFileFactory.INSTANCE.getFile(
                logDirectory,
                WALFileUtils.getLogFileName(
                    startFileVersion, currentSearchIndex, WALFileStatus.CONTAINS_SEARCH_INDEX)));
    // count the newly created WAL file into file number statistics
    addFileNum(1);
    currentWALFileVersion = startFileVersion;
  }

  @Override
  public long getCurrentWALFileVersion() {
    return currentWALFileVersion;
  }

  @Override
  public long getCurrentWALOriginalFileSize() {
    return currentWALFileWriter.originalSize();
  }

  /**
   * Notice: only called by syncBufferThread and old log writer will be closed by this function.
   *
   * @return last wal file
   * @throws IOException If failing to close or open the log writer
   */
  protected File rollLogWriter(long searchIndex, WALFileStatus fileStatus) throws IOException {
    if (!hasPendingRoll()) {
      // Record the boundary only after sealing and forcing the old WAL have both succeeded.
      currentWALFileWriter.close();
      pendingRollFile = currentWALFileWriter.getLogFile();
      pendingRollStatus = fileStatus;
      pendingRollSearchIndex = searchIndex;
      addDiskUsage(currentWALFileWriter.size());
    }
    File lastFile = pendingRollFile;
    String lastName = lastFile.getName();
    if (WALFileUtils.parseStatusCode(lastName) != pendingRollStatus) {
      String targetName =
          WALFileUtils.getLogFileName(
              WALFileUtils.parseVersionId(lastName),
              WALFileUtils.parseStartSearchIndex(lastName),
              pendingRollStatus);
      File targetFile = SystemFileFactory.INSTANCE.getFile(logDirectory, targetName);
      Files.move(
          lastFile.toPath(),
          targetFile.toPath(),
          StandardCopyOption.REPLACE_EXISTING,
          StandardCopyOption.ATOMIC_MOVE);
      lastFile = targetFile;
      pendingRollFile = targetFile;
    }
    // roll file
    long nextFileVersion = currentWALFileVersion + 1;
    File nextLogFile =
        SystemFileFactory.INSTANCE.getFile(
            logDirectory,
            WALFileUtils.getLogFileName(
                nextFileVersion, pendingRollSearchIndex, WALFileStatus.CONTAINS_SEARCH_INDEX));
    // A failed header write may leave a partial successor. Do not append to it on retry, or
    // overwrite an unexpected existing WAL; either requires recovery rather than online rotation.
    if (nextLogFile.length() > 0) {
      throw new FileAlreadyExistsException(nextLogFile.toString());
    }
    currentWALFileWriter = new WALWriter(nextLogFile);
    currentWALFileVersion = nextFileVersion;
    addFileNum(1);
    pendingRollFile = null;
    logger.debug(StorageEngineMessages.OPEN_NEW_WAL_FILE_FOR_BUFFER, nextLogFile, identifier);
    return lastFile;
  }

  protected boolean hasPendingRoll() {
    return pendingRollFile != null;
  }

  public long getDiskUsage() {
    return diskUsage.get();
  }

  public void addDiskUsage(long size) {
    diskUsage.addAndGet(size);
    WALManager.getInstance().addTotalDiskUsage(size);
  }

  public void subtractDiskUsage(long size) {
    diskUsage.addAndGet(-size);
    WALManager.getInstance().subtractTotalDiskUsage(size);
  }

  public long getFileNum() {
    return fileNum.get();
  }

  public void addFileNum(long num) {
    fileNum.addAndGet(num);
    WALManager.getInstance().addTotalFileNum(num);
  }

  public void subtractFileNum(long num) {
    fileNum.addAndGet(-num);
    WALManager.getInstance().subtractTotalFileNum(num);
  }

  @Override
  public long getCurrentSearchIndex() {
    return currentSearchIndex;
  }
}
