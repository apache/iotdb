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

package org.apache.iotdb.db.storageengine.dataregion.read.reader.chunk;

import org.apache.iotdb.calc.utils.ObjectTypeUtils;
import org.apache.iotdb.db.queryengine.execution.fragment.QueryContext;
import org.apache.iotdb.db.queryengine.metric.SeriesScanCostMetricSet;
import org.apache.iotdb.db.storageengine.buffer.ChunkCache;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileID;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.utils.ModificationUtils;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.controller.IChunkLoader;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.read.reader.IChunkReader;
import org.apache.tsfile.read.reader.IPageReader;
import org.apache.tsfile.read.reader.chunk.AlignedChunkReader;
import org.apache.tsfile.read.reader.chunk.TableChunkReader;
import org.apache.tsfile.read.reader.page.AlignedPageReader;
import org.apache.tsfile.read.reader.page.ValuePageReader;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.LongConsumer;

import static org.apache.iotdb.db.queryengine.metric.SeriesScanCostMetricSet.INIT_CHUNK_READER_ALIGNED_DISK;

public class DiskAlignedChunkLoader implements IChunkLoader {

  private final QueryContext context;

  private final TsFileResource resource;

  // for table model, it will be false
  // for tree model, it will be true
  private final boolean ignoreAllNullRows;

  // deletions for value columns whose metadata were removed to null before loading this chunk
  private final List<TimeRange> removedValueColumnDeletions;

  private static final SeriesScanCostMetricSet SERIES_SCAN_COST_METRIC_SET =
      SeriesScanCostMetricSet.getInstance();

  public DiskAlignedChunkLoader(
      QueryContext context, TsFileResource resource, boolean ignoreAllNullRows) {
    this(context, resource, ignoreAllNullRows, null);
  }

  public DiskAlignedChunkLoader(
      QueryContext context,
      TsFileResource resource,
      boolean ignoreAllNullRows,
      List<TimeRange> removedValueColumnDeletions) {
    this.context = context;
    this.resource = resource;
    this.ignoreAllNullRows = ignoreAllNullRows;
    this.removedValueColumnDeletions = removedValueColumnDeletions;
  }

  @Override
  public Chunk loadChunk(ChunkMetadata chunkMetaData) {
    throw new UnsupportedOperationException();
  }

  @Override
  public void close() throws IOException {
    // there is no resource need to be closed
  }

  @Override
  public IChunkReader getChunkReader(IChunkMetadata chunkMetaData, Filter globalTimeFilter)
      throws IOException {
    long t1 = System.nanoTime();
    try {
      AbstractAlignedChunkMetadata alignedChunkMetadata =
          (AbstractAlignedChunkMetadata) chunkMetaData;
      ChunkMetadata timeChunkMetadata = (ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata();
      Chunk timeChunk =
          ChunkCache.getInstance()
              .get(
                  new ChunkCache.ChunkCacheKey(
                      resource.getTsFilePath(),
                      resource.getTsFileID(),
                      timeChunkMetadata.getOffsetOfChunkHeader(),
                      resource.isClosed()),
                  timeChunkMetadata.getDeleteIntervalList(),
                  timeChunkMetadata.getStatistics(),
                  context);
      List<Chunk> valueChunkList = new ArrayList<>();
      try {
        for (IChunkMetadata valueChunkMetadata : alignedChunkMetadata.getValueChunkMetadataList()) {
          Chunk chunk =
              valueChunkMetadata == null
                  ? null
                  : ChunkCache.getInstance()
                      .get(
                          new ChunkCache.ChunkCacheKey(
                              resource.getTsFilePath(),
                              resource.getTsFileID(),
                              valueChunkMetadata.getOffsetOfChunkHeader(),
                              resource.isClosed()),
                          valueChunkMetadata.getDeleteIntervalList(),
                          valueChunkMetadata.getStatistics(),
                          context);
          final TsFileID tsFileID = getTsFileID();
          if (chunk != null
              && tsFileID.regionId > 0
              && chunkMetaData.getDataType() == TSDataType.OBJECT) {
            chunk
                .getHeader()
                .setReplaceDecoder(
                    decoder -> ObjectTypeUtils.getReplaceDecoder(decoder, tsFileID.regionId));
          }
          valueChunkList.add(chunk);
        }
        LongConsumer filterRowsRecorder =
            this.context.getQueryStatistics()::addFilteredRowsOfPageLevel;
        long t2 = System.nanoTime();
        IChunkReader chunkReader =
            ignoreAllNullRows
                ? new AlignedChunkReader(
                    timeChunk, valueChunkList, globalTimeFilter, filterRowsRecorder)
                : new TableChunkReader(
                    timeChunk, valueChunkList, globalTimeFilter, filterRowsRecorder);
        if (ignoreAllNullRows) {
          markDeletedPagesModified(
              chunkReader.loadPageReaderList(),
              timeChunk,
              valueChunkList,
              alignedChunkMetadata.isModified());
        }
        if (timeChunk.getEncryptParam() != null && timeChunk.getEncryptParam().isTdePageAead()) {
          context.getQueryChunkReaders().retain(chunkReader, chunkReader.loadPageReaderList());
        }
        SERIES_SCAN_COST_METRIC_SET.recordSeriesScanCost(
            INIT_CHUNK_READER_ALIGNED_DISK, System.nanoTime() - t2);

        return chunkReader;
      } catch (IOException | RuntimeException | Error failure) {
        timeChunk.close();
        for (Chunk valueChunk : valueChunkList) {
          if (valueChunk != null) {
            valueChunk.close();
          }
        }
        throw failure;
      }
    } finally {
      long time = System.nanoTime() - t1;
      context.getQueryStatistics().getConstructAlignedChunkReadersDiskCount().getAndAdd(1);
      context.getQueryStatistics().getConstructAlignedChunkReadersDiskTime().getAndAdd(time);
    }
  }

  private void markDeletedPagesModified(
      List<IPageReader> pageReaderList,
      Chunk timeChunk,
      List<Chunk> valueChunkList,
      boolean chunkModified) {
    List<TimeRange> timeDeletions = timeChunk.getDeleteIntervalList();
    boolean hasTimeDeletions = timeDeletions != null && !timeDeletions.isEmpty();
    boolean hasRemovedValueDeletions =
        removedValueColumnDeletions != null && !removedValueColumnDeletions.isEmpty();
    boolean hasNullValueChunk = false;
    boolean hasValueChunkDeletions = false;
    for (Chunk valueChunk : valueChunkList) {
      if (valueChunk == null) {
        hasNullValueChunk = true;
      } else if (valueChunk.getDeleteIntervalList() != null
          && !valueChunk.getDeleteIntervalList().isEmpty()) {
        hasValueChunkDeletions = true;
      }
    }
    if (!hasTimeDeletions
        && !hasRemovedValueDeletions
        && !hasValueChunkDeletions
        && !(chunkModified && hasNullValueChunk && removedValueColumnDeletions == null)) {
      return;
    }
    for (IPageReader pageReader : pageReaderList) {
      if (pageReader.isModified() || !(pageReader instanceof AlignedPageReader)) {
        continue;
      }
      AlignedPageReader alignedPageReader = (AlignedPageReader) pageReader;
      Statistics<?> timeStats = alignedPageReader.getTimeStatistics();
      long pageStart = timeStats.getStartTime();
      long pageEnd = timeStats.getEndTime();
      if ((hasTimeDeletions && hasOverlap(timeDeletions, pageStart, pageEnd))
          || (hasRemovedValueDeletions
              && hasOverlap(removedValueColumnDeletions, pageStart, pageEnd))
          || (chunkModified && hasNullValueChunk && removedValueColumnDeletions == null)
          || hasDroppedValuePageDeletion(alignedPageReader, valueChunkList, pageStart, pageEnd)) {
        alignedPageReader.setModified(true);
      }
    }
  }

  private static boolean hasDroppedValuePageDeletion(
      AlignedPageReader alignedPageReader,
      List<Chunk> valueChunkList,
      long pageStart,
      long pageEnd) {
    List<ValuePageReader> valuePageReaders = alignedPageReader.getValuePageReaderList();
    int size = Math.min(valueChunkList.size(), valuePageReaders.size());
    for (int i = 0; i < size; i++) {
      if (valuePageReaders.get(i) != null) {
        continue;
      }
      Chunk valueChunk = valueChunkList.get(i);
      if (valueChunk != null
          && hasOverlap(valueChunk.getDeleteIntervalList(), pageStart, pageEnd)) {
        return true;
      }
    }
    return false;
  }

  private static boolean hasOverlap(List<TimeRange> deletions, long startTime, long endTime) {
    if (deletions == null || deletions.isEmpty()) {
      return false;
    }
    for (TimeRange range : deletions) {
      if (ModificationUtils.overlap(startTime, endTime, range.getMin(), range.getMax())) {
        return true;
      }
    }
    return false;
  }

  public TsFileID getTsFileID() {
    return resource.getTsFileID();
  }

  public File getTsFile() {
    return resource.getTsFile();
  }
}
