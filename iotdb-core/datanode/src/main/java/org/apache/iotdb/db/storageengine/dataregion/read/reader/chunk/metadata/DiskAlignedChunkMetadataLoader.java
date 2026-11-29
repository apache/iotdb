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

package org.apache.iotdb.db.storageengine.dataregion.read.reader.chunk.metadata;

import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.queryengine.execution.fragment.QueryContext;
import org.apache.iotdb.db.queryengine.metric.SeriesScanCostMetricSet;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.chunk.DiskAlignedChunkLoader;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.utils.ModificationUtils;

import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.AbstractAlignedTimeSeriesMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.ITimeSeriesMetadata;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.controller.IChunkMetadataLoader;
import org.apache.tsfile.read.filter.basic.Filter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.apache.iotdb.db.queryengine.metric.SeriesScanCostMetricSet.CHUNK_METADATA_FILTER_ALIGNED_DISK;
import static org.apache.iotdb.db.queryengine.metric.SeriesScanCostMetricSet.CHUNK_METADATA_MODIFICATION_ALIGNED_DISK;
import static org.apache.iotdb.db.queryengine.metric.SeriesScanCostMetricSet.LOAD_CHUNK_METADATA_LIST_ALIGNED_DISK;

public class DiskAlignedChunkMetadataLoader implements IChunkMetadataLoader {

  private final TsFileResource resource;
  private final QueryContext context;

  // global time filter, only used to check time range
  private final Filter globalTimeFilter;

  // time column's modifications, means deletion for entire row
  private final List<ModEntry> timeColumnModifications;

  // all sub sensors' modifications
  private final List<List<ModEntry>> valueColumnsModifications;

  // for table model, it will be false
  // for tree model, it will be true
  private final boolean ignoreAllNullRows;

  private static final Logger DEBUG_LOGGER = LoggerFactory.getLogger("QUERY_DEBUG");
  private static final SeriesScanCostMetricSet SERIES_SCAN_COST_METRIC_SET =
      SeriesScanCostMetricSet.getInstance();

  public DiskAlignedChunkMetadataLoader(
      TsFileResource resource,
      QueryContext context,
      Filter globalTimeFilter,
      List<ModEntry> timeModifications,
      List<List<ModEntry>> valueColumnsModifications,
      boolean ignoreAllNullRows) {
    this.resource = resource;
    this.context = context;
    this.globalTimeFilter = globalTimeFilter;
    this.timeColumnModifications = timeModifications;
    this.valueColumnsModifications = valueColumnsModifications;
    this.ignoreAllNullRows = ignoreAllNullRows;
  }

  @Override
  public List<IChunkMetadata> loadChunkMetadataList(ITimeSeriesMetadata timeSeriesMetadata) {
    final long t1 = System.nanoTime();
    try {
      List<AbstractAlignedChunkMetadata> alignedChunkMetadataList =
          ((AbstractAlignedTimeSeriesMetadata) timeSeriesMetadata).getCopiedChunkMetadataList();

      if (!alignedChunkMetadataList.isEmpty()) {
        // remove not satisfied ChunkMetaData
        final long t2 = System.nanoTime();
        alignedChunkMetadataList.removeIf(
            alignedChunkMetaData ->
                ChunkMetadataLoaderUtils.shouldSkipAndRecord(
                    alignedChunkMetaData, globalTimeFilter, context));
        if (context.isDebug()) {
          DEBUG_LOGGER.info(StorageEngineMessages.AFTER_FILTER_CHUNK_METADATA_LIST);
          alignedChunkMetadataList.forEach(c -> DEBUG_LOGGER.info(c.toString()));
        }

        SERIES_SCAN_COST_METRIC_SET.recordSeriesScanCost(
            CHUNK_METADATA_FILTER_ALIGNED_DISK, System.nanoTime() - t2);
      }

      final long t3 = System.nanoTime();

      if (context.isDebug()) {
        DEBUG_LOGGER.info(
            StorageEngineMessages.STORAGE_LOG_MODIFICATIONS_SIZE_IS_FOR_FILE_PATH_EED7FD92,
            valueColumnsModifications.size(),
            resource.getTsFilePath());
        valueColumnsModifications.forEach(c -> DEBUG_LOGGER.info(c.toString()));
      }

      // remove ChunkMetadata that have been deleted
      ModificationUtils.modifyAlignedChunkMetaData(
          alignedChunkMetadataList,
          timeColumnModifications,
          valueColumnsModifications,
          ignoreAllNullRows);

      if (context.isDebug()) {
        DEBUG_LOGGER.info(StorageEngineMessages.AFTER_MODIFICATION_CHUNK_METADATA_LIST);
        alignedChunkMetadataList.forEach(c -> DEBUG_LOGGER.info(c.toString()));
      }
      SERIES_SCAN_COST_METRIC_SET.recordSeriesScanCost(
          CHUNK_METADATA_MODIFICATION_ALIGNED_DISK, System.nanoTime() - t3);

      // it is ok, even if it is not thread safe, because the cost of creating a DiskChunkLoader is
      // very cheap.
      alignedChunkMetadataList.forEach(
          chunkMetadata -> {
            if (chunkMetadata.needSetChunkLoader()) {
              chunkMetadata.setVersion(resource.getVersion());
              chunkMetadata.setClosed(resource.isClosed());
              List<TimeRange> removedValueColumnDeletions =
                  ignoreAllNullRows
                      ? collectRemovedValueColumnDeletions(chunkMetadata)
                      : Collections.emptyList();
              chunkMetadata.setChunkLoader(
                  new DiskAlignedChunkLoader(
                      context, resource, ignoreAllNullRows, removedValueColumnDeletions));
            }
          });

      return new ArrayList<>(alignedChunkMetadataList);
    } finally {
      SERIES_SCAN_COST_METRIC_SET.recordSeriesScanCost(
          LOAD_CHUNK_METADATA_LIST_ALIGNED_DISK, System.nanoTime() - t1);
    }
  }

  private List<TimeRange> collectRemovedValueColumnDeletions(
      AbstractAlignedChunkMetadata chunkMetadata) {
    List<IChunkMetadata> valueChunkMetadataList = chunkMetadata.getValueChunkMetadataList();
    long chunkStart = chunkMetadata.getStartTime();
    long chunkEnd = chunkMetadata.getEndTime();
    List<TimeRange> deletions = null;
    for (int i = 0,
            size = Math.min(valueChunkMetadataList.size(), valueColumnsModifications.size());
        i < size;
        i++) {
      if (valueChunkMetadataList.get(i) != null) {
        continue;
      }
      List<ModEntry> mods = valueColumnsModifications.get(i);
      if (mods == null || mods.isEmpty()) {
        continue;
      }
      for (ModEntry mod : mods) {
        TimeRange range = mod.getTimeRange();
        if (ModificationUtils.overlap(chunkStart, chunkEnd, range.getMin(), range.getMax())) {
          if (deletions == null) {
            deletions = new ArrayList<>();
          }
          deletions.add(range);
        }
      }
    }
    return deletions == null ? Collections.emptyList() : deletions;
  }
}
