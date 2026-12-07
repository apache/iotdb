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

package org.apache.iotdb.db.queryengine.execution.operator.source;

import org.apache.iotdb.commons.path.AlignedFullPath;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext;
import org.apache.iotdb.db.queryengine.plan.planner.plan.parameter.SeriesScanOptions;
import org.apache.iotdb.db.queryengine.plan.statement.component.Ordering;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.common.AlignedDescPriorityMergeReader;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.common.AlignedPriorityMergeReader;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.common.DescPriorityMergeReader;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.common.PriorityMergeReader;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.common.TsBlockAlignedRowPointReader;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.AbstractAlignedTimeSeriesMetadata;
import org.apache.tsfile.file.metadata.IMetadata;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.reader.IPointReader;
import org.apache.tsfile.write.schema.IMeasurementSchema;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

public class AlignedSeriesScanUtil extends SeriesScanUtil {

  private final List<TSDataType> dataTypes;

  // for table model, it will be false
  // for tree model, it will be true
  private final boolean ignoreAllNullRows;

  public AlignedSeriesScanUtil(
      AlignedFullPath seriesPath,
      Ordering scanOrder,
      SeriesScanOptions scanOptions,
      FragmentInstanceContext context) {
    this(seriesPath, scanOrder, scanOptions, context, null);
  }

  public AlignedSeriesScanUtil(
      AlignedFullPath seriesPath,
      Ordering scanOrder,
      SeriesScanOptions scanOptions,
      FragmentInstanceContext context,
      List<TSDataType> givenDataTypes) {
    super(seriesPath, scanOrder, scanOptions, context);
    isAligned = true;
    this.dataTypes =
        givenDataTypes != null
            ? givenDataTypes
            : seriesPath.getSchemaList().stream()
                .map(IMeasurementSchema::getType)
                .collect(Collectors.toList());
    this.ignoreAllNullRows = context.isIgnoreAllNullRows();
  }

  @Override
  protected PriorityMergeReader getPriorityMergeReader() {
    return new AlignedPriorityMergeReader();
  }

  @Override
  protected DescPriorityMergeReader getDescPriorityMergeReader() {
    return new AlignedDescPriorityMergeReader();
  }

  @Override
  protected AbstractAlignedTimeSeriesMetadata loadTimeSeriesMetadata(
      TsFileResource resource, boolean isSeq) throws IOException {
    return FileLoaderUtils.loadAlignedTimeSeriesMetadata(
        resource,
        (AlignedFullPath) seriesPath,
        context,
        scanOptions.getGlobalTimeFilter(),
        isSeq,
        ignoreAllNullRows,
        null);
  }

  @Override
  public List<TSDataType> getTsDataTypeList() {
    return dataTypes;
  }

  @Override
  protected IPointReader getPointReader(TsBlock tsBlock) {
    return new TsBlockAlignedRowPointReader(tsBlock);
  }

  @Override
  public boolean canUseCurrentFileTimeStatistics() {
    return canUseCurrentFileStatistics() && canUseAlignedTimeStatistics(firstTimeSeriesMetadata);
  }

  @Override
  public boolean canUseCurrentChunkTimeStatistics() {
    return canUseCurrentChunkStatistics() && canUseAlignedTimeStatistics(firstChunkMetadata);
  }

  @Override
  public boolean canUseCurrentPageTimeStatistics() throws IOException {
    return canUseCurrentPageStatistics()
        && firstPageReader != null
        && !(firstPageReader instanceof LazyMemVersionPageReader)
        && canUseAlignedTimeStatistics(firstPageReader.getPageReader());
  }

  @Override
  @SuppressWarnings("squid:S3740")
  public Statistics currentFileTimeStatistics() {
    return getAlignedTimeStatistics(firstTimeSeriesMetadata, super.currentFileTimeStatistics());
  }

  @Override
  @SuppressWarnings("squid:S3740")
  public Statistics currentChunkTimeStatistics() {
    return getAlignedTimeStatistics(firstChunkMetadata, super.currentChunkTimeStatistics());
  }

  @Override
  @SuppressWarnings("squid:S3740")
  public Statistics currentPageTimeStatistics() {
    if (firstPageReader == null || firstPageReader instanceof LazyMemVersionPageReader) {
      return super.currentPageTimeStatistics();
    }
    return getAlignedTimeStatistics(
        firstPageReader.getPageReader(), super.currentPageTimeStatistics());
  }

  @Override
  protected boolean canUseTimeStatistics(IMetadata metadata) {
    return canUseAlignedTimeStatistics(metadata);
  }

  private boolean canUseAlignedTimeStatistics(IMetadata metadata) {
    if (!ignoreAllNullRows || metadata == null) {
      return true;
    }
    return timeAllSelected(metadata) || hasSingleNonNullMeasurement(metadata);
  }

  private boolean hasSingleNonNullMeasurement(IMetadata metadata) {
    int nonNullCount = 0;
    for (int i = 0, count = metadata.getMeasurementCount(); i < count; i++) {
      Statistics<?> valueStats = metadata.getMeasurementStatistics(i).orElse(null);
      if (isNonEmpty(valueStats) && ++nonNullCount > 1) {
        return false;
      }
    }
    return nonNullCount == 1;
  }

  @SuppressWarnings("squid:S3740")
  private Statistics getAlignedTimeStatistics(IMetadata metadata, Statistics timeStatistics) {
    if (!ignoreAllNullRows || metadata == null || timeStatistics == null) {
      return timeStatistics;
    }
    int measurementCount = metadata.getMeasurementCount();
    if (measurementCount <= 0) {
      return timeStatistics;
    }
    Statistics singleNonNullMeasurementStatistics = null;
    int nonNullCount = 0;
    for (int i = 0; i < measurementCount; i++) {
      Statistics valueStats = metadata.getMeasurementStatistics(i).orElse(null);
      if (isNonEmpty(valueStats)) {
        if (++nonNullCount > 1) {
          return timeStatistics;
        }
        singleNonNullMeasurementStatistics = valueStats;
      }
    }
    return nonNullCount == 1 ? singleNonNullMeasurementStatistics : timeStatistics;
  }

  private boolean timeAllSelected(IMetadata metadata) {
    if (!ignoreAllNullRows || metadata.getMeasurementCount() == 0) {
      return true;
    }
    return metadata.timeAllSelected() || allTimestampsCoveredByDisjointMeasurements(metadata);
  }

  private boolean allTimestampsCoveredByDisjointMeasurements(IMetadata metadata) {
    Statistics<?> timeStats = metadata.getTimeStatistics();
    int measurementCount = metadata.getMeasurementCount();
    if (timeStats == null || timeStats.isEmpty() || measurementCount < 2) {
      return false;
    }
    long expectedCount = timeStats.getCount();
    if (measurementCount == 2) {
      Statistics<?> first = metadata.getMeasurementStatistics(0).orElse(null);
      Statistics<?> second = metadata.getMeasurementStatistics(1).orElse(null);
      return isNonEmpty(first)
          && isNonEmpty(second)
          && first.getCount() == expectedCount - second.getCount()
          && areDisjoint(first, second);
    }
    List<Statistics<?>> nonEmptyStats = collectCoveredMeasurementStats(metadata, expectedCount);
    return !nonEmptyStats.isEmpty() && areAllDisjoint(nonEmptyStats);
  }

  private static List<Statistics<?>> collectCoveredMeasurementStats(
      IMetadata metadata, long expectedCount) {
    int measurementCount = metadata.getMeasurementCount();
    List<Statistics<?>> nonEmptyStats = new ArrayList<>(measurementCount);
    long countSum = 0;
    for (int i = 0; i < measurementCount; i++) {
      Statistics<?> valueStats = metadata.getMeasurementStatistics(i).orElse(null);
      if (!isNonEmpty(valueStats)) {
        continue;
      }
      if (valueStats.getCount() > expectedCount - countSum) {
        return Collections.emptyList();
      }
      countSum += valueStats.getCount();
      nonEmptyStats.add(valueStats);
    }
    return countSum == expectedCount && nonEmptyStats.size() >= 2
        ? nonEmptyStats
        : Collections.emptyList();
  }

  private static boolean areAllDisjoint(List<Statistics<?>> statsList) {
    statsList.sort(Comparator.comparingLong(Statistics::getStartTime));
    for (int i = 1; i < statsList.size(); i++) {
      if (statsList.get(i - 1).getEndTime() >= statsList.get(i).getStartTime()) {
        return false;
      }
    }
    return true;
  }

  private static boolean areDisjoint(Statistics<?> first, Statistics<?> second) {
    return first.getEndTime() < second.getStartTime() || second.getEndTime() < first.getStartTime();
  }

  private static boolean isNonEmpty(Statistics<?> statistics) {
    return statistics != null && !statistics.isEmpty();
  }
}
