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
import org.apache.iotdb.db.storageengine.dataregion.memtable.ReadOnlyMemChunk;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.common.AlignedDescPriorityMergeReader;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.common.AlignedPriorityMergeReader;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.common.DescPriorityMergeReader;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.common.PriorityMergeReader;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.common.TsBlockAlignedRowPointReader;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.AbstractAlignedTimeSeriesMetadata;
import org.apache.tsfile.file.metadata.IMetadata;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.reader.IPointReader;
import org.apache.tsfile.write.schema.IMeasurementSchema;

import java.io.IOException;
import java.util.List;
import java.util.stream.Collectors;

public class AlignedSeriesScanUtil extends SeriesScanUtil {

  private final List<TSDataType> dataTypes;

  // Actual types of the columns in dataTypes, or null when none of them is VARIANT. The logical
  // type of a VARIANT column is VARIANT while its actual type is the real data type the device
  // binds to it, e.g. DATE (whose physical storage type is INT32); the scan reads the chunk stored
  // under that actual type and rebuilds a VariantColumn tagging every value with it.
  private final List<TSDataType> actualDataTypes;

  // only used for limit and offset push down optimizer, if we select all columns from aligned
  // device, we can use statistics to skip.
  // it's only exact while using limit & offset push down
  // for table scan, it should always be true
  private final boolean queryAllSensors;

  // for table model, it will be false
  // for tree model, it will be true
  private final boolean ignoreAllNullRows;

  public AlignedSeriesScanUtil(
      AlignedFullPath seriesPath,
      Ordering scanOrder,
      SeriesScanOptions scanOptions,
      FragmentInstanceContext context) {
    this(seriesPath, scanOrder, scanOptions, context, false, null);
  }

  public AlignedSeriesScanUtil(
      AlignedFullPath seriesPath,
      Ordering scanOrder,
      SeriesScanOptions scanOptions,
      FragmentInstanceContext context,
      boolean queryAllSensors,
      List<TSDataType> givenDataTypes) {
    super(seriesPath, scanOrder, scanOptions, context);
    isAligned = true;
    List<TSDataType> schemaTypes =
        seriesPath.getSchemaList().stream()
            .map(IMeasurementSchema::getType)
            .collect(Collectors.toList());
    this.dataTypes = givenDataTypes != null ? givenDataTypes : schemaTypes;
    this.actualDataTypes = dataTypes.contains(TSDataType.VARIANT) ? schemaTypes : null;
    this.queryAllSensors = queryAllSensors;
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
    if (actualDataTypes != null && !resource.isClosed()) {
      // The unclosed resource builds its mem chunks while generating the metadata below, so the
      // chunks learn the logical VARIANT output before they materialize their batches.
      List<ReadOnlyMemChunk> memChunks = resource.getReadOnlyMemChunk(seriesPath);
      if (memChunks != null) {
        memChunks.forEach(memChunk -> memChunk.setLogicalDataTypes(dataTypes));
      }
    }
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
  public List<TSDataType> getActualDataTypes() {
    return actualDataTypes;
  }

  @Override
  protected IPointReader getPointReader(TsBlock tsBlock) {
    return new TsBlockAlignedRowPointReader(tsBlock);
  }

  @Override
  protected boolean timeAllSelected(IMetadata metadata) {
    if (queryAllSensors || metadata.getMeasurementCount() == 0) {
      return true;
    }
    return metadata.timeAllSelected();
  }
}
