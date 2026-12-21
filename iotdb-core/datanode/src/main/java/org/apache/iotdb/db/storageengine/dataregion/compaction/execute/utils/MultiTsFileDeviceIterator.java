/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils;

import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.AlignedPath;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.PatternTreeMap;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnSchema;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.db.queryengine.plan.analyze.cache.schema.DataNodeTTLCache;
import org.apache.iotdb.db.schemaengine.lease.MetadataLeaseManager;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.storageengine.dataregion.compaction.io.CompactionTsFileReader;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.constant.CompactionType;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.TreeDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.read.control.FileReaderManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.utils.CommonUtils;
import org.apache.iotdb.db.utils.EncryptDBUtils;
import org.apache.iotdb.db.utils.ModificationUtils;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.MetadataIndexNode;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.read.TsFileDeviceIterator;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

public class MultiTsFileDeviceIterator implements AutoCloseable {

  // sort from the newest to the oldest by version (Used by FastPerformer and ReadPointPerformer)
  private final List<TsFileResource> tsFileResourcesSortedByDesc;

  // sort from the oldest to the newest by version (Used by ReadChunkPerformer)
  private List<TsFileResource> tsFileResourcesSortedByAsc;
  private Map<TsFileResource, TsFileSequenceReader> readerMap = new HashMap<>();
  private final Map<TsFileResource, Set<String>> deprecatedTableSchemaMap = new HashMap<>();
  private final Map<TsFileResource, TsFileDeviceIterator> deviceIteratorMap = new HashMap<>();
  private final Map<TsFileResource, PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer>>
      modificationCache = new HashMap<>();
  private Pair<IDeviceID, Boolean> currentDevice = null;
  private long ttlForCurrentDevice;
  private long timeLowerBoundForCurrentDevice;
  private final String databaseName;
  private final boolean isTableModel;

  /**
   * Used for compaction with read chunk performer.
   *
   * @throws IOException if io error occurred
   */
  public MultiTsFileDeviceIterator(List<TsFileResource> tsFileResources) throws IOException {
    this(tsFileResources, Collections.emptyMap());
  }

  public MultiTsFileDeviceIterator(
      List<TsFileResource> tsFileResources, Map<TsFileResource, File> sourceFileReaderOverrides)
      throws IOException {
    this.databaseName = tsFileResources.get(0).getDatabaseName();
    this.isTableModel = PathUtils.isTableModelDatabase(databaseName);
    this.tsFileResourcesSortedByDesc = new ArrayList<>(tsFileResources);
    this.tsFileResourcesSortedByAsc = new ArrayList<>(tsFileResources);
    // sort the files from the oldest to the newest
    Collections.sort(this.tsFileResourcesSortedByAsc, TsFileResource::compareFileName);
    // sort the files from the newest to the oldest
    Collections.sort(
        this.tsFileResourcesSortedByDesc, TsFileResource::compareFileCreationOrderByDesc);
    try {
      for (TsFileResource tsFileResource : this.tsFileResourcesSortedByDesc) {
        CompactionTsFileReader reader =
            new CompactionTsFileReader(
                getReaderFilePath(tsFileResource, sourceFileReaderOverrides),
                CompactionType.INNER_SEQ_COMPACTION,
                EncryptDBUtils.getFirstEncryptParamFromTSFilePath(tsFileResource.getTsFilePath()));
        readerMap.put(tsFileResource, reader);
        deviceIteratorMap.put(tsFileResource, reader.getAllDevicesIteratorWithIsAligned());
      }
    } catch (Exception e) {
      // if there is any exception occurs
      // existing readers should be closed
      for (TsFileSequenceReader reader : readerMap.values()) {
        reader.close();
      }
      throw e;
    }
  }

  /**
   * Used for compaction with read point performer.
   *
   * @throws IOException if io errors occurred
   */
  public MultiTsFileDeviceIterator(
      List<TsFileResource> seqResources, List<TsFileResource> unseqResources) throws IOException {
    this.tsFileResourcesSortedByDesc = new ArrayList<>(seqResources);
    tsFileResourcesSortedByDesc.addAll(unseqResources);
    this.databaseName = tsFileResourcesSortedByDesc.get(0).getDatabaseName();
    this.isTableModel = PathUtils.isTableModelDatabase(databaseName);
    // sort the files from the newest to the oldest
    Collections.sort(
        this.tsFileResourcesSortedByDesc, TsFileResource::compareFileCreationOrderByDesc);
    for (TsFileResource tsFileResource : tsFileResourcesSortedByDesc) {
      TsFileSequenceReader reader =
          FileReaderManager.getInstance()
              .get(tsFileResource.getTsFilePath(), tsFileResource.getTsFileID(), true);
      readerMap.put(tsFileResource, reader);
      deviceIteratorMap.put(tsFileResource, reader.getAllDevicesIteratorWithIsAligned());
    }
  }

  /**
   * Used for compaction with fast performer.
   *
   * @throws IOException if io errors occurred
   */
  public MultiTsFileDeviceIterator(
      List<TsFileResource> seqResources,
      List<TsFileResource> unseqResources,
      Map<TsFileResource, TsFileSequenceReader> readerMap)
      throws IOException {
    this(seqResources, unseqResources, readerMap, Collections.emptyMap());
  }

  public MultiTsFileDeviceIterator(
      List<TsFileResource> seqResources,
      List<TsFileResource> unseqResources,
      Map<TsFileResource, TsFileSequenceReader> readerMap,
      Map<TsFileResource, File> sourceFileReaderOverrides)
      throws IOException {
    this.tsFileResourcesSortedByDesc = new ArrayList<>(seqResources);
    tsFileResourcesSortedByDesc.addAll(unseqResources);
    this.databaseName = tsFileResourcesSortedByDesc.get(0).getDatabaseName();
    this.isTableModel = PathUtils.isTableModelDatabase(databaseName);
    // sort tsfiles from the newest to the oldest
    Collections.sort(
        this.tsFileResourcesSortedByDesc, TsFileResource::compareFileCreationOrderByDesc);
    this.readerMap = readerMap;

    CompactionType type = null;
    if (!seqResources.isEmpty() && !unseqResources.isEmpty()) {
      type = CompactionType.CROSS_COMPACTION;
    } else if (seqResources.isEmpty()) {
      type = CompactionType.INNER_UNSEQ_COMPACTION;
    } else {
      type = CompactionType.INNER_SEQ_COMPACTION;
    }

    for (TsFileResource tsFileResource : tsFileResourcesSortedByDesc) {
      TsFileSequenceReader reader =
          new CompactionTsFileReader(
              getReaderFilePath(tsFileResource, sourceFileReaderOverrides),
              type,
              EncryptDBUtils.getFirstEncryptParamFromTSFilePath(tsFileResource.getTsFilePath()));
      readerMap.put(tsFileResource, reader);
      deviceIteratorMap.put(tsFileResource, reader.getAllDevicesIteratorWithIsAligned());
    }
  }

  private static String getReaderFilePath(
      TsFileResource tsFileResource, Map<TsFileResource, File> sourceFileReaderOverrides) {
    File sourceFileReaderOverride = sourceFileReaderOverrides.get(tsFileResource);
    return sourceFileReaderOverride == null
        ? tsFileResource.getTsFilePath()
        : sourceFileReaderOverride.getPath();
  }

  public boolean hasNextDevice() throws IOException {
    boolean hasNext = false;
    for (TsFileDeviceIterator iterator : deviceIteratorMap.values()) {
      hasNext =
          iterator.hasNext()
              || (iterator.current() != null
                  && !iterator.current().left.equals(currentDevice.left));

      if (hasNext) {
        break;
      }
    }
    return hasNext;
  }

  /**
   * Return next device that is minimal in lexicographical order.
   *
   * @return Pair of device full path and whether this device is aligned
   */
  @SuppressWarnings({"squid:S135", "java:S2259"})
  public Pair<IDeviceID, Boolean> nextDevice() throws IllegalPathException, IOException {
    List<TsFileResource> toBeRemovedResources = new LinkedList<>();
    Pair<IDeviceID, Boolean> minDevice = null;
    // get the device from source files sorted from the newest to the oldest by version
    for (TsFileResource resource : tsFileResourcesSortedByDesc) {
      if (!deviceIteratorMap.containsKey(resource)) {
        continue;
      }
      TsFileDeviceIterator deviceIterator = deviceIteratorMap.get(resource);
      if (deviceIterator.current() == null
          || deviceIterator.current().left.equals(currentDevice.left)) {
        // if current file has same device with current device, then get its next device
        if (deviceIterator.hasNext()) {
          deviceIterator.next();
        } else {
          // this iterator does not have next device
          // remove them after the loop
          toBeRemovedResources.add(resource);
          continue;
        }
      }
      if (minDevice == null || minDevice.left.compareTo(deviceIterator.current().left) > 0) {
        // get the device that is minimal in lexicographical order according to the all files
        minDevice = deviceIterator.current();
      }
    }
    currentDevice = minDevice;
    // remove the iterator with no device remaining
    for (TsFileResource resource : toBeRemovedResources) {
      deviceIteratorMap.remove(resource);
    }

    IDeviceID deviceID = currentDevice.left;
    boolean isAligned = currentDevice.right;
    if (MetadataLeaseManager.getInstance().isFenced()) {
      // Metadata lease fenced: this DataNode may hold a stale TTL (it could have missed a
      // ConfigNode
      // TTL update while partitioned). A too-short stale TTL would make compaction permanently
      // delete data that a missed TTL-increase says to keep, so use an infinite TTL: compaction
      // deletes nothing by TTL while fenced, and real TTL deletion resumes once the lease recovers
      // and the cache resyncs. (Checked first so the table path also avoids the fenced cache.)
      ttlForCurrentDevice = Long.MAX_VALUE;
    } else if (isTableModel) {
      ttlForCurrentDevice =
          DataNodeTTLCache.getInstance().getTTLForTable(databaseName, deviceID.getTableName());
    } else {
      ttlForCurrentDevice = DataNodeTTLCache.getInstance().getTTLForTree(deviceID);
    }
    timeLowerBoundForCurrentDevice =
        ttlForCurrentDevice == Long.MAX_VALUE
            ? Long.MIN_VALUE
            : CommonUtils.getTTLLowerBound(ttlForCurrentDevice);
    return currentDevice;
  }

  public String getDatabaseName() {
    return databaseName;
  }

  public boolean isTableModel() {
    return isTableModel;
  }

  public long getTTLForCurrentDevice() {
    return ttlForCurrentDevice;
  }

  public long getTimeLowerBoundForCurrentDevice() {
    return timeLowerBoundForCurrentDevice;
  }

  public Map<String, MeasurementSchema> getAllSchemasOfCurrentDevice() throws IOException {
    return isTableModel
        ? getAllSchemasOfCurrentDeviceForTable()
        : getAllSchemasOfCurrentDeviceForTree();
  }

  /**
   * Get all measurements and schemas of the current device from source files. Traverse all the
   * files from the newest to the oldest in turn and start traversing the index tree from the
   * firstMeasurementNode node to get all the measurements under the current device.
   *
   * @throws IOException if io errors occurred
   */
  public Map<String, MeasurementSchema> getAllSchemasOfCurrentDeviceForTree() throws IOException {
    Map<String, MeasurementSchema> schemaMap = new HashMap<>();
    Set<String> seriesNeedToUpdateDataType = new HashSet<>();
    // get schemas from the newest file to the oldest file
    for (TsFileResource resource : tsFileResourcesSortedByDesc) {
      TsFileDeviceIterator iterator = deviceIteratorMap.get(resource);
      if (iterator == null || !iterator.current().equals(currentDevice)) {
        // if this tsfile has no more device or next device is not equals to the current device,
        // which means this tsfile does not contain the current device, then skip it.
        continue;
      }
      TsFileSequenceReader reader = readerMap.get(resource);
      List<TimeseriesMetadata> timeseriesMetadataList = new ArrayList<>();
      reader.getDeviceTimeseriesMetadata(
          timeseriesMetadataList,
          iterator.getFirstMeasurementNodeOfCurrentDevice(),
          seriesNeedToUpdateDataType,
          true,
          null);
      for (TimeseriesMetadata timeseriesMetadata : timeseriesMetadataList) {
        MeasurementSchema measurementSchema = schemaMap.get(timeseriesMetadata.getMeasurementId());
        if (measurementSchema == null) {
          if (!timeseriesMetadata.getChunkMetadataList().isEmpty()) {
            schemaMap.put(
                timeseriesMetadata.getMeasurementId(),
                reader.getMeasurementSchema(timeseriesMetadata.getChunkMetadataList()));
          }
          continue;
        }
        if (measurementSchema.getType() != timeseriesMetadata.getTsDataType()) {
          seriesNeedToUpdateDataType.add(timeseriesMetadata.getMeasurementId());
        }
      }
    }
    List<IMeasurementSchema> latestMeasurementSchemas =
        CompactionUtils.getLatestMeasurementSchemasForTreeModel(
            currentDevice.left, new ArrayList<>(seriesNeedToUpdateDataType));
    for (IMeasurementSchema latestMeasurementSchema : latestMeasurementSchemas) {
      if (latestMeasurementSchema != null) {
        schemaMap.put(
            latestMeasurementSchema.getMeasurementName(),
            (MeasurementSchema) latestMeasurementSchema);
      }
    }
    return schemaMap;
  }

  private Map<String, MeasurementSchema> getAllSchemasOfCurrentDeviceForTable() throws IOException {
    Map<String, MeasurementSchema> schemaMap = new HashMap<>();
    TsTable tsTable =
        DataNodeTableCache.getInstance()
            .getTable(databaseName, currentDevice.left.getTableName(), false);
    // get schemas from the newest file to the oldest file
    for (TsFileResource resource : tsFileResourcesSortedByDesc) {
      TsFileDeviceIterator deviceIterator = deviceIteratorMap.get(resource);
      if (deviceIterator == null || !deviceIterator.current().equals(currentDevice)) {
        // if this tsfile has no more device or next device is not equals to the current device,
        // which means this tsfile does not contain the current device, then skip it.
        continue;
      }
      TsFileSequenceReader reader = readerMap.get(resource);
      List<TimeseriesMetadata> timeseriesMetadataList = new ArrayList<>();
      reader.getDeviceTimeseriesMetadata(
          timeseriesMetadataList,
          deviceIterator.getFirstMeasurementNodeOfCurrentDevice(),
          schemaMap.keySet(),
          true,
          null);
      for (TimeseriesMetadata timeseriesMetadata : timeseriesMetadataList) {
        MeasurementSchema measurementSchema = schemaMap.get(timeseriesMetadata.getMeasurementId());
        if (measurementSchema != null) {
          continue;
        }
        if (tsTable != null) {
          TsTableColumnSchema columnSchema =
              tsTable.getColumnSchema(timeseriesMetadata.getMeasurementId());
          if (columnSchema != null) {
            measurementSchema = (MeasurementSchema) columnSchema.getMeasurementSchema();
          }
        }
        if (measurementSchema == null && !timeseriesMetadata.getChunkMetadataList().isEmpty()) {
          measurementSchema =
              reader.getMeasurementSchema(timeseriesMetadata.getChunkMetadataList());
        }
        if (measurementSchema == null) {
          continue;
        }
        schemaMap.put(timeseriesMetadata.getMeasurementId(), measurementSchema);
      }
    }
    return schemaMap;
  }

  /**
   * Get all measurements and their timeseries metadata offset in each source file. It is used for
   * new fast compaction to compact nonAligned timeseries.
   *
   * @return measurement -> CompactionSeriesContext
   * @throws IOException if io errors occurred
   */
  public Map<String, CompactionSeriesContext> getCompactionSeriesContextOfCurrentDevice()
      throws IOException {
    Map<String, CompactionSeriesContext> compactionSeriesContextMap = new HashMap<>();
    List<String> seriesNeedToUpdateDataType = new ArrayList<>();
    for (TsFileResource resource : tsFileResourcesSortedByDesc) {
      TsFileDeviceIterator iterator = deviceIteratorMap.get(resource);
      if (iterator == null || !iterator.current().equals(currentDevice)) {
        // if this tsfile has no more device or next device is not equals to the current device,
        // which means this tsfile does not contain the current device, then skip it.
        continue;
      }
      TsFileSequenceReader reader = readerMap.get(resource);
      for (Map.Entry<String, Pair<TimeseriesMetadata, Pair<Long, Long>>> entry :
          ((CompactionTsFileReader) reader)
              .getTimeseriesMetadataAndOffsetByDevice(
                  iterator.getFirstMeasurementNodeOfCurrentDevice(), Collections.emptySet(), false)
              .entrySet()) {
        String measurementId = entry.getKey();
        TimeseriesMetadata timeseriesMetadata = entry.getValue().left;
        Pair<Long, Long> offset = entry.getValue().right;
        TSDataType dataTypeOfCurrentFile = timeseriesMetadata.getTsDataType();

        CompactionSeriesContext compactionSeriesContext =
            compactionSeriesContextMap.get(measurementId);
        if (compactionSeriesContext != null
            && !compactionSeriesContext.isNeedUpdateDataType()
            && compactionSeriesContext.getFinalType() != dataTypeOfCurrentFile) {
          compactionSeriesContext.setNeedUpdateDataType(true);
          seriesNeedToUpdateDataType.add(measurementId);
        }

        compactionSeriesContext =
            compactionSeriesContextMap.computeIfAbsent(
                measurementId, k -> new CompactionSeriesContext());
        compactionSeriesContext.put(resource, offset);
        compactionSeriesContext.setFinalTypeIfAbsent(dataTypeOfCurrentFile);
      }
    }

    List<IMeasurementSchema> measurementSchema =
        CompactionUtils.getLatestMeasurementSchemasForTreeModel(
            currentDevice.left, seriesNeedToUpdateDataType);
    for (IMeasurementSchema iMeasurementSchema : measurementSchema) {
      if (iMeasurementSchema == null) {
        continue;
      }
      compactionSeriesContextMap
          .get(iMeasurementSchema.getMeasurementName())
          .setFinalType(iMeasurementSchema.getType());
    }

    return compactionSeriesContextMap;
  }

  /**
   * Get all measurements and their schemas of the current device and the timeseries metadata offset
   * of each timeseries in each source file. It is used for new fast compaction to compact aligned
   * timeseries.
   *
   * @return measurement -> metadata -> tsfile resource -> timeseries metadata <startOffset,
   *     endOffset>
   * @throws IOException if io errors occurred
   */
  public Map<String, Pair<MeasurementSchema, Map<TsFileResource, Pair<Long, Long>>>>
      getTimeseriesSchemaAndMetadataOffsetOfCurrentDevice() throws IOException {
    return isTableModel
        ? getTimeseriesSchemaAndMetadataOffsetOfCurrentDeviceForTable()
        : getTimeseriesSchemaAndMetadataOffsetOfCurrentDeviceForTree();
  }

  @SuppressWarnings({"checkstyle:AtclauseOrderCheck", "squid:S3824"})
  public Map<String, Pair<MeasurementSchema, Map<TsFileResource, Pair<Long, Long>>>>
      getTimeseriesSchemaAndMetadataOffsetOfCurrentDeviceForTree() throws IOException {
    Map<String, Pair<MeasurementSchema, Map<TsFileResource, Pair<Long, Long>>>>
        timeseriesMetadataOffsetMap = new LinkedHashMap<>();
    Set<MeasurementSchema> seriesNeedToUpdateDataType = new LinkedHashSet<>();
    for (TsFileResource resource : tsFileResourcesSortedByDesc) {
      TsFileDeviceIterator iterator = deviceIteratorMap.get(resource);
      if (iterator == null || !iterator.current().equals(currentDevice)) {
        // if this tsfile has no more device or next device is not equals to the current device,
        // which means this tsfile does not contain the current device, then skip it.
        continue;
      }

      CompactionTsFileReader reader = (CompactionTsFileReader) readerMap.get(resource);

      for (Map.Entry<String, Pair<TimeseriesMetadata, Pair<Long, Long>>> entry :
          reader
              .getTimeseriesMetadataAndOffsetByDevice(
                  iterator.getFirstMeasurementNodeOfCurrentDevice(),
                  timeseriesMetadataOffsetMap.keySet(),
                  true)
              .entrySet()) {
        String measurementId = entry.getKey();
        Pair<MeasurementSchema, Map<TsFileResource, Pair<Long, Long>>> existedPair =
            timeseriesMetadataOffsetMap.get(measurementId);
        if (existedPair == null) {
          MeasurementSchema schema =
              reader.getMeasurementSchema(entry.getValue().left.getChunkMetadataList());
          existedPair = new Pair<>(schema, new HashMap<>());
          timeseriesMetadataOffsetMap.put(measurementId, existedPair);
        } else if (!seriesNeedToUpdateDataType.contains(existedPair.getLeft())
            && existedPair.left.getType() != entry.getValue().getLeft().getTsDataType()) {
          seriesNeedToUpdateDataType.add(existedPair.getLeft());
        }
        existedPair.right.put(resource, entry.getValue().right);
      }
    }
    List<IMeasurementSchema> correctMeasurementSchemas =
        CompactionUtils.getLatestMeasurementSchemasForTreeModel(
            currentDevice.left,
            seriesNeedToUpdateDataType.stream()
                .map(IMeasurementSchema::getMeasurementName)
                .collect(Collectors.toList()));
    int i = 0;
    for (MeasurementSchema measurementSchema : seriesNeedToUpdateDataType) {
      IMeasurementSchema correctSchema = correctMeasurementSchemas.get(i);
      i++;
      if (correctSchema == null) {
        continue;
      }
      measurementSchema.setDataType(correctSchema.getType());
      measurementSchema.setEncoding(correctSchema.getEncodingType());
      measurementSchema.setCompressionType(correctSchema.getCompressor());
    }
    return timeseriesMetadataOffsetMap;
  }

  public Map<String, Pair<MeasurementSchema, Map<TsFileResource, Pair<Long, Long>>>>
      getTimeseriesSchemaAndMetadataOffsetOfCurrentDeviceForTable() throws IOException {
    Map<String, Pair<MeasurementSchema, Map<TsFileResource, Pair<Long, Long>>>>
        timeseriesMetadataOffsetMap = new LinkedHashMap<>();
    TsTable tsTable =
        DataNodeTableCache.getInstance()
            .getTable(databaseName, currentDevice.left.getTableName(), false);
    for (TsFileResource resource : tsFileResourcesSortedByDesc) {
      TsFileDeviceIterator iterator = deviceIteratorMap.get(resource);
      if (iterator == null || !iterator.current().equals(currentDevice)) {
        // if this tsfile has no more device or next device is not equals to the current device,
        // which means this tsfile does not contain the current device, then skip it.
        continue;
      }
      if (isCurrentDeviceDataInDeprecatedTable(resource)) {
        continue;
      }

      CompactionTsFileReader reader = (CompactionTsFileReader) readerMap.get(resource);

      for (Map.Entry<String, Pair<TimeseriesMetadata, Pair<Long, Long>>> entry :
          reader
              .getTimeseriesMetadataAndOffsetByDevice(
                  iterator.getFirstMeasurementNodeOfCurrentDevice(),
                  timeseriesMetadataOffsetMap.keySet(),
                  true)
              .entrySet()) {
        String measurementId = entry.getKey();
        Pair<MeasurementSchema, Map<TsFileResource, Pair<Long, Long>>> existedPair =
            timeseriesMetadataOffsetMap.get(measurementId);
        if (existedPair == null) {
          MeasurementSchema schema = null;
          if (tsTable != null) {
            TsTableColumnSchema columnSchema = tsTable.getColumnSchema(measurementId);
            if (columnSchema != null) {
              schema = (MeasurementSchema) columnSchema.getMeasurementSchema();
            }
          }
          if (schema == null) {
            schema = reader.getMeasurementSchema(entry.getValue().left.getChunkMetadataList());
          }
          if (schema == null) {
            continue;
          }
          existedPair = new Pair<>(schema, new HashMap<>());
          timeseriesMetadataOffsetMap.put(measurementId, existedPair);
        }
        existedPair.right.put(resource, entry.getValue().right);
      }
    }
    return timeseriesMetadataOffsetMap;
  }

  /**
   * return MultiTsFileNonAlignedMeasurementMetadataListIterator, who iterates the measurements of
   * not aligned device
   *
   * @return measurement iterator of not aligned device
   * @throws IOException if io errors occurred
   */
  public MultiTsFileNonAlignedMeasurementMetadataListIterator
      iterateNotAlignedSeriesAndChunkMetadataListOfCurrentDevice() throws IOException {
    return new MultiTsFileNonAlignedMeasurementMetadataListIterator();
  }

  /**
   * return a list of the tsfile reader and its aligned chunk metadata list for the aligned device
   * which this iterator is visiting. If there is any modification for this device, it will be
   * applied to the AlignedChunkMetadata, so that the user of this function can reader Chunk
   * directly using the reader and the chunkMetadata returned. Notice, if the TsFile corresponding
   * to a TsFileSequenceReader does not contain the current device, the TsFileSequenceReader will
   * not appear in the return list.
   *
   * @return a list of pair(TsFileSequenceReader, the list of AlignedChunkMetadata for current
   *     device)
   * @throws IOException if io errors occurred
   */
  @SuppressWarnings({"squid:S1319", "squid:S135"})
  public LinkedList<Pair<TsFileSequenceReader, List<AbstractAlignedChunkMetadata>>>
      getReaderAndChunkMetadataForCurrentAlignedSeries() throws IOException, IllegalPathException {
    if (currentDevice == null || !currentDevice.right) {
      return new LinkedList<>();
    }

    LinkedList<Pair<TsFileSequenceReader, List<AbstractAlignedChunkMetadata>>>
        readerAndChunkMetadataList = new LinkedList<>();
    for (TsFileResource tsFileResource : tsFileResourcesSortedByAsc) {
      if (!deviceIteratorMap.containsKey(tsFileResource)) {
        continue;
      }
      TsFileDeviceIterator iterator = deviceIteratorMap.get(tsFileResource);
      if (!currentDevice.equals(iterator.current())) {
        continue;
      }
      if (isCurrentDeviceDataInDeprecatedTable(tsFileResource)) {
        continue;
      }
      MetadataIndexNode firstMeasurementNodeOfCurrentDevice =
          iterator.getFirstMeasurementNodeOfCurrentDevice();
      TsFileSequenceReader reader = readerMap.get(tsFileResource);
      List<AbstractAlignedChunkMetadata> alignedChunkMetadataList =
          reader.getAlignedChunkMetadataByMetadataIndexNode(
              currentDevice.left, firstMeasurementNodeOfCurrentDevice, !isTableModel);
      applyModificationForAlignedChunkMetadataList(tsFileResource, alignedChunkMetadataList);
      readerAndChunkMetadataList.add(new Pair<>(reader, alignedChunkMetadataList));
    }

    return readerAndChunkMetadataList;
  }

  /**
   * collect the modification for current device and apply it to the alignedChunkMetadataList.
   *
   * @param tsFileResource tsfile resource
   * @param alignedChunkMetadataList list of aligned chunk metadata
   */
  private void applyModificationForAlignedChunkMetadataList(
      TsFileResource tsFileResource, List<AbstractAlignedChunkMetadata> alignedChunkMetadataList)
      throws IllegalPathException, IOException {
    if (alignedChunkMetadataList.isEmpty()) {
      // all the value chunks is empty chunk
      return;
    }
    IDeviceID device = currentDevice.getLeft();
    ModEntry ttlDeletion = null;
    Optional<Long> startTime = tsFileResource.getStartTime(device);
    if (startTime.isPresent() && startTime.get() < timeLowerBoundForCurrentDevice) {
      ttlDeletion =
          CompactionUtils.convertTtlToDeletion(
              device, timeLowerBoundForCurrentDevice, isTableModel);
    }

    PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> modifications =
        modificationCache.computeIfAbsent(
            tsFileResource, CompactionUtils::buildModEntryPatternTreeMap);

    // match time column modifications
    List<ModEntry> modificationForTimeColumn =
        CompactionUtils.getMatchedModifications(
            modifications, device, AlignedPath.VECTOR_PLACEHOLDER, ttlDeletion, isTableModel);

    // match value column modifications
    int valueColumnCount = alignedChunkMetadataList.get(0).getValueChunkMetadataList().size();
    List<List<ModEntry>> modificationForValueColumns =
        new ArrayList<>(Collections.nCopies(valueColumnCount, null));
    for (AbstractAlignedChunkMetadata alignedChunkMetadata : alignedChunkMetadataList) {
      List<IChunkMetadata> valueChunkMetadataList =
          alignedChunkMetadata.getValueChunkMetadataList();
      for (int i = 0; i < valueChunkMetadataList.size(); i++) {
        if (modificationForValueColumns.get(i) != null) {
          continue;
        }
        IChunkMetadata valueChunkMetadata = valueChunkMetadataList.get(i);
        if (valueChunkMetadata == null) {
          continue;
        }
        List<ModEntry> modificationList =
            CompactionUtils.getMatchedModifications(
                modifications, device, valueChunkMetadata.getMeasurementUid(), null, isTableModel);
        modificationForValueColumns.set(
            i, modificationList.isEmpty() ? Collections.emptyList() : modificationList);
      }
    }
    for (int i = 0; i < modificationForValueColumns.size(); i++) {
      if (modificationForValueColumns.get(i) == null) {
        modificationForValueColumns.set(i, Collections.emptyList());
      }
    }

    ModificationUtils.modifyAlignedChunkMetaData(
        alignedChunkMetadataList,
        modificationForTimeColumn,
        modificationForValueColumns,
        !isTableModel);
  }

  public Map<TsFileResource, TsFileSequenceReader> getReaderMap() {
    return readerMap;
  }

  public Map<TsFileResource, Set<String>> getDeprecatedTableSchemaMap() {
    return deprecatedTableSchemaMap;
  }

  @Override
  public void close() throws IOException {
    for (TsFileSequenceReader reader : readerMap.values()) {
      reader.close();
    }
  }

  /*
  NonAligned measurement iterator.
   */
  public class MultiTsFileNonAlignedMeasurementMetadataListIterator {
    private final LinkedList<String> seriesInThisIteration = new LinkedList<>();
    // tsfile sequence reader -> series -> list<ChunkMetadata>
    private final Map<TsFileSequenceReader, Map<String, List<ChunkMetadata>>>
        chunkMetadataCacheMap = new HashMap<>();
    // this map cache the chunk metadata list iterator for each tsfile
    // the iterator return a batch of series and all chunk metadata of these series in this tsfile
    private final Map<TsFileResource, Iterator<Map<String, List<ChunkMetadata>>>>
        chunkMetadataIteratorMap = new HashMap<>();
    private String currentCompactingSeries = null;
    private LinkedList<Pair<TsFileSequenceReader, List<ChunkMetadata>>>
        chunkMetadataMetadataListOfCurrentCompactingSeries;

    private MultiTsFileNonAlignedMeasurementMetadataListIterator() throws IOException {
      IDeviceID device = currentDevice.getLeft();
      for (TsFileResource resource : tsFileResourcesSortedByAsc) {
        TsFileDeviceIterator deviceIterator = deviceIteratorMap.get(resource);
        TsFileSequenceReader reader = readerMap.get(resource);
        if (deviceIterator == null || !device.equals(deviceIterator.current().getLeft())) {
          chunkMetadataIteratorMap.put(
              resource,
              new Iterator<Map<String, List<ChunkMetadata>>>() {
                @Override
                public boolean hasNext() {
                  return false;
                }

                @Override
                @SuppressWarnings("java:S2272")
                public Map<String, List<ChunkMetadata>> next() {
                  return Collections.emptyMap();
                }
              });
        } else {
          chunkMetadataIteratorMap.put(
              resource,
              reader.getMeasurementChunkMetadataListMapIterator(
                  deviceIterator.getFirstMeasurementNodeOfCurrentDevice()));
        }
        chunkMetadataCacheMap.put(reader, new TreeMap<>());
      }
    }

    /**
     * Collect series from files using iterator, and the collected series will be store in
     * seriesInThisIteration. To ensure that each serie is compacted once, when iterator of each
     * file returns a batch of series, we will find the max of it, and find the min series marked as
     * `last series` among the max series in each batch.
     *
     * <p>That is, lastSeries = min([max(series return in file 1),..., max(series return in file
     * n)]). Only the series that are greater than the lastSeries in lexicographical order will be
     * collected.
     *
     * @return true if there is any series is collected, else false.
     */
    @SuppressWarnings("squid:S3776")
    private boolean collectSeries() {
      String lastSeries = null;
      List<String> collectedSeries = new ArrayList<>();
      for (TsFileResource resource : tsFileResourcesSortedByAsc) {
        Map<String, List<ChunkMetadata>> batchMeasurementChunkMetadataList =
            getBatchMeasurementChunkMetadataListFromCache(resource);
        if (batchMeasurementChunkMetadataList.isEmpty()) {
          continue;
        }

        // get the min last series in the current chunk metadata
        String maxSeriesOfCurrentBatch =
            Collections.max(batchMeasurementChunkMetadataList.keySet());
        if (lastSeries == null) {
          lastSeries = maxSeriesOfCurrentBatch;
        } else if (maxSeriesOfCurrentBatch.compareTo(lastSeries) < 0) {
          lastSeries = maxSeriesOfCurrentBatch;
        }
        collectedSeries.addAll(batchMeasurementChunkMetadataList.keySet());
      }

      if (collectedSeries.isEmpty()) {
        return false;
      }
      if (!hasRemainingSeries()) {
        lastSeries = Collections.max(collectedSeries);
      }

      String finalLastSeries = lastSeries;
      seriesInThisIteration.addAll(
          collectedSeries.stream()
              .filter(series -> series.compareTo(finalLastSeries) <= 0)
              .sorted()
              .distinct()
              .collect(Collectors.toList()));
      return true;
    }

    private Map<String, List<ChunkMetadata>> getBatchMeasurementChunkMetadataListFromCache(
        TsFileResource resource) {
      TsFileSequenceReader reader = readerMap.get(resource);
      Map<String, List<ChunkMetadata>> cachedBatchMeasurementChunkMetadataListMap =
          chunkMetadataCacheMap.get(reader);
      if (!cachedBatchMeasurementChunkMetadataListMap.isEmpty()) {
        return cachedBatchMeasurementChunkMetadataListMap;
      }
      Iterator<Map<String, List<ChunkMetadata>>> batchMeasurementChunkMetadataListIterator =
          chunkMetadataIteratorMap.get(resource);
      if (!batchMeasurementChunkMetadataListIterator.hasNext()) {
        return cachedBatchMeasurementChunkMetadataListMap;
      }
      Map<String, List<ChunkMetadata>> newBatchMeasurementChunkMetadataListMap =
          batchMeasurementChunkMetadataListIterator.next();
      // if encounter deleted aligned series, then remove it
      newBatchMeasurementChunkMetadataListMap.remove("");
      chunkMetadataCacheMap.put(reader, newBatchMeasurementChunkMetadataListMap);
      return newBatchMeasurementChunkMetadataListMap;
    }

    private boolean hasRemainingSeries() {
      boolean remaining = false;
      for (Iterator<Map<String, List<ChunkMetadata>>> iterator :
          chunkMetadataIteratorMap.values()) {
        remaining = remaining || iterator.hasNext();
      }
      return remaining;
    }

    public boolean hasNextSeries() {
      return !seriesInThisIteration.isEmpty() || collectSeries();
    }

    public String nextSeries() throws IllegalPathException {
      if (!hasNextSeries()) {
        return null;
      } else {
        chunkMetadataMetadataListOfCurrentCompactingSeries =
            calculateMetadataListForCurrentSeries();
        return currentCompactingSeries;
      }
    }

    public LinkedList<Pair<TsFileSequenceReader, List<ChunkMetadata>>>
        getMetadataListForCurrentSeries() {
      return chunkMetadataMetadataListOfCurrentCompactingSeries;
    }

    /**
     * Collect all the chunk metadata of current series from the source files.
     *
     * <p>If there are any modifications for these chunk, we will apply them to the metadata. Use
     * `ChunkMetadata.getDeleteIntervalList() == null` to judge if the chunk is modified.
     *
     * @return all the chunk metadata of current series
     * @throws IllegalPathException if path is illegal
     */
    @SuppressWarnings("squid:S1319")
    private LinkedList<Pair<TsFileSequenceReader, List<ChunkMetadata>>>
        calculateMetadataListForCurrentSeries() throws IllegalPathException {
      if (seriesInThisIteration.isEmpty()) {
        return new LinkedList<>();
      }
      IDeviceID device = currentDevice.getLeft();
      currentCompactingSeries = seriesInThisIteration.removeFirst();

      LinkedList<Pair<TsFileSequenceReader, List<ChunkMetadata>>>
          readerAndChunkMetadataForThisSeries = new LinkedList<>();

      for (TsFileResource resource : tsFileResourcesSortedByAsc) {
        TsFileSequenceReader reader = readerMap.get(resource);
        Map<String, List<ChunkMetadata>> chunkMetadataListMap = chunkMetadataCacheMap.get(reader);

        ModEntry ttlDeletion = null;
        Optional<Long> startTime = resource.getStartTime(device);
        if (startTime.isPresent() && startTime.get() < timeLowerBoundForCurrentDevice) {
          ttlDeletion =
              new TreeDeletionEntry(
                  new MeasurementPath(device, IoTDBConstant.ONE_LEVEL_PATH_WILDCARD),
                  Long.MIN_VALUE,
                  timeLowerBoundForCurrentDevice);
        }

        if (chunkMetadataListMap.containsKey(currentCompactingSeries)) {
          // get the chunk metadata list and modification list of current series in this tsfile
          List<ChunkMetadata> chunkMetadataListInThisResource =
              chunkMetadataListMap.get(currentCompactingSeries);
          chunkMetadataListMap.remove(currentCompactingSeries);

          PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer>
              modificationsInThisResource =
                  modificationCache.computeIfAbsent(
                      resource, CompactionUtils::buildModEntryPatternTreeMap);
          // collect the modifications for current series
          List<ModEntry> modificationForCurrentSeries =
              CompactionUtils.getMatchedModifications(
                  modificationsInThisResource,
                  device,
                  currentCompactingSeries,
                  ttlDeletion,
                  isTableModel);

          // if there are modifications of current series, apply them to the chunk metadata
          if (!modificationForCurrentSeries.isEmpty()) {
            ModificationUtils.modifyChunkMetaData(
                chunkMetadataListInThisResource, modificationForCurrentSeries);
          }

          readerAndChunkMetadataForThisSeries.add(
              new Pair<>(reader, chunkMetadataListInThisResource));
        }
      }
      return readerAndChunkMetadataForThisSeries;
    }
  }

  // skip data of deleted table
  private boolean isCurrentDeviceDataInDeprecatedTable(TsFileResource resource) {
    if (!isTableModel) {
      return false;
    }
    String tableName = currentDevice.getLeft().getTableName();
    Set<String> deprecatedTablesInCurrentFile = deprecatedTableSchemaMap.get(resource);
    return deprecatedTablesInCurrentFile != null
        && deprecatedTablesInCurrentFile.contains(tableName);
  }
}
