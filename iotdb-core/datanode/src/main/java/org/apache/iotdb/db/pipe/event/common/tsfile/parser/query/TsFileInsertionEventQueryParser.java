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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.query;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.audit.IAuditEntity;
import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.auth.AccessDeniedException;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TreePattern;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.event.common.PipeInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeTabletUtils.TabletStringInternPool;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParser;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryBlock;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryManager;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileParserType;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.CountingTsFileInput;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.ModsOperationUtil;
import org.apache.iotdb.db.pipe.resource.PipeDataNodeResourceManager;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.pipe.resource.tsfile.PipeTsFileResourceManager;
import org.apache.iotdb.db.storageengine.load.converter.LoadTsFileDataTypeConverter;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.read.TsFileDeviceIterator;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.reader.BufferedTsFileInput;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.record.Tablet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;

public class TsFileInsertionEventQueryParser extends TsFileInsertionEventParser {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(TsFileInsertionEventQueryParser.class);

  private TsFileInsertionEventParserMemoryBlock allocatedMemoryBlock;
  private TsFileInsertionEventParserMemoryBlock inputBlock;
  private Map<IDeviceID, Boolean> deviceIsAlignedMap;
  private Map<String, TSDataType> measurementDataTypeMap;

  private Iterator<Map.Entry<IDeviceID, List<String>>> deviceMeasurementsMapIterator;
  private AutoCloseable activeDirectIterator;
  private TsFileInsertionEventParserMemoryBlock directMetadata;
  private TsFileInsertionEventParserMemoryBlock directChunk;
  private TsFileInsertionEventParserMemoryBlock directPage;

  @Override
  protected TsFileInsertionEventParserMemoryBlock getChunkMemoryBlock() {
    return directChunk;
  }

  @Override
  protected TsFileInsertionEventParserMemoryBlock getPageMemoryBlock() {
    return directPage;
  }

  private final TabletStringInternPool tabletStringInternPool = new TabletStringInternPool();
  private RuntimeException deferredException;
  private final QueryStatistics queryStatistics = new QueryStatistics();
  private long syncedQueryChunkCount;
  private long syncedQueryPageCount;
  private long syncedQuerySubsetCount;

  @TestOnly
  public TsFileInsertionEventQueryParser(
      final File tsFile,
      final TreePattern pattern,
      final long startTime,
      final long endTime,
      final PipeInsertionEvent sourceEvent)
      throws IOException, IllegalPathException {
    this(null, 0, tsFile, pattern, startTime, endTime, null, sourceEvent, false);
  }

  public TsFileInsertionEventQueryParser(
      final String pipeName,
      final long creationTime,
      final File tsFile,
      final TreePattern pattern,
      final long startTime,
      final long endTime,
      final PipeTaskMeta pipeTaskMeta,
      final PipeInsertionEvent sourceEvent,
      final boolean isWithMod)
      throws IOException, IllegalPathException {
    this(
        pipeName,
        creationTime,
        tsFile,
        pattern,
        startTime,
        endTime,
        pipeTaskMeta,
        sourceEvent,
        null,
        false,
        null,
        null,
        isWithMod);
  }

  public TsFileInsertionEventQueryParser(
      final String pipeName,
      final long creationTime,
      final File tsFile,
      final TreePattern pattern,
      final long startTime,
      final long endTime,
      final PipeTaskMeta pipeTaskMeta,
      final PipeInsertionEvent sourceEvent,
      final IAuditEntity entity,
      final boolean skipIfNoPrivileges,
      final Map<IDeviceID, Boolean> deviceIsAlignedMap,
      final boolean isWithMod)
      throws IOException, IllegalPathException {
    this(
        pipeName,
        creationTime,
        tsFile,
        pattern,
        startTime,
        endTime,
        pipeTaskMeta,
        sourceEvent,
        entity,
        skipIfNoPrivileges,
        deviceIsAlignedMap,
        null,
        isWithMod);
  }

  public TsFileInsertionEventQueryParser(
      final String pipeName,
      final long creationTime,
      final File tsFile,
      final TreePattern pattern,
      final long startTime,
      final long endTime,
      final PipeTaskMeta pipeTaskMeta,
      final PipeInsertionEvent sourceEvent,
      final IAuditEntity entity,
      final boolean skipIfNoPrivileges,
      final Map<IDeviceID, Boolean> deviceIsAlignedMap,
      final Map<IDeviceID, List<String>> deviceMeasurementsMapOverride,
      final boolean isWithMod)
      throws IOException, IllegalPathException {
    this(
        pipeName,
        creationTime,
        tsFile,
        pattern,
        startTime,
        endTime,
        pipeTaskMeta,
        sourceEvent,
        entity,
        skipIfNoPrivileges,
        deviceIsAlignedMap,
        deviceMeasurementsMapOverride,
        isWithMod,
        TsFileInsertionEventParserMemoryManager.pipe());
  }

  public TsFileInsertionEventQueryParser(
      final String pipeName,
      final long creationTime,
      final File tsFile,
      final TreePattern pattern,
      final long startTime,
      final long endTime,
      final PipeTaskMeta pipeTaskMeta,
      final PipeInsertionEvent sourceEvent,
      final IAuditEntity entity,
      final boolean skipIfNoPrivileges,
      final Map<IDeviceID, Boolean> deviceIsAlignedMap,
      final Map<IDeviceID, List<String>> deviceMeasurementsMapOverride,
      final boolean isWithMod,
      final TsFileInsertionEventParserMemoryManager memoryManager)
      throws IOException, IllegalPathException {
    super(
        tsFile,
        pipeName,
        creationTime,
        pattern,
        null,
        startTime,
        endTime,
        pipeTaskMeta,
        entity,
        skipIfNoPrivileges,
        sourceEvent,
        isWithMod,
        memoryManager);
    try {
      currentModifications =
          isWithMod
              ? ModsOperationUtil.loadModificationsFromTsFile(tsFile)
              : PatternTreeMapFactory.getModsPatternTreeMap();
      allocatedMemoryBlockForModifications =
          allocateTabletMemory(
              TsFileInsertionEventQueryParser.class.getSimpleName() + "#modifications",
              currentModifications.ramBytesUsed());

      final PipeTsFileResourceManager tsFileResourceManager = PipeDataNodeResourceManager.tsfile();
      final Map<IDeviceID, List<String>> deviceMeasurementsMap;

      final int fileInputBufferSize =
          Math.max(
              8 * 1024,
              Math.min(16 * 1024 * 1024, PipeConfig.getInstance().getPipeParserInputBufferSize()));
      inputBlock = allocateTabletMemory("QueryParser#tsFileInput", fileInputBufferSize);
      long memoryRequiredInBytes = 0;
      tsFileInput =
          new CountingTsFileInput(new BufferedTsFileInput(tsFile.toPath(), fileInputBufferSize));
      tsFileSequenceReader = new TsFileSequenceReader(tsFileInput, true, true, null);

      boolean cached = false;
      if (Objects.nonNull(deviceMeasurementsMapOverride)) {
        this.deviceIsAlignedMap =
            Objects.nonNull(deviceIsAlignedMap)
                ? new LinkedHashMap<>(deviceIsAlignedMap)
                : readDeviceIsAlignedMap();
        memoryRequiredInBytes +=
            Objects.nonNull(deviceIsAlignedMap)
                ? 0
                : PipeMemoryWeightUtil.memoryOfIDeviceId2Bool(this.deviceIsAlignedMap);

        deviceMeasurementsMap = deviceMeasurementsMapOverride;
        measurementDataTypeMap = new LinkedHashMap<>();
      } else if (tsFileResourceManager.cacheObjectsIfAbsent(tsFile)) {
        cached = true;
        // These read-only objects can be found in cache.
        this.deviceIsAlignedMap =
            Objects.nonNull(deviceIsAlignedMap)
                ? deviceIsAlignedMap
                : tsFileResourceManager.getDeviceIsAlignedMapFromCache(tsFile, true);
        measurementDataTypeMap = tsFileResourceManager.getMeasurementDataTypeMapFromCache(tsFile);
        deviceMeasurementsMap = tsFileResourceManager.getDeviceMeasurementsMapFromCache(tsFile);
      } else {
        // We need to create these objects here and remove them later.
        final Set<IDeviceID> devices;
        if (Objects.isNull(deviceIsAlignedMap)) {
          this.deviceIsAlignedMap = readDeviceIsAlignedMap();
          memoryRequiredInBytes +=
              PipeMemoryWeightUtil.memoryOfIDeviceId2Bool(this.deviceIsAlignedMap);

          // Filter devices that may overlap with pattern first
          // to avoid reading all time-series of all devices.
          devices = filterDevicesByPattern(this.deviceIsAlignedMap.keySet());
        } else {
          this.deviceIsAlignedMap = deviceIsAlignedMap;
          devices = deviceIsAlignedMap.keySet();
        }

        measurementDataTypeMap = new LinkedHashMap<>();
        deviceMeasurementsMap = new LinkedHashMap<>();
        for (final IDeviceID device : devices) {
          final List<String> names = new ArrayList<>();
          for (final TimeseriesMetadata meta :
              tsFileSequenceReader.getDeviceTimeseriesMetadataWithoutChunkMetadata(device)) {
            if (matchesMetadata(device, meta)) {
              names.add(meta.getMeasurementId());
              measurementDataTypeMap.put(
                  device + "." + meta.getMeasurementId(), meta.getTsDataType());
            }
          }
          if (!names.isEmpty()) {
            deviceMeasurementsMap.put(device, names);
          }
        }
      }
      final Map<IDeviceID, List<String>> selected =
          filterDeviceMeasurementsMapByPattern(deviceMeasurementsMap);
      final boolean override = deviceMeasurementsMapOverride != null;
      if (override
          || (cached
              && (startTime != Long.MIN_VALUE
                  || endTime != Long.MAX_VALUE
                  || !currentModifications.isEmpty()))) {
        // Read only the requested paths, not the full schema of every projected device.
        for (final Map.Entry<IDeviceID, List<String>> entry : selected.entrySet()) {
          final IDeviceID device = entry.getKey();
          final Map<String, TimeseriesMetadata> metadata =
              tsFileSequenceReader.readTimeseriesMetadataForMeasurements(
                  device, entry.getValue(), false);
          entry.getValue().removeIf(name -> !matchesMetadata(device, metadata.get(name)));
          if (override) {
            for (final String name : entry.getValue()) {
              measurementDataTypeMap.put(device + "." + name, metadata.get(name).getTsDataType());
            }
          }
        }
        selected.values().removeIf(List::isEmpty);
      }
      if (!cached) {
        memoryRequiredInBytes +=
            PipeMemoryWeightUtil.memoryOfStr2TSDataType(measurementDataTypeMap);
      }
      memoryRequiredInBytes += PipeMemoryWeightUtil.memoryOfIDeviceID2StrList(selected);
      allocatedMemoryBlock =
          allocateGenericMemory(
              TsFileInsertionEventQueryParser.class.getSimpleName() + "#metadata",
              memoryRequiredInBytes);
      deviceMeasurementsMapIterator = selected.entrySet().iterator();
      directMetadata = allocateGenericMemory("QueryParser#metadata", 0);
      directChunk = allocateTabletMemory("QueryParser#chunk", 0);
      directPage = allocateTabletMemory("QueryParser#page", 0);
    } catch (final Exception e) {
      recordFailureIfNotMemoryPressure(e);
      close();
      throw e;
    }
  }

  public TsFileInsertionEventQueryParser(
      final File tsFile,
      final TreePattern pattern,
      final long startTime,
      final long endTime,
      final Map<IDeviceID, List<String>> deviceMeasurementsMapOverride,
      final boolean isWithMod)
      throws IOException, IllegalPathException {
    this(
        tsFile,
        pattern,
        startTime,
        endTime,
        deviceMeasurementsMapOverride,
        isWithMod,
        TsFileInsertionEventParserMemoryManager.pipe());
  }

  public TsFileInsertionEventQueryParser(
      final File tsFile,
      final TreePattern pattern,
      final long startTime,
      final long endTime,
      final Map<IDeviceID, List<String>> deviceMeasurementsMapOverride,
      final boolean isWithMod,
      final TsFileInsertionEventParserMemoryManager memoryManager)
      throws IOException, IllegalPathException {
    this(
        null,
        0,
        tsFile,
        pattern,
        startTime,
        endTime,
        null,
        null,
        null,
        false,
        null,
        deviceMeasurementsMapOverride,
        isWithMod,
        memoryManager);
  }

  private Map<IDeviceID, List<String>> filterDeviceMeasurementsMapByPattern(
      final Map<IDeviceID, List<String>> originalDeviceMeasurementsMap)
      throws IllegalPathException {
    final Map<IDeviceID, List<String>> filteredDeviceMeasurementsMap = new LinkedHashMap<>();
    for (Map.Entry<IDeviceID, List<String>> entry : originalDeviceMeasurementsMap.entrySet()) {
      final IDeviceID deviceId = entry.getKey();

      if (deviceId == null || entry.getValue() == null) {
        continue;
      }
      final boolean covered =
          treePattern == null || treePattern.isRoot() || treePattern.coversDevice(deviceId);
      if (!covered && !treePattern.mayOverlapWithDevice(deviceId)) {
        continue;
      }
      final List<String> filteredMeasurements = new ArrayList<>();
      for (final String measurement : new LinkedHashSet<>(entry.getValue())) {
        if (measurement != null
            && !measurement.isEmpty()
            && (covered || treePattern.matchesMeasurement(deviceId, measurement))) {
          if (Objects.nonNull(entity)) {
            final TSStatus status =
                AuthorityChecker.getAccessControl()
                    .checkSeriesPrivilege4Pipe(
                        entity,
                        Collections.singletonList(new MeasurementPath(deviceId, measurement)),
                        PrivilegeType.READ_DATA);
            if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
              if (skipIfNoPrivileges) {
                continue;
              }
              throw new AccessDeniedException(status.getMessage());
            }
          }
          filteredMeasurements.add(measurement);
        }
      }
      if (!filteredMeasurements.isEmpty()) {
        filteredDeviceMeasurementsMap.put(deviceId, filteredMeasurements);
      }
    }
    return filteredDeviceMeasurementsMap;
  }

  private Map<IDeviceID, Boolean> readDeviceIsAlignedMap() throws IOException {
    final Map<IDeviceID, Boolean> deviceIsAlignedResultMap = new LinkedHashMap<>();
    final TsFileDeviceIterator deviceIsAlignedIterator =
        tsFileSequenceReader.getAllDevicesIteratorWithIsAligned();
    while (deviceIsAlignedIterator.hasNext()) {
      final Pair<IDeviceID, Boolean> deviceIsAlignedPair = deviceIsAlignedIterator.next();
      deviceIsAlignedResultMap.put(deviceIsAlignedPair.getLeft(), deviceIsAlignedPair.getRight());
    }
    return deviceIsAlignedResultMap;
  }

  private Set<IDeviceID> filterDevicesByPattern(final Set<IDeviceID> devices) {
    if (Objects.isNull(treePattern) || treePattern.isRoot()) {
      return devices;
    }

    final Set<IDeviceID> filteredDevices = new HashSet<>();
    for (final IDeviceID device : devices) {
      if (treePattern.coversDevice(device) || treePattern.mayOverlapWithDevice(device)) {
        filteredDevices.add(device);
      }
    }
    return filteredDevices;
  }

  private boolean matchesMetadata(final IDeviceID device, final TimeseriesMetadata meta) {
    if (meta == null || meta.getMeasurementId().isEmpty() || startTime > endTime) {
      return false;
    }
    final long first = meta.getStatistics().getStartTime();
    final long last = meta.getStatistics().getEndTime();
    return meta.getStatistics().getCount() > 0
        && last >= startTime
        && first <= endTime
        && (currentModifications.isEmpty()
            || !ModsOperationUtil.isAllDeletedByMods(
                device, meta.getMeasurementId(), first, last, currentModifications, false));
  }

  private void recordFailureIfNotMemoryPressure(final Throwable failure) {
    if (failure == null || LoadTsFileDataTypeConverter.isMemoryPressureException(failure)) {
      return;
    }
    syncQueryStatistics();
    recordParseFailure(failure);
  }

  private void syncQueryStatistics() {
    parseChunkCount += queryStatistics.chunkCount - syncedQueryChunkCount;
    syncedQueryChunkCount = queryStatistics.chunkCount;
    parsePageCount += queryStatistics.pageCount - syncedQueryPageCount;
    syncedQueryPageCount = queryStatistics.pageCount;
    parseSubsetCount += queryStatistics.subsetCount - syncedQuerySubsetCount;
    syncedQuerySubsetCount = queryStatistics.subsetCount;
    parseMaxSubsetColumns = Math.max(parseMaxSubsetColumns, queryStatistics.maxSubsetColumns);
    parseMaxSubsetChunkMemory =
        Math.max(parseMaxSubsetChunkMemory, queryStatistics.maxSubsetChunkMemory);
    parseMaxSubsetPageMemory =
        Math.max(parseMaxSubsetPageMemory, queryStatistics.maxSubsetPageMemory);
    parseMaxSubsetTablets = Math.max(parseMaxSubsetTablets, queryStatistics.maxSubsetTablets);
  }

  private void throwIfDeferredException() {
    if (deferredException != null) {
      final RuntimeException exception = deferredException;
      deferredException = null;
      recordFailureIfNotMemoryPressure(exception);
      throw exception;
    }
  }

  private Iterable<TabletInsertionEvent> directTabletInsertionEvents() {
    if (tabletInsertionIterable == null) {
      tabletInsertionIterable =
          () ->
              new Iterator<TabletInsertionEvent>() {

                private Iterator<Tablet> tabletIterator = null;
                private Map.Entry<IDeviceID, List<String>> pendingEntry;

                private boolean hasNextTabletIterator() {
                  try {
                    return tabletIterator.hasNext();
                  } catch (final RuntimeException e) {
                    recordFailureIfNotMemoryPressure(e);
                    throw e;
                  }
                }

                @Override
                public boolean hasNext() {
                  throwIfDeferredException();
                  boolean hasNext = false;
                  while (tabletIterator == null || !hasNextTabletIterator()) {
                    if (pendingEntry == null) {
                      if (!deviceMeasurementsMapIterator.hasNext()) {
                        // Record end time when no more data
                        if (parseStartTimeRecorded && !parseEndTimeRecorded) {
                          syncQueryStatistics();
                          recordParseEndTime();
                        }
                        close();
                        return false;
                      }
                      pendingEntry = deviceMeasurementsMapIterator.next();
                    }
                    final Map.Entry<IDeviceID, List<String>> entry = pendingEntry;

                    try {
                      if (Boolean.TRUE.equals(deviceIsAlignedMap.get(entry.getKey()))) {
                        tabletIterator =
                            new DirectAlignedQueryTabletIterator(
                                tsFileSequenceReader,
                                measurementDataTypeMap,
                                entry.getKey(),
                                entry.getValue(),
                                startTime,
                                endTime,
                                directMetadata,
                                directChunk,
                                directPage,
                                allocatedMemoryBlockForTablet,
                                currentModifications,
                                tabletStringInternPool,
                                queryStatistics);
                        activeDirectIterator = (DirectAlignedQueryTabletIterator) tabletIterator;
                      } else {
                        tabletIterator =
                            new DirectNonalignedQueryTabletIterator(
                                tsFileSequenceReader,
                                measurementDataTypeMap,
                                entry.getKey(),
                                entry.getValue(),
                                startTime,
                                endTime,
                                directMetadata,
                                directChunk,
                                directPage,
                                allocatedMemoryBlockForTablet,
                                currentModifications,
                                tabletStringInternPool,
                                queryStatistics);
                        activeDirectIterator = (DirectNonalignedQueryTabletIterator) tabletIterator;
                      }
                      pendingEntry = null;
                    } catch (final Exception e) {
                      if (e instanceof RuntimeException
                          && LoadTsFileDataTypeConverter.isMemoryPressureException(e)) {
                        throw (RuntimeException) e;
                      }
                      recordFailureIfNotMemoryPressure(e);
                      close();
                      throw new PipeException(
                          DataNodePipeMessages.FAILED_TO_CREATE_TSFILEINSERTIONDATATABLETITERATOR,
                          e);
                    }
                  }

                  hasNext = true;
                  // Record start time on first hasNext() that returns true
                  if (!parseStartTimeRecorded) {
                    recordParseStartTime();
                  }
                  return hasNext;
                }

                @Override
                public TabletInsertionEvent next() {
                  if (!hasNext()) {
                    close();
                    throw new NoSuchElementException();
                  }

                  final Tablet tablet;
                  try {
                    tablet = tabletIterator.next();
                  } catch (final RuntimeException e) {
                    recordFailureIfNotMemoryPressure(e);
                    throw e;
                  }
                  // Record tablet metrics
                  recordTabletMetrics(tablet);
                  releaseTabletMemoryBlock();
                  final boolean isAligned =
                      deviceIsAlignedMap.getOrDefault(
                          IDeviceID.Factory.DEFAULT_FACTORY.create(tablet.getDeviceId()), false);
                  boolean isLast;
                  try {
                    isLast = !hasNext();
                  } catch (final RuntimeException e) {
                    recordFailureIfNotMemoryPressure(e);
                    deferredException = e;
                    isLast = false;
                  }

                  final TabletInsertionEvent next;
                  if (isLast) {
                    next =
                        sourceEvent == null
                            ? new PipeRawTabletInsertionEvent(
                                null,
                                null,
                                null,
                                null,
                                tablet,
                                isAligned,
                                null,
                                0,
                                pipeTaskMeta,
                                sourceEvent,
                                true)
                            : new PipeRawTabletInsertionEvent(
                                sourceEvent.getRawIsTableModelEvent(),
                                sourceEvent.getSourceDatabaseNameFromDataRegion(),
                                sourceEvent.getRawTableModelDataBase(),
                                sourceEvent.getRawTreeModelDataBase(),
                                tablet,
                                isAligned,
                                sourceEvent.getPipeName(),
                                sourceEvent.getCreationTime(),
                                pipeTaskMeta,
                                sourceEvent,
                                true);
                    close();
                  } else {
                    next =
                        sourceEvent == null
                            ? new PipeRawTabletInsertionEvent(
                                null,
                                null,
                                null,
                                null,
                                tablet,
                                isAligned,
                                null,
                                0,
                                pipeTaskMeta,
                                sourceEvent,
                                false)
                            : new PipeRawTabletInsertionEvent(
                                sourceEvent.getRawIsTableModelEvent(),
                                sourceEvent.getSourceDatabaseNameFromDataRegion(),
                                sourceEvent.getRawTableModelDataBase(),
                                sourceEvent.getRawTreeModelDataBase(),
                                tablet,
                                isAligned,
                                sourceEvent.getPipeName(),
                                sourceEvent.getCreationTime(),
                                pipeTaskMeta,
                                sourceEvent,
                                false);
                  }
                  return next;
                }
              };
    }

    return tabletInsertionIterable;
  }

  @Override
  protected TsFileParserType getParserType() {
    return TsFileParserType.QUERY;
  }

  @Override
  public Iterable<TabletInsertionEvent> toTabletInsertionEvents() {
    return directTabletInsertionEvents();
  }

  @Override
  public void close() {
    try {
      if (activeDirectIterator != null) {
        activeDirectIterator.close();
        activeDirectIterator = null;
      }
    } catch (final Exception e) {
      LOGGER.warn(DataNodePipeMessages.FAILED_TO_CLOSE_TSFILEREADER, e);
    }
    if (directPage != null) {
      directPage.close();
      directPage = null;
    }
    if (directChunk != null) {
      directChunk.close();
      directChunk = null;
    }
    if (directMetadata != null) {
      directMetadata.close();
      directMetadata = null;
    }
    super.close();
    if (inputBlock != null) {
      inputBlock.close();
      inputBlock = null;
    }
    tsFileSequenceReader = null;
    allocatedMemoryBlockForModifications = null;
    if (allocatedMemoryBlock != null) {
      allocatedMemoryBlock.close();
      allocatedMemoryBlock = null;
    }
    currentModifications = null;
    measurementDataTypeMap = null;
    deviceIsAlignedMap = null;
    deviceMeasurementsMapIterator = Collections.emptyIterator();
  }

  static final class QueryStatistics {
    private long chunkCount;
    private long pageCount;
    private long subsetCount;
    private int maxSubsetColumns;
    private long maxSubsetChunkMemory;
    private long maxSubsetPageMemory;
    private int maxSubsetTablets;

    void recordSubset(final int columns, final long chunkMemory, final long pageMemory) {
      ++chunkCount;
      ++subsetCount;
      maxSubsetColumns = Math.max(maxSubsetColumns, columns);
      maxSubsetChunkMemory = Math.max(maxSubsetChunkMemory, chunkMemory);
      maxSubsetPageMemory = Math.max(maxSubsetPageMemory, pageMemory);
    }

    void recordPage() {
      ++pageCount;
    }

    void recordSubsetTablets(final int tablets) {
      maxSubsetTablets = Math.max(maxSubsetTablets, tablets);
    }
  }
}
