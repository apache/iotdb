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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.scan;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.audit.IAuditEntity;
import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.auth.AccessDeniedException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TreePattern;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.exception.load.LoadRuntimeOutOfMemoryException;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.pipe.event.common.PipeInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeTabletUtils;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeTabletUtils.TabletStringInternPool;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParser;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryBlock;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryManager;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileParseFailureException;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.ModsOperationUtil;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.storageengine.load.TsFileStructureCorruptionUtils;
import org.apache.iotdb.db.utils.TypeServices;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.metadata.AlignedChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.BatchData;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.read.reader.BufferedTsFileInput;
import org.apache.tsfile.read.reader.IChunkReader;
import org.apache.tsfile.read.reader.chunk.AlignedChunkReader;
import org.apache.tsfile.read.reader.chunk.ChunkReader;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;

public class TsFileInsertionEventScanParser extends TsFileInsertionEventParser {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(TsFileInsertionEventScanParser.class);

  private static final int TS_FILE_INPUT_BUFFER_SIZE_IN_BYTES = 8 * 1024;

  private record ParserContext(
      String pipeName,
      long creationTime,
      File tsFile,
      ScanOptions scanOptions,
      PipeTaskMeta pipeTaskMeta,
      IAuditEntity entity,
      ParserOptions parserOptions) {}

  private record ParserOptions(
      boolean skipIfNoPrivileges,
      PipeInsertionEvent sourceEvent,
      boolean isWithMod,
      TsFileInsertionEventParserMemoryManager memoryManager) {}

  public record ScanOptions(
      TreePattern pattern, long startTime, long endTime, boolean trackPointCounts) {}

  private final long startTime;
  private final long endTime;
  private final Filter filter;
  private final boolean trackPointCounts;
  private final Map<IDeviceID, Map<String, Long>> parsedPointCountsByDevice = new HashMap<>();
  private final Map<IDeviceID, Map<String, Long>> expectedPointCountsByDevice = new HashMap<>();

  private IChunkReader chunkReader;
  private BatchData data;
  private BatchData pendingPageDataAfterMemoryPressure;
  private Tablet pendingTabletAfterMemoryPressure;
  private final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForBatchData;
  private final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForChunk;
  private TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForTsFileInput;

  private boolean currentIsMultiPage;
  private IDeviceID currentDevice;
  private String currentDeviceString;
  private boolean currentIsAligned;
  private final List<IMeasurementSchema> currentMeasurements = new ArrayList<>();
  private final TabletStringInternPool tabletStringInternPool = new TabletStringInternPool();
  private Exception deferredException;
  private final List<ModsOperationUtil.ModsInfo> modsInfos = new ArrayList<>();
  // Cached time chunk
  private final List<Chunk> timeChunkList = new ArrayList<>();
  private final List<Boolean> isMultiPageList = new ArrayList<>();

  private final Map<String, Integer> measurementIndexMap = new HashMap<>();
  private final List<PendingAlignedChunkGroup> pendingAlignedChunkGroups = new ArrayList<>();
  private long pendingAlignedChunkSize;
  private CachedAlignedValueChunk cachedAlignedValueChunk;

  private byte lastMarker = Byte.MIN_VALUE;
  private boolean shouldRetryChunkHeaderAfterMemoryPressure;

  public TsFileInsertionEventScanParser(
      final String pipeName,
      final long creationTime,
      final File tsFile,
      final TreePattern pattern,
      final long startTime,
      final long endTime,
      final PipeTaskMeta pipeTaskMeta,
      final IAuditEntity entity,
      final boolean skipIfNoPrivileges,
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
        entity,
        skipIfNoPrivileges,
        sourceEvent,
        isWithMod,
        TsFileInsertionEventParserMemoryManager.pipe());
  }

  public TsFileInsertionEventScanParser(
      final String pipeName,
      final long creationTime,
      final File tsFile,
      final TreePattern pattern,
      final long startTime,
      final long endTime,
      final PipeTaskMeta pipeTaskMeta,
      final IAuditEntity entity,
      final boolean skipIfNoPrivileges,
      final PipeInsertionEvent sourceEvent,
      final boolean isWithMod,
      final TsFileInsertionEventParserMemoryManager memoryManager)
      throws IOException, IllegalPathException {
    this(
        new ParserContext(
            pipeName,
            creationTime,
            tsFile,
            new ScanOptions(pattern, startTime, endTime, false),
            pipeTaskMeta,
            entity,
            new ParserOptions(skipIfNoPrivileges, sourceEvent, isWithMod, memoryManager)));
  }

  private TsFileInsertionEventScanParser(final ParserContext parserContext)
      throws IOException, IllegalPathException {
    super(
        parserContext.tsFile(),
        parserContext.pipeName(),
        parserContext.creationTime(),
        parserContext.scanOptions().pattern(),
        null,
        parserContext.scanOptions().startTime(),
        parserContext.scanOptions().endTime(),
        parserContext.pipeTaskMeta(),
        parserContext.entity(),
        parserContext.parserOptions().skipIfNoPrivileges(),
        parserContext.parserOptions().sourceEvent(),
        parserContext.parserOptions().isWithMod(),
        parserContext.parserOptions().memoryManager());

    final ScanOptions scanOptions = parserContext.scanOptions();
    final ParserOptions parserOptions = parserContext.parserOptions();
    this.trackPointCounts = scanOptions.trackPointCounts();
    this.startTime = scanOptions.startTime();
    this.endTime = scanOptions.endTime();
    filter = Objects.nonNull(timeFilterExpression) ? timeFilterExpression.getFilter() : null;

    this.allocatedMemoryBlockForBatchData =
        allocateTabletMemory(
            TsFileInsertionEventScanParser.class.getSimpleName() + "#batchData", 0);
    this.allocatedMemoryBlockForChunk =
        allocateWithPreAllocationFallback(
            TsFileInsertionEventScanParser.class.getSimpleName() + "#chunk",
            tsFileParserPreAllocatedMemorySizeInBytes);

    try {
      currentModifications =
          parserOptions.isWithMod()
              ? ModsOperationUtil.loadModificationsFromTsFile(parserContext.tsFile())
              : PatternTreeMapFactory.getModsPatternTreeMap();
      allocatedMemoryBlockForModifications =
          allocateTabletMemory(
              TsFileInsertionEventScanParser.class.getSimpleName() + "#modifications",
              currentModifications.ramBytesUsed());

      tsFileSequenceReader =
          createTsFileSequenceReader(parserContext.tsFile(), !currentModifications.isEmpty());
      tsFileSequenceReader.position(tsFileSequenceReader.getDataStartOffset());

      prepareData();
      if (Objects.isNull(chunkReader)) {
        close();
      }
    } catch (final Exception e) {
      final long offset = getCurrentOffset();
      close();
      if (offset >= 0 && TsFileStructureCorruptionUtils.isStructureCorruption(e)) {
        throw new TsFileParseFailureException(offset, e);
      }
      throw e;
    }
  }

  public TsFileInsertionEventScanParser(
      final File tsFile,
      final PipeTaskMeta pipeTaskMeta,
      final PipeInsertionEvent sourceEvent,
      final boolean isWithMod,
      final TsFileInsertionEventParserMemoryManager memoryManager,
      final ScanOptions scanOptions)
      throws IOException, IllegalPathException {
    this(
        new ParserContext(
            null,
            0,
            tsFile,
            scanOptions,
            pipeTaskMeta,
            null,
            new ParserOptions(false, sourceEvent, isWithMod, memoryManager)));
  }

  public TsFileInsertionEventScanParser(
      final File tsFile,
      final TreePattern pattern,
      final long startTime,
      final long endTime,
      final PipeTaskMeta pipeTaskMeta,
      final PipeInsertionEvent sourceEvent,
      final boolean isWithMod)
      throws IOException, IllegalPathException {
    this(
        tsFile,
        pattern,
        startTime,
        endTime,
        pipeTaskMeta,
        sourceEvent,
        isWithMod,
        TsFileInsertionEventParserMemoryManager.pipe());
  }

  public TsFileInsertionEventScanParser(
      final File tsFile,
      final TreePattern pattern,
      final long startTime,
      final long endTime,
      final PipeTaskMeta pipeTaskMeta,
      final PipeInsertionEvent sourceEvent,
      final boolean isWithMod,
      final TsFileInsertionEventParserMemoryManager memoryManager)
      throws IOException, IllegalPathException {
    this(
        tsFile,
        pipeTaskMeta,
        sourceEvent,
        isWithMod,
        memoryManager,
        new ScanOptions(pattern, startTime, endTime, false));
  }

  private TsFileSequenceReader createTsFileSequenceReader(
      final File tsFile, final boolean hasModifications) throws IOException {
    if (hasModifications) {
      return new TsFileSequenceReader(tsFile.getAbsolutePath(), true, true);
    }

    allocatedMemoryBlockForTsFileInput =
        allocateTabletMemory(
            TsFileInsertionEventScanParser.class.getSimpleName() + "#tsFileInput",
            TS_FILE_INPUT_BUFFER_SIZE_IN_BYTES);
    return new TsFileSequenceReader(
        new BufferedTsFileInput(tsFile.toPath(), TS_FILE_INPUT_BUFFER_SIZE_IN_BYTES),
        false,
        false,
        null);
  }

  @Override
  public Iterable<TabletInsertionEvent> toTabletInsertionEvents() {
    if (tabletInsertionIterable == null) {
      tabletInsertionIterable =
          () ->
              new Iterator<TabletInsertionEvent>() {

                @Override
                public boolean hasNext() {
                  throwIfDeferredException();
                  retryChunkHeaderAfterMemoryPressureIfNecessary();
                  final boolean hasNext = Objects.nonNull(chunkReader);
                  if (hasNext && !parseStartTimeRecorded) {
                    // Record start time on first hasNext() that returns true
                    recordParseStartTime();
                  } else if (!hasNext && parseStartTimeRecorded && !parseEndTimeRecorded) {
                    // Record end time on last hasNext() that returns false
                    recordParseEndTime();
                  }
                  return hasNext;
                }

                @Override
                public TabletInsertionEvent next() {
                  if (!hasNext()) {
                    close();
                    throw new NoSuchElementException();
                  }

                  // Release the previous parser-owned tablet buffer before allocating the next
                  // tablet. A tablet retained after memory pressure still owns this block and must
                  // keep it until the retry has successfully returned the pending event.
                  if (pendingTabletAfterMemoryPressure == null) {
                    releaseTabletMemoryBlock();
                  }
                  // currentIsAligned is initialized when TsFileInsertionEventScanParser is
                  // constructed.
                  // When the getNextTablet function is called, currentIsAligned may be updated,
                  // causing
                  // the currentIsAligned information to be inconsistent with the current Tablet
                  // information.
                  final boolean isAligned = currentIsAligned;
                  final Tablet tablet = getNextTablet();
                  // Record tablet metrics
                  recordTabletMetrics(tablet);
                  final boolean isLast = isLastTabletWithoutDeferredException();
                  try {
                    return sourceEvent == null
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
                            isLast)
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
                            isLast);
                  } finally {
                    // The raw event owns the generated tablet; only release the parser-side memory
                    // accounting.
                    releaseTabletMemoryBlock();
                    if (isLast) {
                      recordParseEndTimeIfNecessary();
                      close();
                    }
                  }
                }
              };
    }
    return tabletInsertionIterable;
  }

  public Iterable<Pair<Tablet, Boolean>> toTabletWithIsAligneds() {
    return () ->
        new Iterator<Pair<Tablet, Boolean>>() {
          @Override
          public boolean hasNext() {
            throwIfDeferredException();
            retryChunkHeaderAfterMemoryPressureIfNecessary();
            return Objects.nonNull(chunkReader);
          }

          @Override
          public Pair<Tablet, Boolean> next() {
            if (!hasNext()) {
              close();
              throw new NoSuchElementException();
            }

            // currentIsAligned is initialized when TsFileInsertionEventScanParser is constructed.
            // When the getNextTablet function is called, currentIsAligned may be updated, causing
            // the currentIsAligned information to be inconsistent with the current Tablet
            // information.
            final boolean isAligned = currentIsAligned;
            final Tablet tablet = getNextTablet();
            try {
              return new Pair<>(tablet, isAligned);
            } finally {
              if (isLastTabletWithoutDeferredException()) {
                close();
              }
            }
          }
        };
  }

  public IDeviceID getCurrentDevice() {
    return currentDevice;
  }

  public boolean isCurrentAligned() {
    return currentIsAligned;
  }

  public List<String> getCurrentMeasurements() {
    final List<String> measurementIds = new ArrayList<>(currentMeasurements.size());
    for (final IMeasurementSchema schema : currentMeasurements) {
      measurementIds.add(schema.getMeasurementName());
    }
    return measurementIds;
  }

  public Map<IDeviceID, Map<String, Long>> getParsedPointCounts() {
    final Map<IDeviceID, Map<String, Long>> result = new HashMap<>();
    parsedPointCountsByDevice.forEach(
        (device, pointCounts) -> result.put(device, new HashMap<>(pointCounts)));
    return result;
  }

  public Map<IDeviceID, Map<String, Long>> getExpectedPointCounts() {
    final Map<IDeviceID, Map<String, Long>> result = new HashMap<>();
    expectedPointCountsByDevice.forEach(
        (device, pointCounts) -> result.put(device, new HashMap<>(pointCounts)));
    return result;
  }

  private Tablet getNextTablet() {
    Tablet tablet = null;
    boolean tabletMemoryReserved = false;
    try {
      if (data != null && !data.hasCurrent() && pendingPageDataAfterMemoryPressure != null) {
        data = nextPageData();
      }
      tablet = pendingTabletAfterMemoryPressure;
      tabletMemoryReserved = tablet != null;
      pendingTabletAfterMemoryPressure = null;

      if (!data.hasCurrent()) {
        if (tablet != null) {
          PipeTabletUtils.compactBitMaps(tablet);
          return tablet;
        }
        return new Tablet(currentDeviceString, currentMeasurements, 1);
      }

      boolean isFirstRow = tablet == null;
      while (data.hasCurrent()) {
        if (currentIsMultiPage
            || data.currentTime() >= startTime && data.currentTime() <= endTime) {
          if (isFirstRow) {
            // Calculate row count and memory size of the tablet based on the first row
            Pair<Integer, Integer> rowCountAndMemorySize =
                PipeMemoryWeightUtil.calculateTabletRowCountAndMemory(data);
            tablet =
                new Tablet(
                    currentDeviceString, currentMeasurements, rowCountAndMemorySize.getLeft());
            if (allocatedMemoryBlockForTablet.getMemoryUsageInBytes()
                < rowCountAndMemorySize.getRight()) {
              allocatedMemoryBlockForTablet.forceResize(rowCountAndMemorySize.getRight());
            }
            tabletMemoryReserved = true;
            pendingTabletAfterMemoryPressure = tablet;
            isFirstRow = false;
          }

          final int rowIndex = tablet.getRowSize();

          recordParsedPointCounts(data);
          recordExpectedPointCounts(data);
          if (putValueToColumns(data, tablet, rowIndex)) {
            PipeTabletUtils.putTimestamp(tablet, rowIndex, data.currentTime());
          }
        }

        data.next();
        while (!data.hasCurrent() && chunkReader.hasNextSatisfiedPage()) {
          data = nextPageData();
        }

        if (tablet != null && tablet.getRowSize() == tablet.getMaxRowNumber()) {
          break;
        }
      }

      if (tablet == null) {
        tablet = new Tablet(currentDeviceString, currentMeasurements, 1);
      }

      // Switch chunk reader iff current chunk is all consumed
      if (!data.hasCurrent()) {
        try {
          prepareData();
        } catch (final Exception e) {
          deferredException = e;
        }
      }
      PipeTabletUtils.compactBitMaps(tablet);
      pendingTabletAfterMemoryPressure = null;
      return tablet;
    } catch (final PipeRuntimeOutOfMemoryCriticalException | LoadRuntimeOutOfMemoryException e) {
      pendingTabletAfterMemoryPressure = tabletMemoryReserved ? tablet : null;
      // Keep the parser state so the caller can yield its parser slot and retry from the same
      // unconsumed data after memory is available again.
      throw e;
    } catch (final Exception e) {
      close();
      throw new PipeException(DataNodePipeMessages.FAILED_TO_GET_NEXT_TABLET_INSERTION_EVENT, e);
    }
  }

  private void throwIfDeferredException() {
    if (Objects.isNull(deferredException)) {
      return;
    }

    final Exception exception = deferredException;
    deferredException = null;
    throw new PipeException(
        DataNodePipeMessages.EXCEPTION_FAILED_TO_PREPARE_NEXT_TABLET_INSERTION_EVENT_70A57827,
        exception);
  }

  private void retryChunkHeaderAfterMemoryPressureIfNecessary() {
    if (!shouldRetryChunkHeaderAfterMemoryPressure) {
      return;
    }
    try {
      prepareData();
      shouldRetryChunkHeaderAfterMemoryPressure = false;
    } catch (final PipeRuntimeOutOfMemoryCriticalException | LoadRuntimeOutOfMemoryException e) {
      throw e;
    } catch (final Exception e) {
      close();
      throw new PipeException(DataNodePipeMessages.FAILED_TO_GET_NEXT_TABLET_INSERTION_EVENT, e);
    }
  }

  private boolean isLastTabletWithoutDeferredException() {
    return Objects.isNull(deferredException) && Objects.isNull(chunkReader);
  }

  private void recordParseEndTimeIfNecessary() {
    if (parseStartTimeRecorded && !parseEndTimeRecorded) {
      recordParseEndTime();
    }
  }

  private void prepareData() throws IOException, IllegalPathException {
    do {
      do {
        moveToNextChunkReader();
      } while (Objects.nonNull(chunkReader) && !chunkReader.hasNextSatisfiedPage());

      if (Objects.isNull(chunkReader)) {
        // Let the caller release the last tablet's memory before closing the parser.
        break;
      }

      do {
        data = nextPageData();
      } while (!data.hasCurrent() && chunkReader.hasNextSatisfiedPage());
    } while (!data.hasCurrent());
  }

  private BatchData nextPageData() throws IOException {
    if (pendingPageDataAfterMemoryPressure != null) {
      resizePageDataMemoryIfNeeded(
          PipeMemoryWeightUtil.calculateBatchDataRamBytesUsed(pendingPageDataAfterMemoryPressure));
      final BatchData pendingPageData = pendingPageDataAfterMemoryPressure;
      pendingPageDataAfterMemoryPressure = null;
      return pendingPageData;
    }

    resizePageDataMemoryForCurrentPageIfNeeded();
    final BatchData nextData = chunkReader.nextPageData();
    try {
      resizePageDataMemoryIfNeeded(PipeMemoryWeightUtil.calculateBatchDataRamBytesUsed(nextData));
    } catch (final PipeRuntimeOutOfMemoryCriticalException | LoadRuntimeOutOfMemoryException e) {
      // The chunk reader has already advanced. Retain the decoded page until its memory can be
      // accounted for instead of advancing to the following page on retry.
      pendingPageDataAfterMemoryPressure = nextData;
      throw e;
    }
    return nextData;
  }

  private void resizePageDataMemoryForCurrentPageIfNeeded() {
    if (!(chunkReader instanceof EstimatedMemoryChunkReader)) {
      return;
    }

    final long estimatedMemoryUsageInBytes =
        ((EstimatedMemoryChunkReader) chunkReader).getCurrentPageEstimatedMemoryUsageInBytes();
    resizePageDataMemoryIfNeeded(estimatedMemoryUsageInBytes);
  }

  private void resizePageDataMemoryIfNeeded(final long estimatedMemoryUsageInBytes) {
    if (allocatedMemoryBlockForBatchData.getMemoryUsageInBytes() < estimatedMemoryUsageInBytes) {
      allocatedMemoryBlockForBatchData.forceResize(estimatedMemoryUsageInBytes);
    }
  }

  private boolean putValueToColumns(final BatchData data, final Tablet tablet, final int rowIndex) {
    boolean isNeedFillTime = false;
    if (data.getDataType() == TSDataType.VECTOR) {
      for (int i = 0; i < tablet.getSchemas().size(); ++i) {
        final TsPrimitiveType primitiveType = data.getVector()[i];
        final TSDataType dataType = tablet.getSchemas().get(i).getType();
        if (Objects.isNull(primitiveType)
            || ModsOperationUtil.isDelete(data.currentTime(), modsInfos.get(i))) {
          if (dataType.isBinary()) {
            ((Binary[]) tablet.getValues()[i])[rowIndex] = Binary.EMPTY_VALUE;
          }
          PipeTabletUtils.markNullValue(tablet, rowIndex, i);
          continue;
        }

        isNeedFillTime = true;
        TypeServices.Pipe.PIPE_TS_PRIMITIVE_TABLET_VALUE_WRITER_SERVICE
            .call(Type.fromTsDataType(dataType))
            .write(primitiveType, tablet.getValues()[i], rowIndex);
        PipeTabletUtils.unmarkNullValue(tablet, rowIndex, i);
      }
    } else {
      if (!modsInfos.isEmpty()
          && ModsOperationUtil.isDelete(data.currentTime(), modsInfos.get(0))) {
        return false;
      }

      isNeedFillTime = true;
      final TSDataType dataType = tablet.getSchemas().get(0).getType();
      TypeServices.Pipe.PIPE_BATCH_DATA_TABLET_VALUE_WRITER_SERVICE
          .call(Type.fromTsDataType(dataType))
          .write(data, tablet.getValues()[0], rowIndex);
      PipeTabletUtils.unmarkNullValue(tablet, rowIndex, 0);
    }
    return isNeedFillTime;
  }

  private void recordParsedPointCounts(final BatchData batchData) {
    if (!trackPointCounts) {
      return;
    }

    if (batchData.getDataType() == TSDataType.VECTOR) {
      final TsPrimitiveType[] values = batchData.getVector();
      for (int column = 0; column < values.length; column++) {
        if (values[column] != null) {
          addParsedPointCount(currentMeasurements.get(column).getMeasurementName(), 1);
        }
      }
      return;
    }

    addParsedPointCount(currentMeasurements.get(0).getMeasurementName(), 1);
  }

  private void recordExpectedPointCounts(final BatchData batchData) {
    if (!trackPointCounts || currentModifications.isEmpty()) {
      return;
    }

    if (batchData.getDataType() == TSDataType.VECTOR) {
      final TsPrimitiveType[] values = batchData.getVector();
      for (int column = 0; column < values.length; column++) {
        if (values[column] != null
            && !ModsOperationUtil.isDelete(batchData.currentTime(), modsInfos.get(column))) {
          addExpectedPointCount(currentMeasurements.get(column).getMeasurementName());
        }
      }
      return;
    }

    if (modsInfos.isEmpty()
        || !ModsOperationUtil.isDelete(batchData.currentTime(), modsInfos.get(0))) {
      addExpectedPointCount(currentMeasurements.get(0).getMeasurementName());
    }
  }

  private void addParsedPointCount(final String measurement, final long pointCount) {
    if (!trackPointCounts || pointCount == 0) {
      return;
    }
    parsedPointCountsByDevice
        .computeIfAbsent(currentDevice, key -> new HashMap<>())
        .merge(measurement, pointCount, Long::sum);
  }

  private void addExpectedPointCount(final String measurement) {
    expectedPointCountsByDevice
        .computeIfAbsent(currentDevice, key -> new HashMap<>())
        .merge(measurement, 1L, Long::sum);
  }

  private void moveToNextChunkReader()
      throws IOException, IllegalStateException, IllegalPathException {
    releaseChunkReader();
    ChunkHeader chunkHeader;
    currentMeasurements.clear();
    modsInfos.clear();

    if (lastMarker == MetaMarker.SEPARATOR) {
      if (!useNextPendingAlignedChunk(lastMarker)) {
        clearCachedAlignedChunkData();
        chunkReader = null;
      }
      return;
    }

    byte marker;
    while ((marker =
            lastMarker != Byte.MIN_VALUE
                ? lastMarker
                : Objects.nonNull(cachedAlignedValueChunk)
                    ? toValueChunkMarker(cachedAlignedValueChunk.chunk.getHeader())
                    : tsFileSequenceReader.readMarker())
        != MetaMarker.SEPARATOR) {
      lastMarker = Byte.MIN_VALUE;
      switch (marker) {
        case MetaMarker.CHUNK_HEADER:
        case MetaMarker.TIME_CHUNK_HEADER:
        case MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER:
        case MetaMarker.ONLY_ONE_PAGE_TIME_CHUNK_HEADER:
          {
            // Notice that the data in one chunk group is either aligned or non-aligned
            // There is no need to consider non-aligned chunks when there are value chunks
            currentIsMultiPage = marker == MetaMarker.CHUNK_HEADER;
            final long currentChunkHeaderOffset = tsFileSequenceReader.position() - 1;
            chunkHeader = tsFileSequenceReader.readChunkHeader(marker);

            if (filterChunk(currentChunkHeaderOffset, chunkHeader, false, marker)) {
              break;
            }

            try {
              if (chunkHeader.getDataSize()
                  > allocatedMemoryBlockForChunk.getMemoryUsageInBytes()) {
                allocatedMemoryBlockForChunk.forceResize(chunkHeader.getDataSize());
              }
            } catch (final PipeRuntimeOutOfMemoryCriticalException
                | LoadRuntimeOutOfMemoryException e) {
              // The marker has already been consumed. Rewind to the start of the header and retain
              // the marker so a retry does not interpret header bytes as a marker.
              tsFileSequenceReader.position(currentChunkHeaderOffset + 1);
              lastMarker = marker;
              chunkReader = null;
              shouldRetryChunkHeaderAfterMemoryPressure = true;
              throw e;
            }

            Chunk chunk =
                new Chunk(
                    chunkHeader,
                    tsFileSequenceReader.readChunk(-1, chunkHeader.getDataSize()),
                    tsFileSequenceReader.getEncryptParam());
            final List<Long> pageEstimatedMemoryUsageInBytesList =
                SinglePageWholeChunkReader
                    .calculatePageEstimatedMemoryUsageInBytesWithBatchDataList(chunk);

            chunkReader =
                currentIsMultiPage
                    ? new MemoryControlledChunkReader(
                        new ChunkReader(chunk, filter), pageEstimatedMemoryUsageInBytesList)
                    : new SinglePageWholeChunkReader(chunk);
            currentIsAligned = false;
            final String measurementID =
                tabletStringInternPool.intern(chunkHeader.getMeasurementID());
            currentMeasurements.add(
                new MeasurementSchema(
                    measurementID,
                    chunkHeader.getDataType(),
                    chunkHeader.getEncodingType(),
                    chunkHeader.getCompressionType()));
            modsInfos.addAll(
                ModsOperationUtil.initializeMeasurementMods(
                    currentDevice,
                    Collections.singletonList(measurementID),
                    currentModifications,
                    false));
            return;
          }
        case MetaMarker.VALUE_CHUNK_HEADER:
        case MetaMarker.ONLY_ONE_PAGE_VALUE_CHUNK_HEADER:
          {
            CachedAlignedValueChunk valueChunk = cachedAlignedValueChunk;
            if (Objects.isNull(valueChunk)) {
              final long currentChunkHeaderOffset = tsFileSequenceReader.position() - 1;
              chunkHeader = tsFileSequenceReader.readChunkHeader(marker);

              final String measurementID =
                  tabletStringInternPool.intern(chunkHeader.getMeasurementID());
              final int valueIndex =
                  measurementIndexMap.compute(
                      measurementID,
                      (measurement, index) -> Objects.nonNull(index) ? index + 1 : 0);

              if (filterChunk(currentChunkHeaderOffset, chunkHeader, true, marker)) {
                break;
              }

              // Do not record or end current value chunks when there are empty chunks.
              if (chunkHeader.getDataSize() == 0) {
                break;
              }
              final Chunk chunk =
                  new Chunk(
                      chunkHeader,
                      tsFileSequenceReader.readChunk(-1, chunkHeader.getDataSize()),
                      tsFileSequenceReader.getEncryptParam());
              valueChunk =
                  new CachedAlignedValueChunk(valueIndex, chunk, chunkHeader.getDataSize());
            } else {
              cachedAlignedValueChunk = null;
            }

            try {
              if (returnPendingAlignedChunkBeforeCaching(valueChunk)) {
                return;
              }
              cacheAlignedValueChunk(valueChunk);
            } catch (final PipeRuntimeOutOfMemoryCriticalException
                | LoadRuntimeOutOfMemoryException e) {
              // The value chunk has already been read from the file. Keep it as the next logical
              // input so a retry neither skips it nor reads it twice.
              cachedAlignedValueChunk = valueChunk;
              shouldRetryChunkHeaderAfterMemoryPressure = true;
              throw e;
            }
            break;
          }
        case MetaMarker.CHUNK_GROUP_HEADER:
          {
            // Return before "currentDevice" changes.
            if (useNextPendingAlignedChunk(marker)) {
              return;
            }
            clearCachedAlignedChunkData();
            final IDeviceID deviceID = tsFileSequenceReader.readChunkGroupHeader().getDeviceID();
            currentDevice = treePattern.mayOverlapWithDevice(deviceID) ? deviceID : null;
            currentDeviceString =
                Objects.nonNull(currentDevice)
                    ? tabletStringInternPool.intern(currentDevice.toString())
                    : null;
            break;
          }
        case MetaMarker.OPERATION_INDEX_RANGE:
          {
            tsFileSequenceReader.readPlanIndex();
            break;
          }
        default:
          MetaMarker.handleUnexpectedMarker(marker);
      }
    }

    lastMarker = marker;
    if (!useNextPendingAlignedChunk(marker)) {
      clearCachedAlignedChunkData();
      chunkReader = null;
    }
  }

  private long getPageDataMemoryLimitInBytes() {
    return PipeConfig.getInstance().getPipeMaxReaderChunkSize();
  }

  private long getChunkMemoryLimitInBytes() {
    return PipeConfig.getInstance().getPipeMaxReaderChunkSize();
  }

  private boolean filterChunk(
      final long currentChunkHeaderOffset,
      final ChunkHeader chunkHeader,
      final boolean isAlignedValueChunk,
      final byte marker)
      throws IOException, IllegalPathException {
    final long nextMarkerOffset = tsFileSequenceReader.position() + chunkHeader.getDataSize();

    if (Objects.isNull(currentDevice)) {
      tsFileSequenceReader.position(nextMarkerOffset);
      return true;
    }

    if (!isAlignedValueChunk) {
      if ((chunkHeader.getChunkType() & TsFileConstant.TIME_COLUMN_MASK)
          == TsFileConstant.TIME_COLUMN_MASK) {
        final Chunk timeChunk =
            new Chunk(
                chunkHeader,
                tsFileSequenceReader.readChunk(-1, chunkHeader.getDataSize()),
                tsFileSequenceReader.getEncryptParam());
        timeChunkList.add(timeChunk);
        final boolean isMultiPage = marker == MetaMarker.TIME_CHUNK_HEADER;
        isMultiPageList.add(isMultiPage);
        return true;
      }
    }

    if (!treePattern.matchesMeasurement(currentDevice, chunkHeader.getMeasurementID())) {
      tsFileSequenceReader.position(nextMarkerOffset);
      return true;
    }

    // Skip the chunk if it is fully deleted by mods
    if (!currentModifications.isEmpty()) {
      final Statistics statistics =
          isAlignedValueChunk
              ? findAlignedChunkStatistics(
                  tsFileSequenceReader.getIChunkMetadataList(
                      currentDevice, chunkHeader.getMeasurementID()),
                  currentChunkHeaderOffset)
              : findNonAlignedChunkStatistics(
                  tsFileSequenceReader.getIChunkMetadataList(
                      currentDevice, chunkHeader.getMeasurementID()),
                  currentChunkHeaderOffset);
      if (statistics != null
          && ModsOperationUtil.isAllDeletedByMods(
              currentDevice,
              chunkHeader.getMeasurementID(),
              statistics.getStartTime(),
              statistics.getEndTime(),
              currentModifications,
              false)) {
        addParsedPointCount(chunkHeader.getMeasurementID(), statistics.getCount());
        tsFileSequenceReader.position(nextMarkerOffset);
        return true;
      }
    }

    if (Objects.nonNull(entity)) {
      final TSStatus status =
          AuthorityChecker.getAccessControl()
              .checkSeriesPrivilege4Pipe(
                  entity,
                  Collections.singletonList(
                      new MeasurementPath(currentDevice, chunkHeader.getMeasurementID())),
                  PrivilegeType.READ_DATA);
      if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
        if (skipIfNoPrivileges) {
          tsFileSequenceReader.position(nextMarkerOffset);
          return true;
        }
        throw new AccessDeniedException(status.getMessage());
      }
    }
    return false;
  }

  private boolean useNextPendingAlignedChunk(final byte marker) throws IOException {
    try {
      while (!pendingAlignedChunkGroups.isEmpty()) {
        final PendingAlignedChunkGroup pendingAlignedChunkGroup = pendingAlignedChunkGroups.get(0);

        if (pendingAlignedChunkGroup.valueChunkList.isEmpty()) {
          pendingAlignedChunkGroups.remove(0);
          pendingAlignedChunkSize =
              Math.max(0, pendingAlignedChunkSize - pendingAlignedChunkGroup.chunkSize);
          continue;
        }

        final Chunk timeChunk = timeChunkList.get(pendingAlignedChunkGroup.timeChunkIndex);
        timeChunk.getData().rewind();
        for (final Chunk valueChunk : pendingAlignedChunkGroup.valueChunkList) {
          valueChunk.getData().rewind();
        }

        final boolean nextIsMultiPage =
            isMultiPageList.get(pendingAlignedChunkGroup.timeChunkIndex);
        if (!nextIsMultiPage) {
          resizePageDataMemoryIfNeeded(
              AlignedSinglePageWholeChunkReader.calculatePageEstimatedMemoryUsageInBytes(
                  timeChunk, pendingAlignedChunkGroup.valueChunkList));
        }
        final List<Long> pageEstimatedMemoryUsageInBytesList =
            nextIsMultiPage
                ? pendingAlignedChunkGroup.pageMemoryUsageEstimator
                    .getPageEstimatedMemoryUsageInBytesList()
                : Collections.emptyList();
        final long maxPageEstimatedMemoryUsageInBytes =
            pageEstimatedMemoryUsageInBytesList.isEmpty()
                ? 0
                : pageEstimatedMemoryUsageInBytesList.get(0);
        resizePageDataMemoryIfNeeded(maxPageEstimatedMemoryUsageInBytes);
        final IChunkReader nextChunkReader =
            createAlignedChunkReader(
                timeChunk,
                pendingAlignedChunkGroup.valueChunkList,
                nextIsMultiPage,
                pageEstimatedMemoryUsageInBytesList);

        // Publish the state transition only after all memory reservations and reader construction
        // succeed. Otherwise a retry would lose the already-read aligned chunk group.
        pendingAlignedChunkGroups.remove(0);
        for (Chunk valueChunk : pendingAlignedChunkGroup.valueChunkList) {
          if (valueChunk != null) {
            valueChunk.close();
          }
        }
        pendingAlignedChunkSize =
            Math.max(0, pendingAlignedChunkSize - pendingAlignedChunkGroup.chunkSize);
        currentMeasurements.clear();
        currentMeasurements.addAll(pendingAlignedChunkGroup.measurements);
        modsInfos.clear();
        modsInfos.addAll(pendingAlignedChunkGroup.modsInfos);
        currentIsMultiPage = nextIsMultiPage;
        chunkReader = nextChunkReader;
        currentIsAligned = true;
        if (marker != Byte.MIN_VALUE) {
          lastMarker = marker;
        }
        return true;
      }
    } catch (final PipeRuntimeOutOfMemoryCriticalException | LoadRuntimeOutOfMemoryException e) {
      shouldRetryChunkHeaderAfterMemoryPressure = true;
      throw e;
    }
    return false;
  }

  IChunkReader createAlignedChunkReader(
      Chunk timeChunk,
      List<Chunk> valueChunks,
      boolean multiPage,
      List<Long> pageEstimatedMemoryUsageInBytesList)
      throws IOException {
    // Pending chunks must survive a failed constructor so the same group can be retried.
    Chunk retainedTimeChunk = null;
    List<Chunk> retainedValueChunks = new ArrayList<>(valueChunks.size());
    try {
      retainedTimeChunk = retainChunk(timeChunk);
      for (Chunk valueChunk : valueChunks) {
        retainedValueChunks.add(valueChunk == null ? null : retainChunk(valueChunk));
      }
      return multiPage
          ? new MemoryControlledChunkReader(
              new AlignedChunkReader(retainedTimeChunk, retainedValueChunks, filter),
              pageEstimatedMemoryUsageInBytesList)
          : new AlignedSinglePageWholeChunkReader(retainedTimeChunk, retainedValueChunks, null);
    } catch (IOException | RuntimeException | Error failure) {
      // Chunk.close() is idempotent, including when constructor cleanup has already run.
      if (retainedTimeChunk != null) {
        retainedTimeChunk.close();
      }
      for (Chunk valueChunk : retainedValueChunks) {
        if (valueChunk != null) {
          valueChunk.close();
        }
      }
      throw failure;
    }
  }

  private boolean shouldReturnPendingAlignedChunkBeforeCaching(
      final CachedAlignedValueChunk valueChunk) throws IOException {
    validateAlignedValueChunkTimeIndex(valueChunk.timeChunkIndex);

    final PendingAlignedChunkGroup pendingAlignedChunkGroup =
        findPendingAlignedChunkGroup(valueChunk.timeChunkIndex);
    final boolean isFirstValueChunkInGroup =
        Objects.isNull(pendingAlignedChunkGroup)
            || pendingAlignedChunkGroup.valueChunkList.isEmpty();
    final long timeChunkSize =
        Objects.isNull(pendingAlignedChunkGroup)
            ? PipeMemoryWeightUtil.calculateChunkRamBytesUsed(
                timeChunkList.get(valueChunk.timeChunkIndex))
            : 0;
    final long chunkSizeAfterCaching =
        pendingAlignedChunkSize + timeChunkSize + valueChunk.valueChunkSize;

    if (isFirstValueChunkInGroup) {
      final long firstValueChunkGroupSize =
          timeChunkSize
              + (Objects.isNull(pendingAlignedChunkGroup) ? 0 : pendingAlignedChunkGroup.chunkSize)
              + valueChunk.valueChunkSize;
      if (firstValueChunkGroupSize > getChunkMemoryLimitInBytes()) {
        return !pendingAlignedChunkGroups.isEmpty();
      }
    }

    if (!pendingAlignedChunkGroups.isEmpty()
        && chunkSizeAfterCaching > getChunkMemoryLimitInBytes()) {
      return true;
    }

    final long pageMemorySizeAfterCaching =
        calculateMaxAlignedPageMemorySizeWithBatchData(
            valueChunk.timeChunkIndex, pendingAlignedChunkGroup, valueChunk);
    return pageMemorySizeAfterCaching > getPageDataMemoryLimitInBytes()
        && (!isFirstValueChunkInGroup || !pendingAlignedChunkGroups.isEmpty());
  }

  private boolean returnPendingAlignedChunkBeforeCaching(final CachedAlignedValueChunk valueChunk)
      throws IOException {
    if (!shouldReturnPendingAlignedChunkBeforeCaching(valueChunk)) {
      return false;
    }

    cachedAlignedValueChunk = valueChunk;
    if (useNextPendingAlignedChunk(Byte.MIN_VALUE)) {
      return true;
    }
    cachedAlignedValueChunk = null;
    return false;
  }

  private void cacheAlignedValueChunk(final CachedAlignedValueChunk valueChunk) throws IOException {
    validateAlignedValueChunkTimeIndex(valueChunk.timeChunkIndex);

    final PendingAlignedChunkGroup pendingAlignedChunkGroup =
        getOrCreatePendingAlignedChunkGroup(valueChunk.timeChunkIndex);
    resizeChunkMemoryBlockIfFirstValueChunkExceedsLimit(pendingAlignedChunkGroup, valueChunk);
    resizePageDataMemoryBlockIfFirstValueChunkExceedsLimit(pendingAlignedChunkGroup, valueChunk);

    pendingAlignedChunkGroup.pageMemoryUsageEstimator.addValueChunk(valueChunk.chunk);
    pendingAlignedChunkGroup.valueChunkList.add(valueChunk.chunk);
    pendingAlignedChunkGroup.chunkSize += valueChunk.valueChunkSize;
    pendingAlignedChunkSize += valueChunk.valueChunkSize;

    final ChunkHeader chunkHeader = valueChunk.chunk.getHeader();
    final String measurementID = tabletStringInternPool.intern(chunkHeader.getMeasurementID());
    pendingAlignedChunkGroup.measurements.add(
        new MeasurementSchema(
            measurementID,
            chunkHeader.getDataType(),
            chunkHeader.getEncodingType(),
            chunkHeader.getCompressionType()));
    pendingAlignedChunkGroup.modsInfos.addAll(
        ModsOperationUtil.initializeMeasurementMods(
            currentDevice, Collections.singletonList(measurementID), currentModifications, false));
  }

  private PendingAlignedChunkGroup getOrCreatePendingAlignedChunkGroup(final int timeChunkIndex)
      throws IOException {
    final PendingAlignedChunkGroup pendingAlignedChunkGroup =
        findPendingAlignedChunkGroup(timeChunkIndex);
    if (Objects.nonNull(pendingAlignedChunkGroup)) {
      return pendingAlignedChunkGroup;
    }

    final PendingAlignedChunkGroup newPendingAlignedChunkGroup =
        new PendingAlignedChunkGroup(
            timeChunkIndex,
            PipeMemoryWeightUtil.calculateChunkRamBytesUsed(timeChunkList.get(timeChunkIndex)),
            timeChunkList.get(timeChunkIndex));
    pendingAlignedChunkSize += newPendingAlignedChunkGroup.chunkSize;

    for (int i = 0; i < pendingAlignedChunkGroups.size(); ++i) {
      if (pendingAlignedChunkGroups.get(i).timeChunkIndex > timeChunkIndex) {
        pendingAlignedChunkGroups.add(i, newPendingAlignedChunkGroup);
        return newPendingAlignedChunkGroup;
      }
    }
    pendingAlignedChunkGroups.add(newPendingAlignedChunkGroup);
    return newPendingAlignedChunkGroup;
  }

  private PendingAlignedChunkGroup findPendingAlignedChunkGroup(final int timeChunkIndex) {
    for (final PendingAlignedChunkGroup pendingAlignedChunkGroup : pendingAlignedChunkGroups) {
      if (pendingAlignedChunkGroup.timeChunkIndex == timeChunkIndex) {
        return pendingAlignedChunkGroup;
      }
    }
    return null;
  }

  private void validateAlignedValueChunkTimeIndex(final int timeChunkIndex) throws IOException {
    if (timeChunkIndex < 0 || timeChunkIndex >= timeChunkList.size()) {
      throw new IOException(
          String.format(
              DataNodePipeMessages
                  .EXCEPTION_INVALID_ALIGNED_VALUE_CHUNK_INDEX_ARG_WHILE_THERE_ARE_ARG_TIME_CHUNKS_A7AE6C57,
              timeChunkIndex,
              timeChunkList.size()));
    }
  }

  private void clearCachedAlignedChunkData() {
    for (PendingAlignedChunkGroup group : pendingAlignedChunkGroups) {
      group.valueChunkList.forEach(
          chunk -> {
            if (chunk != null) {
              chunk.close();
            }
          });
    }
    if (cachedAlignedValueChunk != null) {
      cachedAlignedValueChunk.chunk.close();
    }
    timeChunkList.forEach(Chunk::close);
    pendingAlignedChunkGroups.clear();
    pendingAlignedChunkSize = 0;
    cachedAlignedValueChunk = null;
    timeChunkList.clear();
    isMultiPageList.clear();
    measurementIndexMap.clear();
  }

  private void resizeChunkMemoryBlockIfFirstValueChunkExceedsLimit(
      final PendingAlignedChunkGroup pendingAlignedChunkGroup,
      final CachedAlignedValueChunk valueChunk) {
    if (!pendingAlignedChunkGroup.valueChunkList.isEmpty()) {
      return;
    }

    final long chunkSize = pendingAlignedChunkGroup.chunkSize + valueChunk.valueChunkSize;
    if (chunkSize > allocatedMemoryBlockForChunk.getMemoryUsageInBytes()) {
      allocatedMemoryBlockForChunk.forceResize(chunkSize);
    }
  }

  private void resizePageDataMemoryBlockIfFirstValueChunkExceedsLimit(
      final PendingAlignedChunkGroup pendingAlignedChunkGroup,
      final CachedAlignedValueChunk valueChunk)
      throws IOException {
    if (!pendingAlignedChunkGroup.valueChunkList.isEmpty()) {
      return;
    }

    final long pageMemorySize =
        calculateMaxAlignedPageMemorySizeWithBatchData(
            pendingAlignedChunkGroup.timeChunkIndex, pendingAlignedChunkGroup, valueChunk);
    if (pageMemorySize > getPageDataMemoryLimitInBytes()) {
      allocatedMemoryBlockForBatchData.forceResize(pageMemorySize);
    }
  }

  private long calculateMaxAlignedPageMemorySizeWithBatchData(
      final int timeChunkIndex,
      final PendingAlignedChunkGroup pendingAlignedChunkGroup,
      final CachedAlignedValueChunk valueChunk)
      throws IOException {
    final Chunk timeChunk = timeChunkList.get(timeChunkIndex);
    final AlignedSinglePageWholeChunkReader.PageMemoryUsageEstimator estimator =
        Objects.isNull(pendingAlignedChunkGroup)
            ? new AlignedSinglePageWholeChunkReader.PageMemoryUsageEstimator(timeChunk)
            : pendingAlignedChunkGroup.pageMemoryUsageEstimator;
    return estimator.calculateMaxPageEstimatedMemoryUsageInBytesWithValueChunk(valueChunk.chunk);
  }

  private boolean isSinglePageValueChunk(final ChunkHeader chunkHeader) {
    return (chunkHeader.getChunkType() & 0x3F) == MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER;
  }

  private byte toValueChunkMarker(final ChunkHeader chunkHeader) {
    return isSinglePageValueChunk(chunkHeader)
        ? MetaMarker.ONLY_ONE_PAGE_VALUE_CHUNK_HEADER
        : MetaMarker.VALUE_CHUNK_HEADER;
  }

  @Override
  public void close() {
    try {
      releaseChunkReader();
    } catch (IOException e) {
      LOGGER.warn(DataNodeQueryMessages.LOG_FAILED_TO_RELEASE_QUERY_CHUNK_RESOURCES_91573FE5, e);
    }
    clearCachedAlignedChunkData();
    super.close();
    pendingPageDataAfterMemoryPressure = null;
    pendingTabletAfterMemoryPressure = null;
    cachedAlignedValueChunk = null;
    pendingAlignedChunkGroups.clear();
    pendingAlignedChunkSize = 0;

    if (allocatedMemoryBlockForBatchData != null) {
      allocatedMemoryBlockForBatchData.close();
    }

    if (allocatedMemoryBlockForChunk != null) {
      allocatedMemoryBlockForChunk.close();
    }

    if (allocatedMemoryBlockForTsFileInput != null) {
      allocatedMemoryBlockForTsFileInput.close();
    }
  }

  private void releaseChunkReader() throws IOException {
    IChunkReader current = chunkReader;
    chunkReader = null;
    if (current != null) {
      current.close();
    }
  }

  private static Chunk retainChunk(Chunk chunk) {
    return new Chunk(
        chunk.getHeader(),
        chunk.getData().duplicate(),
        chunk.getDeleteIntervalList(),
        chunk.getChunkStatistic(),
        chunk.getEncryptParam());
  }

  private Statistics findAlignedChunkStatistics(
      List<IChunkMetadata> metadataList, long currentChunkHeaderOffset) {
    for (IChunkMetadata metadata : metadataList) {
      if (!(metadata instanceof AlignedChunkMetadata)) {
        continue;
      }
      List<IChunkMetadata> list = ((AlignedChunkMetadata) metadata).getValueChunkMetadataList();
      for (IChunkMetadata m : list) {
        if (m.getOffsetOfChunkHeader() == currentChunkHeaderOffset) {
          return m.getStatistics();
        }
      }
      break;
    }
    return null;
  }

  private Statistics findNonAlignedChunkStatistics(
      List<IChunkMetadata> metadataList, long currentChunkHeaderOffset) {
    for (IChunkMetadata metadata : metadataList) {
      if (metadata.getOffsetOfChunkHeader() == currentChunkHeaderOffset) {
        // found the corresponding chunk metadata
        return metadata.getStatistics();
      }
    }
    return null;
  }

  private static class PendingAlignedChunkGroup {

    private final int timeChunkIndex;
    private final AlignedSinglePageWholeChunkReader.PageMemoryUsageEstimator
        pageMemoryUsageEstimator;
    private final List<Chunk> valueChunkList = new ArrayList<>();
    private final List<IMeasurementSchema> measurements = new ArrayList<>();
    private final List<ModsOperationUtil.ModsInfo> modsInfos = new ArrayList<>();
    private long chunkSize;

    private PendingAlignedChunkGroup(
        final int timeChunkIndex, final long timeChunkSize, final Chunk timeChunk)
        throws IOException {
      this.timeChunkIndex = timeChunkIndex;
      this.chunkSize = timeChunkSize;
      this.pageMemoryUsageEstimator =
          new AlignedSinglePageWholeChunkReader.PageMemoryUsageEstimator(timeChunk);
    }
  }

  private static class CachedAlignedValueChunk {

    private final int timeChunkIndex;
    private final Chunk chunk;
    private final long valueChunkSize;

    private CachedAlignedValueChunk(
        final int timeChunkIndex, final Chunk chunk, final long valueChunkSize) {
      this.timeChunkIndex = timeChunkIndex;
      this.chunk = chunk;
      this.valueChunkSize = valueChunkSize;
    }
  }
}
