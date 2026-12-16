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
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileParserType;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.CountingTsFileInput;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.ModsOperationUtil;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.ChunkDirectTabletReader;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.SeriesChunkDirectTabletReader;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.TabletPageReader;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.storageengine.load.TsFileStructureCorruptionUtils;
import org.apache.iotdb.db.storageengine.load.converter.LoadTsFileDataTypeConverter;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.AlignedChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.reader.BufferedTsFileInput;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;

public class TsFileInsertionEventScanParser extends TsFileInsertionEventParser {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(TsFileInsertionEventScanParser.class);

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
      TreePattern pattern,
      long startTime,
      long endTime,
      boolean trackPointCounts,
      long startOffset,
      long endOffset,
      Map<IDeviceID, Set<String>> allowedMeasurements) {
    public ScanOptions(
        final TreePattern pattern,
        final long startTime,
        final long endTime,
        final boolean trackPointCounts) {
      this(pattern, startTime, endTime, trackPointCounts, -1L, Long.MAX_VALUE, null);
    }

    public ScanOptions(
        final TreePattern pattern,
        final long startTime,
        final long endTime,
        final boolean trackPointCounts,
        final long startOffset,
        final long endOffset) {
      this(pattern, startTime, endTime, trackPointCounts, startOffset, endOffset, null);
    }
  }

  private final long startTime;
  private final long endTime;
  private final File tsFile;
  private final long scanStartOffset;
  private final long scanEndOffset;
  private final Map<IDeviceID, Set<String>> allowedMeasurements;
  private final boolean trackPointCounts;
  private final Map<IDeviceID, Map<String, Long>> parsedPointCountsByDevice = new HashMap<>();
  private final Map<IDeviceID, Map<String, Long>> expectedPointCountsByDevice = new HashMap<>();

  private TabletPageReader reader;
  private boolean pageMemoryReserved;
  private Tablet pendingTabletAfterMemoryPressure;
  private boolean pendingTabletIsAligned;
  private TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForBatchData;
  private TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForChunk;
  private TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForTsFileInput;

  // Opened lazily only for mod-hit series so the forward scan buffer is never disturbed by
  // chunk-metadata seeks to the file tail.
  private TsFileSequenceReader metadataReader;
  private final Map<String, Map<Long, Statistics<?>>> deviceModStatsCache = new HashMap<>();

  private final int fileInputBufferSize;
  private IDeviceID currentDevice;
  private String currentDeviceString;
  private boolean currentIsAligned;
  private final List<IMeasurementSchema> currentMeasurements = new ArrayList<>();
  private final TabletStringInternPool tabletStringInternPool = new TabletStringInternPool();
  private Exception deferredException;
  private final List<ModsOperationUtil.ModsInfo> modsInfos = new ArrayList<>();
  // Time chunks of the active aligned chunk group. They are kept until the group ends because
  // compaction may write the value chunks of a time chunk in later measurement batches.
  private final List<Chunk> timeChunkList = new ArrayList<>();
  private final Set<Integer> prunedTimeChunkIndexes = new HashSet<>();
  private long cachedTimeChunkBytes;

  private final Map<String, Integer> measurementIndexMap = new HashMap<>();
  private final List<PendingAlignedChunkGroup> pendingAlignedChunkGroups = new ArrayList<>();
  private long pendingAlignedChunkSize;
  private long pendingAlignedValueChunkBytes;
  private CachedAlignedValueChunk cachedAlignedValueChunk;

  private int currentSubsetTablets;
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
            new ScanOptions(pattern, startTime, endTime, false, -1L, Long.MAX_VALUE),
            pipeTaskMeta,
            entity,
            new ParserOptions(skipIfNoPrivileges, sourceEvent, isWithMod, memoryManager)));
  }

  public TsFileInsertionEventScanParser(
      final String pipeName,
      final long creationTime,
      final File tsFile,
      final TreePattern pattern,
      final long startTime,
      final long endTime,
      final long startOffset,
      final long endOffset,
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
            new ScanOptions(pattern, startTime, endTime, false, startOffset, endOffset),
            pipeTaskMeta,
            entity,
            new ParserOptions(skipIfNoPrivileges, sourceEvent, isWithMod, memoryManager)));
  }

  public TsFileInsertionEventScanParser(
      final String pipeName,
      final long creationTime,
      final File tsFile,
      final TreePattern pattern,
      final long startTime,
      final long endTime,
      final long startOffset,
      final long endOffset,
      final PipeTaskMeta pipeTaskMeta,
      final IAuditEntity entity,
      final boolean skipIfNoPrivileges,
      final PipeInsertionEvent sourceEvent,
      final boolean isWithMod,
      final TsFileInsertionEventParserMemoryManager memoryManager,
      final Map<IDeviceID, Set<String>> allowedMeasurements)
      throws IOException, IllegalPathException {
    this(
        new ParserContext(
            pipeName,
            creationTime,
            tsFile,
            new ScanOptions(
                pattern, startTime, endTime, false, startOffset, endOffset, allowedMeasurements),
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
    this.tsFile = parserContext.tsFile();
    this.trackPointCounts = scanOptions.trackPointCounts();
    this.startTime = scanOptions.startTime();
    this.endTime = scanOptions.endTime();
    this.scanStartOffset = scanOptions.startOffset();
    this.scanEndOffset = scanOptions.endOffset();
    this.allowedMeasurements = scanOptions.allowedMeasurements();
    this.fileInputBufferSize =
        resolveFileInputBufferSize(PipeConfig.getInstance().getPipeParserInputBufferSize());
    try {
      this.allocatedMemoryBlockForBatchData =
          allocateTabletMemory(
              TsFileInsertionEventScanParser.class.getSimpleName() + "#batchData", 0);
      this.allocatedMemoryBlockForChunk =
          allocateWithPreAllocationFallback(
              TsFileInsertionEventScanParser.class.getSimpleName() + "#chunk",
              tsFileParserPreAllocatedMemorySizeInBytes);
      currentModifications =
          parserOptions.isWithMod()
              ? ModsOperationUtil.loadModificationsFromTsFile(parserContext.tsFile())
              : PatternTreeMapFactory.getModsPatternTreeMap();
      allocatedMemoryBlockForModifications =
          allocateTabletMemory(
              TsFileInsertionEventScanParser.class.getSimpleName() + "#modifications",
              currentModifications.ramBytesUsed());

      tsFileSequenceReader = createTsFileSequenceReader(parserContext.tsFile(), false);
      final long dataStart = tsFileSequenceReader.getDataStartOffset();
      final long fileSize = parserContext.tsFile().length();
      if (scanStartOffset >= 0 && scanStartOffset < dataStart
          || scanStartOffset > fileSize
          || scanEndOffset != Long.MAX_VALUE
              && (scanEndOffset < dataStart
                  || scanEndOffset > fileSize
                  || scanStartOffset >= 0 && scanEndOffset <= scanStartOffset)) {
        throw new IllegalArgumentException(
            String.format(
                DataNodePipeMessages
                    .EXCEPTION_INVALID_TSFILE_SCAN_OFFSET_RANGE_START_ARG_END_ARG_DATA_START_ARG_FILE_SIZE_ARG_9A053996,
                scanStartOffset,
                scanEndOffset,
                dataStart,
                fileSize));
      }
      tsFileSequenceReader.position(
          scanStartOffset >= 0 ? scanStartOffset : tsFileSequenceReader.getDataStartOffset());

      prepareNextChunkReader();
      if (Objects.isNull(reader)) {
        close();
      }
    } catch (final Exception e) {
      final long offset = getCurrentOffset();
      if (!LoadTsFileDataTypeConverter.isMemoryPressureException(e)) {
        recordParseFailure(e);
      }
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
        new ScanOptions(pattern, startTime, endTime, false, -1L, Long.MAX_VALUE));
  }

  private TsFileSequenceReader createTsFileSequenceReader(
      final File tsFile, final boolean hasModifications) throws IOException {
    allocatedMemoryBlockForTsFileInput =
        allocateTabletMemory(
            TsFileInsertionEventScanParser.class.getSimpleName() + "#tsFileInput",
            fileInputBufferSize);
    tsFileInput =
        new CountingTsFileInput(new BufferedTsFileInput(tsFile.toPath(), fileInputBufferSize));
    return new TsFileSequenceReader(tsFileInput, hasModifications, hasModifications, null);
  }

  @Override
  protected TsFileParserType getParserType() {
    return TsFileParserType.SCAN;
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
                  final boolean hasNext = Objects.nonNull(reader);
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
                  final boolean isAligned =
                      pendingTabletAfterMemoryPressure != null
                          ? pendingTabletIsAligned
                          : currentIsAligned;
                  pendingTabletIsAligned = isAligned;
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
            final boolean hasNext = Objects.nonNull(reader);
            if (hasNext && !parseStartTimeRecorded) {
              recordParseStartTime();
            } else if (!hasNext && parseStartTimeRecorded && !parseEndTimeRecorded) {
              recordParseEndTime();
            }
            return hasNext;
          }

          @Override
          public Pair<Tablet, Boolean> next() {
            if (!hasNext()) {
              close();
              throw new NoSuchElementException();
            }

            if (pendingTabletAfterMemoryPressure == null) {
              releaseTabletMemoryBlock();
            }
            // currentIsAligned is initialized when TsFileInsertionEventScanParser is constructed.
            // When the getNextTablet function is called, currentIsAligned may be updated, causing
            // the currentIsAligned information to be inconsistent with the current Tablet
            // information.
            final boolean isAligned =
                pendingTabletAfterMemoryPressure != null
                    ? pendingTabletIsAligned
                    : currentIsAligned;
            pendingTabletIsAligned = isAligned;
            final Tablet tablet = getNextTablet();
            try {
              return new Pair<>(tablet, isAligned);
            } finally {
              releaseTabletMemoryBlock();
              if (isLastTabletWithoutDeferredException()) {
                recordParseEndTimeIfNecessary();
                close();
              }
            }
          }
        };
  }

  @Override
  protected TsFileInsertionEventParserMemoryBlock getChunkMemoryBlock() {
    return allocatedMemoryBlockForChunk;
  }

  @Override
  protected TsFileInsertionEventParserMemoryBlock getPageMemoryBlock() {
    return allocatedMemoryBlockForBatchData;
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
    Tablet tablet = pendingTabletAfterMemoryPressure;
    pendingTabletAfterMemoryPressure = null;
    boolean tabletMemoryReserved = tablet != null;
    try {
      if (Objects.isNull(reader)) {
        return new Tablet(currentDeviceString, currentMeasurements, 1);
      }

      boolean isFirstRow = tablet == null;
      while (true) {
        // OOM retry: the page is loaded but not reserved yet.
        if (reader.hasCurrentRow() && !pageMemoryReserved) {
          resizePageDataMemoryIfNeeded(reader.currentPageRamBytes());
          pageMemoryReserved = true;
        }
        // OOM retry: load the page whose reservation failed before ending the chunk.
        if (!reader.hasCurrentRow() && !loadNextPageWithMemory(reader)) {
          // The chunk is exhausted. Its measurements cannot continue in the same tablet.
          break;
        }
        if (isFirstRow) {
          final Pair<Integer, Integer> rowCountAndMemorySize =
              PipeMemoryWeightUtil.calculateTabletRowCountAndMemory(
                  currentDataTypes(),
                  0,
                  reader.binaryValueBytes(),
                  reader.pageRowCount(),
                  reader.remainingRows());
          if (allocatedMemoryBlockForTablet.getMemoryUsageInBytes()
              < rowCountAndMemorySize.getRight()) {
            allocatedMemoryBlockForTablet.forceResize(rowCountAndMemorySize.getRight());
          }
          tablet =
              new Tablet(currentDeviceString, currentMeasurements, rowCountAndMemorySize.getLeft());
          tabletMemoryReserved = true;
          pendingTabletAfterMemoryPressure = tablet;
          isFirstRow = false;
        }

        recordPagePointCounts();
        reader.fillTablet(
            tablet,
            Math.min(reader.remainingRows(), tablet.getMaxRowNumber() - tablet.getRowSize()));
        if (tablet.getRowSize() >= tablet.getMaxRowNumber()) {
          break;
        }
      }

      if (tablet == null) {
        tablet = new Tablet(currentDeviceString, currentMeasurements, 1);
      } else if (tablet.getRowSize() > 0) {
        ++currentSubsetTablets;
        parseMaxSubsetTablets = Math.max(parseMaxSubsetTablets, currentSubsetTablets);
      }

      // Advance to the next surviving row so hasNext/isLast stay exact and no empty tablet is
      // emitted.
      if (!reader.hasCurrentRow()) {
        try {
          advanceToNextAvailableRow();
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
      recordParseFailure(e);
      close();
      throw new PipeException(DataNodePipeMessages.FAILED_TO_GET_NEXT_TABLET_INSERTION_EVENT, e);
    }
  }

  private void advanceToNextAvailableRow() throws IOException, IllegalPathException {
    if (reader != null && reader.hasCurrentRow()) {
      return;
    }
    if (reader != null && loadNextPageWithMemory(reader)) {
      return;
    }
    prepareNextChunkReader();
  }

  /** The data types of the measurements of the chunk that is being parsed. */
  private List<TSDataType> currentDataTypes() {
    final List<TSDataType> dataTypes = new ArrayList<>(currentMeasurements.size());
    for (final IMeasurementSchema schema : currentMeasurements) {
      dataTypes.add(schema.getType());
    }
    return dataTypes;
  }

  private void throwIfDeferredException() {
    if (Objects.isNull(deferredException)) {
      return;
    }

    final Exception exception = deferredException;
    deferredException = null;
    if (!LoadTsFileDataTypeConverter.isMemoryPressureException(exception)) {
      recordParseFailure(exception);
      close();
    }
    throw new PipeException(
        DataNodePipeMessages.EXCEPTION_FAILED_TO_PREPARE_NEXT_TABLET_INSERTION_EVENT_70A57827,
        exception);
  }

  private void retryChunkHeaderAfterMemoryPressureIfNecessary() {
    if (!shouldRetryChunkHeaderAfterMemoryPressure
        && (Objects.isNull(reader) || pageMemoryReserved)) {
      return;
    }
    try {
      prepareNextChunkReader();
    } catch (final PipeRuntimeOutOfMemoryCriticalException | LoadRuntimeOutOfMemoryException e) {
      throw e;
    } catch (final Exception e) {
      recordParseFailure(e);
      close();
      throw new PipeException(DataNodePipeMessages.FAILED_TO_GET_NEXT_TABLET_INSERTION_EVENT, e);
    }
  }

  private boolean isLastTabletWithoutDeferredException() {
    return Objects.isNull(deferredException) && Objects.isNull(reader);
  }

  private void recordParseEndTimeIfNecessary() {
    if (parseStartTimeRecorded && !parseEndTimeRecorded) {
      recordParseEndTime();
    }
  }

  /** Advances to the next chunk with a page in the time range. */
  private void prepareNextChunkReader() throws IOException, IllegalPathException {
    while (true) {
      recordPagePointCounts();
      if (Objects.isNull(reader)) {
        moveToNextChunkReader();
        // The reader owns the chunk now; a page-load OOM must not re-enter moveToNextChunkReader.
        shouldRetryChunkHeaderAfterMemoryPressure = false;
      }
      if (Objects.isNull(reader)) {
        // Let the caller release the last tablet's memory before closing the parser.
        return;
      }
      if (reader.hasCurrentRow()) {
        if (!pageMemoryReserved) {
          resizePageDataMemoryIfNeeded(reader.currentPageRamBytes());
          pageMemoryReserved = true;
        }
        return;
      }
      if (loadNextPageWithMemory(reader)) {
        return;
      }
      // The chunk has no page in the range: move on to the next one.
      recordPagePointCounts();
      releaseReader();
    }
  }

  /**
   * Loads the next page and reserves its memory. On OOM the page stays loaded and {@code
   * pageMemoryReserved} stays false so the retry can reserve it.
   *
   * @return whether a page with a row in the range was loaded
   */
  private boolean loadNextPageWithMemory(final TabletPageReader pageReader) throws IOException {
    while (pageReader.hasNextPage()) {
      pageMemoryReserved = false;
      if (pageReader.loadNextPage(this::resizePageDataMemoryIfNeeded)) {
        ++parsePageCount;
        // Single-page chunks may lack statistics; reconcile the decoded time array.
        resizePageDataMemoryIfNeeded(pageReader.currentPageRamBytes());
        pageMemoryReserved = true;
        return true;
      }
    }
    return false;
  }

  private void resizePageDataMemoryIfNeeded(final long estimatedMemoryUsageInBytes) {
    if (allocatedMemoryBlockForBatchData != null
        && allocatedMemoryBlockForBatchData.getMemoryUsageInBytes()
            != estimatedMemoryUsageInBytes) {
      allocatedMemoryBlockForBatchData.forceResize(estimatedMemoryUsageInBytes);
    }
  }

  /** Reports the pending point counts once, so a page split across tablets is counted once. */
  private void recordPagePointCounts() {
    if (!trackPointCounts || Objects.isNull(reader) || !reader.hasPendingPointCounts()) {
      return;
    }
    final long[] parsedCounts = reader.parsedCounts();
    final long[] expectedCounts = reader.expectedCounts();
    for (int i = 0; i < currentMeasurements.size(); ++i) {
      addParsedPointCount(currentMeasurements.get(i).getMeasurementName(), parsedCounts[i]);
      if (!currentModifications.isEmpty()) {
        addExpectedPointCount(currentMeasurements.get(i).getMeasurementName(), expectedCounts[i]);
      }
    }
    reader.resetPendingPointCounts();
  }

  private void addParsedPointCount(final String measurement, final long pointCount) {
    if (!trackPointCounts || pointCount == 0) {
      return;
    }
    parsedPointCountsByDevice
        .computeIfAbsent(currentDevice, key -> new HashMap<>())
        .merge(measurement, pointCount, Long::sum);
  }

  private void addExpectedPointCount(final String measurement, final long pointCount) {
    if (!trackPointCounts || pointCount == 0) {
      return;
    }
    expectedPointCountsByDevice
        .computeIfAbsent(currentDevice, key -> new HashMap<>())
        .merge(measurement, pointCount, Long::sum);
  }

  private void moveToNextChunkReader()
      throws IOException, IllegalStateException, IllegalPathException {
    releaseReader();
    ChunkHeader chunkHeader;
    currentMeasurements.clear();
    modsInfos.clear();

    byte marker;
    while ((marker = nextScanMarker()) != MetaMarker.SEPARATOR) {
      lastMarker = Byte.MIN_VALUE;
      switch (marker) {
        case MetaMarker.CHUNK_HEADER:
        case MetaMarker.TIME_CHUNK_HEADER:
        case MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER:
        case MetaMarker.ONLY_ONE_PAGE_TIME_CHUNK_HEADER:
          {
            // Notice that the data in one chunk group is either aligned or non-aligned
            // There is no need to consider non-aligned chunks when there are value chunks
            final long currentChunkHeaderOffset = tsFileSequenceReader.position() - 1;
            chunkHeader = tsFileSequenceReader.readChunkHeader(marker);

            try {
              if (filterChunk(currentChunkHeaderOffset, chunkHeader, false, marker)) {
                break;
              }
              if (chunkHeader.getDataSize()
                  > allocatedMemoryBlockForChunk.getMemoryUsageInBytes()) {
                allocatedMemoryBlockForChunk.forceResize(chunkHeader.getDataSize());
              }
            } catch (final PipeRuntimeOutOfMemoryCriticalException
                | LoadRuntimeOutOfMemoryException e) {
              // Rewind and keep the marker so a retry parses the same header.
              tsFileSequenceReader.position(currentChunkHeaderOffset + 1);
              lastMarker = marker;
              reader = null;
              shouldRetryChunkHeaderAfterMemoryPressure = true;
              throw e;
            }

            Chunk chunk =
                new Chunk(
                    chunkHeader,
                    tsFileSequenceReader.readChunk(-1, chunkHeader.getDataSize()),
                    tsFileSequenceReader.getEncryptParam());
            try {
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
              reader =
                  new SeriesChunkDirectTabletReader(
                      chunk,
                      chunkHeader.getDataType(),
                      startTime,
                      endTime,
                      !currentModifications.isEmpty(),
                      modsInfos.isEmpty() ? null : modsInfos.get(0),
                      trackPointCounts);
            } catch (final RuntimeException | Error failure) {
              chunk.close();
              currentMeasurements.clear();
              modsInfos.clear();
              throw failure;
            }
            ++parseChunkCount;
            ++parseSubsetCount;
            currentSubsetTablets = 0;
            parseMaxSubsetColumns = Math.max(parseMaxSubsetColumns, 1);
            parseMaxSubsetChunkMemory =
                Math.max(parseMaxSubsetChunkMemory, chunk.getData().remaining());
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

              if (prunedTimeChunkIndexes.contains(valueIndex)) {
                tsFileSequenceReader.position(
                    tsFileSequenceReader.position() + chunkHeader.getDataSize());
                break;
              }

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
              // If an older aligned group is already complete, emit it first. Retrying while
              // holding the same pending groups would reserve the same bytes again and livelock.
              if (!pendingAlignedChunkGroups.isEmpty()
                  && useNextPendingAlignedChunk(Byte.MIN_VALUE)) {
                return;
              }
              shouldRetryChunkHeaderAfterMemoryPressure = true;
              throw e;
            } catch (final IOException | RuntimeException | Error failure) {
              if (cachedAlignedValueChunk != valueChunk) {
                valueChunk.chunk.close();
              }
              throw failure;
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
            if (!Objects.equals(currentDevice, deviceID)) {
              deviceModStatsCache.clear();
            }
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
      reader = null;
    }
  }

  private byte nextScanMarker() throws IOException {
    // Replay input already consumed inside the range before checking the physical cursor.
    if (lastMarker != Byte.MIN_VALUE) {
      return lastMarker;
    }
    if (cachedAlignedValueChunk != null) {
      return toValueChunkMarker(cachedAlignedValueChunk.chunk.getHeader());
    }
    // Treat the exclusive end as EOF so pending aligned groups drain without reading past it.
    if (scanEndOffset != Long.MAX_VALUE && tsFileSequenceReader.position() >= scanEndOffset) {
      return MetaMarker.SEPARATOR;
    }
    return tsFileSequenceReader.readMarker();
  }

  private long getPageDataMemoryLimitInBytes() {
    return PipeConfig.getInstance().getPipeMaxReaderChunkSize();
  }

  private long getChunkMemoryLimitInBytes() {
    return PipeConfig.getInstance().getPipeMaxReaderChunkSize();
  }

  /**
   * Scans compressed time-page headers without decompression. A chunk whose pages are all outside
   * the requested time range can be pruned before any of its value chunks are read.
   */
  private boolean hasTimePageInRange(final Chunk timeChunk) {
    if (startTime == Long.MIN_VALUE && endTime == Long.MAX_VALUE) {
      return true;
    }
    final ByteBuffer buffer = timeChunk.getData().duplicate();
    buffer.rewind();
    if (!buffer.hasRemaining()) {
      return false;
    }
    try {
      while (buffer.hasRemaining()) {
        final PageHeader pageHeader = PageHeader.deserializeFrom(buffer, TSDataType.INT64);
        if (pageHeader.getUncompressedSize() > 0) {
          final Statistics<?> statistics = pageHeader.getStatistics();
          if (statistics == null
              || (statistics.getCount() > 0
                  && statistics.getEndTime() >= startTime
                  && statistics.getStartTime() <= endTime)) {
            return true;
          }
        }
        final int compressedSize = pageHeader.getCompressedSize();
        if (compressedSize < 0 || compressedSize > buffer.remaining()) {
          return true;
        }
        buffer.position(buffer.position() + compressedSize);
      }
      return false;
    } catch (final RuntimeException e) {
      // Missing or non-standard page statistics must not cause data to be skipped.
      return true;
    }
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

    if (allowedMeasurements != null && !allowedMeasurements.containsKey(currentDevice)) {
      tsFileSequenceReader.position(nextMarkerOffset);
      return true;
    }

    if (!isAlignedValueChunk) {
      if ((chunkHeader.getChunkType() & TsFileConstant.TIME_COLUMN_MASK)
          == TsFileConstant.TIME_COLUMN_MASK) {
        final long requiredBytes =
            cachedTimeChunkBytes + pendingAlignedValueChunkBytes + chunkHeader.getDataSize();
        if (requiredBytes > allocatedMemoryBlockForChunk.getMemoryUsageInBytes()) {
          allocatedMemoryBlockForChunk.forceResize(requiredBytes);
        }
        final Chunk timeChunk =
            new Chunk(
                chunkHeader,
                tsFileSequenceReader.readChunk(-1, chunkHeader.getDataSize()),
                tsFileSequenceReader.getEncryptParam());
        if (!hasTimePageInRange(timeChunk)) {
          timeChunk.close();
          prunedTimeChunkIndexes.add(timeChunkList.size());
          timeChunkList.add(null);
          return true;
        }
        timeChunkList.add(timeChunk);
        cachedTimeChunkBytes += PipeMemoryWeightUtil.calculateChunkRamBytesUsed(timeChunk);
        return true;
      }
    }

    final String measurementID = chunkHeader.getMeasurementID();
    if (allowedMeasurements != null) {
      final Set<String> allowed = allowedMeasurements.get(currentDevice);
      if (allowed == null || !allowed.contains(measurementID)) {
        tsFileSequenceReader.position(nextMarkerOffset);
        return true;
      }
    } else if (!treePattern.matchesMeasurement(currentDevice, measurementID)) {
      tsFileSequenceReader.position(nextMarkerOffset);
      return true;
    }

    // Skip the chunk if it is fully deleted by mods. First check the in-memory pattern map so
    // unrelated series do not trigger a chunk-metadata read from the file tail.
    if (!currentModifications.isEmpty()
        && ModsOperationUtil.hasOverlappingMods(
            currentDevice, measurementID, currentModifications, false)) {
      final Statistics statistics =
          getChunkStatistics(measurementID, currentChunkHeaderOffset, isAlignedValueChunk);
      if (statistics != null
          && ModsOperationUtil.isAllDeletedByMods(
              currentDevice,
              measurementID,
              statistics.getStartTime(),
              statistics.getEndTime(),
              currentModifications,
              false)) {
        addParsedPointCount(measurementID, statistics.getCount());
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
          pendingAlignedValueChunkBytes =
              Math.max(0, pendingAlignedValueChunkBytes - pendingAlignedChunkGroup.valueChunkBytes);
          continue;
        }

        final Chunk timeChunk = timeChunkList.get(pendingAlignedChunkGroup.timeChunkIndex);
        timeChunk.getData().rewind();
        for (final Chunk valueChunk : pendingAlignedChunkGroup.valueChunkList) {
          if (valueChunk != null) {
            valueChunk.getData().rewind();
          }
        }

        final List<TSDataType> fieldDataTypes =
            new ArrayList<>(pendingAlignedChunkGroup.measurements.size());
        for (final IMeasurementSchema schema : pendingAlignedChunkGroup.measurements) {
          fieldDataTypes.add(schema.getType());
        }

        final TabletPageReader nextReader =
            createAlignedReader(
                timeChunk,
                pendingAlignedChunkGroup.valueChunkList,
                fieldDataTypes,
                pendingAlignedChunkGroup.modsInfos,
                startTime,
                endTime,
                !currentModifications.isEmpty(),
                trackPointCounts);

        // Publish only after the reader exists, otherwise a retry loses the group.
        pendingAlignedChunkGroups.remove(0);
        for (final Chunk valueChunk : pendingAlignedChunkGroup.valueChunkList) {
          if (valueChunk != null) {
            valueChunk.close();
          }
        }
        pendingAlignedChunkSize =
            Math.max(0, pendingAlignedChunkSize - pendingAlignedChunkGroup.chunkSize);
        pendingAlignedValueChunkBytes =
            Math.max(0, pendingAlignedValueChunkBytes - pendingAlignedChunkGroup.valueChunkBytes);
        currentMeasurements.clear();
        currentMeasurements.addAll(pendingAlignedChunkGroup.measurements);
        modsInfos.clear();
        modsInfos.addAll(pendingAlignedChunkGroup.modsInfos);
        reader = nextReader;
        currentIsAligned = true;
        ++parseChunkCount;
        ++parseSubsetCount;
        currentSubsetTablets = 0;
        parseMaxSubsetColumns =
            Math.max(parseMaxSubsetColumns, pendingAlignedChunkGroup.measurements.size());
        parseMaxSubsetChunkMemory =
            Math.max(parseMaxSubsetChunkMemory, pendingAlignedChunkGroup.chunkSize);
        parseMaxSubsetPageMemory =
            Math.max(parseMaxSubsetPageMemory, pendingAlignedChunkGroup.pageBytes);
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

  /**
   * Builds the aligned reader from retained chunk views; a failure leaves the pending group intact.
   */
  TabletPageReader createAlignedReader(
      final Chunk timeChunk,
      final List<Chunk> valueChunks,
      final List<TSDataType> fieldDataTypes,
      final List<ModsOperationUtil.ModsInfo> modsInfos,
      final long startTime,
      final long endTime,
      final boolean hasMods,
      final boolean trackPointCounts) {
    Chunk retainedTimeChunk = null;
    final List<Chunk> retainedValueChunks = new ArrayList<>(valueChunks.size());
    try {
      retainedTimeChunk = retainChunk(timeChunk);
      for (final Chunk valueChunk : valueChunks) {
        retainedValueChunks.add(valueChunk == null ? null : retainChunk(valueChunk));
      }
      return new ChunkDirectTabletReader(
          retainedTimeChunk,
          retainedValueChunks,
          fieldDataTypes,
          0,
          startTime,
          endTime,
          hasMods,
          modsInfos,
          null,
          ChunkDirectTabletReader.RowRetention.DROP_ROWS_WITHOUT_KEPT_CELL,
          trackPointCounts);
    } catch (final RuntimeException | Error failure) {
      if (retainedTimeChunk != null) {
        retainedTimeChunk.close();
      }
      for (final Chunk valueChunk : retainedValueChunks) {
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

    final long pageBytesBeforeCaching =
        Objects.isNull(pendingAlignedChunkGroup)
            ? ChunkDirectTabletReader.estimateTimePageBytes(
                timeChunkList.get(valueChunk.timeChunkIndex))
            : pendingAlignedChunkGroup.pageBytes;
    final long pageMemorySizeAfterCaching =
        pageBytesBeforeCaching + ChunkDirectTabletReader.estimatePageBytes(valueChunk.chunk);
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

    final PendingAlignedChunkGroup existing =
        findPendingAlignedChunkGroup(valueChunk.timeChunkIndex);
    final Chunk timeChunk = timeChunkList.get(valueChunk.timeChunkIndex);
    final boolean firstValueChunk = Objects.isNull(existing) || existing.valueChunkList.isEmpty();
    final long groupChunkSize =
        Objects.isNull(existing)
            ? PipeMemoryWeightUtil.calculateChunkRamBytesUsed(timeChunk)
            : existing.chunkSize;
    final long groupPageBytes =
        Objects.isNull(existing)
            ? ChunkDirectTabletReader.estimateTimePageBytes(timeChunk)
            : existing.pageBytes;
    final long valuePageBytes = ChunkDirectTabletReader.estimatePageBytes(valueChunk.chunk);

    // Reserve for every value chunk, not only the first one of the group: a wide aligned group
    // caches one value chunk per column, and the pending bytes must cover all of them.
    final long requiredChunkBytes =
        Math.max(
            cachedTimeChunkBytes + pendingAlignedValueChunkBytes + valueChunk.valueChunkSize,
            groupChunkSize + valueChunk.valueChunkSize);
    if (requiredChunkBytes > allocatedMemoryBlockForChunk.getMemoryUsageInBytes()) {
      allocatedMemoryBlockForChunk.forceResize(requiredChunkBytes);
    }
    final long requiredPageBytes = groupPageBytes + valuePageBytes;
    if (requiredPageBytes > allocatedMemoryBlockForBatchData.getMemoryUsageInBytes()) {
      allocatedMemoryBlockForBatchData.forceResize(requiredPageBytes);
    }

    final PendingAlignedChunkGroup pendingAlignedChunkGroup =
        getOrCreatePendingAlignedChunkGroup(valueChunk.timeChunkIndex);
    pendingAlignedChunkGroup.valueChunkList.add(valueChunk.chunk);
    pendingAlignedChunkGroup.pageBytes += valuePageBytes;
    pendingAlignedChunkGroup.chunkSize += valueChunk.valueChunkSize;
    pendingAlignedChunkGroup.valueChunkBytes += valueChunk.valueChunkSize;
    pendingAlignedChunkSize += valueChunk.valueChunkSize;
    pendingAlignedValueChunkBytes += valueChunk.valueChunkSize;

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

    final Chunk timeChunk = timeChunkList.get(timeChunkIndex);
    final PendingAlignedChunkGroup newPendingAlignedChunkGroup =
        new PendingAlignedChunkGroup(
            timeChunkIndex, PipeMemoryWeightUtil.calculateChunkRamBytesUsed(timeChunk), timeChunk);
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
    if (timeChunkIndex < 0
        || timeChunkIndex >= timeChunkList.size()
        || timeChunkList.get(timeChunkIndex) == null) {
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
    for (final Chunk chunk : timeChunkList) {
      if (chunk != null) {
        chunk.close();
      }
    }
    pendingAlignedChunkGroups.clear();
    pendingAlignedChunkSize = 0;
    pendingAlignedValueChunkBytes = 0;
    cachedAlignedValueChunk = null;
    timeChunkList.clear();
    prunedTimeChunkIndexes.clear();
    cachedTimeChunkBytes = 0;
    measurementIndexMap.clear();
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
      releaseReader();
    } catch (IOException e) {
      LOGGER.warn(DataNodeQueryMessages.LOG_FAILED_TO_RELEASE_QUERY_CHUNK_RESOURCES_91573FE5, e);
    }
    clearCachedAlignedChunkData();
    deviceModStatsCache.clear();
    if (metadataReader != null) {
      try {
        metadataReader.close();
      } catch (final IOException e) {
        LOGGER.warn(DataNodePipeMessages.FAILED_TO_CLOSE_TSFILESEQUENCEREADER, e);
      } finally {
        metadataReader = null;
      }
    }
    super.close();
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

  private void releaseReader() throws IOException {
    final TabletPageReader current = reader;
    reader = null;
    pageMemoryReserved = false;
    if (current != null) {
      current.close();
    }
    if (allocatedMemoryBlockForBatchData != null
        && allocatedMemoryBlockForBatchData.getMemoryUsageInBytes() > 0) {
      allocatedMemoryBlockForBatchData.forceResize(0);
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

  private Statistics getChunkStatistics(
      final String measurementID,
      final long currentChunkHeaderOffset,
      final boolean isAlignedValueChunk)
      throws IOException {
    Map<Long, Statistics<?>> statsByOffset = deviceModStatsCache.get(measurementID);
    if (statsByOffset == null) {
      final List<IChunkMetadata> metadataList =
          getOrOpenMetadataReader().getIChunkMetadataList(currentDevice, measurementID);
      statsByOffset = indexChunkStatistics(metadataList, isAlignedValueChunk);
      deviceModStatsCache.put(measurementID, statsByOffset);
    }
    return statsByOffset.get(currentChunkHeaderOffset);
  }

  private TsFileSequenceReader getOrOpenMetadataReader() throws IOException {
    if (metadataReader == null) {
      metadataReader = new TsFileSequenceReader(tsFile.getAbsolutePath(), true);
    }
    return metadataReader;
  }

  private static Map<Long, Statistics<?>> indexChunkStatistics(
      final List<IChunkMetadata> metadataList, final boolean isAlignedValueChunk) {
    if (metadataList == null || metadataList.isEmpty()) {
      return Collections.emptyMap();
    }
    final Map<Long, Statistics<?>> result = new HashMap<>(metadataList.size() * 2);
    if (isAlignedValueChunk) {
      for (final IChunkMetadata metadata : metadataList) {
        if (!(metadata instanceof AlignedChunkMetadata)) {
          continue;
        }
        for (final IChunkMetadata valueMeta :
            ((AlignedChunkMetadata) metadata).getValueChunkMetadataList()) {
          if (valueMeta != null) {
            result.put(valueMeta.getOffsetOfChunkHeader(), valueMeta.getStatistics());
          }
        }
      }
    } else {
      for (final IChunkMetadata metadata : metadataList) {
        if (metadata != null) {
          result.put(metadata.getOffsetOfChunkHeader(), metadata.getStatistics());
        }
      }
    }
    return result;
  }

  private static class PendingAlignedChunkGroup {

    private final int timeChunkIndex;
    private final List<Chunk> valueChunkList = new ArrayList<>();
    private final List<IMeasurementSchema> measurements = new ArrayList<>();
    private final List<ModsOperationUtil.ModsInfo> modsInfos = new ArrayList<>();
    private long chunkSize;
    private long valueChunkBytes;

    /** Running sum of the largest page of the time chunk and of the cached value chunks. */
    private long pageBytes;

    private PendingAlignedChunkGroup(
        final int timeChunkIndex, final long timeChunkSize, final Chunk timeChunk) {
      this.timeChunkIndex = timeChunkIndex;
      this.chunkSize = timeChunkSize;
      this.pageBytes = ChunkDirectTabletReader.estimateTimePageBytes(timeChunk);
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
