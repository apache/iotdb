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
import org.apache.iotdb.db.pipe.event.common.tablet.PipeTabletUtils;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeTabletUtils.TabletStringInternPool;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParser;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryBlock;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryManager;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileParseFailureException;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileParserType;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.ModsOperationUtil;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.ChunkDirectTabletReader;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.PageIo;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.SeriesChunkDirectTabletReader;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.TabletPageReader;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.storageengine.load.TsFileStructureCorruptionUtils;
import org.apache.iotdb.db.storageengine.load.converter.LoadTsFileDataTypeConverter;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;
import org.apache.iotdb.pipe.api.exception.PipeException;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.common.constant.TsFileConstant;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.utils.Pair;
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

  private final long scanStartOffset;
  private final long scanEndOffset;
  private final Map<IDeviceID, Set<String>> allowedMeasurements;
  private final boolean trackPointCounts;
  private final Map<IDeviceID, Map<String, Long>> parsedPointCountsByDevice = new HashMap<>();
  private final Map<IDeviceID, Map<String, Long>> expectedPointCountsByDevice = new HashMap<>();

  private TabletPageReader reader;
  private boolean pageMemoryReserved;
  private final long chunkReservationBaseline;
  private Tablet pendingTabletAfterMemoryPressure;
  private boolean pendingTabletIsAligned;
  private TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForBatchData;
  private TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForChunk;

  private IDeviceID currentDevice;
  private String currentDeviceString;
  private ModsOperationUtil.ModsInfo currentDeviceTimeMods;
  private boolean currentDeviceTimeModsLoaded;
  private boolean currentIsAligned;
  private final List<IMeasurementSchema> currentMeasurements = new ArrayList<>();
  private final TabletStringInternPool tabletStringInternPool = new TabletStringInternPool();
  private Exception deferredException;
  private final List<ModsOperationUtil.ModsInfo> modsInfos = new ArrayList<>();

  // Time chunks of the active aligned chunk group. Compaction may write the value chunks of a
  // time chunk in later measurement batches, so a released time chunk is reloaded from its stored
  // offset instead of pinning every time chunk of a large device in memory.
  private static final class CachedTimeChunk {
    private final long offset;
    private final ChunkHeader header;
    private final long pageBytes;
    private final long retainedBytes;
    private Chunk chunk;

    private CachedTimeChunk(
        final Chunk chunk, final long offset, final long pageBytes, final long retainedBytes) {
      this.chunk = chunk;
      this.offset = offset;
      this.header = chunk.getHeader();
      this.pageBytes = pageBytes;
      this.retainedBytes = retainedBytes;
    }

    Chunk chunk() {
      return chunk;
    }

    long pageBytes() {
      return pageBytes;
    }

    long retainedBytes() {
      return retainedBytes;
    }

    void release() {
      if (chunk != null) {
        chunk.close();
        chunk = null;
      }
    }

    Chunk load(final TsFileSequenceReader reader) throws IOException {
      if (chunk != null) {
        return chunk;
      }
      final long currentPosition = reader.position();
      try {
        chunk =
            new Chunk(
                header,
                reader.readChunk(offset + header.getSerializedSize(), header.getDataSize()),
                reader.getEncryptParam());
        return chunk;
      } finally {
        reader.position(currentPosition);
      }
    }
  }

  private final List<CachedTimeChunk> timeChunkList = new ArrayList<>();
  private final Set<Integer> prunedTimeChunkIndexes = new HashSet<>();
  private long cachedTimeChunkBytes;
  private long activeReaderChunkBytes;

  private final Map<String, Integer> measurementIndexMap = new HashMap<>();
  private final List<PendingAlignedChunkGroup> pendingAlignedChunkGroups = new ArrayList<>();
  private long pendingAlignedChunkSize;
  private long pendingAlignedValueChunkBytes;
  private long pendingAlignedPageBytes;
  private CachedAlignedValueChunk cachedAlignedValueChunk;

  /**
   * Width of the last aligned tablet emitted for the current device. Memory-pressure emission waits
   * for at least this many columns so a group split over several compaction batches is not cut into
   * a narrower tablet than the previous batch.
   */
  private int currentDeviceAlignedTabletColumns;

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
    this.trackPointCounts = scanOptions.trackPointCounts();
    this.scanStartOffset = scanOptions.startOffset();
    this.scanEndOffset = scanOptions.endOffset();
    this.allowedMeasurements = scanOptions.allowedMeasurements();
    try {
      this.allocatedMemoryBlockForBatchData =
          allocateTabletMemory(
              TsFileInsertionEventScanParser.class.getSimpleName() + "#batchData", 0);
      this.allocatedMemoryBlockForChunk =
          allocateWithPreAllocationFallback(
              TsFileInsertionEventScanParser.class.getSimpleName() + "#chunk",
              tsFileParserPreAllocatedMemorySizeInBytes);
      chunkReservationBaseline = allocatedMemoryBlockForChunk.getMemoryUsageInBytes();
      initializeModifications(parserOptions.isWithMod());
      openDataReader(false);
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

  @Override
  protected TsFileParserType getParserType() {
    return TsFileParserType.SCAN;
  }

  @Override
  public Iterable<TabletInsertionEvent> toTabletInsertionEvents() {
    if (tabletInsertionIterable == null) {
      tabletInsertionIterable =
          () ->
              new ScanTabletIterator<TabletInsertionEvent>() {
                @Override
                TabletInsertionEvent convert(Tablet tablet, boolean aligned, boolean last) {
                  recordTabletMetrics(tablet);
                  return buildTabletInsertionEvent(tablet, aligned, last);
                }
              };
    }
    return tabletInsertionIterable;
  }

  public Iterable<Pair<Tablet, Boolean>> toTabletWithIsAligneds() {
    return () ->
        new ScanTabletIterator<Pair<Tablet, Boolean>>() {
          @Override
          Pair<Tablet, Boolean> convert(Tablet tablet, boolean aligned, boolean last) {
            return new Pair<>(tablet, aligned);
          }
        };
  }

  private abstract class ScanTabletIterator<T> implements Iterator<T> {
    abstract T convert(Tablet tablet, boolean aligned, boolean last);

    @Override
    public boolean hasNext() {
      throwIfDeferredException();
      // A partially filled tablet must resume in getNextTablet, not advance to another chunk.
      if (pendingTabletAfterMemoryPressure == null) {
        retryChunkHeaderAfterMemoryPressureIfNecessary();
      }
      if (reader == null) {
        recordParseEndTimeIfNecessary();
        return false;
      }
      if (!parseStartTimeRecorded) {
        recordParseStartTime();
      }
      return true;
    }

    @Override
    public T next() {
      if (!hasNext()) {
        close();
        throw new NoSuchElementException();
      }
      // Lookahead may change alignment. A retry still owns the original tablet and reservation.
      if (pendingTabletAfterMemoryPressure == null) {
        releaseTabletMemoryBlock();
        pendingTabletIsAligned = currentIsAligned;
      }
      final Tablet tablet = getNextTablet();
      final boolean last = isLastTabletWithoutDeferredException();
      try {
        return convert(tablet, pendingTabletIsAligned, last);
      } finally {
        releaseTabletMemoryBlock();
        if (last) {
          recordParseEndTimeIfNecessary();
          close();
        }
      }
    }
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
      releaseReaderForChunkTransition();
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

  private void resizePageDataMemoryIfNeeded(final long pageMemoryBytes) {
    if (allocatedMemoryBlockForBatchData == null) {
      return;
    }
    final long current = allocatedMemoryBlockForBatchData.getMemoryUsageInBytes();
    final long required = pendingAlignedPageBytes + pageMemoryBytes;
    if (current != required && (pendingAlignedPageBytes == 0 || required > current)) {
      // Pending aligned groups already reserve their page memory. Do not let a single decoded
      // page shrink the shared block while those reservations are still live.
      allocatedMemoryBlockForBatchData.forceResize(required);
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
    releaseReaderForChunkTransition();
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
              if (filterChunk(chunkHeader, false, currentChunkHeaderOffset)) {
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

              try {
                if (filterChunk(chunkHeader, true, currentChunkHeaderOffset)) {
                  break;
                }
              } catch (final PipeRuntimeOutOfMemoryCriticalException
                  | LoadRuntimeOutOfMemoryException e) {
                measurementIndexMap.put(measurementID, valueIndex - 1);
                tsFileSequenceReader.position(currentChunkHeaderOffset + 1);
                lastMarker = marker;
                shouldRetryChunkHeaderAfterMemoryPressure = true;
                throw e;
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
              // Emit an older group to free memory only when it has reached the column threshold
              // estimated from previous aligned batches, or when the reader budget itself cannot
              // hold another column of its group. A narrower group is kept pending instead of
              // being flushed only because of current memory pressure; the caller retries later.
              if (useNextPendingAlignedChunkOnMemoryPressure()) {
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
              currentDeviceTimeMods = null;
              currentDeviceTimeModsLoaded = false;
              currentDeviceAlignedTabletColumns = 0;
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

  private boolean filterChunk(
      final ChunkHeader chunkHeader,
      final boolean isAlignedValueChunk,
      final long chunkHeaderOffset)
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
        final long retainedBytes = PipeMemoryWeightUtil.calculateChunkRamBytesUsed(timeChunk);
        final long retainedReservation =
            cachedTimeChunkBytes + pendingAlignedValueChunkBytes + retainedBytes;
        try {
          if (retainedReservation > allocatedMemoryBlockForChunk.getMemoryUsageInBytes()) {
            allocatedMemoryBlockForChunk.forceResize(retainedReservation);
          }
          if (!PageIo.hasPageInRange(timeChunk, startTime, endTime)) {
            timeChunk.close();
            prunedTimeChunkIndexes.add(timeChunkList.size());
            timeChunkList.add(null);
            return true;
          }
          timeChunkList.add(
              new CachedTimeChunk(
                  timeChunk,
                  chunkHeaderOffset,
                  PageIo.estimatePageBytes(timeChunk, true),
                  retainedBytes));
          cachedTimeChunkBytes += retainedBytes;
        } catch (final RuntimeException | Error failure) {
          timeChunk.close();
          throw failure;
        }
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

    // Mods are applied by the chunk/group readers from the in-memory ModsInfo. Scan does not
    // read chunk metadata from the Meta region to make this decision.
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

  private boolean useNextPendingAlignedChunkOnMemoryPressure() throws IOException {
    if (pendingAlignedChunkGroups.isEmpty()) {
      return false;
    }
    final PendingAlignedChunkGroup pendingAlignedChunkGroup = pendingAlignedChunkGroups.get(0);
    final long chunkLimit = getChunkMemoryLimitInBytes();
    final long pageLimit = getPageDataMemoryLimitInBytes();
    final int columnThreshold = Math.max(2, currentDeviceAlignedTabletColumns);
    if (pendingAlignedChunkGroup.valueChunkList.size() < columnThreshold
        && (chunkLimit <= 0 || pendingAlignedChunkGroup.chunkSize <= chunkLimit)
        && (pageLimit <= 0 || pendingAlignedChunkGroup.pageBytes <= pageLimit)) {
      // The group fits the configured reader budget; wait for the retry instead of emitting a
      // narrow tablet that fragments the downstream input. The threshold follows the previous
      // aligned batch of this device, so a group spread over compaction batches is collected
      // before it is flushed.
      return false;
    }
    return useNextPendingAlignedChunk(Byte.MIN_VALUE);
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
          pendingAlignedPageBytes =
              Math.max(0, pendingAlignedPageBytes - pendingAlignedChunkGroup.pageBytes);
          releaseTimeChunk(pendingAlignedChunkGroup.timeChunkIndex);
          continue;
        }

        final CachedTimeChunk cachedTimeChunk =
            getOrLoadTimeChunk(pendingAlignedChunkGroup.timeChunkIndex);
        final Chunk timeChunk = cachedTimeChunk.chunk();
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

        final long nextReaderChunkBytes =
            calculateAlignedReaderChunkBytes(timeChunk, pendingAlignedChunkGroup.valueChunkList);
        final TabletPageReader nextReader =
            createAlignedReader(
                timeChunk,
                pendingAlignedChunkGroup.valueChunkList,
                fieldDataTypes,
                pendingAlignedChunkGroup.modsInfos,
                getCurrentDeviceTimeMods(),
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
        pendingAlignedPageBytes =
            Math.max(0, pendingAlignedPageBytes - pendingAlignedChunkGroup.pageBytes);
        activeReaderChunkBytes = nextReaderChunkBytes;
        releaseTimeChunk(pendingAlignedChunkGroup.timeChunkIndex);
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
        currentDeviceAlignedTabletColumns = pendingAlignedChunkGroup.measurements.size();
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
      // A group boundary has already been consumed, but its header is still unread.
      lastMarker = marker;
      shouldRetryChunkHeaderAfterMemoryPressure = true;
      throw e;
    }
    return false;
  }

  /**
   * Builds the aligned reader from retained chunk views; a failure leaves the pending group intact.
   */
  private ModsOperationUtil.ModsInfo getCurrentDeviceTimeMods() {
    if (currentDevice == null || currentModifications.isEmpty()) {
      return null;
    }
    if (!currentDeviceTimeModsLoaded) {
      currentDeviceTimeMods =
          ModsOperationUtil.initializeTimeMods(currentDevice, currentModifications, false);
      currentDeviceTimeModsLoaded = true;
    }
    return currentDeviceTimeMods;
  }

  private static long calculateAlignedReaderChunkBytes(
      final Chunk timeChunk, final List<Chunk> valueChunks) {
    long retainedBytes = PipeMemoryWeightUtil.calculateChunkRamBytesUsed(timeChunk);
    for (final Chunk valueChunk : valueChunks) {
      if (valueChunk != null) {
        retainedBytes += PipeMemoryWeightUtil.calculateChunkRamBytesUsed(valueChunk);
      }
    }
    return retainedBytes;
  }

  TabletPageReader createAlignedReader(
      final Chunk timeChunk,
      final List<Chunk> valueChunks,
      final List<TSDataType> fieldDataTypes,
      final List<ModsOperationUtil.ModsInfo> modsInfos,
      final ModsOperationUtil.ModsInfo timeModsInfo,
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
          timeModsInfo,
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
            ? timeChunkList.get(valueChunk.timeChunkIndex).retainedBytes()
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
        pendingAlignedPageBytes
            + (Objects.isNull(pendingAlignedChunkGroup)
                ? timeChunkList.get(valueChunk.timeChunkIndex).pageBytes()
                : 0L);
    final long pageMemorySizeAfterCaching = pageBytesBeforeCaching + valueChunk.pageBytes;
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
    final CachedTimeChunk timeChunk = getOrLoadTimeChunk(valueChunk.timeChunkIndex);
    final long groupChunkSize =
        Objects.isNull(existing)
            ? PipeMemoryWeightUtil.calculateChunkRamBytesUsed(timeChunk.chunk())
            : existing.chunkSize;
    final long valuePageBytes = valueChunk.pageBytes;

    // Reserve for every value chunk, not only the first one of the group: a wide aligned group
    // caches one value chunk per column, and the pending bytes must cover all of them.
    final long requiredChunkBytes =
        Math.max(
            cachedTimeChunkBytes + pendingAlignedValueChunkBytes + valueChunk.valueChunkSize,
            groupChunkSize + valueChunk.valueChunkSize);
    if (requiredChunkBytes > allocatedMemoryBlockForChunk.getMemoryUsageInBytes()) {
      allocatedMemoryBlockForChunk.forceResize(requiredChunkBytes);
    }
    final long requiredPageBytes =
        pendingAlignedPageBytes
            + (Objects.isNull(existing) ? timeChunk.pageBytes() : 0L)
            + valuePageBytes;
    if (requiredPageBytes > allocatedMemoryBlockForBatchData.getMemoryUsageInBytes()) {
      allocatedMemoryBlockForBatchData.forceResize(requiredPageBytes);
    }

    final PendingAlignedChunkGroup pendingAlignedChunkGroup =
        getOrCreatePendingAlignedChunkGroup(valueChunk.timeChunkIndex);
    pendingAlignedChunkGroup.valueChunkList.add(valueChunk.chunk);
    pendingAlignedChunkGroup.pageBytes += valuePageBytes;
    pendingAlignedPageBytes += valuePageBytes;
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

    final CachedTimeChunk timeChunk = getOrLoadTimeChunk(timeChunkIndex);
    final PendingAlignedChunkGroup newPendingAlignedChunkGroup =
        new PendingAlignedChunkGroup(
            timeChunkIndex,
            PipeMemoryWeightUtil.calculateChunkRamBytesUsed(timeChunk.chunk()),
            timeChunk.pageBytes());
    pendingAlignedChunkSize += newPendingAlignedChunkGroup.chunkSize;
    pendingAlignedPageBytes += newPendingAlignedChunkGroup.pageBytes;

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

  private CachedTimeChunk getOrLoadTimeChunk(final int timeChunkIndex) throws IOException {
    final CachedTimeChunk timeChunk = timeChunkList.get(timeChunkIndex);
    if (timeChunk == null || timeChunk.chunk() != null) {
      return timeChunk;
    }
    final long requiredBytes =
        cachedTimeChunkBytes + pendingAlignedValueChunkBytes + timeChunk.retainedBytes();
    if (requiredBytes > allocatedMemoryBlockForChunk.getMemoryUsageInBytes()) {
      allocatedMemoryBlockForChunk.forceResize(requiredBytes);
    }
    timeChunk.load(tsFileSequenceReader);
    cachedTimeChunkBytes += timeChunk.retainedBytes();
    return timeChunk;
  }

  private void releaseTimeChunk(final int timeChunkIndex) {
    if (findPendingAlignedChunkGroup(timeChunkIndex) != null
        || timeChunkIndex < 0
        || timeChunkIndex >= timeChunkList.size()) {
      return;
    }
    final CachedTimeChunk timeChunk = timeChunkList.get(timeChunkIndex);
    if (timeChunk == null || timeChunk.chunk() == null) {
      return;
    }
    timeChunk.release();
    cachedTimeChunkBytes = Math.max(0, cachedTimeChunkBytes - timeChunk.retainedBytes());
    if (allocatedMemoryBlockForChunk == null) {
      return;
    }
    final long retainedBytes =
        Math.max(
            chunkReservationBaseline,
            Math.max(cachedTimeChunkBytes + pendingAlignedValueChunkBytes, pendingAlignedChunkSize)
                + activeReaderChunkBytes);
    if (allocatedMemoryBlockForChunk.getMemoryUsageInBytes() > retainedBytes) {
      try {
        allocatedMemoryBlockForChunk.forceResize(retainedBytes);
      } catch (final PipeRuntimeOutOfMemoryCriticalException
          | LoadRuntimeOutOfMemoryException ignored) {
        // A failed shrink leaves the previous reservation in place; the group was already
        // emitted, so this must not turn into a duplicate retry.
      }
    }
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
    for (final CachedTimeChunk chunk : timeChunkList) {
      if (chunk != null) {
        chunk.release();
      }
    }
    pendingAlignedChunkGroups.clear();
    pendingAlignedChunkSize = 0;
    pendingAlignedValueChunkBytes = 0;
    pendingAlignedPageBytes = 0;
    cachedAlignedValueChunk = null;
    activeReaderChunkBytes = 0;
    currentDeviceAlignedTabletColumns = 0;
    timeChunkList.clear();
    prunedTimeChunkIndexes.clear();
    cachedTimeChunkBytes = 0;
    measurementIndexMap.clear();
    // A failed pre-allocation leaves a zero baseline. Never grow the block on release.
    if (allocatedMemoryBlockForChunk != null
        && allocatedMemoryBlockForChunk.getMemoryUsageInBytes() > chunkReservationBaseline) {
      allocatedMemoryBlockForChunk.forceResize(chunkReservationBaseline);
    }
  }

  private byte toValueChunkMarker(final ChunkHeader chunkHeader) {
    return PageIo.isSinglePageChunk(chunkHeader)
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
    super.close();
    pendingTabletAfterMemoryPressure = null;
    cachedAlignedValueChunk = null;
    pendingAlignedChunkGroups.clear();
    pendingAlignedChunkSize = 0;
    pendingAlignedValueChunkBytes = 0;
    pendingAlignedPageBytes = 0;

    if (allocatedMemoryBlockForBatchData != null) {
      allocatedMemoryBlockForBatchData.close();
    }

    if (allocatedMemoryBlockForChunk != null) {
      allocatedMemoryBlockForChunk.close();
    }
  }

  private void releaseReaderForChunkTransition() throws IOException {
    try {
      releaseReader();
    } catch (final PipeRuntimeOutOfMemoryCriticalException | LoadRuntimeOutOfMemoryException e) {
      // Releasing the current reader is part of the chunk transition. If the memory block check
      // fails, retry the transition from the same file position instead of treating the chunk as
      // exhausted.
      shouldRetryChunkHeaderAfterMemoryPressure = true;
      throw e;
    }
  }

  private void releaseReader() throws IOException {
    final TabletPageReader current = reader;
    reader = null;
    pageMemoryReserved = false;
    activeReaderChunkBytes = 0;
    if (current != null) {
      current.close();
    }
    if (allocatedMemoryBlockForBatchData != null) {
      final long retainedPageBytes =
          pendingAlignedChunkGroups.isEmpty() ? 0L : pendingAlignedPageBytes;
      if (allocatedMemoryBlockForBatchData.getMemoryUsageInBytes() > retainedPageBytes) {
        allocatedMemoryBlockForBatchData.forceResize(retainedPageBytes);
      }
    }
    if (allocatedMemoryBlockForChunk != null) {
      final long retainedBytes =
          Math.max(
              chunkReservationBaseline,
              Math.max(
                      cachedTimeChunkBytes + pendingAlignedValueChunkBytes, pendingAlignedChunkSize)
                  + activeReaderChunkBytes);
      if (allocatedMemoryBlockForChunk.getMemoryUsageInBytes() > retainedBytes) {
        try {
          allocatedMemoryBlockForChunk.forceResize(retainedBytes);
        } catch (final PipeRuntimeOutOfMemoryCriticalException
            | LoadRuntimeOutOfMemoryException ignored) {
          // Keep the previous reservation; the reader has already been released.
        }
      }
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
        final int timeChunkIndex, final long timeChunkSize, final long pageBytes) {
      this.timeChunkIndex = timeChunkIndex;
      this.chunkSize = timeChunkSize;
      this.pageBytes = pageBytes;
    }
  }

  private static class CachedAlignedValueChunk {

    private final int timeChunkIndex;
    private final Chunk chunk;
    private final long valueChunkSize;
    private final long pageBytes;

    private CachedAlignedValueChunk(
        final int timeChunkIndex, final Chunk chunk, final long valueChunkSize) {
      this.timeChunkIndex = timeChunkIndex;
      this.chunk = chunk;
      this.valueChunkSize = valueChunkSize;
      this.pageBytes = PageIo.estimatePageBytes(chunk, false);
    }
  }
}
