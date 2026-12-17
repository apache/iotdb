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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser;

import org.apache.iotdb.commons.audit.IAuditEntity;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.path.PatternTreeMap;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TablePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TreePattern;
import org.apache.iotdb.db.exception.load.LoadRuntimeOutOfMemoryException;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.event.common.PipeInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.table.TsFileInsertionEventTableParser;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.CountingTsFileInput;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.ModsOperationUtil;
import org.apache.iotdb.db.pipe.metric.overview.PipeTsFileToTabletsMetrics;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryBlock;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;

import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.reader.BufferedTsFileInput;
import org.apache.tsfile.write.record.Tablet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;

public abstract class TsFileInsertionEventParser implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(TsFileInsertionEventParser.class);

  protected final String pipeName;
  protected final long creationTime;
  protected IAuditEntity entity;
  protected boolean skipIfNoPrivileges;

  protected final TreePattern treePattern; // used to filter data
  protected final TablePattern tablePattern; // used to filter data
  protected final long startTime; // used to filter data
  protected final long endTime; // used to filter data

  protected final PipeTaskMeta pipeTaskMeta; // used to report progress
  protected final PipeInsertionEvent sourceEvent; // used to report progress

  // mods entry
  protected TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForModifications;
  protected PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer> currentModifications;

  protected long parseStartTimeNano = -1;
  protected boolean parseStartTimeRecorded = false;
  protected boolean parseEndTimeRecorded = false;
  protected final long parserStartTimeNano = System.nanoTime();
  protected boolean parseFailureRecorded = false;
  protected long parseChunkCount = 0L;
  protected long parsePageCount = 0L;
  protected long parseSubsetCount = 0L;
  protected int parseMaxSubsetColumns = 0;
  protected long parseMaxSubsetChunkMemory = 0L;
  protected long parseMaxSubsetPageMemory = 0L;
  protected int parseMaxSubsetTablets = 0;

  protected final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForTablet;

  /**
   * The memory that the parser reserves up front for the chunks of a chunk group, configured per
   * pipe with {@code source.tsfile.parser.pre-allocated-memory} and carried by the event, because
   * the parse may start long after the pipe was created. A wide table that starts from zero grows
   * the block column by column, so a pipe that knows its tables are wide can reserve for them.
   */
  protected final long tsFileParserPreAllocatedMemorySizeInBytes;

  protected final TsFileInsertionEventParserMemoryManager memoryManager;

  protected TsFileSequenceReader tsFileSequenceReader;
  protected CountingTsFileInput tsFileInput;

  protected Iterable<TabletInsertionEvent> tabletInsertionIterable;

  private TsFileInsertionEventParserMemoryBlock dataInputBlock;
  private TsFileInsertionEventParserMemoryBlock metadataInputBlock;
  private CountingTsFileInput metadataInput;
  private TsFileSequenceReader metadataReader;
  private final File parserFile;
  private long lastKnownOffset = -1;

  protected TsFileInsertionEventParser(
      final File tsFile,
      final String pipeName,
      final long creationTime,
      final TreePattern treePattern,
      final TablePattern tablePattern,
      final long startTime,
      final long endTime,
      final PipeTaskMeta pipeTaskMeta,
      final IAuditEntity entity,
      final boolean skipIfNoPrivileges,
      final PipeInsertionEvent sourceEvent,
      final boolean isWithMod) {
    this(
        tsFile,
        pipeName,
        creationTime,
        treePattern,
        tablePattern,
        startTime,
        endTime,
        pipeTaskMeta,
        entity,
        skipIfNoPrivileges,
        sourceEvent,
        isWithMod,
        TsFileInsertionEventParserMemoryManager.pipe());
  }

  protected TsFileInsertionEventParser(
      final File tsFile,
      final String pipeName,
      final long creationTime,
      final TreePattern treePattern,
      final TablePattern tablePattern,
      final long startTime,
      final long endTime,
      final PipeTaskMeta pipeTaskMeta,
      final IAuditEntity entity,
      final boolean skipIfNoPrivileges,
      final PipeInsertionEvent sourceEvent,
      final boolean isWithMod,
      final TsFileInsertionEventParserMemoryManager memoryManager) {
    this.parserFile = tsFile;
    this.pipeName = pipeName;
    this.creationTime = creationTime;
    this.entity = entity;
    this.skipIfNoPrivileges = skipIfNoPrivileges;

    this.treePattern = treePattern;
    this.tablePattern = tablePattern;
    this.startTime = startTime;
    this.endTime = endTime;

    this.pipeTaskMeta = pipeTaskMeta;
    this.sourceEvent = sourceEvent;
    this.tsFileParserPreAllocatedMemorySizeInBytes =
        resolvePreAllocatedMemorySize(sourceEvent, tsFile.length());
    this.memoryManager = memoryManager;

    this.allocatedMemoryBlockForTablet =
        allocateTabletMemory(TsFileInsertionEventParser.class.getSimpleName() + "#tablet", 0);

    LOGGER.debug(
        DataNodePipeMessages.TSFILE_HAS_INITIALIZED_PIPENAME_CREATION_TIME_PATTERN,
        tsFile,
        getClass().getSimpleName(),
        pipeName,
        creationTime,
        this instanceof TsFileInsertionEventTableParser ? tablePattern : treePattern,
        startTime,
        endTime,
        isWithMod);
  }

  private static long resolvePreAllocatedMemorySize(
      final PipeInsertionEvent sourceEvent, final long tsFileBytes) {
    if (!(sourceEvent instanceof PipeTsFileInsertionEvent)) {
      return 0;
    }
    final long configured =
        ((PipeTsFileInsertionEvent) sourceEvent).getTsFileParserPreAllocatedMemorySizeInBytes();
    // The block never has to hold more than the reader chunk budget of one subset, and the chunks
    // that one subset can hold are a part of the file, so a small file does not reserve the budget.
    // A non-positive budget means that the pipe has no limit, so it must not clamp the value to 0.
    final long budget = PipeConfig.getInstance().getPipeMaxReaderChunkSize();
    return Math.min(
        budget > 0 ? Math.min(Math.max(0L, configured), budget) : Math.max(0L, configured),
        Math.max(0L, tsFileBytes));
  }

  /**
   * Allocates the block with the parser memory that the pipe pre-allocated, and falls back to
   * growing on demand when the pre-allocation cannot be satisfied: the reservation is an
   * optimization that avoids growing the block column by column, so memory pressure must not fail
   * the parse of the whole TsFile here. This is also why the pre-allocation does not bring back the
   * waiting allocation that used to form a self-lock between parsers.
   */
  protected TsFileInsertionEventParserMemoryBlock allocateWithPreAllocationFallback(
      final String name, final long preAllocatedSizeInBytes) {
    // The block is registered without being charged, and the pre-allocation only grows it with a
    // single attempt (forceResize never waits): waiting here would make every parser sleep for
    // memory while holding the memory of its event, which is the self-lock the parser avoids
    final TsFileInsertionEventParserMemoryBlock block = allocateTabletMemory(name, 0);
    if (preAllocatedSizeInBytes <= 0) {
      return block;
    }
    try {
      block.forceResize(preAllocatedSizeInBytes);
    } catch (final PipeRuntimeOutOfMemoryCriticalException | LoadRuntimeOutOfMemoryException e) {
      LOGGER.warn(
          DataNodePipeMessages
              .LOG_FAILED_TO_PRE_ALLOCATE_ARG_BYTES_OF_PARSER_MEMORY_FOR_ARG_FALLING_BACK_TO_GROWING_THE_CHUNK_MEMORY_ON_DEMAND_ARG_4713398A,
          preAllocatedSizeInBytes,
          name,
          e.getMessage());
    }
    return block;
  }

  protected PipeMemoryBlock getParentMemoryBlock() {
    return sourceEvent == null ? null : sourceEvent.getEventMemoryBlock();
  }

  protected TsFileInsertionEventParserMemoryBlock allocateTabletMemory(
      final String name, final long sizeInBytes) {
    return memoryManager.forceAllocateForTabletWithRetry(
        name, sizeInBytes, getParentMemoryBlock(), sourceEvent);
  }

  protected TsFileInsertionEventParserMemoryBlock allocateGenericMemory(
      final String name, final long sizeInBytes) {
    return memoryManager.forceAllocate(name, sizeInBytes, getParentMemoryBlock(), sourceEvent);
  }

  protected final void initializeModifications(final boolean isWithMod) throws IOException {
    currentModifications =
        isWithMod
            ? ModsOperationUtil.loadModificationsFromTsFile(parserFile)
            : PatternTreeMapFactory.getModsPatternTreeMap();
    allocatedMemoryBlockForModifications =
        allocateTabletMemory(
            getClass().getSimpleName() + "#modifications", currentModifications.ramBytesUsed());
  }

  protected final void openDataReader(final boolean loadMetadata) throws IOException {
    final int size =
        resolveFileInputBufferSize(PipeConfig.getInstance().getPipeParserInputBufferSize());
    dataInputBlock = allocateTabletMemory(getClass().getSimpleName() + "#fileInput", size);
    tsFileInput = new CountingTsFileInput(new BufferedTsFileInput(parserFile.toPath(), size));
    tsFileSequenceReader = new TsFileSequenceReader(tsFileInput, loadMetadata, loadMetadata, null);
  }

  /** Drops device metadata cached by the metadata reader after a device has been consumed. */
  protected final void clearCachedDeviceMetadata() {
    if (metadataReader != null) {
      metadataReader.clearCachedDeviceMetadata();
    }
  }

  // Keep random metadata seeks out of the forward data buffer. Charge only on first use.
  protected final TsFileSequenceReader getMetadataReader() throws IOException {
    if (metadataReader == null) {
      final int size = 32 * 1024;
      metadataInputBlock =
          allocateTabletMemory(getClass().getSimpleName() + "#metadataInput", size);
      try {
        metadataInput = new CountingTsFileInput(new BufferedTsFileInput(parserFile.toPath(), size));
        metadataReader = new TsFileSequenceReader(metadataInput, true, true, null);
      } catch (final Exception e) {
        closeReader(null, metadataInput);
        metadataInput = null;
        metadataInputBlock.close();
        metadataInputBlock = null;
        throw e;
      }
    }
    return metadataReader;
  }

  protected final PipeRawTabletInsertionEvent buildTabletInsertionEvent(
      final Tablet tablet, final boolean aligned, final boolean last) {
    final Boolean model =
        getParserType() == TsFileParserType.TABLE
            ? Boolean.TRUE
            : sourceEvent == null ? null : sourceEvent.getRawIsTableModelEvent();
    return new PipeRawTabletInsertionEvent(
        model,
        sourceEvent == null ? null : sourceEvent.getSourceDatabaseNameFromDataRegion(),
        sourceEvent == null ? null : sourceEvent.getRawTableModelDataBase(),
        sourceEvent == null ? null : sourceEvent.getRawTreeModelDataBase(),
        tablet,
        aligned,
        sourceEvent == null ? null : sourceEvent.getPipeName(),
        sourceEvent == null ? 0 : sourceEvent.getCreationTime(),
        pipeTaskMeta,
        sourceEvent,
        last);
  }

  public long getCurrentOffset() {
    if (tsFileSequenceReader != null) {
      try {
        return tsFileSequenceReader.position();
      } catch (final IOException ignored) {
        return lastKnownOffset;
      }
    }
    return lastKnownOffset;
  }

  /**
   * @return {@link TabletInsertionEvent} in a streaming way
   */
  public abstract Iterable<TabletInsertionEvent> toTabletInsertionEvents();

  /** The bytes that the parser has consumed from the TsFile, including metadata reads. */
  public long getTsFileBytesRead() {
    return (tsFileInput == null ? 0L : tsFileInput.getBytesRead())
        + (metadataInput == null ? 0L : metadataInput.getBytesRead());
  }

  private static final int MIN_FILE_INPUT_BUFFER_SIZE = 8 * 1024;
  private static final int MAX_FILE_INPUT_BUFFER_SIZE = 16 * 1024 * 1024;
  private static final int DEFAULT_FILE_INPUT_BUFFER_SIZE = 256 * 1024;

  protected static int resolveFileInputBufferSize(final int configured) {
    if (configured <= 0) {
      return DEFAULT_FILE_INPUT_BUFFER_SIZE;
    }
    return Math.max(MIN_FILE_INPUT_BUFFER_SIZE, Math.min(MAX_FILE_INPUT_BUFFER_SIZE, configured));
  }

  /** The parser kind that is put in the {@code type} tag of the parser metrics. */
  protected abstract TsFileParserType getParserType();

  /**
   * Record parse start time when hasNext() is called for the first time and returns true. Should be
   * called in Iterator.hasNext() when it's the first call.
   */
  protected void recordParseStartTime() {
    if (pipeName == null || parseStartTimeRecorded) {
      return;
    }
    parseStartTimeNano = System.nanoTime();
    parseStartTimeRecorded = true;
  }

  /**
   * Record parse end time when hasNext() is called and returns false (last call). Should be called
   * in Iterator.hasNext() when it returns false.
   */
  protected void recordParseEndTime() {
    if (pipeName == null || !parseStartTimeRecorded || parseEndTimeRecorded) {
      return;
    }
    try {
      final long parseEndTimeNano = System.nanoTime();
      final long totalTimeNanos = parseEndTimeNano - parseStartTimeNano;
      final String taskID = pipeName + "_" + creationTime;
      final String parserType = getParserType().getMetricTag();
      final long bytesRead = Math.max(0L, getTsFileBytesRead());
      PipeTsFileToTabletsMetrics.getInstance()
          .recordTsFileToTabletTime(taskID, totalTimeNanos, parserType);
      PipeTsFileToTabletsMetrics.getInstance()
          .recordTsFileParseBytes(taskID, bytesRead, parserType);
      recordParseMemory(taskID);
      recordParseStructure(taskID);
      parseEndTimeRecorded = true;
    } catch (final Exception e) {
      LOGGER.warn(DataNodePipeMessages.FAILED_TO_RECORD_PARSE_END_TIME_FOR, pipeName, e);
    }
  }

  /** The chunk/page/tablet blocks of the parser; subclasses override the blocks they own. */
  protected TsFileInsertionEventParserMemoryBlock getChunkMemoryBlock() {
    return null;
  }

  protected TsFileInsertionEventParserMemoryBlock getPageMemoryBlock() {
    return null;
  }

  protected TsFileInsertionEventParserMemoryBlock getTabletMemoryBlock() {
    return allocatedMemoryBlockForTablet;
  }

  /** Records the chunk/page/subset decomposition of the parse; the table parser overrides it. */
  protected void recordParseStructure(final String taskID) {
    PipeTsFileToTabletsMetrics.getInstance()
        .recordParseStructure(
            taskID,
            parseChunkCount,
            parsePageCount,
            parseSubsetCount,
            parseMaxSubsetColumns,
            parseMaxSubsetChunkMemory,
            parseMaxSubsetPageMemory,
            parseMaxSubsetTablets);
  }

  private void recordParseMemory(final String taskID) {
    PipeTsFileToTabletsMetrics.getInstance()
        .recordParseMemory(
            taskID,
            peakMemory(getChunkMemoryBlock()),
            peakMemory(getPageMemoryBlock()),
            peakMemory(getTabletMemoryBlock()),
            tsFileParserPreAllocatedMemorySizeInBytes);
  }

  private static long peakMemory(final TsFileInsertionEventParserMemoryBlock block) {
    return block == null ? 0L : block.getPeakMemoryUsageInBytes();
  }

  /**
   * Records a parser failure: its exception type, the bytes that the parser had read and the time
   * that it had spent, so that failed parses have their own exception counts and IO throughput.
   */
  protected void recordParseFailure(final Throwable failure) {
    if (pipeName == null || parseFailureRecorded) {
      return;
    }
    parseFailureRecorded = true;
    try {
      final String taskID = pipeName + "_" + creationTime;
      final Throwable rootCause = rootCause(failure);
      final long bytesRead = Math.max(0L, getTsFileBytesRead());
      final long startNanos = parseStartTimeRecorded ? parseStartTimeNano : parserStartTimeNano;
      final long elapsedNanos = Math.max(0L, System.nanoTime() - startNanos);
      recordParseMemory(taskID);
      recordParseStructure(taskID);
      PipeTsFileToTabletsMetrics.getInstance()
          .recordParseException(taskID, rootCause.getClass().getSimpleName());
      PipeTsFileToTabletsMetrics.getInstance().recordParseFailure(taskID, bytesRead, elapsedNanos);
    } catch (final Exception e) {
      LOGGER.warn(
          DataNodePipeMessages.FAILED_TO_RECORD_PARSE_FAILURE_METRICS_FOR_PIPE_ACA61A0B,
          pipeName,
          e);
    }
  }

  private static Throwable rootCause(final Throwable failure) {
    Throwable cause = failure;
    for (int depth = 0;
        depth < 16 && cause.getCause() != null && cause.getCause() != cause;
        ++depth) {
      cause = cause.getCause();
    }
    return cause;
  }

  /**
   * Record metrics when a tablet is generated. Should be called by subclasses when generating
   * tablets.
   *
   * @param tablet the generated tablet
   */
  protected void recordTabletMetrics(final Tablet tablet) {
    recordTabletMetrics(tablet, -1);
  }

  /**
   * Record metrics when a tablet is generated, including the rows it carries and the time that was
   * spent on producing it.
   *
   * @param costTimeInNanos the time that was spent on producing the tablet, negative when it is not
   *     measured
   */
  protected void recordTabletMetrics(final Tablet tablet, final long costTimeInNanos) {
    if (pipeName == null || tablet == null) {
      return;
    }
    try {
      final String taskID = pipeName + "_" + creationTime;
      final long tabletMemorySize = PipeMemoryWeightUtil.calculateTabletSizeInBytes(tablet);
      PipeTsFileToTabletsMetrics.getInstance()
          .recordTabletGenerated(
              taskID,
              tabletMemorySize,
              tablet.getRowSize(),
              costTimeInNanos,
              getParserType().getMetricTag());
    } catch (final Exception e) {
      LOGGER.warn(DataNodePipeMessages.FAILED_TO_RECORD_TABLET_METRICS_FOR_PIPE, pipeName, e);
    }
  }

  /** Record a tablet that was produced and then dropped because it carries no insertable row. */
  protected void recordEmptyTablet() {
    if (pipeName == null) {
      return;
    }
    try {
      PipeTsFileToTabletsMetrics.getInstance().recordEmptyTablet(pipeName + "_" + creationTime);
    } catch (final Exception e) {
      LOGGER.warn(DataNodePipeMessages.FAILED_TO_RECORD_TABLET_METRICS_FOR_PIPE, pipeName, e);
    }
  }

  protected void releaseTabletMemoryBlock() {
    if (allocatedMemoryBlockForTablet != null
        && allocatedMemoryBlockForTablet.getMemoryUsageInBytes() > 0) {
      allocatedMemoryBlockForTablet.forceResize(0);
    }
  }

  private static void closeReader(
      final TsFileSequenceReader reader, final CountingTsFileInput input) {
    try {
      if (reader != null) {
        reader.close();
      } else if (input != null) {
        // Reader construction may fail after the file has been opened.
        input.close();
      }
    } catch (final IOException e) {
      LOGGER.warn(DataNodePipeMessages.FAILED_TO_CLOSE_TSFILESEQUENCEREADER, e);
    }
  }

  @Override
  public void close() {
    tabletInsertionIterable = null;

    if (tsFileSequenceReader != null) {
      lastKnownOffset = getCurrentOffset();
    }
    closeReader(tsFileSequenceReader, dataInputBlock == null ? null : tsFileInput);
    tsFileSequenceReader = null;
    closeReader(metadataReader, metadataInputBlock == null ? null : metadataInput);
    metadataReader = null;
    if (dataInputBlock != null) {
      dataInputBlock.close();
      dataInputBlock = null;
    }
    if (metadataInputBlock != null) {
      metadataInputBlock.close();
      metadataInputBlock = null;
    }

    if (allocatedMemoryBlockForTablet != null) {
      allocatedMemoryBlockForTablet.close();
    }

    if (currentModifications != null) {
      // help GC
      currentModifications = null;
    }

    if (allocatedMemoryBlockForModifications != null) {
      allocatedMemoryBlockForModifications.close();
    }
  }
}
