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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.table;

import org.apache.iotdb.commons.audit.IAuditEntity;
import org.apache.iotdb.commons.exception.auth.AccessDeniedException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.pipe.agent.task.meta.PipeTaskMeta;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TablePattern;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.exception.load.LoadRuntimeOutOfMemoryException;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.event.common.PipeInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParser;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryBlock;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryManager;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileParserType;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.CountingTsFileInput;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.ModsOperationUtil;
import org.apache.iotdb.db.pipe.metric.overview.PipeTsFileToTabletsMetrics;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.storageengine.load.converter.LoadTsFileDataTypeConverter;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.reader.BufferedTsFileInput;
import org.apache.tsfile.write.record.Tablet;

import java.io.File;
import java.io.IOException;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;

public class TsFileInsertionEventTableParser extends TsFileInsertionEventParser {
  private TsFileInsertionEventTableParserTabletIterator activeTabletIterator;

  private final long startTime;
  private final long endTime;

  private static final int MIN_FILE_INPUT_BUFFER_SIZE = 8 * 1024;
  private static final int MAX_FILE_INPUT_BUFFER_SIZE = 16 * 1024 * 1024;
  private static final int DEFAULT_FILE_INPUT_BUFFER_SIZE = 256 * 1024;

  // Read once per parser creation. A hot reload of pipe_parser_input_buffer_size applies to
  // the next parser, not to the one that is already reading.
  private final int fileInputBufferSize;

  private final TablePattern tablePattern;
  private final boolean isWithMod;

  private final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForBatchData;
  private final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForChunk;
  private final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForChunkMeta;
  private final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForTableSchemas;
  private final TsFileInsertionEventParserMemoryBlock allocatedMemoryBlockForFileInput;

  public TsFileInsertionEventTableParser(
      final String pipeName,
      final long creationTime,
      final File tsFile,
      final TablePattern pattern,
      final long startTime,
      final long endTime,
      final PipeTaskMeta pipeTaskMeta,
      final IAuditEntity entity,
      final PipeInsertionEvent sourceEvent,
      final boolean isWithMod)
      throws IOException {
    this(
        pipeName,
        creationTime,
        tsFile,
        pattern,
        startTime,
        endTime,
        pipeTaskMeta,
        entity,
        sourceEvent,
        isWithMod,
        TsFileInsertionEventParserMemoryManager.pipe());
  }

  public TsFileInsertionEventTableParser(
      final String pipeName,
      final long creationTime,
      final File tsFile,
      final TablePattern pattern,
      final long startTime,
      final long endTime,
      final PipeTaskMeta pipeTaskMeta,
      final IAuditEntity entity,
      final PipeInsertionEvent sourceEvent,
      final boolean isWithMod,
      final TsFileInsertionEventParserMemoryManager memoryManager)
      throws IOException {
    super(
        tsFile,
        pipeName,
        creationTime,
        null,
        pattern,
        startTime,
        endTime,
        pipeTaskMeta,
        entity,
        true,
        sourceEvent,
        isWithMod,
        memoryManager);

    this.isWithMod = isWithMod;
    this.fileInputBufferSize =
        resolveFileInputBufferSize(PipeConfig.getInstance().getPipeParserInputBufferSize());
    try {
      currentModifications =
          isWithMod
              ? ModsOperationUtil.loadModificationsFromTsFile(tsFile)
              : PatternTreeMapFactory.getModsPatternTreeMap();
      allocatedMemoryBlockForModifications =
          allocateTabletMemory(
              TsFileInsertionEventTableParser.class.getSimpleName() + "#modifications",
              currentModifications.ramBytesUsed());
      this.allocatedMemoryBlockForChunk =
          allocateWithPreAllocationFallback(
              TsFileInsertionEventTableParser.class.getSimpleName() + "#chunk",
              tsFileParserPreAllocatedMemorySizeInBytes);
      this.allocatedMemoryBlockForBatchData =
          allocateTabletMemory(
              TsFileInsertionEventTableParser.class.getSimpleName() + "#batchData", 0);
      this.allocatedMemoryBlockForChunkMeta =
          allocateTabletMemory(
              TsFileInsertionEventTableParser.class.getSimpleName() + "#chunkMetadata", 0);
      this.allocatedMemoryBlockForTableSchemas =
          allocateTabletMemory(
              TsFileInsertionEventTableParser.class.getSimpleName() + "#tableSchemas", 0);
      this.allocatedMemoryBlockForFileInput =
          allocateTabletMemory(
              TsFileInsertionEventTableParser.class.getSimpleName() + "#fileInput",
              fileInputBufferSize);

      this.startTime = startTime;
      this.endTime = endTime;
      this.tablePattern = pattern;

      this.entity = entity;
      tsFileInput =
          new CountingTsFileInput(new BufferedTsFileInput(tsFile.toPath(), fileInputBufferSize));
      tsFileSequenceReader = new TsFileSequenceReader(tsFileInput, true, true, null);
    } catch (final Exception e) {
      close();
      throw e;
    }
  }

  public TsFileInsertionEventTableParser(
      final File tsFile,
      final TablePattern pattern,
      final long startTime,
      final long endTime,
      final PipeTaskMeta pipeTaskMeta,
      final IAuditEntity entity,
      final PipeInsertionEvent sourceEvent,
      final boolean isWithMod)
      throws IOException {
    this(
        tsFile,
        pattern,
        startTime,
        endTime,
        pipeTaskMeta,
        entity,
        sourceEvent,
        isWithMod,
        TsFileInsertionEventParserMemoryManager.pipe());
  }

  public TsFileInsertionEventTableParser(
      final File tsFile,
      final TablePattern pattern,
      final long startTime,
      final long endTime,
      final PipeTaskMeta pipeTaskMeta,
      final IAuditEntity entity,
      final PipeInsertionEvent sourceEvent,
      final boolean isWithMod,
      final TsFileInsertionEventParserMemoryManager memoryManager)
      throws IOException {
    this(
        null,
        0,
        tsFile,
        pattern,
        startTime,
        endTime,
        pipeTaskMeta,
        entity,
        sourceEvent,
        isWithMod,
        memoryManager);
  }

  @Override
  protected void recordParseStructure(final String taskID) {
    if (activeTabletIterator == null) {
      super.recordParseStructure(taskID);
      return;
    }
    PipeTsFileToTabletsMetrics.getInstance()
        .recordParseStructure(
            taskID,
            activeTabletIterator.getChunkCount(),
            activeTabletIterator.getPageCount(),
            activeTabletIterator.getSubsetCount(),
            activeTabletIterator.getMaxSubsetColumns(),
            activeTabletIterator.getMaxSubsetChunkMemory(),
            activeTabletIterator.getMaxSubsetPageMemory(),
            activeTabletIterator.getMaxSubsetTablets());
  }

  @Override
  protected TsFileInsertionEventParserMemoryBlock getChunkMemoryBlock() {
    return allocatedMemoryBlockForChunk;
  }

  @Override
  protected TsFileInsertionEventParserMemoryBlock getPageMemoryBlock() {
    return allocatedMemoryBlockForBatchData;
  }

  private static int resolveFileInputBufferSize(final int configured) {
    if (configured <= 0) {
      return DEFAULT_FILE_INPUT_BUFFER_SIZE;
    }
    return Math.max(MIN_FILE_INPUT_BUFFER_SIZE, Math.min(MAX_FILE_INPUT_BUFFER_SIZE, configured));
  }

  @Override
  protected TsFileParserType getParserType() {
    return TsFileParserType.TABLE;
  }

  @Override
  public Iterable<TabletInsertionEvent> toTabletInsertionEvents() {
    if (tabletInsertionIterable == null) {
      tabletInsertionIterable =
          () ->
              new Iterator<TabletInsertionEvent>() {

                private TsFileInsertionEventTableParserTabletIterator tabletIterator;
                private PipeRawTabletInsertionEvent nextEvent;
                private Tablet currentTablet;
                private Tablet bufferedTablet;
                private boolean iterationClosed = false;

                @Override
                public boolean hasNext() {
                  try {
                    if (nextEvent != null) {
                      return true;
                    }

                    if (currentTablet == null) {
                      currentTablet = pollNextNonEmptyTablet();
                    }
                    if (currentTablet == null) {
                      return false;
                    }

                    // Charge the current tablet while the lookahead builds the next one, so the
                    // two tablets that are live during the lookahead are both accounted.
                    tabletIterator.setBufferedTabletMemorySize(
                        PipeMemoryWeightUtil.calculateTabletSizeInBytes(currentTablet));
                    nextEvent =
                        buildTabletInsertionEvent(currentTablet, !prepareNextNonEmptyTablet());
                    currentTablet = null;
                    // The raw tablet event accounts the tablet from here on; the block stays
                    // charged only while the lookahead still holds a tablet of this parser
                    if (!iterationClosed) {
                      tabletIterator.setBufferedTabletMemorySize(
                          bufferedTablet == null
                              ? 0
                              : PipeMemoryWeightUtil.calculateTabletSizeInBytes(bufferedTablet));
                    }
                    return true;
                  } catch (final PipeRuntimeOutOfMemoryCriticalException
                      | LoadRuntimeOutOfMemoryException e) {
                    // Memory pressure is not a failure of the parse: the pipe retries the event
                    // after releasing the parser, so the type has to reach it
                    throw e;
                  } catch (Exception e) {
                    if (!isMemoryPressureException(e)) {
                      recordParseFailure(e);
                      close();
                    }
                    throw new PipeException(
                        DataNodePipeMessages.ERROR_WHILE_PARSING_TSFILE_INSERTION_EVENT, e);
                  }
                }

                private boolean hasTablePrivilege(final String tableName) {
                  if (Objects.isNull(entity)
                      || Objects.isNull(sourceEvent)
                      || Objects.isNull(sourceEvent.getTableModelDatabaseName())
                      || AuthorityChecker.getAccessControl()
                          .checkCanSelectFromTable4Pipe(
                              entity.getUsername(),
                              new QualifiedObjectName(
                                  sourceEvent.getTableModelDatabaseName(), tableName),
                              entity)) {
                    return true;
                  }
                  if (!skipIfNoPrivileges) {
                    throw new AccessDeniedException(
                        String.format(
                            DataNodePipeMessages
                                .PIPE_EXCEPTION_NO_PRIVILEGE_FOR_SELECT_FOR_USER_S_AT_TABLE_S_S_84B0C299,
                            entity.getUsername(),
                            sourceEvent.getTableModelDatabaseName(),
                            tableName));
                  }
                  return false;
                }

                private Tablet pollNextNonEmptyTablet() throws Exception {
                  if (!prepareNextNonEmptyTablet()) {
                    return null;
                  }

                  final Tablet tablet = bufferedTablet;
                  bufferedTablet = null;
                  return tablet;
                }

                private boolean prepareNextNonEmptyTablet() throws Exception {
                  if (bufferedTablet != null) {
                    return true;
                  }
                  if (iterationClosed) {
                    return false;
                  }

                  if (tabletIterator == null) {
                    tabletIterator =
                        new TsFileInsertionEventTableParserTabletIterator(
                            tsFileSequenceReader,
                            entry ->
                                (Objects.isNull(tablePattern)
                                        || tablePattern.matchesTable(entry.getKey()))
                                    && hasTablePrivilege(entry.getKey()),
                            allocatedMemoryBlockForTablet,
                            allocatedMemoryBlockForBatchData,
                            allocatedMemoryBlockForChunk,
                            allocatedMemoryBlockForChunkMeta,
                            allocatedMemoryBlockForTableSchemas,
                            currentModifications,
                            startTime,
                            endTime);
                    activeTabletIterator = tabletIterator;
                  }

                  // The metadata and the first chunk group are read while the iterator is
                  // constructed and on its first hasNext(), so the time is recorded before both
                  recordParseStartTime();
                  while (tabletIterator.hasNext()) {

                    final Tablet tablet = tabletIterator.next();
                    if (!PipeRawTabletInsertionEvent.isTabletEmpty(tablet)) {
                      recordTabletMetrics(tablet, tabletIterator.getLastTabletBuildTimeNanos());
                      bufferedTablet = tablet;
                      return true;
                    }
                    // The tablet carries no insertable row: it is counted as empty instead of as a
                    // produced tablet, so the tablet rate and memory describe what reaches the sink
                    recordEmptyTablet();
                  }

                  closeIteration();
                  return false;
                }

                private void closeIteration() {
                  if (iterationClosed) {
                    return;
                  }

                  if (parseStartTimeRecorded && !parseEndTimeRecorded) {
                    recordParseEndTime();
                  }
                  close();
                  iterationClosed = true;
                }

                private PipeRawTabletInsertionEvent buildTabletInsertionEvent(
                    final Tablet tablet, final boolean needToReport) {
                  return sourceEvent == null
                      ? new PipeRawTabletInsertionEvent(
                          Boolean.TRUE,
                          null,
                          null,
                          null,
                          tablet,
                          true,
                          null,
                          0,
                          pipeTaskMeta,
                          sourceEvent,
                          needToReport)
                      : new PipeRawTabletInsertionEvent(
                          Boolean.TRUE,
                          sourceEvent.getSourceDatabaseNameFromDataRegion(),
                          sourceEvent.getRawTableModelDataBase(),
                          sourceEvent.getRawTreeModelDataBase(),
                          tablet,
                          true,
                          sourceEvent.getPipeName(),
                          sourceEvent.getCreationTime(),
                          pipeTaskMeta,
                          sourceEvent,
                          needToReport);
                }

                @Override
                public TabletInsertionEvent next() {
                  if (!hasNext()) {
                    throw new NoSuchElementException();
                  }

                  final TabletInsertionEvent next = nextEvent;
                  nextEvent = null;
                  return next;
                }
              };
    }

    return tabletInsertionIterable;
  }

  private static boolean isMemoryPressureException(final Throwable throwable) {
    return LoadTsFileDataTypeConverter.isMemoryPressureException(throwable);
  }

  @Override
  public void close() {
    try {
      if (activeTabletIterator != null) {
        activeTabletIterator.close();
        activeTabletIterator = null;
      }
    } finally {
      super.close();

      if (allocatedMemoryBlockForBatchData != null) {
        allocatedMemoryBlockForBatchData.close();
      }

      if (allocatedMemoryBlockForChunk != null) {
        allocatedMemoryBlockForChunk.close();
      }

      if (allocatedMemoryBlockForChunkMeta != null) {
        allocatedMemoryBlockForChunkMeta.close();
      }

      if (allocatedMemoryBlockForTableSchemas != null) {
        allocatedMemoryBlockForTableSchemas.close();
      }

      if (allocatedMemoryBlockForFileInput != null) {
        allocatedMemoryBlockForFileInput.close();
      }
    }
  }
}
