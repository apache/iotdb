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
                private PipeRawTabletInsertionEvent readyEvent;
                private Tablet pendingTablet;
                private RuntimeException deferredException;
                private boolean iterationClosed;

                @Override
                public boolean hasNext() {
                  if (readyEvent != null) {
                    return true;
                  }
                  throwIfDeferredException();
                  if (iterationClosed) {
                    return false;
                  }
                  try {
                    if (pendingTablet != null) {
                      readyEvent = finalizeTablet(pendingTablet);
                      pendingTablet = null;
                      return true;
                    }
                    ensureTabletIterator();
                    recordParseStartTime();
                    if (tabletIterator.hasNext()) {
                      return true;
                    }
                    closeIteration();
                    return false;
                  } catch (final PipeRuntimeOutOfMemoryCriticalException
                      | LoadRuntimeOutOfMemoryException e) {
                    throw e;
                  } catch (final Exception e) {
                    if (!isMemoryPressureException(e)) {
                      recordParseFailure(e);
                      closeIterationOnFailure();
                    }
                    throw new PipeException(
                        DataNodePipeMessages.ERROR_WHILE_PARSING_TSFILE_INSERTION_EVENT, e);
                  }
                }

                @Override
                public TabletInsertionEvent next() {
                  if (!hasNext()) {
                    throw new NoSuchElementException();
                  }
                  if (readyEvent != null) {
                    final PipeRawTabletInsertionEvent event = readyEvent;
                    readyEvent = null;
                    return event;
                  }
                  try {
                    while (true) {
                      final Tablet tablet = tabletIterator.next();
                      if (PipeRawTabletInsertionEvent.isTabletEmpty(tablet)) {
                        recordEmptyTablet();
                        releaseTabletMemoryBlock();
                        if (!tabletIterator.hasNext()) {
                          closeIteration();
                          throw new NoSuchElementException();
                        }
                        continue;
                      }
                      recordTabletMetrics(tablet, tabletIterator.getLastTabletBuildTimeNanos());
                      return finalizeTablet(tablet);
                    }
                  } catch (final PipeRuntimeOutOfMemoryCriticalException
                      | LoadRuntimeOutOfMemoryException e) {
                    throw e;
                  } catch (final NoSuchElementException e) {
                    throw e;
                  } catch (final Exception e) {
                    if (!isMemoryPressureException(e)) {
                      recordParseFailure(e);
                      closeIterationOnFailure();
                    }
                    throw new PipeException(
                        DataNodePipeMessages.ERROR_WHILE_PARSING_TSFILE_INSERTION_EVENT, e);
                  }
                }

                private PipeRawTabletInsertionEvent finalizeTablet(final Tablet tablet) {
                  final boolean hasMore;
                  try {
                    hasMore = tabletIterator.hasNext();
                  } catch (final PipeRuntimeOutOfMemoryCriticalException
                      | LoadRuntimeOutOfMemoryException e) {
                    pendingTablet = tablet;
                    throw e;
                  } catch (final RuntimeException e) {
                    if (isMemoryPressureException(e)) {
                      pendingTablet = tablet;
                      throw e;
                    }
                    deferredException = e;
                    return emitAndReleaseTablet(tablet, false);
                  }
                  final PipeRawTabletInsertionEvent event = emitAndReleaseTablet(tablet, !hasMore);
                  if (!hasMore) {
                    closeIteration();
                  }
                  return event;
                }

                private PipeRawTabletInsertionEvent emitAndReleaseTablet(
                    final Tablet tablet, final boolean isLast) {
                  try {
                    return buildTabletInsertionEvent(tablet, isLast);
                  } finally {
                    releaseTabletMemoryBlock();
                  }
                }

                private void ensureTabletIterator() throws IOException {
                  if (tabletIterator != null) {
                    return;
                  }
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

                private void throwIfDeferredException() {
                  if (deferredException == null) {
                    return;
                  }
                  final RuntimeException failure = deferredException;
                  deferredException = null;
                  recordParseFailure(failure);
                  closeIterationOnFailure();
                  throw failure;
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

                private void closeIterationOnFailure() {
                  if (iterationClosed) {
                    return;
                  }
                  pendingTablet = null;
                  readyEvent = null;
                  close();
                  iterationClosed = true;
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
