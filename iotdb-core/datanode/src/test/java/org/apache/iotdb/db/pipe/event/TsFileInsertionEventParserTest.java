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

package org.apache.iotdb.db.pipe.event;

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.datastructure.pattern.IoTDBTreePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.PrefixTreePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TablePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TreePattern;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParser;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryBlock;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryManager;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserProvider;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.query.TsFileInsertionEventQueryParser;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.scan.TsFileInsertionEventScanParser;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.table.TsFileInsertionEventTableParser;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.ChunkDirectTabletReader;
import org.apache.iotdb.db.pipe.resource.memory.PipeMemoryWeightUtil;
import org.apache.iotdb.db.storageengine.dataregion.compaction.io.CompactionTsFileWriter;
import org.apache.iotdb.db.storageengine.dataregion.compaction.schedule.constant.CompactionType;
import org.apache.iotdb.db.storageengine.dataregion.compaction.utils.CompactionTestFileWriter;
import org.apache.iotdb.db.storageengine.dataregion.modification.DeletionPredicate;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.modification.TableDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.TagPredicate;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResourceStatus;
import org.apache.iotdb.db.storageengine.load.converter.LoadTsFileDataTypeConverter;
import org.apache.iotdb.pipe.api.access.Row;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.BatchData;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.TsFileGeneratorUtils;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.chunk.AlignedChunkWriterImpl;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.iotdb.commons.pipe.config.constant.PipeSourceConstant.TSFILE_PARSER_PRE_ALLOCATED_MEMORY_DEFAULT_VALUE;
import static org.junit.Assert.fail;

public class TsFileInsertionEventParserTest {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(TsFileInsertionEventParserTest.class);

  private static final long TSFILE_START_TIME = 300L;

  private static final String PREFIX_FORMAT = "prefix";
  private static final String IOTDB_FORMAT = "iotdb";
  private static final String MANUAL_SCAN_PARSER_PERFORMANCE_TEST =
      "iotdb.scan.parser.performance.enabled";
  private static final String MANUAL_QUERY_PARSER_PERFORMANCE_TEST =
      "iotdb.query.parser.performance.enabled";
  private static final String MANUAL_TABLE_PARSER_PERFORMANCE_TEST =
      "iotdb.table.parser.performance.enabled";
  private static final long BITMAP_TEST_PIPE_MAX_READER_CHUNK_SIZE = 1024 * 1024L;

  private static final int PRUNE_DEVICE_COUNT = 2;
  private static final int PRUNE_ROW_COUNT = 2000;

  private static final int WIDE_TABLE_FIELD_COUNT = 64;
  private static final int WIDE_TABLE_ROW_COUNT = 256;
  private static final int WIDE_TABLE_TABLET_ROW_COUNT = 128;

  private File alignedTsFile;
  private File nonalignedTsFile;
  private TsFileResource resource;
  private boolean isPipeMemoryManagementEnabled;

  @Before
  public void setUp() throws Exception {
    isPipeMemoryManagementEnabled = PipeConfig.getInstance().getPipeMemoryManagementEnabled();
    CommonDescriptor.getInstance().getConfig().setPipeMemoryManagementEnabled(false);
  }

  @After
  public void tearDown() throws Exception {
    CommonDescriptor.getInstance()
        .getConfig()
        .setPipeMemoryManagementEnabled(isPipeMemoryManagementEnabled);
    if (alignedTsFile != null) {
      alignedTsFile.delete();
    }
    if (nonalignedTsFile != null) {
      nonalignedTsFile.delete();
    }
    if (Objects.nonNull(resource)) {
      resource.remove();
    }
  }

  /** Removes the TsFile of a previous run together with the modifications written for it. */
  private static void deleteTsFileAndMods(final File tsFile) {
    for (final File file : Arrays.asList(tsFile, ModificationFile.getExclusiveMods(tsFile))) {
      if (file.exists()) {
        Assert.assertTrue(file.delete());
      }
    }
  }

  @Test
  public void testQueryParser() throws Exception {
    final long startTime = System.currentTimeMillis();
    testToTabletInsertionEvents(true);
    System.out.println(System.currentTimeMillis() - startTime);
  }

  @Test
  public void testScanParser() throws Exception {
    final long startTime = System.currentTimeMillis();
    testToTabletInsertionEvents(false);
    System.out.println(System.currentTimeMillis() - startTime);
  }

  @Test
  public void testConfiguredTsFileParserSelection() throws Exception {
    final PipeTsFileInsertionEvent sourceEvent =
        createPipeTsFileInsertionEventForRetryTest("configured-parser-selection.tsfile");

    try (final TsFileInsertionEventParser parser =
        new TsFileInsertionEventParserProvider(
                null,
                0,
                nonalignedTsFile,
                new PrefixTreePattern("root"),
                null,
                Long.MIN_VALUE,
                Long.MAX_VALUE,
                null,
                null,
                sourceEvent,
                "query")
            .provide(false)) {
      Assert.assertTrue(parser instanceof TsFileInsertionEventQueryParser);
    }

    try (final TsFileInsertionEventParser parser =
        new TsFileInsertionEventParserProvider(
                null,
                0,
                nonalignedTsFile,
                new PrefixTreePattern("root"),
                null,
                Long.MIN_VALUE,
                Long.MAX_VALUE,
                null,
                null,
                sourceEvent,
                "scan")
            .provide(false)) {
      Assert.assertTrue(parser instanceof TsFileInsertionEventScanParser);
    }
  }

  @Test
  public void testScanParserReleasesTabletMemoryAfterRawTabletGenerated() throws Exception {
    nonalignedTsFile =
        TsFileGeneratorUtils.generateNonAlignedTsFile(
            "nonaligned-release-tablet-memory.tsfile", 1, 1, 10, 0, 100, 10, 10);

    try (final TsFileInsertionEventScanParser parser =
        new TsFileInsertionEventScanParser(
            nonalignedTsFile,
            new PrefixTreePattern("root"),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            false)) {
      replaceAllocatedTabletMemory(
          parser,
          new TsFileInsertionEventParserMemoryBlock() {
            private long memoryUsageInBytes;

            @Override
            public long getMemoryUsageInBytes() {
              return memoryUsageInBytes;
            }

            @Override
            public void forceResize(final long newSizeInBytes) {
              memoryUsageInBytes = newSizeInBytes;
            }

            @Override
            public void close() {
              Assert.assertEquals(0, memoryUsageInBytes);
            }
          });

      final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();

      Assert.assertTrue(iterator.hasNext());
      final TabletInsertionEvent event = iterator.next();
      Assert.assertTrue(event instanceof PipeRawTabletInsertionEvent);
      Assert.assertEquals(0, getAllocatedTabletMemory(parser).getMemoryUsageInBytes());

      ((PipeRawTabletInsertionEvent) event).clearReferenceCount(getClass().getName());
    }
  }

  @Test
  public void testScanParserKeepsIteratorOnOutOfMemory() throws Exception {
    nonalignedTsFile =
        TsFileGeneratorUtils.generateNonAlignedTsFile(
            "nonaligned-retry-tablet-memory.tsfile", 1, 1, 10, 0, 100, 10, 10);

    try (final TsFileInsertionEventScanParser parser =
        new TsFileInsertionEventScanParser(
            nonalignedTsFile,
            new PrefixTreePattern("root"),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            false)) {
      final AtomicInteger memoryUsageReadCount = new AtomicInteger(0);
      replaceAllocatedTabletMemory(
          parser,
          new TsFileInsertionEventParserMemoryBlock() {
            private long memoryUsageInBytes;

            @Override
            public long getMemoryUsageInBytes() {
              if (memoryUsageReadCount.incrementAndGet() == 2) {
                throw new PipeRuntimeOutOfMemoryCriticalException("expected oom");
              }
              return memoryUsageInBytes;
            }

            @Override
            public void forceResize(final long newSizeInBytes) {
              memoryUsageInBytes = newSizeInBytes;
            }

            @Override
            public void close() {
              memoryUsageInBytes = 0;
            }
          });

      final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();
      final PipeRuntimeOutOfMemoryCriticalException exception =
          Assert.assertThrows(PipeRuntimeOutOfMemoryCriticalException.class, iterator::next);
      Assert.assertEquals("expected oom", exception.getMessage());

      Assert.assertTrue(iterator.hasNext());
      final TabletInsertionEvent event = iterator.next();
      Assert.assertTrue(event instanceof PipeRawTabletInsertionEvent);
      ((PipeRawTabletInsertionEvent) event).clearReferenceCount(getClass().getName());
    }
  }

  @Test
  public void testScanParserRetriesChunkHeaderAfterOutOfMemory() throws Exception {
    nonalignedTsFile =
        TsFileGeneratorUtils.generateNonAlignedTsFile(
            "nonaligned-retry-chunk-header-memory.tsfile", 1, 2, 10, 0, 100, 10, 10);

    try (final TsFileInsertionEventScanParser parser =
        new TsFileInsertionEventScanParser(
            nonalignedTsFile,
            new PrefixTreePattern("root"),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            false)) {
      final AtomicInteger memoryUsageReadCount = new AtomicInteger(0);
      replaceAllocatedChunkMemory(
          parser,
          createMemoryBlockFailingOnFirstRead(memoryUsageReadCount, "expected chunk header oom"));

      final Iterator<Pair<Tablet, Boolean>> iterator = parser.toTabletWithIsAligneds().iterator();
      Assert.assertTrue(iterator.hasNext());
      int pointCount = getNonNullSize(iterator.next().getLeft());

      final PipeException exception = Assert.assertThrows(PipeException.class, iterator::hasNext);
      Assert.assertTrue(LoadTsFileDataTypeConverter.isMemoryPressureException(exception));

      while (iterator.hasNext()) {
        pointCount += getNonNullSize(iterator.next().getLeft());
      }
      Assert.assertEquals(20, pointCount);
      Assert.assertTrue(memoryUsageReadCount.get() >= 2);
    }
  }

  @Test
  public void testTableParserRetriesDeviceChunkMetadataAfterOutOfMemory() throws Exception {
    alignedTsFile = new File("table-retry-chunk-metadata-memory.tsfile");
    generateLargeTableTsFile(alignedTsFile, 1, 2, 1, 1, 4, 4);

    try (final TsFileInsertionEventTableParser parser =
        new TsFileInsertionEventTableParser(
            alignedTsFile,
            new TablePattern(true, null, null),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            null,
            false)) {
      final AtomicInteger memoryUsageReadCount = new AtomicInteger(0);
      replaceAllocatedChunkMetadataMemory(
          parser,
          createMemoryBlockFailingOnFirstRead(memoryUsageReadCount, "expected chunk metadata oom"));

      final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();
      final PipeException exception = Assert.assertThrows(PipeException.class, iterator::hasNext);
      Assert.assertTrue(LoadTsFileDataTypeConverter.isMemoryPressureException(exception));

      int rowCount = 0;
      final Set<Object> deviceIds = new HashSet<>();
      while (iterator.hasNext()) {
        final PipeRawTabletInsertionEvent event = (PipeRawTabletInsertionEvent) iterator.next();
        final Tablet tablet = event.convertToTablet();
        rowCount += tablet.getRowSize();
        for (int rowIndex = 0; rowIndex < tablet.getRowSize(); ++rowIndex) {
          deviceIds.add(tablet.getValue(rowIndex, 0));
        }
        event.clearReferenceCount(getClass().getName());
      }
      Assert.assertEquals(8, rowCount);
      Assert.assertEquals(2, deviceIds.size());
      Assert.assertTrue(memoryUsageReadCount.get() >= 3);
    }
  }

  /**
   * The first column of a subset cannot be degraded to a smaller batch, so an out of memory while
   * its chunk memory is reserved is rethrown and the column is retried. The chunk that was read for
   * that column has to be closed before the retry, and the retry must not lose or duplicate a row.
   */
  @Test
  public void testTableParserRetriesFirstColumnOfASubsetAfterChunkOutOfMemory() throws Exception {
    generateWideTableTsFile();

    try (final TsFileInsertionEventTableParser parser =
        new TsFileInsertionEventTableParser(
            alignedTsFile,
            new TablePattern(true, null, null),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            null,
            false)) {
      final AtomicInteger resizeCount = new AtomicInteger(0);
      replaceAllocatedChunkMemory(
          parser,
          new TsFileInsertionEventParserMemoryBlock() {
            private long memoryUsageInBytes;

            @Override
            public long getMemoryUsageInBytes() {
              return memoryUsageInBytes;
            }

            @Override
            public void forceResize(final long newSizeInBytes) {
              // The first reservation is the time chunk, the second one is the first column of the
              // subset, which is the one that cannot be flushed away
              if (resizeCount.incrementAndGet() == 2) {
                throw new PipeRuntimeOutOfMemoryCriticalException("expected chunk oom");
              }
              memoryUsageInBytes = newSizeInBytes;
            }

            @Override
            public void close() {
              memoryUsageInBytes = 0;
            }
          });

      final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();
      final PipeException exception = Assert.assertThrows(PipeException.class, iterator::hasNext);
      Assert.assertTrue(LoadTsFileDataTypeConverter.isMemoryPressureException(exception));

      final Set<Long> timestamps = new HashSet<>();
      long rowCount = 0;
      while (iterator.hasNext()) {
        final PipeRawTabletInsertionEvent event = (PipeRawTabletInsertionEvent) iterator.next();
        final Tablet tablet = event.convertToTablet();
        rowCount += tablet.getRowSize();
        for (int row = 0; row < tablet.getRowSize(); ++row) {
          timestamps.add(tablet.getTimestamp(row));
        }
        event.clearReferenceCount(getClass().getName());
      }
      Assert.assertTrue(rowCount >= WIDE_TABLE_ROW_COUNT);
      Assert.assertEquals(WIDE_TABLE_ROW_COUNT, timestamps.size());
    }
  }

  @Test
  public void testConsumeTabletInsertionEventsWithRetryPreservesProgressOnOutOfMemory()
      throws Exception {
    final PipeTsFileInsertionEvent event =
        createPipeTsFileInsertionEventForRetryTest("nonaligned-consume-oom.tsfile");
    final AtomicReference<PipeRawTabletInsertionEvent> parsedEventReference =
        new AtomicReference<>();

    final PipeRuntimeOutOfMemoryCriticalException exception =
        Assert.assertThrows(
            PipeRuntimeOutOfMemoryCriticalException.class,
            () ->
                event.consumeTabletInsertionEventsWithRetry(
                    parsedEvent -> {
                      parsedEventReference.set(parsedEvent);
                      throw new PipeRuntimeOutOfMemoryCriticalException("expected oom");
                    },
                    "test"));

    Assert.assertEquals("expected oom", exception.getMessage());
    Assert.assertNotNull(parsedEventReference.get());
    Assert.assertFalse(parsedEventReference.get().isReleased());
    Assert.assertNotNull(getEventParser(event).get());

    final PipeRawTabletInsertionEvent eventAtFailure = parsedEventReference.get();
    event.consumeTabletInsertionEventsWithRetry(
        parsedEvent -> {
          Assert.assertSame(eventAtFailure, parsedEvent);
          parsedEvent.clearReferenceCount(getClass().getName());
        },
        "test");

    Assert.assertTrue(eventAtFailure.isReleased());
    event.close();
  }

  @Test
  public void testConsumeTabletInsertionEventsWithRetryReleasesProgressWhenClosed()
      throws Exception {
    final PipeTsFileInsertionEvent event =
        createPipeTsFileInsertionEventForRetryTest("nonaligned-consume-close.tsfile");
    final AtomicReference<PipeRawTabletInsertionEvent> parsedEventReference =
        new AtomicReference<>();

    Assert.assertThrows(
        PipeException.class,
        () ->
            event.consumeTabletInsertionEventsWithRetry(
                parsedEvent -> {
                  parsedEventReference.set(parsedEvent);
                  throw new PipeException("expected failure");
                },
                "test"));

    Assert.assertNotNull(parsedEventReference.get());
    Assert.assertFalse(parsedEventReference.get().isReleased());
    Assert.assertNotNull(getEventParser(event).get());

    event.close();

    Assert.assertTrue(parsedEventReference.get().isReleased());
    Assert.assertNull(getEventParser(event).get());
  }

  @Test
  public void testConsumeTabletInsertionEventsWithRetryKeepsParserForTransientOutOfMemory()
      throws Exception {
    final PipeTsFileInsertionEvent event =
        createPipeTsFileInsertionEventForRetryTest("nonaligned-consume-transient-oom.tsfile");
    final AtomicInteger retryCount = new AtomicInteger(0);
    final AtomicReference<PipeRawTabletInsertionEvent> parsedEventReference =
        new AtomicReference<>();

    event.consumeTabletInsertionEventsWithRetry(
        parsedEvent -> {
          parsedEventReference.set(parsedEvent);
          if (retryCount.getAndIncrement() == 0) {
            throw new PipeRuntimeOutOfMemoryCriticalException("transient oom");
          }
          parsedEvent.clearReferenceCount(getClass().getName());
        },
        "test");

    Assert.assertEquals(2, retryCount.get());
    Assert.assertNotNull(parsedEventReference.get());
    Assert.assertTrue(parsedEventReference.get().isReleased());
    Assert.assertNotNull(getEventParser(event).get());

    event.close();
  }

  @Test(timeout = 60000)
  public void testCloseDefersPendingTabletReleaseUntilConsumerReturns() throws Exception {
    final PipeTsFileInsertionEvent event =
        createPipeTsFileInsertionEventForRetryTest("nonaligned-consume-close-race.tsfile");
    final CountDownLatch consumerEntered = new CountDownLatch(1);
    final CountDownLatch allowConsumerReturn = new CountDownLatch(1);
    final AtomicReference<PipeRawTabletInsertionEvent> parsedEventReference =
        new AtomicReference<>();
    final AtomicReference<Throwable> consumerFailure = new AtomicReference<>();

    final Thread consumerThread =
        new Thread(
            () -> {
              try {
                event.consumeTabletInsertionEventsWithRetry(
                    parsedEvent -> {
                      parsedEventReference.set(parsedEvent);
                      consumerEntered.countDown();
                      try {
                        allowConsumerReturn.await();
                      } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                      }
                      throw new RuntimeException("stop after close race");
                    },
                    "test");
              } catch (final Throwable t) {
                consumerFailure.set(t);
              }
            },
            "pipe-tsfile-close-race-test");
    consumerThread.start();

    try {
      Assert.assertTrue(consumerEntered.await(10, TimeUnit.SECONDS));
      final PipeRawTabletInsertionEvent parsedEvent = parsedEventReference.get();
      Assert.assertNotNull(parsedEvent);
      Assert.assertFalse(parsedEvent.isReleased());
      Assert.assertNotNull(getEventParser(event).get());

      event.close();

      // close() detaches the parser immediately, but the tablet remains valid for the callback
      // that was already handed it.
      Assert.assertFalse(parsedEvent.isReleased());
      Assert.assertNull(getEventParser(event).get());

      allowConsumerReturn.countDown();
      consumerThread.join(10_000);
      Assert.assertFalse(consumerThread.isAlive());
      Assert.assertTrue(parsedEvent.isReleased());
      Assert.assertNotNull(consumerFailure.get());
    } finally {
      allowConsumerReturn.countDown();
      consumerThread.join(10_000);
      event.close();
    }
  }

  private PipeTsFileInsertionEvent createPipeTsFileInsertionEventForRetryTest(final String fileName)
      throws Exception {
    nonalignedTsFile =
        TsFileGeneratorUtils.generateNonAlignedTsFile(fileName, 1, 1, 10, 0, 100, 10, 10);
    resource = new TsFileResource(nonalignedTsFile);
    resource.setStatusForTest(TsFileResourceStatus.NORMAL);

    // The TsFile generator only creates the file, so mark the resource non-empty explicitly.
    final IDeviceID deviceID = IDeviceID.Factory.DEFAULT_FACTORY.create("root.testsg.d0");
    resource.updateStartTime(deviceID, 0);
    resource.updateEndTime(deviceID, 9);

    return new PipeTsFileInsertionEvent(
        false,
        "root",
        resource,
        null,
        false,
        false,
        false,
        null,
        null,
        0,
        null,
        new PrefixTreePattern("root"),
        null,
        null,
        null,
        null,
        true,
        Long.MIN_VALUE,
        Long.MAX_VALUE);
  }

  @Test
  public void testScanParserSplitNonAlignedSinglePageChunkByEstimatedPageMemory() throws Exception {
    final long originalPipeMaxReaderChunkSize =
        CommonDescriptor.getInstance().getConfig().getPipeMaxReaderChunkSize();
    final int originalPageSizeInByte =
        TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    final int originalMaxNumberOfPointsInPage =
        TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();

    try {
      TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(64 * 1024);
      TSFileDescriptor.getInstance().getConfig().setMaxNumberOfPointsInPage(10000);

      final int measurementCount = 16;
      final int rowCount = 64;
      final List<IMeasurementSchema> schemaList = new ArrayList<>();
      for (int i = 0; i < measurementCount; ++i) {
        schemaList.add(
            new MeasurementSchema(
                "s" + i, TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4));
      }

      nonalignedTsFile = new File("nonaligned-single-page-high-compression.tsfile");
      final Tablet tablet = new Tablet("root.sg.d", schemaList, rowCount);
      final Binary value =
          new Binary(new String(new char[512]).replace('\0', 'a'), TSFileConfig.STRING_CHARSET);
      for (int row = 0; row < rowCount; ++row) {
        tablet.addTimestamp(row, row);
        for (int measurementIndex = 0; measurementIndex < measurementCount; ++measurementIndex) {
          tablet.addValue("s" + measurementIndex, row, value);
        }
      }

      try (final TsFileWriter writer = new TsFileWriter(nonalignedTsFile)) {
        writer.registerTimeseries(new PartialPath("root.sg.d"), schemaList);
        writer.writeTree(tablet);
      }

      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(
              calculatePipeMaxReaderChunkSizeForSinglePageNonAlignedChunk(nonalignedTsFile));

      int tabletCount = 0;
      int maxMeasurementCount = 0;
      int pointCount = 0;
      try (final TsFileInsertionEventScanParser parser =
          new TsFileInsertionEventScanParser(
              nonalignedTsFile,
              new PrefixTreePattern("root"),
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              null,
              null,
              false)) {
        for (final Pair<Tablet, Boolean> tabletWithIsAligned : parser.toTabletWithIsAligneds()) {
          Assert.assertFalse(tabletWithIsAligned.getRight());
          final Tablet parsedTablet = tabletWithIsAligned.getLeft();
          tabletCount++;
          maxMeasurementCount = Math.max(maxMeasurementCount, parsedTablet.getSchemas().size());
          pointCount += getNonNullSize(parsedTablet);
        }
      }

      Assert.assertTrue(tabletCount > 1);
      Assert.assertTrue(maxMeasurementCount < measurementCount);
      Assert.assertEquals(measurementCount * rowCount, pointCount);
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
      TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(originalPageSizeInByte);
      TSFileDescriptor.getInstance()
          .getConfig()
          .setMaxNumberOfPointsInPage(originalMaxNumberOfPointsInPage);
    }
  }

  @Test
  public void testScanParserSplitAlignedSinglePageChunkByEstimatedPageMemory() throws Exception {
    final long originalPipeMaxReaderChunkSize =
        CommonDescriptor.getInstance().getConfig().getPipeMaxReaderChunkSize();
    final int originalPageSizeInByte =
        TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    final int originalMaxNumberOfPointsInPage =
        TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();

    try {
      TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(64 * 1024);
      TSFileDescriptor.getInstance().getConfig().setMaxNumberOfPointsInPage(10000);

      final int measurementCount = 16;
      final int rowCount = 64;
      final List<IMeasurementSchema> schemaList = new ArrayList<>();
      for (int i = 0; i < measurementCount; ++i) {
        schemaList.add(
            new MeasurementSchema(
                "s" + i, TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4));
      }

      alignedTsFile = new File("aligned-single-page-high-compression.tsfile");
      final Tablet tablet = new Tablet("root.sg.d", schemaList, rowCount);
      final Binary value =
          new Binary(new String(new char[512]).replace('\0', 'a'), TSFileConfig.STRING_CHARSET);
      for (int row = 0; row < rowCount; ++row) {
        tablet.addTimestamp(row, row);
        for (int measurementIndex = 0; measurementIndex < measurementCount; ++measurementIndex) {
          tablet.addValue("s" + measurementIndex, row, value);
        }
      }

      try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
        writer.registerAlignedTimeseries(new PartialPath("root.sg.d"), schemaList);
        writer.writeAligned(tablet);
      }

      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(
              calculatePipeMaxReaderChunkSizeForSinglePageAlignedChunk(alignedTsFile));

      int tabletCount = 0;
      int maxMeasurementCount = 0;
      int pointCount = 0;
      try (final TsFileInsertionEventScanParser parser =
          new TsFileInsertionEventScanParser(
              alignedTsFile,
              new PrefixTreePattern("root"),
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              null,
              null,
              false)) {
        for (final Pair<Tablet, Boolean> tabletWithIsAligned : parser.toTabletWithIsAligneds()) {
          Assert.assertTrue(tabletWithIsAligned.getRight());
          final Tablet parsedTablet = tabletWithIsAligned.getLeft();
          tabletCount++;
          maxMeasurementCount = Math.max(maxMeasurementCount, parsedTablet.getSchemas().size());
          pointCount += getNonNullSize(parsedTablet);
        }
      }

      Assert.assertTrue(tabletCount > 1);
      Assert.assertTrue(maxMeasurementCount < measurementCount);
      Assert.assertEquals(measurementCount * rowCount, pointCount);
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
      TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(originalPageSizeInByte);
      TSFileDescriptor.getInstance()
          .getConfig()
          .setMaxNumberOfPointsInPage(originalMaxNumberOfPointsInPage);
    }
  }

  @Test
  public void testScanParserSplitAlignedMultiPageChunkByEstimatedPageMemory() throws Exception {
    final long originalPipeMaxReaderChunkSize =
        CommonDescriptor.getInstance().getConfig().getPipeMaxReaderChunkSize();
    final int originalPageSizeInByte =
        TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    final int originalMaxNumberOfPointsInPage =
        TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();

    try {
      TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(64 * 1024);
      TSFileDescriptor.getInstance().getConfig().setMaxNumberOfPointsInPage(32);

      final int measurementCount = 16;
      final int rowCount = 64;
      final List<IMeasurementSchema> schemaList = new ArrayList<>();
      for (int i = 0; i < measurementCount; ++i) {
        schemaList.add(
            new MeasurementSchema(
                "s" + i, TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4));
      }

      alignedTsFile = new File("aligned-multi-page-high-compression.tsfile");
      final Tablet tablet = new Tablet("root.sg.d", schemaList, rowCount);
      final Binary value =
          new Binary(new String(new char[512]).replace('\0', 'a'), TSFileConfig.STRING_CHARSET);
      for (int row = 0; row < rowCount; ++row) {
        tablet.addTimestamp(row, row);
        for (int measurementIndex = 0; measurementIndex < measurementCount; ++measurementIndex) {
          tablet.addValue("s" + measurementIndex, row, value);
        }
      }

      try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
        writer.registerAlignedTimeseries(new PartialPath("root.sg.d"), schemaList);
        writer.writeAligned(tablet);
      }

      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(
              calculatePipeMaxReaderChunkSizeForMultiPageAlignedChunk(alignedTsFile));

      int tabletCount = 0;
      int maxMeasurementCount = 0;
      int pointCount = 0;
      try (final TsFileInsertionEventScanParser parser =
          new TsFileInsertionEventScanParser(
              alignedTsFile,
              new PrefixTreePattern("root"),
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              null,
              null,
              false)) {
        for (final Pair<Tablet, Boolean> tabletWithIsAligned : parser.toTabletWithIsAligneds()) {
          Assert.assertTrue(tabletWithIsAligned.getRight());
          final Tablet parsedTablet = tabletWithIsAligned.getLeft();
          tabletCount++;
          maxMeasurementCount = Math.max(maxMeasurementCount, parsedTablet.getSchemas().size());
          pointCount += getNonNullSize(parsedTablet);
        }
      }

      Assert.assertTrue(tabletCount > 1);
      Assert.assertTrue(maxMeasurementCount < measurementCount);
      Assert.assertEquals(measurementCount * rowCount, pointCount);
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
      TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(originalPageSizeInByte);
      TSFileDescriptor.getInstance()
          .getConfig()
          .setMaxNumberOfPointsInPage(originalMaxNumberOfPointsInPage);
    }
  }

  @Test
  public void testScanParserResizesChunkMemoryForFirstAlignedValueChunk() throws Exception {
    final long originalPipeMaxReaderChunkSize =
        PipeConfig.getInstance().getPipeMaxReaderChunkSize();
    final int originalPipeDataStructureTabletSizeInBytes =
        PipeConfig.getInstance().getPipeDataStructureTabletSizeInBytes();
    final int configuredBatchMemorySize = 1024 * 1024;
    CommonDescriptor.getInstance().getConfig().setPipeMaxReaderChunkSize(0);
    CommonDescriptor.getInstance()
        .getConfig()
        .setPipeDataStructureTabletSizeInBytes(configuredBatchMemorySize);

    alignedTsFile = new File("single-aligned-value-chunk.tsfile");
    final List<IMeasurementSchema> schemaList = new ArrayList<>();
    schemaList.add(new MeasurementSchema("s1", TSDataType.INT64));

    final Tablet tablet = new Tablet("root.sg.d", schemaList, 2);
    tablet.addTimestamp(0, 1);
    tablet.addValue("s1", 0, 1L);
    tablet.addTimestamp(1, 2);
    tablet.addValue("s1", 1, 2L);

    try {
      try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
        writer.registerAlignedTimeseries(new PartialPath("root.sg.d"), schemaList);
        writer.writeAligned(tablet);
      }

      try (final TsFileInsertionEventScanParser parser =
          new TsFileInsertionEventScanParser(
              alignedTsFile,
              new PrefixTreePattern("root"),
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              null,
              null,
              false)) {
        Assert.assertTrue(getAllocatedChunkMemory(parser).getMemoryUsageInBytes() > 0);
        Assert.assertTrue(getAllocatedBatchDataMemory(parser).getMemoryUsageInBytes() > 0);
        Assert.assertTrue(
            getAllocatedBatchDataMemory(parser).getMemoryUsageInBytes()
                < configuredBatchMemorySize);
      }
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeDataStructureTabletSizeInBytes(originalPipeDataStructureTabletSizeInBytes);
    }
  }

  @Test
  public void testScanParserDoesNotFlushNarrowAlignedTabletOnMemoryPressure() throws Exception {
    alignedTsFile = new File("scan-aligned-memory-pressure.tsfile");
    final List<IMeasurementSchema> schemaList =
        Arrays.asList(
            new MeasurementSchema("s0", TSDataType.INT64),
            new MeasurementSchema("s1", TSDataType.DOUBLE),
            new MeasurementSchema("s2", TSDataType.STRING));
    try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
      writer.registerAlignedTimeseries(new PartialPath("root.sg.d"), schemaList);
      for (int group = 0; group < 2; ++group) {
        final Tablet tablet = new Tablet("root.sg.d", schemaList, 2);
        for (int row = 0; row < 2; ++row) {
          final long time = group * 10L + row;
          tablet.addTimestamp(row, time);
          tablet.addValue(row, 0, time);
          tablet.addValue(row, 1, time + 0.5D);
          tablet.addValue(row, 2, "v" + time);
        }
        writer.writeAligned(tablet);
        writer.flush();
      }
    }

    try (final TsFileInsertionEventScanParser parser =
        new TsFileInsertionEventScanParser(
            alignedTsFile,
            new PrefixTreePattern("root"),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            false)) {
      final AtomicInteger resizes = new AtomicInteger();
      replaceAllocatedChunkMemory(
          parser,
          new TsFileInsertionEventParserMemoryBlock() {
            private long memoryUsageInBytes;

            @Override
            public long getMemoryUsageInBytes() {
              return memoryUsageInBytes;
            }

            @Override
            public void forceResize(final long newSizeInBytes) {
              if (resizes.incrementAndGet() == 4) {
                throw new PipeRuntimeOutOfMemoryCriticalException("expected chunk oom");
              }
              memoryUsageInBytes = newSizeInBytes;
            }

            @Override
            public void close() {
              memoryUsageInBytes = 0;
            }
          });

      final Iterator<Pair<Tablet, Boolean>> iterator = parser.toTabletWithIsAligneds().iterator();
      int rowCount = 0;
      Assert.assertTrue(iterator.hasNext());
      final Pair<Tablet, Boolean> first = iterator.next();
      rowCount += first.getLeft().getRowSize();
      Assert.assertEquals(schemaList.size(), first.getLeft().getSchemas().size());

      boolean sawMemoryPressure = false;
      try {
        while (iterator.hasNext()) {
          final Pair<Tablet, Boolean> next = iterator.next();
          Assert.assertEquals(schemaList.size(), next.getLeft().getSchemas().size());
          rowCount += next.getLeft().getRowSize();
        }
      } catch (final PipeException e) {
        Assert.assertTrue(LoadTsFileDataTypeConverter.isMemoryPressureException(e));
        sawMemoryPressure = true;
      }
      while (iterator.hasNext()) {
        final Pair<Tablet, Boolean> next = iterator.next();
        Assert.assertEquals(schemaList.size(), next.getLeft().getSchemas().size());
        rowCount += next.getLeft().getRowSize();
      }
      Assert.assertTrue(sawMemoryPressure);
      Assert.assertEquals(4, rowCount);
    }
  }

  @Test
  public void testScanParserMergesBatchedAlignedValueChunkGroups() throws Exception {
    final long originalPipeMaxReaderChunkSize =
        CommonDescriptor.getInstance().getConfig().getPipeMaxReaderChunkSize();
    final int originalPipeDataStructureTabletRowSize =
        CommonDescriptor.getInstance().getConfig().getPipeDataStructureTabletRowSize();

    final int measurementCount = 20;
    final int batchSize = 10;
    final int rowCount = 4;
    final File sourceTsFile = new File("aligned-source-for-batched-layout.tsfile");
    alignedTsFile = new File("aligned-batched-layout.tsfile");

    try {
      CommonDescriptor.getInstance().getConfig().setPipeMaxReaderChunkSize(1024 * 1024L);
      CommonDescriptor.getInstance().getConfig().setPipeDataStructureTabletRowSize(0);

      final List<IMeasurementSchema> schemaList = new ArrayList<>();
      for (int i = 0; i < measurementCount; ++i) {
        schemaList.add(new MeasurementSchema("s" + i, TSDataType.INT64));
      }

      writeAlignedSourceTsFile(sourceTsFile, schemaList, rowCount);
      rewriteAlignedTsFileWithBatchedValueChunks(
          sourceTsFile, alignedTsFile, measurementCount, batchSize);

      int tabletCount = 0;
      int pointCount = 0;
      try (final TsFileInsertionEventScanParser parser =
          new TsFileInsertionEventScanParser(
              alignedTsFile,
              new PrefixTreePattern("root"),
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              null,
              null,
              false)) {
        for (final Pair<Tablet, Boolean> tabletWithIsAligned : parser.toTabletWithIsAligneds()) {
          Assert.assertTrue(tabletWithIsAligned.getRight());
          final Tablet tablet = tabletWithIsAligned.getLeft();
          ++tabletCount;
          Assert.assertEquals(measurementCount, tablet.getSchemas().size());
          Assert.assertEquals(rowCount / 2, tablet.getRowSize());
          pointCount += getNonNullSize(tablet);
        }
      }

      Assert.assertEquals(measurementCount * rowCount, pointCount);
      Assert.assertEquals(2, tabletCount);
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeDataStructureTabletRowSize(originalPipeDataStructureTabletRowSize);
      sourceTsFile.delete();
    }
  }

  @Test
  public void testScanParserFlushesBatchedAlignedValueChunkGroupsByMemoryLimit() throws Exception {
    final long originalPipeMaxReaderChunkSize =
        CommonDescriptor.getInstance().getConfig().getPipeMaxReaderChunkSize();
    final int originalPipeDataStructureTabletRowSize =
        CommonDescriptor.getInstance().getConfig().getPipeDataStructureTabletRowSize();

    final int measurementCount = 20;
    final int batchSize = 10;
    final int rowCount = 4;
    final File sourceTsFile = new File("aligned-source-for-batched-layout-memory-limit.tsfile");
    alignedTsFile = new File("aligned-batched-layout-memory-limit.tsfile");

    try {
      CommonDescriptor.getInstance().getConfig().setPipeDataStructureTabletRowSize(0);

      final List<IMeasurementSchema> schemaList = new ArrayList<>();
      for (int i = 0; i < measurementCount; ++i) {
        schemaList.add(new MeasurementSchema("s" + i, TSDataType.INT64));
      }

      writeAlignedSourceTsFile(sourceTsFile, schemaList, rowCount);
      rewriteAlignedTsFileWithBatchedValueChunks(
          sourceTsFile, alignedTsFile, measurementCount, batchSize);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(
              calculateFirstBatchedAlignedValueChunkGroupMemoryLimit(alignedTsFile, batchSize));

      int tabletCount = 0;
      int maxMeasurementCount = 0;
      int pointCount = 0;
      try (final TsFileInsertionEventScanParser parser =
          new TsFileInsertionEventScanParser(
              alignedTsFile,
              new PrefixTreePattern("root"),
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              null,
              null,
              false)) {
        for (final Pair<Tablet, Boolean> tabletWithIsAligned : parser.toTabletWithIsAligneds()) {
          Assert.assertTrue(tabletWithIsAligned.getRight());
          final Tablet tablet = tabletWithIsAligned.getLeft();
          ++tabletCount;
          maxMeasurementCount = Math.max(maxMeasurementCount, tablet.getSchemas().size());
          Assert.assertTrue(tablet.getSchemas().size() <= batchSize);
          Assert.assertEquals(rowCount / 2, tablet.getRowSize());
          pointCount += getNonNullSize(tablet);
        }
      }

      Assert.assertEquals(batchSize, maxMeasurementCount);
      Assert.assertEquals(measurementCount * rowCount, pointCount);
      Assert.assertEquals(measurementCount / batchSize * 2, tabletCount);
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeDataStructureTabletRowSize(originalPipeDataStructureTabletRowSize);
      sourceTsFile.delete();
    }
  }

  @Test
  public void testTabletMemoryEstimateCountsThePayloadOfBinaryColumnsOnce() {
    final int originalPipeDataStructureTabletRowSize =
        CommonDescriptor.getInstance().getConfig().getPipeDataStructureTabletRowSize();

    try {
      // A single row per tablet makes the estimated memory the memory of one row
      CommonDescriptor.getInstance().getConfig().setPipeDataStructureTabletRowSize(1);

      final Pair<Integer, Integer> estimate =
          PipeMemoryWeightUtil.calculateTabletRowCountAndMemory(
              Arrays.asList(TSDataType.STRING, TSDataType.TEXT, TSDataType.TEXT),
              1,
              // 2000 bytes of text values over 100 rows, so 20 bytes per row in total
              2000,
              100,
              100);

      Assert.assertEquals(Integer.valueOf(1), estimate.getLeft());
      // 8 bytes of timestamp, 8 bytes of tag reference, 20 bytes of text payload of both columns,
      // and the object overhead of one value per text column. The payload must not be counted twice
      Assert.assertEquals(8L + 8 + 20 + 2 * 40, estimate.getRight().longValue());
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeDataStructureTabletRowSize(originalPipeDataStructureTabletRowSize);
    }
  }

  @Test
  public void testPipeTabletRowSizeCanBeDisabledByNonPositiveValue() {
    final int originalPipeDataStructureTabletRowSize =
        CommonDescriptor.getInstance().getConfig().getPipeDataStructureTabletRowSize();
    final int originalPipeDataStructureTabletSizeInBytes =
        CommonDescriptor.getInstance().getConfig().getPipeDataStructureTabletSizeInBytes();

    try {
      CommonDescriptor.getInstance().getConfig().setPipeDataStructureTabletSizeInBytes(1024 * 1024);

      final BatchData batchData = new BatchData(TSDataType.INT64);
      for (int i = 0; i < 1000; ++i) {
        batchData.putAnObject(i, (long) i);
      }

      CommonDescriptor.getInstance().getConfig().setPipeDataStructureTabletRowSize(2);
      final int rowCountWithLimit =
          PipeMemoryWeightUtil.calculateTabletRowCountAndMemory(batchData).getLeft();

      CommonDescriptor.getInstance().getConfig().setPipeDataStructureTabletRowSize(0);
      final int rowCountWithoutLimit =
          PipeMemoryWeightUtil.calculateTabletRowCountAndMemory(batchData).getLeft();

      CommonDescriptor.getInstance().getConfig().setPipeDataStructureTabletRowSize(-1);
      final int rowCountWithNegativeLimit =
          PipeMemoryWeightUtil.calculateTabletRowCountAndMemory(batchData).getLeft();

      Assert.assertEquals(rowCountWithoutLimit, rowCountWithNegativeLimit);
      Assert.assertEquals(2, rowCountWithLimit);
      Assert.assertTrue(rowCountWithoutLimit > rowCountWithLimit);
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeDataStructureTabletRowSize(originalPipeDataStructureTabletRowSize);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeDataStructureTabletSizeInBytes(originalPipeDataStructureTabletSizeInBytes);
    }
  }

  @Test
  public void testQueryParserSkipsUnnecessaryBitMaps() throws Exception {
    testTreeParserSkipsUnnecessaryBitMaps(true);
  }

  @Test
  public void testScanParserSkipsUnnecessaryBitMaps() throws Exception {
    testTreeParserSkipsUnnecessaryBitMaps(false);
  }

  @Test
  public void testTableParserSkipsUnnecessaryBitMaps() throws Exception {
    final long originalPipeMaxReaderChunkSize =
        PipeConfig.getInstance().getPipeMaxReaderChunkSize();
    CommonDescriptor.getInstance()
        .getConfig()
        .setPipeMaxReaderChunkSize(BITMAP_TEST_PIPE_MAX_READER_CHUNK_SIZE);

    try {
      alignedTsFile = new File("table-parser-bitmap.tsfile");
      if (alignedTsFile.exists()) {
        Assert.assertTrue(alignedTsFile.delete());
      }

      final List<IMeasurementSchema> schemaList =
          Arrays.asList(
              new MeasurementSchema("tag0", TSDataType.STRING),
              new MeasurementSchema("dense", TSDataType.INT64),
              new MeasurementSchema("sparse", TSDataType.INT64));
      final List<String> columnNameList = Arrays.asList("tag0", "dense", "sparse");
      final List<TSDataType> dataTypeList =
          Arrays.asList(TSDataType.STRING, TSDataType.INT64, TSDataType.INT64);
      final List<ColumnCategory> columnCategoryList =
          Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD, ColumnCategory.FIELD);

      final Tablet tablet =
          new Tablet("bitmap_table", columnNameList, dataTypeList, columnCategoryList, 2);
      for (int rowIndex = 0; rowIndex < 2; ++rowIndex) {
        tablet.addTimestamp(rowIndex, rowIndex);
        tablet.addValue(rowIndex, 0, "tag-value");
        tablet.addValue(rowIndex, 1, (long) rowIndex);
        tablet.addValue("sparse", rowIndex, rowIndex == 0 ? 100L : null);
      }

      try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
        writer.registerTableSchema(new TableSchema("bitmap_table", schemaList, columnCategoryList));
        writer.writeTable(tablet);
      }

      try (final TsFileInsertionEventTableParser parser =
          new TsFileInsertionEventTableParser(
              alignedTsFile,
              new TablePattern(true, null, null),
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              null,
              null,
              null,
              false)) {
        final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();
        Assert.assertTrue(iterator.hasNext());
        Tablet parsedTablet = ((PipeRawTabletInsertionEvent) iterator.next()).convertToTablet();
        if (parsedTablet.getSchemas().size() == 3) {
          assertBitMapExistence(parsedTablet, false, false, true);
          Assert.assertTrue(parsedTablet.isNull(1, 2));
          Assert.assertFalse(iterator.hasNext());
        } else {
          if (parsedTablet.getSchemas().get(1).getMeasurementName().equals("dense")) {
            Assert.assertNull(parsedTablet.getBitMaps());
          } else {
            Assert.assertTrue(parsedTablet.isNull(1, 1));
          }
          while (iterator.hasNext()) {
            parsedTablet = ((PipeRawTabletInsertionEvent) iterator.next()).convertToTablet();
            if (parsedTablet.getSchemas().get(1).getMeasurementName().equals("dense")) {
              Assert.assertNull(parsedTablet.getBitMaps());
            } else {
              Assert.assertTrue(parsedTablet.isNull(1, 1));
            }
          }
        }
      }
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
    }
  }

  @Test
  public void testTableParserWithTablePatternReportsLastNonEmptyTablet() throws Exception {
    final int originalPipeDataStructureTabletRowSize =
        PipeConfig.getInstance().getPipeDataStructureTabletRowSize();
    CommonDescriptor.getInstance().getConfig().setPipeDataStructureTabletRowSize(2);

    try {
      alignedTsFile = new File("table-parser-table-pattern.tsfile");
      if (alignedTsFile.exists()) {
        Assert.assertTrue(alignedTsFile.delete());
      }

      final List<IMeasurementSchema> schemaList =
          Arrays.asList(
              new MeasurementSchema("tag0", TSDataType.STRING),
              new MeasurementSchema("s0", TSDataType.INT64));
      final List<String> columnNameList = Arrays.asList("tag0", "s0");
      final List<TSDataType> dataTypeList = Arrays.asList(TSDataType.STRING, TSDataType.INT64);
      final List<ColumnCategory> columnCategoryList =
          Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD);

      try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
        writer.registerTableSchema(new TableSchema("test", schemaList, columnCategoryList));
        writer.registerTableSchema(new TableSchema("test1", schemaList, columnCategoryList));
        writer.writeTable(
            generateSimpleTableTablet(
                "test", columnNameList, dataTypeList, columnCategoryList, "ignored", 0, 2));
        writer.writeTable(
            generateSimpleTableTablet(
                "test1", columnNameList, dataTypeList, columnCategoryList, "matched", 3, 4));
        writer.writeTable(
            generateSimpleTableTablet(
                "test1", columnNameList, dataTypeList, columnCategoryList, "unmatched", 2, 10));
      }

      try (final TsFileInsertionEventTableParser parser =
          new TsFileInsertionEventTableParser(
              alignedTsFile,
              new TablePattern(true, null, "test1"),
              3,
              5,
              null,
              null,
              null,
              false)) {
        final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();
        int rowCount = 0;
        PipeRawTabletInsertionEvent lastEvent = null;
        while (iterator.hasNext()) {
          final PipeRawTabletInsertionEvent event = (PipeRawTabletInsertionEvent) iterator.next();
          final Tablet tablet = event.convertToTablet();
          Assert.assertEquals("test1", tablet.getTableName());
          Assert.assertFalse(PipeRawTabletInsertionEvent.isTabletEmpty(tablet));
          rowCount += tablet.getRowSize();
          if (lastEvent != null) {
            Assert.assertFalse(lastEvent.isNeedToReport());
          }
          lastEvent = event;
        }

        Assert.assertEquals(2, rowCount);
        Assert.assertNotNull(lastEvent);
        Assert.assertTrue(lastEvent.isNeedToReport());
      }
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeDataStructureTabletRowSize(originalPipeDataStructureTabletRowSize);
    }
  }

  @Test
  public void testTableParserPrunesPagesAndFillsTypedColumns() throws Exception {
    final int originalPageSizeInByte =
        TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    final long originalPipeMaxReaderChunkSize =
        PipeConfig.getInstance().getPipeMaxReaderChunkSize();
    TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(8 * 1024);
    CommonDescriptor.getInstance().getConfig().setPipeMaxReaderChunkSize(1024 * 1024L);

    try {
      generatePruneTableTsFile();

      // The whole file, which means no page is pruned
      assertTableParserParsedRows(0, PRUNE_ROW_COUNT - 1);

      // A range that only covers the tail of every device, the pages before it should be pruned
      assertTableParserParsedRows(PRUNE_ROW_COUNT - 200, PRUNE_ROW_COUNT - 1);

      // A range that is in the middle of a page
      assertTableParserParsedRows(PRUNE_ROW_COUNT / 2, PRUNE_ROW_COUNT / 2 + 10);
    } finally {
      TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(originalPageSizeInByte);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
    }
  }

  @Test
  public void testTableParserAppliesModsWhileCopyingSegments() throws Exception {
    final int originalPageSizeInByte =
        TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    final long originalPipeMaxReaderChunkSize =
        PipeConfig.getInstance().getPipeMaxReaderChunkSize();
    TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(8 * 1024);
    CommonDescriptor.getInstance().getConfig().setPipeMaxReaderChunkSize(1024 * 1024L);

    // The mods file must be named after the tsfile, so it can only be written once the tsfile
    // exists
    final long deletedFrom = 1000;
    final long deletedTo = 1200;
    try {
      generatePruneTableTsFile();
      try (final ModificationFile modificationFile =
          new ModificationFile(ModificationFile.getExclusiveMods(alignedTsFile), false)) {
        modificationFile.write(
            new TableDeletionEntry(
                new DeletionPredicate(
                    "prune_table",
                    new TagPredicate.SegmentExactMatch("d0", 1),
                    Collections.singletonList("s1")),
                new TimeRange(deletedFrom, deletedTo)));
      }

      // The s1 column of the first device is deleted in [deletedFrom, deletedTo], but the rows are
      // kept because s0 is never null
      assertTableParserParsedRows(0, PRUNE_ROW_COUNT - 1, true, deletedFrom, deletedTo);
      assertTableParserParsedRows(
          PRUNE_ROW_COUNT - 400, PRUNE_ROW_COUNT - 1, true, deletedFrom, deletedTo);
    } finally {
      TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(originalPageSizeInByte);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
    }
  }

  @Test
  public void testTableParserCopiesColumnsWhenEveryFieldContainsNulls() throws Exception {
    final int originalPageSizeInByte =
        TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    final long originalPipeMaxReaderChunkSize =
        PipeConfig.getInstance().getPipeMaxReaderChunkSize();
    TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(8 * 1024);
    CommonDescriptor.getInstance().getConfig().setPipeMaxReaderChunkSize(1024 * 1024L);

    // Every field of the table may be null, and some rows have no value at all. No row may be
    // dropped, because a row of a table without mods is kept even when all of its fields are null
    final int rowCount = 1000;
    try {
      alignedTsFile = new File("table-parser-null-fields.tsfile");
      if (alignedTsFile.exists()) {
        Assert.assertTrue(alignedTsFile.delete());
      }

      final List<IMeasurementSchema> schemaList =
          Arrays.asList(
              new MeasurementSchema(
                  "tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema("s1", TSDataType.INT32, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema("s2", TSDataType.DOUBLE, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema("s3", TSDataType.TEXT, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema("s4", TSDataType.FLOAT, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema(
                  "s5", TSDataType.BOOLEAN, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema("s6", TSDataType.DATE, TSEncoding.PLAIN, CompressionType.LZ4));
      final List<String> columnNameList =
          Arrays.asList("tag0", "s0", "s1", "s2", "s3", "s4", "s5", "s6");
      final List<TSDataType> dataTypeList =
          Arrays.asList(
              TSDataType.STRING,
              TSDataType.INT64,
              TSDataType.INT32,
              TSDataType.DOUBLE,
              TSDataType.TEXT,
              TSDataType.FLOAT,
              TSDataType.BOOLEAN,
              TSDataType.DATE);
      final List<ColumnCategory> columnCategoryList =
          Arrays.asList(
              ColumnCategory.TAG,
              ColumnCategory.FIELD,
              ColumnCategory.FIELD,
              ColumnCategory.FIELD,
              ColumnCategory.FIELD,
              ColumnCategory.FIELD,
              ColumnCategory.FIELD,
              ColumnCategory.FIELD);

      try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
        writer.registerTableSchema(new TableSchema("null_table", schemaList, columnCategoryList));
        final Tablet tablet =
            new Tablet("null_table", columnNameList, dataTypeList, columnCategoryList, 128);
        for (int row = 0; row < rowCount; ++row) {
          int rowIndex = tablet.getRowSize();
          if (rowIndex == tablet.getMaxRowNumber()) {
            writer.writeTable(tablet);
            tablet.reset();
            rowIndex = 0;
          }
          tablet.addTimestamp(rowIndex, row);
          tablet.addValue(rowIndex, 0, "d0");
          tablet.addValue(rowIndex, 1, (long) row);
          tablet.addValue(rowIndex, 2, row);
          tablet.addValue(rowIndex, 3, row / 2.0);
          tablet.addValue(rowIndex, 4, "v" + row);
          tablet.addValue(rowIndex, 5, (float) row);
          tablet.addValue(rowIndex, 6, (row & 1) == 0);
          tablet.addValue(rowIndex, 7, dateOf(row));
          for (int fieldIndex = 0; fieldIndex < 7; ++fieldIndex) {
            if (isNullCell(row, fieldIndex)) {
              markNullValue(tablet, rowIndex, fieldIndex + 1);
            }
          }
        }
        if (tablet.getRowSize() > 0) {
          writer.writeTable(tablet);
        }
      }

      try (final TsFileInsertionEventTableParser parser =
          new TsFileInsertionEventTableParser(
              alignedTsFile,
              new TablePattern(true, null, null),
              0,
              rowCount - 1,
              null,
              null,
              null,
              false)) {
        final Set<Long> times = new HashSet<>();
        final Map<String, Map<Long, Boolean>> cells = new HashMap<>();
        for (final TabletInsertionEvent event : parser.toTabletInsertionEvents()) {
          final Tablet tablet = ((PipeRawTabletInsertionEvent) event).convertToTablet();
          final List<String> columnNames = new ArrayList<>();
          for (final IMeasurementSchema schema : tablet.getSchemas()) {
            columnNames.add(schema.getMeasurementName());
          }
          Assert.assertEquals("tag0", columnNames.get(0));

          for (int rowIndex = 0; rowIndex < tablet.getRowSize(); ++rowIndex) {
            final long time = tablet.getTimestamp(rowIndex);
            times.add(time);
            for (int columnIndex = 1; columnIndex < columnNames.size(); ++columnIndex) {
              final String columnName = columnNames.get(columnIndex);
              final int fieldIndex = Integer.parseInt(columnName.substring(1));
              final Boolean parsedNull = tablet.isNull(rowIndex, columnIndex);
              Assert.assertNull(
                  "Every cell must be parsed exactly once.",
                  cells.computeIfAbsent(columnName, name -> new HashMap<>()).put(time, parsedNull));
              if (parsedNull) {
                continue;
              }
              switch (fieldIndex) {
                case 0:
                  Assert.assertEquals(time, ((long[]) tablet.getValues()[columnIndex])[rowIndex]);
                  break;
                case 1:
                  Assert.assertEquals(
                      (int) time, ((int[]) tablet.getValues()[columnIndex])[rowIndex]);
                  break;
                case 2:
                  Assert.assertEquals(
                      time / 2.0, ((double[]) tablet.getValues()[columnIndex])[rowIndex], 0.0);
                  break;
                case 3:
                  Assert.assertEquals(
                      "v" + time, String.valueOf(tablet.getValue(rowIndex, columnIndex)));
                  break;
                case 4:
                  Assert.assertEquals(
                      (float) time, ((float[]) tablet.getValues()[columnIndex])[rowIndex], 0.0f);
                  break;
                case 5:
                  Assert.assertEquals(
                      (time & 1) == 0, ((boolean[]) tablet.getValues()[columnIndex])[rowIndex]);
                  break;
                default:
                  Assert.assertEquals(
                      dateOf(time), ((LocalDate[]) tablet.getValues()[columnIndex])[rowIndex]);
                  break;
              }
            }
          }
        }

        // The rows that have no value at all still reach the tablet
        Assert.assertEquals(rowCount, times.size());
        for (int row = 0; row < rowCount; ++row) {
          Assert.assertTrue(times.contains((long) row));
        }

        for (final String columnName : Arrays.asList("s0", "s1", "s2", "s3", "s4", "s5", "s6")) {
          final int fieldIndex = Integer.parseInt(columnName.substring(1));
          final Map<Long, Boolean> column = cells.get(columnName);
          Assert.assertNotNull(column);
          Assert.assertEquals(rowCount, column.size());
          for (int row = 0; row < rowCount; ++row) {
            Assert.assertEquals(
                "Unexpected null mark of " + columnName + " at " + row,
                Boolean.valueOf(isNullCell(row, fieldIndex)),
                column.get((long) row));
          }
        }
      }
    } finally {
      TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(originalPageSizeInByte);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
    }
  }

  /**
   * A tag may be null: the device id carries a null segment for it, and the parser has to keep the
   * cell null (the bitmap) instead of losing the row or writing a wrong typed value.
   */
  @Test
  public void testTableParserKeepsNullTags() throws Exception {
    alignedTsFile = new File("table-parser-null-tag.tsfile");
    deleteTsFileAndMods(alignedTsFile);

    try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
      writer.registerTableSchema(
          new TableSchema(
              "null_tag_table",
              Arrays.asList(
                  new MeasurementSchema(
                      "tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4),
                  new MeasurementSchema(
                      "tag1", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4),
                  new MeasurementSchema(
                      "s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4)),
              Arrays.asList(ColumnCategory.TAG, ColumnCategory.TAG, ColumnCategory.FIELD)));
      final Tablet tablet =
          new Tablet(
              "null_tag_table",
              Arrays.asList("tag0", "tag1", "s0"),
              Arrays.asList(TSDataType.STRING, TSDataType.STRING, TSDataType.INT64),
              Arrays.asList(ColumnCategory.TAG, ColumnCategory.TAG, ColumnCategory.FIELD),
              4);
      for (int row = 0; row < 4; ++row) {
        tablet.addTimestamp(row, row);
        tablet.addValue(row, 0, "d0");
        tablet.addValue(row, 1, (String) null);
        tablet.addValue(row, 2, (long) row);
      }
      writer.writeTable(tablet);
    }

    try (final TsFileInsertionEventTableParser parser =
        new TsFileInsertionEventTableParser(
            alignedTsFile,
            new TablePattern(true, null, null),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            null,
            true)) {
      long rowCount = 0;
      long nullTagRows = 0;
      for (final TabletInsertionEvent event : parser.toTabletInsertionEvents()) {
        final Tablet tablet = ((PipeRawTabletInsertionEvent) event).convertToTablet();
        rowCount += tablet.getRowSize();
        for (int row = 0; row < tablet.getRowSize(); ++row) {
          if (tablet.isNull(row, 1)) {
            ++nullTagRows;
          }
        }
      }
      Assert.assertEquals(4, rowCount);
      Assert.assertEquals(4, nullTagRows);
    }
  }

  /**
   * The table model only accepts STRING tag columns (see TableHeaderSchemaValidator) and the device
   * id encodes a tag as the string form of its value, so a TsFile that carries a tag of another
   * type cannot be restored here: the parser reports it instead of writing a value of the wrong
   * type.
   */
  @Test
  public void testTableParserRejectsATagColumnThatIsNotString() throws Exception {
    alignedTsFile = new File("table-parser-numeric-tag.tsfile");
    deleteTsFileAndMods(alignedTsFile);

    try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
      writer.registerTableSchema(
          new TableSchema(
              "numeric_tag_table",
              Arrays.asList(
                  new MeasurementSchema(
                      "tag0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4),
                  new MeasurementSchema(
                      "s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4)),
              Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD)));
      final Tablet tablet =
          new Tablet(
              "numeric_tag_table",
              Arrays.asList("tag0", "s0"),
              Arrays.asList(TSDataType.INT64, TSDataType.INT64),
              Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD),
              4);
      for (int row = 0; row < 4; ++row) {
        tablet.addTimestamp(row, row);
        tablet.addValue(row, 0, 5L);
        tablet.addValue(row, 1, (long) row);
      }
      writer.writeTable(tablet);
    }

    try (final TsFileInsertionEventTableParser parser =
        new TsFileInsertionEventTableParser(
            alignedTsFile,
            new TablePattern(true, null, null),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            null,
            true)) {
      final PipeException exception =
          Assert.assertThrows(
              PipeException.class, () -> parser.toTabletInsertionEvents().iterator().hasNext());
      // The message may be wrapped by the iterator of the parser, so the whole chain is checked
      boolean reported = false;
      for (Throwable cause = exception; cause != null; cause = cause.getCause()) {
        if (cause.getMessage() != null && cause.getMessage().contains("STRING")) {
          reported = true;
          break;
        }
      }
      Assert.assertTrue(reported);
    }
  }

  @Test
  public void testTableParserKeepsRowsThatOnlyCarryTags() throws Exception {
    alignedTsFile = new File("table-parser-tag-only.tsfile");
    deleteTsFileAndMods(alignedTsFile);

    final List<IMeasurementSchema> schemaList =
        Arrays.asList(
            new MeasurementSchema("tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4),
            new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
    final List<ColumnCategory> columnCategoryList =
        Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD);
    try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
      writer.registerTableSchema(new TableSchema("tag_only_table", schemaList, columnCategoryList));
      // The rows carry the tags only, so the chunk group holds the time chunk and no value chunk
      final Tablet tablet =
          new Tablet(
              "tag_only_table",
              Collections.singletonList("tag0"),
              Collections.singletonList(TSDataType.STRING),
              Collections.singletonList(ColumnCategory.TAG),
              3);
      for (int row = 0; row < 3; ++row) {
        tablet.addTimestamp(row, row);
        tablet.addValue(row, 0, "d0");
      }
      writer.writeTable(tablet);
    }

    try (final TsFileInsertionEventTableParser parser =
        new TsFileInsertionEventTableParser(
            alignedTsFile,
            new TablePattern(true, null, null),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            null,
            true)) {
      long rowCount = 0;
      for (final TabletInsertionEvent event : parser.toTabletInsertionEvents()) {
        rowCount += ((PipeRawTabletInsertionEvent) event).convertToTablet().getRowSize();
      }
      // A query returns the rows with every field null, so the parser emits them instead of
      // dropping the chunk group that carries no value chunk
      Assert.assertEquals(3, rowCount);
    }
  }

  @Test
  public void testTableParserKeepsRowsDeletedByEveryField() throws Exception {
    final int originalPageSizeInByte =
        TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    final long originalPipeMaxReaderChunkSize =
        PipeConfig.getInstance().getPipeMaxReaderChunkSize();
    TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(8 * 1024);
    CommonDescriptor.getInstance().getConfig().setPipeMaxReaderChunkSize(1024 * 1024L);

    final int rowCount = 1000;
    final long allDeletedFrom = 300;
    final long allDeletedTo = 400;
    final long oneDeletedFrom = 600;
    final long oneDeletedTo = 700;
    try {
      alignedTsFile = new File("table-parser-mods-all-fields.tsfile");
      deleteTsFileAndMods(alignedTsFile);

      final List<IMeasurementSchema> schemaList =
          Arrays.asList(
              new MeasurementSchema(
                  "tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
      final List<String> columnNameList = Arrays.asList("tag0", "s0", "s1");
      final List<TSDataType> dataTypeList =
          Arrays.asList(TSDataType.STRING, TSDataType.INT64, TSDataType.INT64);
      final List<ColumnCategory> columnCategoryList =
          Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD, ColumnCategory.FIELD);

      try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
        writer.registerTableSchema(new TableSchema("mods_table", schemaList, columnCategoryList));
        final Tablet tablet =
            new Tablet("mods_table", columnNameList, dataTypeList, columnCategoryList, 128);
        for (int row = 0; row < rowCount; ++row) {
          int rowIndex = tablet.getRowSize();
          if (rowIndex == tablet.getMaxRowNumber()) {
            writer.writeTable(tablet);
            tablet.reset();
            rowIndex = 0;
          }
          tablet.addTimestamp(rowIndex, row);
          tablet.addValue(rowIndex, 0, "d0");
          tablet.addValue(rowIndex, 1, (long) row);
          tablet.addValue(rowIndex, 2, (long) row * 2);
        }
        if (tablet.getRowSize() > 0) {
          writer.writeTable(tablet);
        }
      }

      try (final ModificationFile modificationFile =
          new ModificationFile(ModificationFile.getExclusiveMods(alignedTsFile), false)) {
        // Every field of [allDeletedFrom, allDeletedTo] is deleted, but by modifications that are
        // restricted to those measurements. The time column is not deleted by them, so the rows
        // still exist for a query and are kept with all of their cells marked null
        for (final String measurement : Arrays.asList("s0", "s1")) {
          modificationFile.write(
              new TableDeletionEntry(
                  new DeletionPredicate(
                      "mods_table",
                      new TagPredicate.SegmentExactMatch("d0", 1),
                      Collections.singletonList(measurement)),
                  new TimeRange(allDeletedFrom, allDeletedTo)));
        }
        // Only one field of [oneDeletedFrom, oneDeletedTo] is deleted, so those rows are kept with
        // a null in that field
        modificationFile.write(
            new TableDeletionEntry(
                new DeletionPredicate(
                    "mods_table",
                    new TagPredicate.SegmentExactMatch("d0", 1),
                    Collections.singletonList("s0")),
                new TimeRange(oneDeletedFrom, oneDeletedTo)));
      }

      try (final TsFileInsertionEventTableParser parser =
          new TsFileInsertionEventTableParser(
              alignedTsFile,
              new TablePattern(true, null, null),
              0,
              rowCount - 1,
              null,
              null,
              null,
              true)) {
        final Set<Long> times = new HashSet<>();
        final Set<Long> firstFieldTimes = new HashSet<>();
        final Set<Long> secondFieldTimes = new HashSet<>();
        for (final TabletInsertionEvent event : parser.toTabletInsertionEvents()) {
          final Tablet tablet = ((PipeRawTabletInsertionEvent) event).convertToTablet();
          final List<String> columnNames = new ArrayList<>();
          for (final IMeasurementSchema schema : tablet.getSchemas()) {
            columnNames.add(schema.getMeasurementName());
          }
          final int firstFieldIndex = columnNames.indexOf("s0");
          final int secondFieldIndex = columnNames.indexOf("s1");

          for (int rowIndex = 0; rowIndex < tablet.getRowSize(); ++rowIndex) {
            final long time = tablet.getTimestamp(rowIndex);
            times.add(time);
            final boolean everyFieldDeleted = time >= allDeletedFrom && time <= allDeletedTo;

            if (firstFieldIndex >= 0) {
              if (everyFieldDeleted || (time >= oneDeletedFrom && time <= oneDeletedTo)) {
                Assert.assertTrue(tablet.isNull(rowIndex, firstFieldIndex));
              } else {
                Assert.assertFalse(tablet.isNull(rowIndex, firstFieldIndex));
                Assert.assertEquals(time, ((long[]) tablet.getValues()[firstFieldIndex])[rowIndex]);
                Assert.assertTrue(firstFieldTimes.add(time));
              }
            }
            if (secondFieldIndex >= 0) {
              if (everyFieldDeleted) {
                Assert.assertTrue(tablet.isNull(rowIndex, secondFieldIndex));
              } else {
                Assert.assertFalse(tablet.isNull(rowIndex, secondFieldIndex));
                Assert.assertEquals(
                    time * 2, ((long[]) tablet.getValues()[secondFieldIndex])[rowIndex]);
                Assert.assertTrue(secondFieldTimes.add(time));
              }
            }
          }
        }

        // A table model read keeps the rows whose cells are all null or deleted (TableChunkReader),
        // so the timestamps and the tags of those rows are emitted as well
        Assert.assertEquals(rowCount, times.size());
        for (int row = 0; row < rowCount; ++row) {
          Assert.assertTrue("Missing row " + row, times.contains((long) row));
        }
        Assert.assertEquals(
            rowCount
                - (int) (allDeletedTo - allDeletedFrom + 1)
                - (int) (oneDeletedTo - oneDeletedFrom + 1),
            firstFieldTimes.size());
        Assert.assertEquals(
            rowCount - (int) (allDeletedTo - allDeletedFrom + 1), secondFieldTimes.size());
      }
    } finally {
      TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(originalPageSizeInByte);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
    }
  }

  @Test
  public void testTableParserDropsRowsDeletedAsAWhole() throws Exception {
    final int originalPageSizeInByte =
        TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(8 * 1024);

    final int rowCount = 1000;
    final long deletedFrom = 300;
    final long deletedTo = 400;
    try {
      alignedTsFile = new File("table-parser-mods-whole-rows.tsfile");
      deleteTsFileAndMods(alignedTsFile);

      final List<IMeasurementSchema> schemaList =
          Arrays.asList(
              new MeasurementSchema(
                  "tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
      final List<String> columnNameList = Arrays.asList("tag0", "s0", "s1");
      final List<TSDataType> dataTypeList =
          Arrays.asList(TSDataType.STRING, TSDataType.INT64, TSDataType.INT64);
      final List<ColumnCategory> columnCategoryList =
          Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD, ColumnCategory.FIELD);

      try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
        writer.registerTableSchema(new TableSchema("mods_table", schemaList, columnCategoryList));
        final Tablet tablet =
            new Tablet("mods_table", columnNameList, dataTypeList, columnCategoryList, 128);
        for (int row = 0; row < rowCount; ++row) {
          int rowIndex = tablet.getRowSize();
          if (rowIndex == tablet.getMaxRowNumber()) {
            writer.writeTable(tablet);
            tablet.reset();
            rowIndex = 0;
          }
          tablet.addTimestamp(rowIndex, row);
          tablet.addValue(rowIndex, 0, "d0");
          tablet.addValue(rowIndex, 1, (long) row);
          tablet.addValue(rowIndex, 2, (long) row * 2);
        }
        if (tablet.getRowSize() > 0) {
          writer.writeTable(tablet);
        }
      }

      try (final ModificationFile modificationFile =
          new ModificationFile(ModificationFile.getExclusiveMods(alignedTsFile), false)) {
        // The modification is not restricted to some measurements, so it deletes the rows as a
        // whole, the time column included. A query does not return those rows at all, so the
        // parser must not emit them either
        modificationFile.write(
            new TableDeletionEntry(
                new DeletionPredicate(
                    "mods_table",
                    new TagPredicate.SegmentExactMatch("d0", 1),
                    Collections.emptyList()),
                new TimeRange(deletedFrom, deletedTo)));
      }

      try (final TsFileInsertionEventTableParser parser =
          new TsFileInsertionEventTableParser(
              alignedTsFile,
              new TablePattern(true, null, null),
              0,
              rowCount - 1,
              null,
              null,
              null,
              true)) {
        final Set<Long> times = new HashSet<>();
        for (final TabletInsertionEvent event : parser.toTabletInsertionEvents()) {
          final Tablet tablet = ((PipeRawTabletInsertionEvent) event).convertToTablet();
          final List<String> columnNames = new ArrayList<>();
          for (final IMeasurementSchema schema : tablet.getSchemas()) {
            columnNames.add(schema.getMeasurementName());
          }
          final int firstFieldIndex = columnNames.indexOf("s0");
          final int secondFieldIndex = columnNames.indexOf("s1");

          for (int rowIndex = 0; rowIndex < tablet.getRowSize(); ++rowIndex) {
            final long time = tablet.getTimestamp(rowIndex);
            Assert.assertTrue(
                "Row " + time + " is deleted", time < deletedFrom || time > deletedTo);
            Assert.assertTrue(times.add(time));

            // The rows that are not deleted keep every one of their cells
            if (firstFieldIndex >= 0) {
              Assert.assertFalse(tablet.isNull(rowIndex, firstFieldIndex));
              Assert.assertEquals(time, ((long[]) tablet.getValues()[firstFieldIndex])[rowIndex]);
            }
            if (secondFieldIndex >= 0) {
              Assert.assertFalse(tablet.isNull(rowIndex, secondFieldIndex));
              Assert.assertEquals(
                  time * 2, ((long[]) tablet.getValues()[secondFieldIndex])[rowIndex]);
            }
          }
        }

        Assert.assertEquals(rowCount - (int) (deletedTo - deletedFrom + 1), times.size());
        for (long row = 0; row < rowCount; ++row) {
          if (row < deletedFrom || row > deletedTo) {
            Assert.assertTrue("Missing row " + row, times.contains(row));
          }
        }
      }
    } finally {
      TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(originalPageSizeInByte);
    }
  }

  @Test
  public void testTableParserDropsRowsDeletedByTableDeletes() throws Exception {
    final int originalPageSizeInByte =
        TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(8 * 1024);

    // The deletes of the table model are not restricted to some measurements, so they delete the
    // rows as a whole. The ranges below are the ones of the table model pipe IT, and the expected
    // row counts are the counts that a query on the source returns
    final int rowCount = 11000;
    final Map<String, long[]> deletedRanges = new LinkedHashMap<>();
    deletedRanges.put("t10", new long[] {0, 9999});
    deletedRanges.put("t11", new long[] {0, 10999});
    deletedRanges.put("t12", new long[] {5000, 10099});
    deletedRanges.put("t13", new long[] {0, 9999});
    deletedRanges.put("t14", new long[] {10000, 10999});
    final Map<String, Integer> expectedRowCounts = new LinkedHashMap<>();
    expectedRowCounts.put("t10", 1000);
    expectedRowCounts.put("t11", 0);
    expectedRowCounts.put("t12", 5900);
    expectedRowCounts.put("t13", 1000);
    expectedRowCounts.put("t14", 10000);

    try {
      alignedTsFile = new File("table-parser-mods-table-deletes.tsfile");
      deleteTsFileAndMods(alignedTsFile);

      final List<IMeasurementSchema> schemaList =
          Arrays.asList(
              new MeasurementSchema(
                  "tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
      final List<String> columnNameList = Arrays.asList("tag0", "s0", "s1");
      final List<TSDataType> dataTypeList =
          Arrays.asList(TSDataType.STRING, TSDataType.INT64, TSDataType.INT64);
      final List<ColumnCategory> columnCategoryList =
          Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD, ColumnCategory.FIELD);

      try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
        writer.registerTableSchema(new TableSchema("mods_table", schemaList, columnCategoryList));
        for (final String device : deletedRanges.keySet()) {
          final Tablet tablet =
              new Tablet("mods_table", columnNameList, dataTypeList, columnCategoryList, 1024);
          for (int row = 0; row < rowCount; ++row) {
            int rowIndex = tablet.getRowSize();
            if (rowIndex == tablet.getMaxRowNumber()) {
              writer.writeTable(tablet);
              tablet.reset();
              rowIndex = 0;
            }
            tablet.addTimestamp(rowIndex, row);
            tablet.addValue(rowIndex, 0, device);
            tablet.addValue(rowIndex, 1, (long) row);
            tablet.addValue(rowIndex, 2, (long) row * 2);
          }
          if (tablet.getRowSize() > 0) {
            writer.writeTable(tablet);
          }
        }
      }

      try (final ModificationFile modificationFile =
          new ModificationFile(ModificationFile.getExclusiveMods(alignedTsFile), false)) {
        for (final Map.Entry<String, long[]> entry : deletedRanges.entrySet()) {
          modificationFile.write(
              new TableDeletionEntry(
                  new DeletionPredicate(
                      "mods_table",
                      new TagPredicate.SegmentExactMatch(entry.getKey(), 1),
                      Collections.emptyList()),
                  new TimeRange(entry.getValue()[0], entry.getValue()[1])));
        }
      }

      try (final TsFileInsertionEventTableParser parser =
          new TsFileInsertionEventTableParser(
              alignedTsFile,
              new TablePattern(true, null, null),
              0,
              rowCount - 1,
              null,
              null,
              null,
              true)) {
        final Map<String, Integer> rowCounts = new LinkedHashMap<>();
        for (final TabletInsertionEvent event : parser.toTabletInsertionEvents()) {
          final Tablet tablet = ((PipeRawTabletInsertionEvent) event).convertToTablet();
          int tagIndex = -1;
          for (int i = 0; i < tablet.getSchemas().size(); ++i) {
            if ("tag0".equals(tablet.getSchemas().get(i).getMeasurementName())) {
              tagIndex = i;
              break;
            }
          }
          Assert.assertTrue(tagIndex >= 0);
          final Binary[] tags = (Binary[]) tablet.getValues()[tagIndex];
          for (int rowIndex = 0; rowIndex < tablet.getRowSize(); ++rowIndex) {
            final String device = tags[rowIndex].getStringValue(StandardCharsets.UTF_8);
            rowCounts.merge(device, 1, Integer::sum);
            final long[] deletedRange = deletedRanges.get(device);
            final long time = tablet.getTimestamp(rowIndex);
            Assert.assertTrue(
                device + " keeps the deleted row " + time,
                time < deletedRange[0] || time > deletedRange[1]);
          }
        }

        for (final Map.Entry<String, Integer> entry : expectedRowCounts.entrySet()) {
          Assert.assertEquals(
              entry.getKey(),
              entry.getValue(),
              Integer.valueOf(rowCounts.getOrDefault(entry.getKey(), 0)));
        }
      }
    } finally {
      TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(originalPageSizeInByte);
    }
  }

  @Test
  public void testTableParserSkipsColumnsAbsentFromTsFile() throws Exception {
    alignedTsFile = new File("table-parser-absent-columns.tsfile");
    deleteTsFileAndMods(alignedTsFile);

    // The table is registered with four columns, but the two devices only carry one field each, so
    // the chunk groups of this TsFile have no chunk for the other fields
    final List<IMeasurementSchema> schemaList =
        Arrays.asList(
            new MeasurementSchema("tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4),
            new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4),
            new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4),
            new MeasurementSchema("s2", TSDataType.TEXT, TSEncoding.PLAIN, CompressionType.LZ4));
    final List<ColumnCategory> columnCategoryList =
        Arrays.asList(
            ColumnCategory.TAG, ColumnCategory.FIELD, ColumnCategory.FIELD, ColumnCategory.FIELD);

    final int rowCount = 1024;
    try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
      writer.registerTableSchema(new TableSchema("absent_table", schemaList, columnCategoryList));
      final Tablet d0Tablet =
          new Tablet(
              "absent_table",
              Arrays.asList("tag0", "s0"),
              Arrays.asList(TSDataType.STRING, TSDataType.INT64),
              Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD),
              128);
      final Tablet d1Tablet =
          new Tablet(
              "absent_table",
              Arrays.asList("tag0", "s2"),
              Arrays.asList(TSDataType.STRING, TSDataType.TEXT),
              Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD),
              128);
      for (int row = 0; row < rowCount; ++row) {
        for (final Tablet tablet : Arrays.asList(d0Tablet, d1Tablet)) {
          int rowIndex = tablet.getRowSize();
          if (rowIndex == tablet.getMaxRowNumber()) {
            writer.writeTable(tablet);
            tablet.reset();
            rowIndex = 0;
          }
          final boolean isD0 = tablet == d0Tablet;
          tablet.addTimestamp(rowIndex, row);
          tablet.addValue(rowIndex, 0, isD0 ? "d0" : "d1");
          if (isD0) {
            tablet.addValue(rowIndex, 1, (long) row);
          } else {
            tablet.addValue(rowIndex, 1, "v" + row);
          }
        }
      }
      for (final Tablet tablet : Arrays.asList(d0Tablet, d1Tablet)) {
        if (tablet.getRowSize() > 0) {
          writer.writeTable(tablet);
        }
      }
    }

    int rows = 0;
    try (final TsFileInsertionEventTableParser parser =
        new TsFileInsertionEventTableParser(
            alignedTsFile,
            new TablePattern(true, null, null),
            0,
            rowCount - 1,
            null,
            null,
            null,
            true)) {
      for (final TabletInsertionEvent event : parser.toTabletInsertionEvents()) {
        final Tablet tablet = ((PipeRawTabletInsertionEvent) event).convertToTablet();

        final List<String> columns = new ArrayList<>();
        for (final IMeasurementSchema schema : tablet.getSchemas()) {
          columns.add(schema.getMeasurementName());
        }
        // The two fields without a chunk are neither columns of the tablet nor all-null cells of it
        Assert.assertEquals(2, columns.size());
        Assert.assertEquals("tag0", columns.get(0));
        Assert.assertTrue("unexpected column " + columns.get(1), "s0s2".contains(columns.get(1)));
        Assert.assertNull("no null cell is marked: " + columns, tablet.getBitMaps());

        final Binary[] tags = (Binary[]) tablet.getValues()[0];
        for (int rowIndex = 0; rowIndex < tablet.getRowSize(); ++rowIndex) {
          final String device = tags[rowIndex].getStringValue(StandardCharsets.UTF_8);
          final long time = tablet.getTimestamp(rowIndex);
          Assert.assertEquals(device.equals("d0") ? "s0" : "s2", columns.get(1));
          if (device.equals("d0")) {
            Assert.assertEquals(time, ((long[]) tablet.getValues()[1])[rowIndex]);
          } else {
            Assert.assertEquals(
                "v" + time,
                ((Binary[]) tablet.getValues()[1])
                    [rowIndex].getStringValue(StandardCharsets.UTF_8));
          }
          ++rows;
        }
      }
    }
    Assert.assertEquals(2 * rowCount, rows);
  }

  @Test
  public void testTableParserMergesWideTableColumnsUpToReaderChunkSize() throws Exception {
    final long originalPipeMaxReaderChunkSize =
        PipeConfig.getInstance().getPipeMaxReaderChunkSize();
    try {
      generateWideTableTsFile();

      int tabletCount = 0;
      final Map<String, Set<Long>> fieldTimes = new HashMap<>();
      try (final TsFileInsertionEventTableParser parser =
          new TsFileInsertionEventTableParser(
              alignedTsFile,
              new TablePattern(true, null, null),
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              null,
              null,
              null,
              false)) {
        final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();
        while (iterator.hasNext()) {
          final Tablet tablet = ((PipeRawTabletInsertionEvent) iterator.next()).convertToTablet();
          ++tabletCount;

          // All the fields of the table fit into one tablet: the columns are not cut into subsets
          Assert.assertEquals(WIDE_TABLE_FIELD_COUNT + 1, tablet.getSchemas().size());
          for (int row = 0; row < tablet.getRowSize(); ++row) {
            final long time = tablet.getTimestamp(row);
            for (int fieldIndex = 0; fieldIndex < WIDE_TABLE_FIELD_COUNT; ++fieldIndex) {
              Assert.assertFalse(tablet.isNull(row, fieldIndex + 1));
              Assert.assertEquals(
                  time * 1000L + fieldIndex, ((long[]) tablet.getValues()[fieldIndex + 1])[row]);
              fieldTimes.computeIfAbsent("s" + fieldIndex, name -> new HashSet<>()).add(time);
            }
          }
        }
      }

      // The whole file is one chunk group, so it is parsed as one tablet and never one per column
      Assert.assertEquals(1, tabletCount);
      Assert.assertEquals(WIDE_TABLE_FIELD_COUNT, fieldTimes.size());
      for (final Set<Long> times : fieldTimes.values()) {
        Assert.assertEquals(WIDE_TABLE_ROW_COUNT, times.size());
      }
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
    }
  }

  @Test
  public void testTableParserSplitsWideTableColumnsByReaderChunkSize() throws Exception {
    final long originalPipeMaxReaderChunkSize =
        PipeConfig.getInstance().getPipeMaxReaderChunkSize();
    try {
      generateWideTableTsFile();

      // A budget that only holds a few columns of the wide table
      CommonDescriptor.getInstance().getConfig().setPipeMaxReaderChunkSize(4 * 1024L);

      int tabletCount = 0;
      int maxFieldCount = 0;
      long pointCount = 0;
      final Map<String, Integer> fieldTabletCount = new HashMap<>();
      try (final TsFileInsertionEventTableParser parser =
          new TsFileInsertionEventTableParser(
              alignedTsFile,
              new TablePattern(true, null, null),
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              null,
              null,
              null,
              false)) {
        final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();
        while (iterator.hasNext()) {
          final Tablet tablet = ((PipeRawTabletInsertionEvent) iterator.next()).convertToTablet();
          ++tabletCount;

          final int fieldCount = tablet.getSchemas().size() - 1;
          maxFieldCount = Math.max(maxFieldCount, fieldCount);
          pointCount += (long) fieldCount * tablet.getRowSize();
          for (int fieldIndex = 1; fieldIndex <= fieldCount; ++fieldIndex) {
            fieldTabletCount.merge(
                tablet.getSchemas().get(fieldIndex).getMeasurementName(), 1, Integer::sum);
          }
        }
      }

      // The columns are split into several batches, but no column and no point is lost
      Assert.assertTrue(tabletCount > 2);
      Assert.assertTrue(maxFieldCount < WIDE_TABLE_FIELD_COUNT);
      Assert.assertEquals(WIDE_TABLE_FIELD_COUNT, fieldTabletCount.size());
      Assert.assertEquals(WIDE_TABLE_FIELD_COUNT * WIDE_TABLE_ROW_COUNT, pointCount);
      // Every field is parsed exactly once, in the batch that contains it
      for (final Integer count : fieldTabletCount.values()) {
        Assert.assertEquals(Integer.valueOf(1), count);
      }
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
    }
  }

  /**
   * The chunks of a highly compressed wide table are far below the reader chunk budget while the
   * pages that they decode to are not, which is the shape of an L2 compacted TsFile. The columns
   * must then be split by the page estimate, otherwise a page of every column is decompressed at
   * once and the parse exceeds the memory of the parser.
   */
  @Test
  public void testTableParserSplitsWideTableColumnsByEstimatedPageMemory() throws Exception {
    final long originalPipeMaxReaderChunkSize =
        PipeConfig.getInstance().getPipeMaxReaderChunkSize();
    final File file = new File("table-parser-page-memory.tsfile");
    try {
      generateHighlyCompressedWideTableTsFile(file, WIDE_TABLE_FIELD_COUNT, 4_096);

      // The whole file, and therefore all of its chunks, fits in the budget of one subset, so the
      // split below can only come from the pages that the chunks decode to
      CommonDescriptor.getInstance().getConfig().setPipeMaxReaderChunkSize(256 * 1024L);
      Assert.assertTrue(file.length() < 128L * 1024L);

      int tabletCount = 0;
      int maxFieldCount = 0;
      long pointCount = 0;
      final Map<String, Integer> fieldTabletCount = new HashMap<>();
      try (final TsFileInsertionEventTableParser parser =
          new TsFileInsertionEventTableParser(
              file,
              new TablePattern(true, null, null),
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              null,
              null,
              null,
              false)) {
        final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();
        while (iterator.hasNext()) {
          final Tablet tablet = ((PipeRawTabletInsertionEvent) iterator.next()).convertToTablet();
          ++tabletCount;

          final int fieldCount = tablet.getSchemas().size() - 1;
          maxFieldCount = Math.max(maxFieldCount, fieldCount);
          pointCount += (long) fieldCount * tablet.getRowSize();
          final Set<String> fieldNames = new HashSet<>();
          for (int fieldIndex = 1; fieldIndex <= fieldCount; ++fieldIndex) {
            final String fieldName = tablet.getSchemas().get(fieldIndex).getMeasurementName();
            fieldNames.add(fieldName);
            fieldTabletCount.merge(fieldName, 1, Integer::sum);
          }
          // A column that is added to a tablet twice would show up here
          Assert.assertEquals(fieldCount, fieldNames.size());
        }
      }

      Assert.assertTrue(tabletCount > 1);
      Assert.assertTrue(maxFieldCount < WIDE_TABLE_FIELD_COUNT);
      // Every field is parsed and no point is lost. A field may appear in more than one tablet
      // because every page of a chunk is a tablet of its own, but never twice inside one tablet
      Assert.assertEquals(WIDE_TABLE_FIELD_COUNT, fieldTabletCount.size());
      Assert.assertEquals(WIDE_TABLE_FIELD_COUNT * 4_096L, pointCount);
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
      if (file.exists()) {
        Assert.assertTrue(file.delete());
      }
    }
  }

  /**
   * When the pipe cannot grow the chunk memory block any further, the columns that are already
   * selected have to be flushed as their own tablet and the remaining columns retried later,
   * instead of failing the parse or dropping a column.
   */
  @Test
  public void testTableParserFlushesPartialColumnBatchWhenChunkBudgetIsExhausted()
      throws Exception {
    generateWideTableTsFile();

    // Enough for the time chunk and the first columns of the wide table, but not for all of them
    final long chunkQuotaInBytes = 8 * 1024L;
    try (final TsFileInsertionEventTableParser parser =
        new TsFileInsertionEventTableParser(
            alignedTsFile,
            new TablePattern(true, null, null),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            null,
            false)) {
      replaceAllocatedChunkMemory(
          parser,
          new TsFileInsertionEventParserMemoryBlock() {
            private long memoryUsageInBytes;

            @Override
            public long getMemoryUsageInBytes() {
              return memoryUsageInBytes;
            }

            @Override
            public void forceResize(final long newSizeInBytes) {
              if (newSizeInBytes > chunkQuotaInBytes) {
                throw new PipeRuntimeOutOfMemoryCriticalException("expected chunk memory pressure");
              }
              memoryUsageInBytes = newSizeInBytes;
            }

            @Override
            public void close() {
              memoryUsageInBytes = 0;
            }
          });

      int tabletCount = 0;
      int maxFieldCount = 0;
      long pointCount = 0;
      final Map<String, Integer> fieldTabletCount = new HashMap<>();
      final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();
      while (iterator.hasNext()) {
        final Tablet tablet = ((PipeRawTabletInsertionEvent) iterator.next()).convertToTablet();
        ++tabletCount;

        final int fieldCount = tablet.getSchemas().size() - 1;
        maxFieldCount = Math.max(maxFieldCount, fieldCount);
        pointCount += (long) fieldCount * tablet.getRowSize();
        for (int fieldIndex = 1; fieldIndex <= fieldCount; ++fieldIndex) {
          fieldTabletCount.merge(
              tablet.getSchemas().get(fieldIndex).getMeasurementName(), 1, Integer::sum);
        }
      }

      // The partial batch is flushed instead of the parse failing, and no column is lost or doubled
      Assert.assertTrue(tabletCount > 1);
      Assert.assertTrue(maxFieldCount < WIDE_TABLE_FIELD_COUNT);
      Assert.assertEquals(WIDE_TABLE_FIELD_COUNT, fieldTabletCount.size());
      Assert.assertEquals(WIDE_TABLE_FIELD_COUNT * WIDE_TABLE_ROW_COUNT, pointCount);
      for (final Integer count : fieldTabletCount.values()) {
        Assert.assertEquals(Integer.valueOf(1), count);
      }
    }
  }

  /** A wide table whose fields are constant, so its chunks stay small when they are compressed. */
  private void generateHighlyCompressedWideTableTsFile(
      final File file, final int fieldCount, final int rowCount) throws Exception {
    if (file.exists()) {
      Assert.assertTrue(file.delete());
    }

    final List<IMeasurementSchema> schemaList = new ArrayList<>();
    final List<String> columnNameList = new ArrayList<>();
    final List<TSDataType> dataTypeList = new ArrayList<>();
    final List<ColumnCategory> columnCategoryList = new ArrayList<>();
    schemaList.add(
        new MeasurementSchema("tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4));
    columnNameList.add("tag0");
    dataTypeList.add(TSDataType.STRING);
    columnCategoryList.add(ColumnCategory.TAG);
    for (int fieldIndex = 0; fieldIndex < fieldCount; ++fieldIndex) {
      schemaList.add(
          new MeasurementSchema(
              "s" + fieldIndex, TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
      columnNameList.add("s" + fieldIndex);
      dataTypeList.add(TSDataType.INT64);
      columnCategoryList.add(ColumnCategory.FIELD);
    }

    try (final TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTableSchema(
          new TableSchema("compressed_wide_table", schemaList, columnCategoryList));
      final Tablet tablet =
          new Tablet(
              "compressed_wide_table", columnNameList, dataTypeList, columnCategoryList, rowCount);
      for (int row = 0; row < rowCount; ++row) {
        tablet.addTimestamp(row, row);
        tablet.addValue(row, 0, "d0");
        for (int fieldIndex = 0; fieldIndex < fieldCount; ++fieldIndex) {
          tablet.addValue(row, fieldIndex + 1, 7L);
        }
      }
      writer.writeTable(tablet);
    }
  }

  /** A date cell is a reference plus a LocalDate object, not just the int that the page encodes. */
  @Test
  public void testTabletMemoryEstimateChargesTheDateObjectOfACell() {
    final int originalPipeDataStructureTabletRowSize =
        CommonDescriptor.getInstance().getConfig().getPipeDataStructureTabletRowSize();
    try {
      // A single row per tablet makes the estimated memory the memory of one row
      CommonDescriptor.getInstance().getConfig().setPipeDataStructureTabletRowSize(1);

      final Pair<Integer, Integer> estimate =
          PipeMemoryWeightUtil.calculateTabletRowCountAndMemory(
              Arrays.asList(TSDataType.STRING, TSDataType.DATE), 1, 0, 100, 100);

      Assert.assertEquals(Integer.valueOf(1), estimate.getLeft());
      // 8 bytes of timestamp, 8 bytes of tag reference, and the 8 byte reference plus the ~24 byte
      // LocalDate object of the date cell
      Assert.assertEquals(8L + 8 + 8 + 24, estimate.getRight().longValue());
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeDataStructureTabletRowSize(originalPipeDataStructureTabletRowSize);
    }
  }

  /**
   * The parser memory that the source of a pipe configured is carried by the TsFile event, so the
   * parse still reserves it when it starts long after the pipe was created, and it never reserves
   * more than the reader chunk budget of one subset.
   */
  @Test
  public void testTableParserPreAllocatesTheParserMemoryOfItsEvent() throws Exception {
    // The default of the pipe attribute, which the source of a pipe applies when it is not set
    Assert.assertEquals(2L * 1024 * 1024, TSFILE_PARSER_PRE_ALLOCATED_MEMORY_DEFAULT_VALUE);
    generateWideTableTsFile();
    final long maxReaderChunkSize =
        Math.max(0L, PipeConfig.getInstance().getPipeMaxReaderChunkSize());

    final PipeTsFileInsertionEvent event = Mockito.mock(PipeTsFileInsertionEvent.class);
    Mockito.when(event.getTsFileParserPreAllocatedMemorySizeInBytes()).thenReturn(3L * 1024 * 1024);
    try (final TsFileInsertionEventTableParser parser =
        new TsFileInsertionEventTableParser(
            "test_pipe",
            1L,
            alignedTsFile,
            new TablePattern(true, null, null),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            event,
            false)) {
      // The block starts with the parser memory of the event, clamped to the budget and to the size
      // of the file itself
      Assert.assertEquals(
          Math.min(3L * 1024 * 1024, alignedTsFile.length()),
          getParsersPreAllocatedMemorySize(parser));
    }

    // A value that the block can never hold is clamped to the reader chunk budget
    final PipeTsFileInsertionEvent hugeEvent = Mockito.mock(PipeTsFileInsertionEvent.class);
    Mockito.when(hugeEvent.getTsFileParserPreAllocatedMemorySizeInBytes())
        .thenReturn(Long.MAX_VALUE);
    try (final TsFileInsertionEventTableParser parser =
        new TsFileInsertionEventTableParser(
            "test_pipe",
            1L,
            alignedTsFile,
            new TablePattern(true, null, null),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            hugeEvent,
            false)) {
      Assert.assertEquals(
          Math.min(maxReaderChunkSize, alignedTsFile.length()),
          getParsersPreAllocatedMemorySize(parser));
    }

    // A negative value, and a parse that is not driven by a pipe, reserve nothing
    final PipeTsFileInsertionEvent negativeEvent = Mockito.mock(PipeTsFileInsertionEvent.class);
    Mockito.when(negativeEvent.getTsFileParserPreAllocatedMemorySizeInBytes()).thenReturn(-1L);
    try (final TsFileInsertionEventTableParser parser =
        new TsFileInsertionEventTableParser(
            "test_pipe",
            1L,
            alignedTsFile,
            new TablePattern(true, null, null),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            negativeEvent,
            false)) {
      Assert.assertEquals(0L, getParsersPreAllocatedMemorySize(parser));
    }

    try (final TsFileInsertionEventTableParser parser =
        new TsFileInsertionEventTableParser(
            alignedTsFile,
            new TablePattern(true, null, null),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            null,
            false)) {
      Assert.assertEquals(0L, getParsersPreAllocatedMemorySize(parser));
    }
  }

  /**
   * The pre-allocation is an optimization, not a requirement: when the pipe cannot satisfy it the
   * parser falls back to growing the chunk block on demand, so the TsFile event is not failed while
   * memory is short (which is the waiting allocation that must not come back).
   */
  @Test
  public void testTableParserFallsBackWhenThePreAllocationIsNotSatisfiable() throws Exception {
    generateWideTableTsFile();

    final PipeTsFileInsertionEvent event = Mockito.mock(PipeTsFileInsertionEvent.class);
    Mockito.when(event.getTsFileParserPreAllocatedMemorySizeInBytes()).thenReturn(3L * 1024 * 1024);

    // The block of the chunk is identified by the name that the parser builds for it, so a rename
    // of the block makes this test fail instead of silently testing nothing
    final String chunkBlockName = TsFileInsertionEventTableParser.class.getSimpleName() + "#chunk";
    final AtomicInteger failedPreAllocations = new AtomicInteger(0);
    final TsFileInsertionEventParserMemoryManager memoryManager =
        new TsFileInsertionEventParserMemoryManager() {
          @Override
          public TsFileInsertionEventParserMemoryBlock forceAllocateForTabletWithRetry(
              final String name, final long sizeInBytes) {
            if (!chunkBlockName.equals(name)) {
              return new InMemoryParserMemoryBlock(sizeInBytes);
            }
            // The pool cannot satisfy the pre-allocation, whichever way it is asked for: either as
            // an allocation of the requested size, or as the grow of a block registered at 0
            if (sizeInBytes > 0) {
              failedPreAllocations.incrementAndGet();
              throw new PipeRuntimeOutOfMemoryCriticalException("expected oom");
            }
            return new InMemoryParserMemoryBlock(0) {
              @Override
              public void forceResize(final long newSizeInBytes) {
                if (newSizeInBytes > 0) {
                  failedPreAllocations.incrementAndGet();
                  throw new PipeRuntimeOutOfMemoryCriticalException("expected oom");
                }
                super.forceResize(0);
              }
            };
          }

          @Override
          public TsFileInsertionEventParserMemoryBlock forceAllocate(
              final String name, final long sizeInBytes) {
            return new InMemoryParserMemoryBlock(sizeInBytes);
          }
        };

    try (final TsFileInsertionEventTableParser parser =
        new TsFileInsertionEventTableParser(
            "test_pipe",
            1L,
            alignedTsFile,
            new TablePattern(true, null, null),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            event,
            false,
            memoryManager)) {
      // The pipe asked for 3 MiB (clamped to the file size) and the pool refused it: the parser is
      // built anyway, keeps the requested size as its intent, and starts the block at 0 so that it
      // grows on demand
      Assert.assertTrue(
          "The pre-allocation was not attempted on the chunk block",
          failedPreAllocations.get() > 0);
      Assert.assertEquals(
          Math.min(3L * 1024 * 1024, alignedTsFile.length()),
          getParsersPreAllocatedMemorySize(parser));
      Assert.assertEquals(0L, getAllocatedChunkMemory(parser).getMemoryUsageInBytes());
    }
  }

  private static TsFileInsertionEventParserMemoryBlock getAllocatedChunkMemory(
      final TsFileInsertionEventTableParser parser) throws Exception {
    final Field field =
        TsFileInsertionEventTableParser.class.getDeclaredField("allocatedMemoryBlockForChunk");
    field.setAccessible(true);
    return (TsFileInsertionEventParserMemoryBlock) field.get(parser);
  }

  private static class InMemoryParserMemoryBlock implements TsFileInsertionEventParserMemoryBlock {

    private long memoryUsageInBytes;

    private InMemoryParserMemoryBlock(final long sizeInBytes) {
      this.memoryUsageInBytes = sizeInBytes;
    }

    @Override
    public long getMemoryUsageInBytes() {
      return memoryUsageInBytes;
    }

    @Override
    public void forceResize(final long newSizeInBytes) {
      memoryUsageInBytes = newSizeInBytes;
    }

    @Override
    public void close() {
      memoryUsageInBytes = 0;
    }
  }

  private static long getParsersPreAllocatedMemorySize(final TsFileInsertionEventParser parser)
      throws Exception {
    final Field field =
        TsFileInsertionEventParser.class.getDeclaredField(
            "tsFileParserPreAllocatedMemorySizeInBytes");
    field.setAccessible(true);
    return field.getLong(parser);
  }

  private void generateWideTableTsFile() throws Exception {
    alignedTsFile = new File("table-parser-wide-table.tsfile");
    if (alignedTsFile.exists()) {
      Assert.assertTrue(alignedTsFile.delete());
    }

    final List<IMeasurementSchema> schemaList = new ArrayList<>();
    final List<String> columnNameList = new ArrayList<>();
    final List<TSDataType> dataTypeList = new ArrayList<>();
    final List<ColumnCategory> columnCategoryList = new ArrayList<>();
    schemaList.add(
        new MeasurementSchema("tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4));
    columnNameList.add("tag0");
    dataTypeList.add(TSDataType.STRING);
    columnCategoryList.add(ColumnCategory.TAG);
    for (int fieldIndex = 0; fieldIndex < WIDE_TABLE_FIELD_COUNT; ++fieldIndex) {
      schemaList.add(
          new MeasurementSchema(
              "s" + fieldIndex, TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
      columnNameList.add("s" + fieldIndex);
      dataTypeList.add(TSDataType.INT64);
      columnCategoryList.add(ColumnCategory.FIELD);
    }

    try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
      writer.registerTableSchema(new TableSchema("wide_table", schemaList, columnCategoryList));
      final Tablet tablet =
          new Tablet(
              "wide_table",
              columnNameList,
              dataTypeList,
              columnCategoryList,
              WIDE_TABLE_TABLET_ROW_COUNT);
      for (int row = 0; row < WIDE_TABLE_ROW_COUNT; ++row) {
        int rowIndex = tablet.getRowSize();
        if (rowIndex == tablet.getMaxRowNumber()) {
          writer.writeTable(tablet);
          tablet.reset();
          rowIndex = 0;
        }
        tablet.addTimestamp(rowIndex, row);
        tablet.addValue(rowIndex, 0, "d0");
        for (int fieldIndex = 0; fieldIndex < WIDE_TABLE_FIELD_COUNT; ++fieldIndex) {
          tablet.addValue(rowIndex, fieldIndex + 1, row * 1000L + fieldIndex);
        }
      }
      if (tablet.getRowSize() > 0) {
        writer.writeTable(tablet);
      }
    }
  }

  private static LocalDate dateOf(final long time) {
    return LocalDate.of(2021, 1, 1).plusDays(time % 3000);
  }

  /** Every field of the table is null on every tenth row, and one field in seven is null. */
  private static boolean isNullCell(final int time, final int fieldIndex) {
    return time % 10 == 0 || (time + fieldIndex) % 7 == 0;
  }

  @Test
  public void testTableParserParsesRowsWhenEveryFieldMayBeNull() throws Exception {
    final long originalPipeMaxReaderChunkSize =
        PipeConfig.getInstance().getPipeMaxReaderChunkSize();
    CommonDescriptor.getInstance().getConfig().setPipeMaxReaderChunkSize(1024 * 1024L);

    // Every row has exactly one non-null field. The rows of a table without mods are never dropped,
    // not even when all of their fields are null, so every cell has to reach the tablet exactly
    // once
    final int rowCount = 1000;
    try {
      alignedTsFile = new File("table-parser-sparse-fields.tsfile");
      if (alignedTsFile.exists()) {
        Assert.assertTrue(alignedTsFile.delete());
      }

      final List<IMeasurementSchema> schemaList =
          Arrays.asList(
              new MeasurementSchema(
                  "tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
      final List<String> columnNameList = Arrays.asList("tag0", "s0", "s1");
      final List<TSDataType> dataTypeList =
          Arrays.asList(TSDataType.STRING, TSDataType.INT64, TSDataType.INT64);
      final List<ColumnCategory> columnCategoryList =
          Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD, ColumnCategory.FIELD);

      try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
        writer.registerTableSchema(new TableSchema("sparse_table", schemaList, columnCategoryList));
        final Tablet tablet =
            new Tablet("sparse_table", columnNameList, dataTypeList, columnCategoryList, 256);
        for (int row = 0; row < rowCount; ++row) {
          int rowIndex = tablet.getRowSize();
          if (rowIndex == tablet.getMaxRowNumber()) {
            writer.writeTable(tablet);
            tablet.reset();
            rowIndex = 0;
          }
          tablet.addTimestamp(rowIndex, row);
          tablet.addValue(rowIndex, 0, "d0");
          tablet.addValue(rowIndex, 1, (long) row);
          tablet.addValue(rowIndex, 2, (long) row);
          markNullValue(tablet, rowIndex, row % 2 == 0 ? 1 : 2);
        }
        if (tablet.getRowSize() > 0) {
          writer.writeTable(tablet);
        }
      }

      try (final TsFileInsertionEventTableParser parser =
          new TsFileInsertionEventTableParser(
              alignedTsFile,
              new TablePattern(true, null, null),
              0,
              rowCount - 1,
              null,
              null,
              null,
              false)) {
        // The parser may split the fields of one chunk group into tablets that only contain a
        // subset
        // of them, and a row is kept as soon as one of its fields is not deleted by the mods, even
        // when that field is null. Therefore the values are collected per field and per time
        final Set<Long> firstFieldTimes = new HashSet<>();
        final Set<Long> secondFieldTimes = new HashSet<>();
        final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();
        while (iterator.hasNext()) {
          final Tablet tablet = ((PipeRawTabletInsertionEvent) iterator.next()).convertToTablet();
          final List<String> columnNames = new ArrayList<>();
          for (final IMeasurementSchema schema : tablet.getSchemas()) {
            columnNames.add(schema.getMeasurementName());
          }
          final int longColumnIndex = columnNames.indexOf("s0");
          final int secondLongColumnIndex = columnNames.indexOf("s1");
          Assert.assertTrue(longColumnIndex >= 0 || secondLongColumnIndex >= 0);

          for (int rowIndex = 0; rowIndex < tablet.getRowSize(); ++rowIndex) {
            final long time = tablet.getTimestamp(rowIndex);
            if (longColumnIndex >= 0 && !tablet.isNull(rowIndex, longColumnIndex)) {
              // s0 is only filled on the odd rows
              Assert.assertEquals(time, ((long[]) tablet.getValues()[longColumnIndex])[rowIndex]);
              Assert.assertTrue(firstFieldTimes.add(time));
            }
            if (secondLongColumnIndex >= 0 && !tablet.isNull(rowIndex, secondLongColumnIndex)) {
              // s1 is only filled on the even rows
              Assert.assertEquals(
                  time, ((long[]) tablet.getValues()[secondLongColumnIndex])[rowIndex]);
              Assert.assertTrue(secondFieldTimes.add(time));
            }
          }
        }

        // Every value of the file must be parsed exactly once, in its own column
        Assert.assertEquals(rowCount / 2, firstFieldTimes.size());
        Assert.assertEquals(rowCount / 2, secondFieldTimes.size());
        for (long time = 0; time < rowCount; ++time) {
          Assert.assertEquals(time % 2 == 1, firstFieldTimes.contains(time));
          Assert.assertEquals(time % 2 == 0, secondFieldTimes.contains(time));
        }
      }
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
    }
  }

  /**
   * Generates a tsfile whose pages are small enough to be pruned, with one tag column, one field
   * that is never null and three fields that are null every 3, 7 and 5 rows.
   */
  private void generatePruneTableTsFile() throws Exception {
    alignedTsFile = new File("table-parser-page-pruning.tsfile");
    if (alignedTsFile.exists()) {
      Assert.assertTrue(alignedTsFile.delete());
    }

    final List<IMeasurementSchema> schemaList =
        Arrays.asList(
            new MeasurementSchema("tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4),
            new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4),
            new MeasurementSchema("s1", TSDataType.INT32, TSEncoding.PLAIN, CompressionType.LZ4),
            new MeasurementSchema("s2", TSDataType.DOUBLE, TSEncoding.PLAIN, CompressionType.LZ4),
            new MeasurementSchema("s3", TSDataType.TEXT, TSEncoding.PLAIN, CompressionType.LZ4));
    final List<String> columnNameList = Arrays.asList("tag0", "s0", "s1", "s2", "s3");
    final List<TSDataType> dataTypeList =
        Arrays.asList(
            TSDataType.STRING,
            TSDataType.INT64,
            TSDataType.INT32,
            TSDataType.DOUBLE,
            TSDataType.TEXT);
    final List<ColumnCategory> columnCategoryList =
        Arrays.asList(
            ColumnCategory.TAG,
            ColumnCategory.FIELD,
            ColumnCategory.FIELD,
            ColumnCategory.FIELD,
            ColumnCategory.FIELD);

    try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
      writer.registerTableSchema(new TableSchema("prune_table", schemaList, columnCategoryList));
      for (int deviceIndex = 0; deviceIndex < PRUNE_DEVICE_COUNT; ++deviceIndex) {
        final Tablet tablet =
            new Tablet("prune_table", columnNameList, dataTypeList, columnCategoryList, 512);
        for (int row = 0; row < PRUNE_ROW_COUNT; ++row) {
          int rowIndex = tablet.getRowSize();
          if (rowIndex == tablet.getMaxRowNumber()) {
            writer.writeTable(tablet);
            tablet.reset();
            rowIndex = 0;
          }
          tablet.addTimestamp(rowIndex, row);
          tablet.addValue(rowIndex, 0, "d" + deviceIndex);
          tablet.addValue(rowIndex, 1, (long) deviceIndex * 1000000L + row);
          tablet.addValue(rowIndex, 2, row);
          tablet.addValue(rowIndex, 3, row / 2.0);
          tablet.addValue(rowIndex, 4, "text-" + deviceIndex + "-" + row);
          if (row % 3 == 0) {
            markNullValue(tablet, rowIndex, 2);
          }
          if (row % 7 == 0) {
            markNullValue(tablet, rowIndex, 3);
          }
          if (row % 5 == 0) {
            markNullValue(tablet, rowIndex, 4);
          }
        }
        if (tablet.getRowSize() > 0) {
          writer.writeTable(tablet);
        }
      }
    }
  }

  private static void markNullValue(
      final Tablet tablet, final int rowIndex, final int columnIndex) {
    BitMap[] bitMaps = tablet.getBitMaps();
    if (Objects.isNull(bitMaps)) {
      bitMaps = new BitMap[tablet.getSchemas().size()];
      tablet.setBitMaps(bitMaps);
    }
    if (Objects.isNull(bitMaps[columnIndex])) {
      bitMaps[columnIndex] = new BitMap(tablet.getMaxRowNumber());
    }
    bitMaps[columnIndex].mark(rowIndex);
  }

  @Test
  public void testTableParserSkipsEmptyTabletWhenTableHasNoTagColumns() throws Exception {
    alignedTsFile = new File("table-parser-empty-no-tags.tsfile");
    deleteTsFileAndMods(alignedTsFile);
    final List<IMeasurementSchema> schemaList =
        List.of(
            new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
    final List<String> columnNameList = List.of("s0");
    final List<TSDataType> dataTypeList = List.of(TSDataType.INT64);
    final List<ColumnCategory> columnCategoryList = List.of(ColumnCategory.FIELD);
    try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
      writer.registerTableSchema(new TableSchema("empty_no_tags", schemaList, columnCategoryList));
      final Tablet tablet =
          new Tablet("empty_no_tags", columnNameList, dataTypeList, columnCategoryList, 4);
      for (int row = 0; row < 4; ++row) {
        tablet.addTimestamp(row, row);
        tablet.addValue(row, 0, (long) row);
      }
      writer.writeTable(tablet);
    }
    try (final ModificationFile modificationFile =
        new ModificationFile(ModificationFile.getExclusiveMods(alignedTsFile), false)) {
      // Delete only the field column, leaving a time-only chunk group whose tablet has no columns.
      modificationFile.write(
          new TableDeletionEntry(
              new DeletionPredicate("empty_no_tags", new TagPredicate.NOP(), List.of("s0")),
              new TimeRange(0, 3)));
    }
    try (final TsFileInsertionEventTableParser parser =
        new TsFileInsertionEventTableParser(
            alignedTsFile,
            new TablePattern(true, null, null),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            null,
            true)) {
      final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();
      int eventCount = 0;
      while (iterator.hasNext()) {
        iterator.next();
        ++eventCount;
      }
      Assert.assertEquals(0, eventCount);
    }
  }

  private void assertTableParserParsedRows(final long startTime, final long endTime)
      throws Exception {
    assertTableParserParsedRows(startTime, endTime, false, -1, -1);
  }

  /**
   * Parses the tsfile of {@link #generatePruneTableTsFile()} and checks every cell of every tablet.
   *
   * @param isWithMod whether the mods of the tsfile are applied
   * @param deletedFrom the first time of the range deleted on the s1 column of the first device, or
   *     a negative value if nothing is deleted
   * @param deletedTo the last time of the range deleted on the s1 column of the first device
   */
  private void assertTableParserParsedRows(
      final long startTime,
      final long endTime,
      final boolean isWithMod,
      final long deletedFrom,
      final long deletedTo)
      throws Exception {
    final Map<Integer, Set<Long>> denseFieldTimes = new HashMap<>();
    try (final TsFileInsertionEventTableParser parser =
        new TsFileInsertionEventTableParser(
            alignedTsFile,
            new TablePattern(true, null, null),
            startTime,
            endTime,
            null,
            null,
            null,
            isWithMod)) {
      final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();
      while (iterator.hasNext()) {
        final Tablet tablet = ((PipeRawTabletInsertionEvent) iterator.next()).convertToTablet();
        Assert.assertTrue(tablet.getRowSize() > 0);
        Assert.assertTrue(tablet.getRowSize() <= tablet.getMaxRowNumber());

        // The parser may split one table into tablets that only contain a subset of the fields
        final List<String> columnNames = new ArrayList<>();
        for (final IMeasurementSchema schema : tablet.getSchemas()) {
          columnNames.add(schema.getMeasurementName());
        }
        final int tagColumnIndex = columnNames.indexOf("tag0");
        final int longColumnIndex = columnNames.indexOf("s0");
        final int intColumnIndex = columnNames.indexOf("s1");
        final int doubleColumnIndex = columnNames.indexOf("s2");
        final int textColumnIndex = columnNames.indexOf("s3");
        Assert.assertEquals(0, tagColumnIndex);
        Assert.assertTrue(
            longColumnIndex >= 0
                || intColumnIndex >= 0
                || doubleColumnIndex >= 0
                || textColumnIndex >= 0);

        for (int rowIndex = 0; rowIndex < tablet.getRowSize(); ++rowIndex) {
          final long time = tablet.getTimestamp(rowIndex);
          Assert.assertTrue(time >= startTime);
          Assert.assertTrue(time <= endTime);

          final int deviceIndex =
              Integer.parseInt(
                  String.valueOf(tablet.getValue(rowIndex, tagColumnIndex)).substring(1));

          if (longColumnIndex >= 0) {
            Assert.assertFalse(tablet.isNull(rowIndex, longColumnIndex));
            Assert.assertEquals(
                deviceIndex * 1000000L + time,
                ((long[]) tablet.getValues()[longColumnIndex])[rowIndex]);
            denseFieldTimes.computeIfAbsent(deviceIndex, index -> new HashSet<>()).add(time);
          }
          if (intColumnIndex >= 0) {
            if (deviceIndex == 0 && deletedFrom >= 0 && time >= deletedFrom && time <= deletedTo) {
              Assert.assertTrue(tablet.isNull(rowIndex, intColumnIndex));
            } else if (time % 3 == 0) {
              Assert.assertTrue(tablet.isNull(rowIndex, intColumnIndex));
            } else {
              Assert.assertEquals(time, ((int[]) tablet.getValues()[intColumnIndex])[rowIndex]);
            }
          }
          if (doubleColumnIndex >= 0) {
            if (time % 7 == 0) {
              Assert.assertTrue(tablet.isNull(rowIndex, doubleColumnIndex));
            } else {
              Assert.assertEquals(
                  time / 2.0, ((double[]) tablet.getValues()[doubleColumnIndex])[rowIndex], 0.0);
            }
          }
          if (textColumnIndex >= 0) {
            if (time % 5 == 0) {
              Assert.assertTrue(tablet.isNull(rowIndex, textColumnIndex));
            } else {
              Assert.assertEquals(
                  "text-" + deviceIndex + "-" + time,
                  String.valueOf(tablet.getValue(rowIndex, textColumnIndex)));
            }
          }
        }
      }
    }

    // The field that is never null must report every requested row of every device exactly once
    final long expectedRowCountPerDevice = Math.min(endTime, PRUNE_ROW_COUNT - 1) - startTime + 1;
    Assert.assertEquals(PRUNE_DEVICE_COUNT, denseFieldTimes.size());
    for (int deviceIndex = 0; deviceIndex < PRUNE_DEVICE_COUNT; ++deviceIndex) {
      final Set<Long> times = denseFieldTimes.get(deviceIndex);
      Assert.assertNotNull(times);
      Assert.assertEquals(expectedRowCountPerDevice, times.size());
      for (long time = startTime; time < startTime + expectedRowCountPerDevice; ++time) {
        Assert.assertTrue(times.contains(time));
      }
    }
  }

  @Test
  public void manualTestScanParserSplitPerformance() throws Exception {
    Assume.assumeTrue(
        "Set -D" + MANUAL_SCAN_PARSER_PERFORMANCE_TEST + "=true to run this manual test.",
        Boolean.getBoolean(MANUAL_SCAN_PARSER_PERFORMANCE_TEST));

    final int deviceCount =
        getManualPerformanceIntProperty("iotdb.scan.parser.performance.device.count", 1);
    final int measurementCount =
        getManualPerformanceIntProperty("iotdb.scan.parser.performance.measurement.count", 256);
    final int rowCountPerDevice =
        getManualPerformanceIntProperty("iotdb.scan.parser.performance.row.count", 200_000);
    final int tabletRowCount =
        getManualPerformanceIntProperty("iotdb.scan.parser.performance.tablet.row.count", 1024);
    final long pipeMaxReaderChunkSize =
        getManualPerformanceLongProperty(
            "iotdb.scan.parser.performance.reader.chunk.size", 1024 * 1024L);
    final long expectedPointCount = (long) deviceCount * measurementCount * rowCountPerDevice;
    final long originalPipeMaxReaderChunkSize =
        PipeConfig.getInstance().getPipeMaxReaderChunkSize();

    CommonDescriptor.getInstance().getConfig().setPipeMaxReaderChunkSize(pipeMaxReaderChunkSize);

    alignedTsFile = new File("scan-parser-split-performance.tsfile");
    try {
      final List<IMeasurementSchema> schemaList = new ArrayList<>();
      for (int i = 0; i < measurementCount; ++i) {
        schemaList.add(
            new MeasurementSchema(
                "s" + i, TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
      }

      final long writeStartTime = System.nanoTime();
      generateLargeAlignedTsFile(
          alignedTsFile, schemaList, deviceCount, rowCountPerDevice, tabletRowCount);
      final long writeElapsedNanos = System.nanoTime() - writeStartTime;

      long pointCount = 0;
      long tabletRowCountSum = 0;
      int tabletCount = 0;
      int alignedTabletCount = 0;
      int minMeasurementCountInTablet = Integer.MAX_VALUE;
      int maxMeasurementCountInTablet = 0;

      final long parseStartTime = System.nanoTime();
      try (final TsFileInsertionEventScanParser parser =
          new TsFileInsertionEventScanParser(
              alignedTsFile,
              new PrefixTreePattern("root"),
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              null,
              null,
              false)) {
        for (final Pair<Tablet, Boolean> tabletWithIsAligned : parser.toTabletWithIsAligneds()) {
          final Tablet tablet = tabletWithIsAligned.getLeft();
          ++tabletCount;
          if (tabletWithIsAligned.getRight()) {
            ++alignedTabletCount;
          }
          tabletRowCountSum += tablet.getRowSize();
          // The generated performance file is dense and mod-free. Avoid scanning every cell here,
          // otherwise parseTime also includes the test-side validation cost.
          pointCount += (long) tablet.getRowSize() * tablet.getSchemas().size();
          minMeasurementCountInTablet =
              Math.min(minMeasurementCountInTablet, tablet.getSchemas().size());
          maxMeasurementCountInTablet =
              Math.max(maxMeasurementCountInTablet, tablet.getSchemas().size());
        }
      }
      final long parseElapsedNanos = System.nanoTime() - parseStartTime;

      Assert.assertEquals(expectedPointCount, pointCount);
      Assert.assertTrue(
          "Expected TsFileInsertionEventScanParser to split tablets.", tabletCount > 1);
      Assert.assertTrue(
          "Expected measurement split by pipe max reader chunk size.",
          maxMeasurementCountInTablet < measurementCount);

      printScanParserPerformanceResult(
          alignedTsFile.length(),
          deviceCount,
          measurementCount,
          rowCountPerDevice,
          tabletRowCount,
          pipeMaxReaderChunkSize,
          expectedPointCount,
          writeElapsedNanos,
          parseElapsedNanos,
          tabletCount,
          alignedTabletCount,
          tabletRowCountSum,
          pointCount,
          minMeasurementCountInTablet,
          maxMeasurementCountInTablet);
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
    }
  }

  @Test
  public void manualTestQueryParserPerformance() throws Exception {
    Assume.assumeTrue(
        "Set -D" + MANUAL_QUERY_PARSER_PERFORMANCE_TEST + "=true to run this manual test.",
        Boolean.getBoolean(MANUAL_QUERY_PARSER_PERFORMANCE_TEST));

    final int deviceCount =
        getManualPerformanceIntProperty("iotdb.query.parser.performance.device.count", 1);
    final int measurementCount =
        getManualPerformanceIntProperty("iotdb.query.parser.performance.measurement.count", 256);
    final int rowCountPerDevice =
        getManualPerformanceIntProperty("iotdb.query.parser.performance.row.count", 200_000);
    final int tabletRowCount =
        getManualPerformanceIntProperty("iotdb.query.parser.performance.tablet.row.count", 1024);
    final long expectedPointCount = (long) deviceCount * measurementCount * rowCountPerDevice;

    alignedTsFile = new File("query-parser-performance.tsfile");
    final List<IMeasurementSchema> schemaList = new ArrayList<>();
    for (int i = 0; i < measurementCount; ++i) {
      schemaList.add(
          new MeasurementSchema("s" + i, TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
    }

    final long writeStartTime = System.nanoTime();
    generateLargeAlignedTsFile(
        alignedTsFile, schemaList, deviceCount, rowCountPerDevice, tabletRowCount);
    final long writeElapsedNanos = System.nanoTime() - writeStartTime;

    final ParserPerformanceStats stats;
    final long parseStartTime = System.nanoTime();
    try (final TsFileInsertionEventQueryParser parser =
        new TsFileInsertionEventQueryParser(
            alignedTsFile, new PrefixTreePattern("root"), Long.MIN_VALUE, Long.MAX_VALUE, null)) {
      stats =
          collectTabletInsertionEventParserPerformanceStats(
              parser.toTabletInsertionEvents(), false);
    }
    final long parseElapsedNanos = System.nanoTime() - parseStartTime;

    Assert.assertEquals(expectedPointCount, stats.pointCount);
    Assert.assertTrue(
        "Expected TsFileInsertionEventQueryParser to parse tablets.", stats.tabletCount > 0);

    printTabletInsertionEventParserPerformanceResult(
        "TsFileInsertionEventQueryParser",
        alignedTsFile.length(),
        String.format(
            Locale.ROOT,
            "deviceCount=%d, measurementCount=%d, rowCountPerDevice=%d",
            deviceCount,
            measurementCount,
            rowCountPerDevice),
        tabletRowCount,
        "",
        expectedPointCount,
        writeElapsedNanos,
        parseElapsedNanos,
        stats,
        "measurement");
  }

  @Test
  public void manualTestTableParserSplitPerformance() throws Exception {
    Assume.assumeTrue(
        "Set -D" + MANUAL_TABLE_PARSER_PERFORMANCE_TEST + "=true to run this manual test.",
        Boolean.getBoolean(MANUAL_TABLE_PARSER_PERFORMANCE_TEST));

    final int tableCount =
        getManualPerformanceIntProperty("iotdb.table.parser.performance.table.count", 1);
    final int deviceCount =
        getManualPerformanceIntProperty("iotdb.table.parser.performance.device.count", 1);
    final int tagCount =
        getManualPerformanceIntProperty("iotdb.table.parser.performance.tag.count", 1);
    final int fieldCount =
        getManualPerformanceIntProperty("iotdb.table.parser.performance.field.count", 256);
    final int rowCountPerDevice =
        getManualPerformanceIntProperty("iotdb.table.parser.performance.row.count", 200_000);
    final int tabletRowCount =
        getManualPerformanceIntProperty("iotdb.table.parser.performance.tablet.row.count", 1024);
    final long pipeMaxReaderChunkSize =
        getManualPerformanceLongProperty(
            "iotdb.table.parser.performance.reader.chunk.size", 1024 * 1024L);
    final long expectedPointCount =
        (long) tableCount * deviceCount * fieldCount * rowCountPerDevice;
    final long originalPipeMaxReaderChunkSize =
        PipeConfig.getInstance().getPipeMaxReaderChunkSize();

    CommonDescriptor.getInstance().getConfig().setPipeMaxReaderChunkSize(pipeMaxReaderChunkSize);

    alignedTsFile = new File("table-parser-split-performance.tsfile");
    try {
      final long writeStartTime = System.nanoTime();
      generateLargeTableTsFile(
          alignedTsFile,
          tableCount,
          deviceCount,
          tagCount,
          fieldCount,
          rowCountPerDevice,
          tabletRowCount);
      final long writeElapsedNanos = System.nanoTime() - writeStartTime;

      final ParserPerformanceStats stats;
      final long parseStartTime = System.nanoTime();
      try (final TsFileInsertionEventTableParser parser =
          new TsFileInsertionEventTableParser(
              alignedTsFile,
              new TablePattern(true, null, null),
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              null,
              null,
              null,
              false)) {
        stats =
            collectTabletInsertionEventParserPerformanceStats(
                parser.toTabletInsertionEvents(), true);
      }
      final long parseElapsedNanos = System.nanoTime() - parseStartTime;

      Assert.assertEquals(expectedPointCount, stats.pointCount);
      Assert.assertTrue(
          "Expected TsFileInsertionEventTableParser to split tablets.", stats.tabletCount > 1);
      Assert.assertTrue(
          "Expected field split by pipe max reader chunk size.",
          fieldCount == 1 || stats.maxColumnCountInTablet < fieldCount);

      printTabletInsertionEventParserPerformanceResult(
          "TsFileInsertionEventTableParser split",
          alignedTsFile.length(),
          String.format(
              Locale.ROOT,
              "tableCount=%d, deviceCount=%d, tagCount=%d, fieldCount=%d, rowCountPerDevice=%d",
              tableCount,
              deviceCount,
              tagCount,
              fieldCount,
              rowCountPerDevice),
          tabletRowCount,
          ", pipeMaxReaderChunkSize=" + formatBytes(pipeMaxReaderChunkSize),
          expectedPointCount,
          writeElapsedNanos,
          parseElapsedNanos,
          stats,
          "field");
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
    }
  }

  public void testToTabletInsertionEvents(final boolean isQuery) throws Exception {
    // Test empty chunk
    testMixedTsFileWithEmptyChunk(isQuery);

    // Test partial null value
    testPartialNullValue(isQuery);

    // Test the combinations of pipe and tsFile settings
    final Set<Integer> deviceNumbers = new HashSet<>();
    deviceNumbers.add(1);
    deviceNumbers.add(2);

    final Set<Integer> measurementNumbers = new HashSet<>();
    measurementNumbers.add(1);
    measurementNumbers.add(2);

    final Set<String> patternFormats = new HashSet<>();
    patternFormats.add(PREFIX_FORMAT);
    patternFormats.add(IOTDB_FORMAT);

    final Set<Pair<Long, Long>> startEndTimes = new HashSet<>();
    startEndTimes.add(new Pair<>(100L, TSFILE_START_TIME - 1));
    startEndTimes.add(new Pair<>(100L, TSFILE_START_TIME));
    startEndTimes.add(new Pair<>(100L, TSFILE_START_TIME + 1));

    startEndTimes.add(new Pair<>(TSFILE_START_TIME - 1, TSFILE_START_TIME - 1));
    startEndTimes.add(new Pair<>(TSFILE_START_TIME, TSFILE_START_TIME));
    startEndTimes.add(new Pair<>(TSFILE_START_TIME + 1, TSFILE_START_TIME + 1));

    startEndTimes.add(new Pair<>(TSFILE_START_TIME + 1, TSFILE_START_TIME + 1));
    startEndTimes.add(new Pair<>(TSFILE_START_TIME + 1, TSFILE_START_TIME + 10));
    startEndTimes.add(new Pair<>(TSFILE_START_TIME + 1, TSFILE_START_TIME + 100));
    startEndTimes.add(new Pair<>(TSFILE_START_TIME + 1, TSFILE_START_TIME + 10000));

    startEndTimes.add(new Pair<>(TSFILE_START_TIME + 1000000, TSFILE_START_TIME + 2000000));

    startEndTimes.add(new Pair<>(Long.MIN_VALUE, Long.MAX_VALUE));

    for (final int deviceNumber : deviceNumbers) {
      for (final int measurementNumber : measurementNumbers) {
        for (final String patternFormat : patternFormats) {
          for (final Pair<Long, Long> startEndTime : startEndTimes) {
            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                0,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);
            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                1,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);
            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                2,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);

            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                999,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);
            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                1000,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);
            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                1001,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);

            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                999 * 2 + 1,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);
            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                1000,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);
            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                1001 * 2 - 1,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);

            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                1023,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);
            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                1024,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);
            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                1025,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);

            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                1023 * 2 + 1,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);
            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                1024 * 2,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);
            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                1025 * 2 - 1,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);

            testToTabletInsertionEvents(
                deviceNumber,
                measurementNumber,
                10001,
                patternFormat,
                startEndTime.left,
                startEndTime.right,
                isQuery);
          }
        }
      }
    }
  }

  private void testToTabletInsertionEvents(
      final int deviceNumber,
      final int measurementNumber,
      final int rowNumberInOneDevice,
      final String patternFormat,
      final long startTime,
      final long endTime,
      final boolean isQuery)
      throws Exception {
    LOGGER.debug(
        "testToTabletInsertionEvents: deviceNumber: {}, measurementNumber: {}, rowNumberInOneDevice: {}, patternFormat: {}, startTime: {}, endTime: {}",
        deviceNumber,
        measurementNumber,
        rowNumberInOneDevice,
        patternFormat,
        startTime,
        endTime);

    alignedTsFile =
        TsFileGeneratorUtils.generateAlignedTsFile(
            "aligned.tsfile",
            deviceNumber,
            measurementNumber,
            rowNumberInOneDevice,
            (int) TSFILE_START_TIME,
            10000,
            700,
            50);
    nonalignedTsFile =
        TsFileGeneratorUtils.generateNonAlignedTsFile(
            "nonaligned.tsfile",
            deviceNumber,
            measurementNumber,
            rowNumberInOneDevice,
            (int) TSFILE_START_TIME,
            10000,
            700,
            50);

    final int tsfileEndTime = (int) TSFILE_START_TIME + rowNumberInOneDevice - 1;

    int expectedRowNumber = rowNumberInOneDevice;
    Assert.assertTrue(startTime <= endTime);
    if (startTime != Long.MIN_VALUE && endTime != Long.MAX_VALUE) {
      if (startTime < TSFILE_START_TIME) {
        if (endTime < TSFILE_START_TIME) {
          expectedRowNumber = 0;
        } else {
          expectedRowNumber =
              Math.min((int) (endTime - TSFILE_START_TIME + 1), rowNumberInOneDevice);
        }
      } else if (tsfileEndTime < startTime) {
        expectedRowNumber = 0;
      } else {
        expectedRowNumber =
            Math.min(
                (int) (Math.min(endTime, tsfileEndTime) - startTime + 1), rowNumberInOneDevice);
      }
    }

    final TreePattern rootPattern;
    switch (patternFormat) {
      case PREFIX_FORMAT:
        rootPattern = new PrefixTreePattern("root");
        break;
      case IOTDB_FORMAT:
      default:
        rootPattern = new IoTDBTreePattern("root.**");
        break;
    }

    testTsFilePointNum(
        alignedTsFile,
        rootPattern,
        startTime,
        endTime,
        isQuery,
        deviceNumber * expectedRowNumber * measurementNumber);
    testTsFilePointNum(
        nonalignedTsFile,
        rootPattern,
        startTime,
        endTime,
        isQuery,
        deviceNumber * expectedRowNumber * measurementNumber);

    final AtomicReference<String> oneDeviceInAlignedTsFile = new AtomicReference<>();
    final AtomicReference<String> oneMeasurementInAlignedTsFile = new AtomicReference<>();

    final AtomicReference<String> oneDeviceInUnalignedTsFile = new AtomicReference<>();
    final AtomicReference<String> oneMeasurementInUnalignedTsFile = new AtomicReference<>();

    try (final TsFileSequenceReader alignedReader =
            new TsFileSequenceReader(alignedTsFile.getAbsolutePath());
        final TsFileSequenceReader nonalignedReader =
            new TsFileSequenceReader(nonalignedTsFile.getAbsolutePath())) {

      alignedReader
          .getDeviceMeasurementsMap()
          .forEach(
              (k, v) ->
                  v.stream()
                      .filter(p -> p != null && !p.isEmpty())
                      .forEach(
                          p -> {
                            oneDeviceInAlignedTsFile.set(k.toString());
                            oneMeasurementInAlignedTsFile.set(new Path(k, p, false).toString());
                          }));
      nonalignedReader
          .getDeviceMeasurementsMap()
          .forEach(
              (k, v) ->
                  v.stream()
                      .filter(p -> p != null && !p.isEmpty())
                      .forEach(
                          p -> {
                            oneDeviceInUnalignedTsFile.set((k.toString()));
                            oneMeasurementInUnalignedTsFile.set(new Path(k, p, false).toString());
                          }));
    }

    final TreePattern oneAlignedDevicePattern;
    final TreePattern oneNonAlignedDevicePattern;
    switch (patternFormat) {
      case PREFIX_FORMAT:
        oneAlignedDevicePattern = new PrefixTreePattern(oneDeviceInAlignedTsFile.get());
        oneNonAlignedDevicePattern = new PrefixTreePattern(oneDeviceInUnalignedTsFile.get());
        break;
      case IOTDB_FORMAT:
      default:
        oneAlignedDevicePattern = new IoTDBTreePattern(oneDeviceInAlignedTsFile.get() + ".**");
        oneNonAlignedDevicePattern = new IoTDBTreePattern(oneDeviceInUnalignedTsFile.get() + ".**");
        break;
    }

    testTsFilePointNum(
        alignedTsFile,
        oneAlignedDevicePattern,
        startTime,
        endTime,
        isQuery,
        expectedRowNumber * measurementNumber);
    testTsFilePointNum(
        nonalignedTsFile,
        oneNonAlignedDevicePattern,
        startTime,
        endTime,
        isQuery,
        expectedRowNumber * measurementNumber);

    final TreePattern oneAlignedMeasurementPattern;
    final TreePattern oneNonAlignedMeasurementPattern;
    switch (patternFormat) {
      case PREFIX_FORMAT:
        oneAlignedMeasurementPattern = new PrefixTreePattern(oneMeasurementInAlignedTsFile.get());
        oneNonAlignedMeasurementPattern =
            new PrefixTreePattern(oneMeasurementInUnalignedTsFile.get());
        break;
      case IOTDB_FORMAT:
      default:
        oneAlignedMeasurementPattern = new IoTDBTreePattern(oneMeasurementInAlignedTsFile.get());
        oneNonAlignedMeasurementPattern =
            new IoTDBTreePattern(oneMeasurementInUnalignedTsFile.get());
        break;
    }

    testTsFilePointNum(
        alignedTsFile,
        oneAlignedMeasurementPattern,
        startTime,
        endTime,
        isQuery,
        expectedRowNumber);
    testTsFilePointNum(
        nonalignedTsFile,
        oneNonAlignedMeasurementPattern,
        startTime,
        endTime,
        isQuery,
        expectedRowNumber);

    final TreePattern notExistPattern;
    switch (patternFormat) {
      case PREFIX_FORMAT:
        notExistPattern = new PrefixTreePattern("root.`not-exist-pattern`");
        break;
      case IOTDB_FORMAT:
      default:
        notExistPattern = new IoTDBTreePattern("root.`not-exist-pattern`");
        break;
    }

    testTsFilePointNum(alignedTsFile, notExistPattern, startTime, endTime, isQuery, 0);
    testTsFilePointNum(nonalignedTsFile, notExistPattern, startTime, endTime, isQuery, 0);
  }

  private void testMixedTsFileWithEmptyChunk(final boolean isQuery) throws Exception {
    final File tsFile = new File("0-0-1-0.tsfile");
    resource = new TsFileResource(tsFile);
    resource.updatePlanIndexes(0);
    resource.setStatusForTest(TsFileResourceStatus.NORMAL);
    try (final CompactionTestFileWriter writer = new CompactionTestFileWriter(resource)) {
      writer.startChunkGroup("d1");
      writer.generateSimpleAlignedSeriesToCurrentDeviceWithNullValue(
          Arrays.asList("s0", "s1", "s2"),
          new TimeRange[] {new TimeRange(10, 40)},
          TSEncoding.PLAIN,
          CompressionType.LZ4,
          Arrays.asList(false, false, true));
      writer.endChunkGroup();
      writer.startChunkGroup("d2");
      writer.generateSimpleNonAlignedSeriesToCurrentDevice(
          "s0", new TimeRange[] {new TimeRange(10, 40)}, TSEncoding.PLAIN, CompressionType.LZ4);
      writer.generateSimpleNonAlignedSeriesToCurrentDevice(
          "s1",
          new TimeRange[] {new TimeRange(40, 40), new TimeRange(50, 70)},
          TSEncoding.PLAIN,
          CompressionType.LZ4);
      writer.endChunkGroup();
      writer.endFile();
    }

    testTsFilePointNum(
        resource.getTsFile(),
        new PrefixTreePattern("root"),
        Long.MIN_VALUE,
        Long.MAX_VALUE,
        isQuery,
        115);
    resource.remove();
    resource = null;
  }

  private void testPartialNullValue(final boolean isQuery) throws Exception {
    alignedTsFile = new File("0-0-2-0.tsfile");

    final List<IMeasurementSchema> schemaList = new ArrayList<>();
    schemaList.add(new MeasurementSchema("s1", TSDataType.TIMESTAMP));
    schemaList.add(new MeasurementSchema("s2", TSDataType.STRING));
    schemaList.add(new MeasurementSchema("s3", TSDataType.DATE));

    final Tablet t = new Tablet("root.sg.d", schemaList, 1024);
    t.addTimestamp(0, 1000);
    t.addTimestamp(1, 2000);
    t.addValue("s1", 0, 2L);
    t.addValue("s2", 0, null);
    t.addValue("s3", 0, LocalDate.of(2020, 8, 1));
    t.addValue("s1", 1, null);
    t.addValue("s2", 1, new Binary("test", TSFileConfig.STRING_CHARSET));
    t.addValue("s3", 1, LocalDate.of(2024, 8, 1));

    try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
      writer.registerAlignedTimeseries(new PartialPath("root.sg.d"), schemaList);
      writer.writeAligned(t);
    }
    testTsFilePointNum(
        alignedTsFile, new PrefixTreePattern("root"), Long.MIN_VALUE, Long.MAX_VALUE, isQuery, 4);
  }

  private void testTreeParserSkipsUnnecessaryBitMaps(final boolean isQuery) throws Exception {
    final long originalPipeMaxReaderChunkSize =
        PipeConfig.getInstance().getPipeMaxReaderChunkSize();
    CommonDescriptor.getInstance()
        .getConfig()
        .setPipeMaxReaderChunkSize(BITMAP_TEST_PIPE_MAX_READER_CHUNK_SIZE);

    try {
      alignedTsFile =
          new File(isQuery ? "query-parser-bitmap.tsfile" : "scan-parser-bitmap.tsfile");
      if (alignedTsFile.exists()) {
        Assert.assertTrue(alignedTsFile.delete());
      }

      final List<IMeasurementSchema> schemaList =
          Arrays.asList(
              new MeasurementSchema("dense", TSDataType.INT64),
              new MeasurementSchema("sparse", TSDataType.INT64));
      final Tablet tablet = new Tablet("root.sg.d", schemaList, 2);
      for (int rowIndex = 0; rowIndex < 2; ++rowIndex) {
        tablet.addTimestamp(rowIndex, rowIndex);
        tablet.addValue("dense", rowIndex, (long) rowIndex);
        tablet.addValue("sparse", rowIndex, rowIndex == 0 ? 100L : null);
      }

      try (final TsFileWriter writer = new TsFileWriter(alignedTsFile)) {
        writer.registerAlignedTimeseries(new PartialPath("root.sg.d"), schemaList);
        writer.writeAligned(tablet);
      }

      try (final TsFileInsertionEventParser parser =
          isQuery
              ? new TsFileInsertionEventQueryParser(
                  alignedTsFile,
                  new PrefixTreePattern("root"),
                  Long.MIN_VALUE,
                  Long.MAX_VALUE,
                  null)
              : new TsFileInsertionEventScanParser(
                  alignedTsFile,
                  new PrefixTreePattern("root"),
                  Long.MIN_VALUE,
                  Long.MAX_VALUE,
                  null,
                  null,
                  false)) {
        final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();
        Assert.assertTrue(iterator.hasNext());
        Tablet parsedTablet = ((PipeRawTabletInsertionEvent) iterator.next()).convertToTablet();
        if (parsedTablet.getSchemas().size() > 1) {
          assertBitMapExistenceByMeasurement(parsedTablet, Map.of("dense", false, "sparse", true));
          Assert.assertTrue(parsedTablet.isNull(1, getColumnIndex(parsedTablet, "sparse")));
          Assert.assertFalse(iterator.hasNext());
        } else {
          Assert.assertNull(parsedTablet.getBitMaps());
          Assert.assertTrue(iterator.hasNext());
          while (iterator.hasNext()) {
            parsedTablet = ((PipeRawTabletInsertionEvent) iterator.next()).convertToTablet();
            Assert.assertNull(parsedTablet.getBitMaps());
          }
        }
      }
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
    }
  }

  private void assertBitMapExistence(
      final Tablet tablet, final boolean... expectedColumnHasBitMap) {
    final BitMap[] bitMaps = tablet.getBitMaps();
    Assert.assertNotNull(bitMaps);
    Assert.assertEquals(expectedColumnHasBitMap.length, bitMaps.length);
    for (int i = 0; i < expectedColumnHasBitMap.length; ++i) {
      if (expectedColumnHasBitMap[i]) {
        Assert.assertNotNull(bitMaps[i]);
      } else {
        Assert.assertNull(bitMaps[i]);
      }
    }
  }

  private void assertBitMapExistenceByMeasurement(
      final Tablet tablet, final Map<String, Boolean> expectedMeasurementHasBitMap) {
    final BitMap[] bitMaps = tablet.getBitMaps();
    Assert.assertNotNull(bitMaps);
    Assert.assertEquals(tablet.getSchemas().size(), bitMaps.length);
    Assert.assertEquals(expectedMeasurementHasBitMap.size(), tablet.getSchemas().size());
    for (int i = 0; i < tablet.getSchemas().size(); ++i) {
      final String measurement = tablet.getSchemas().get(i).getMeasurementName();
      Assert.assertTrue(expectedMeasurementHasBitMap.containsKey(measurement));
      if (expectedMeasurementHasBitMap.get(measurement)) {
        Assert.assertNotNull(bitMaps[i]);
      } else {
        Assert.assertNull(bitMaps[i]);
      }
    }
  }

  private int getColumnIndex(final Tablet tablet, final String measurement) {
    for (int i = 0; i < tablet.getSchemas().size(); ++i) {
      if (tablet.getSchemas().get(i).getMeasurementName().equals(measurement)) {
        return i;
      }
    }
    fail(String.format("Measurement %s does not exist in tablet.", measurement));
    return -1;
  }

  private void generateLargeAlignedTsFile(
      final File tsFile,
      final List<IMeasurementSchema> schemaList,
      final int deviceCount,
      final int rowCountPerDevice,
      final int tabletRowCount)
      throws Exception {
    if (tsFile.exists()) {
      Assert.assertTrue(tsFile.delete());
    }

    try (final TsFileWriter writer = new TsFileWriter(tsFile)) {
      for (int deviceIndex = 0; deviceIndex < deviceCount; ++deviceIndex) {
        final String device = "root.sg.performance.d" + deviceIndex;
        writer.registerAlignedTimeseries(new PartialPath(device), schemaList);

        final Tablet tablet = new Tablet(device, schemaList, tabletRowCount);
        for (int row = 0; row < rowCountPerDevice; ++row) {
          int rowIndex = tablet.getRowSize();
          if (rowIndex == tablet.getMaxRowNumber()) {
            writer.writeAligned(tablet);
            tablet.reset();
            rowIndex = 0;
          }

          tablet.addTimestamp(rowIndex, row);
          for (int measurementIndex = 0; measurementIndex < schemaList.size(); ++measurementIndex) {
            tablet.addValue(
                rowIndex,
                measurementIndex,
                ((long) deviceIndex << 48) + (long) row * schemaList.size() + measurementIndex);
          }
        }

        if (tablet.getRowSize() > 0) {
          writer.writeAligned(tablet);
        }
      }
    }
  }

  private Tablet generateSimpleTableTablet(
      final String tableName,
      final List<String> columnNameList,
      final List<TSDataType> dataTypeList,
      final List<ColumnCategory> columnCategoryList,
      final String tagValue,
      final long... timestamps) {
    final Tablet tablet =
        new Tablet(tableName, columnNameList, dataTypeList, columnCategoryList, timestamps.length);
    for (int rowIndex = 0; rowIndex < timestamps.length; ++rowIndex) {
      tablet.addTimestamp(rowIndex, timestamps[rowIndex]);
      tablet.addValue(rowIndex, 0, tagValue);
      tablet.addValue(rowIndex, 1, (long) rowIndex);
    }
    return tablet;
  }

  private void generateLargeTableTsFile(
      final File tsFile,
      final int tableCount,
      final int deviceCount,
      final int tagCount,
      final int fieldCount,
      final int rowCountPerDevice,
      final int tabletRowCount)
      throws Exception {
    if (tsFile.exists()) {
      Assert.assertTrue(tsFile.delete());
    }

    try (final TsFileWriter writer = new TsFileWriter(tsFile)) {
      for (int tableIndex = 0; tableIndex < tableCount; ++tableIndex) {
        final String tableName = "performance_table_" + tableIndex;
        final List<IMeasurementSchema> schemaList = new ArrayList<>();
        final List<String> columnNameList = new ArrayList<>();
        final List<TSDataType> dataTypeList = new ArrayList<>();
        final List<ColumnCategory> columnCategoryList = new ArrayList<>();

        for (int tagIndex = 0; tagIndex < tagCount; ++tagIndex) {
          final String tagName = "tag" + tagIndex;
          schemaList.add(
              new MeasurementSchema(
                  tagName, TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4));
          columnNameList.add(tagName);
          dataTypeList.add(TSDataType.STRING);
          columnCategoryList.add(ColumnCategory.TAG);
        }

        for (int fieldIndex = 0; fieldIndex < fieldCount; ++fieldIndex) {
          final String fieldName = "s" + fieldIndex;
          schemaList.add(
              new MeasurementSchema(
                  fieldName, TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
          columnNameList.add(fieldName);
          dataTypeList.add(TSDataType.INT64);
          columnCategoryList.add(ColumnCategory.FIELD);
        }

        writer.registerTableSchema(new TableSchema(tableName, schemaList, columnCategoryList));

        for (int deviceIndex = 0; deviceIndex < deviceCount; ++deviceIndex) {
          final Tablet tablet =
              new Tablet(
                  tableName, columnNameList, dataTypeList, columnCategoryList, tabletRowCount);

          for (int row = 0; row < rowCountPerDevice; ++row) {
            int rowIndex = tablet.getRowSize();
            if (rowIndex == tablet.getMaxRowNumber()) {
              writer.writeTable(tablet);
              tablet.reset();
              rowIndex = 0;
            }

            tablet.addTimestamp(rowIndex, row);
            for (int tagIndex = 0; tagIndex < tagCount; ++tagIndex) {
              tablet.addValue(rowIndex, tagIndex, "d" + deviceIndex + "_tag" + tagIndex);
            }
            for (int fieldIndex = 0; fieldIndex < fieldCount; ++fieldIndex) {
              tablet.addValue(
                  rowIndex,
                  tagCount + fieldIndex,
                  ((long) tableIndex << 56)
                      + ((long) deviceIndex << 48)
                      + (long) row * fieldCount
                      + fieldIndex);
            }
          }

          if (tablet.getRowSize() > 0) {
            writer.writeTable(tablet);
          }
        }
      }
    }
  }

  private ParserPerformanceStats collectTabletInsertionEventParserPerformanceStats(
      final Iterable<TabletInsertionEvent> tabletInsertionEvents,
      final boolean countFieldColumnsOnly) {
    final ParserPerformanceStats stats = new ParserPerformanceStats();

    for (final TabletInsertionEvent tabletInsertionEvent : tabletInsertionEvents) {
      Assert.assertTrue(
          "Expected parser to generate PipeRawTabletInsertionEvent.",
          tabletInsertionEvent instanceof PipeRawTabletInsertionEvent);

      final Tablet tablet = ((PipeRawTabletInsertionEvent) tabletInsertionEvent).convertToTablet();
      final int columnCount =
          countFieldColumnsOnly ? getFieldColumnCount(tablet) : tablet.getSchemas().size();

      ++stats.tabletCount;
      stats.tabletRowCountSum += tablet.getRowSize();
      stats.pointCount += (long) tablet.getRowSize() * columnCount;
      stats.minColumnCountInTablet = Math.min(stats.minColumnCountInTablet, columnCount);
      stats.maxColumnCountInTablet = Math.max(stats.maxColumnCountInTablet, columnCount);
    }

    return stats;
  }

  private int getFieldColumnCount(final Tablet tablet) {
    if (Objects.isNull(tablet.getColumnTypes())) {
      return tablet.getSchemas().size();
    }

    int fieldCount = 0;
    for (final ColumnCategory columnCategory : tablet.getColumnTypes()) {
      if (ColumnCategory.FIELD.equals(columnCategory)) {
        ++fieldCount;
      }
    }
    return fieldCount;
  }

  private int getManualPerformanceIntProperty(final String propertyName, final int defaultValue) {
    final int value = Integer.getInteger(propertyName, defaultValue);
    Assert.assertTrue(propertyName + " should be positive.", value > 0);
    return value;
  }

  private long getManualPerformanceLongProperty(
      final String propertyName, final long defaultValue) {
    final Long value = Long.getLong(propertyName, defaultValue);
    Assert.assertTrue(propertyName + " should be positive.", value > 0);
    return value;
  }

  private void printScanParserPerformanceResult(
      final long tsFileSizeInBytes,
      final int deviceCount,
      final int measurementCount,
      final int rowCountPerDevice,
      final int inputTabletRowCount,
      final long pipeMaxReaderChunkSize,
      final long expectedPointCount,
      final long writeElapsedNanos,
      final long parseElapsedNanos,
      final int tabletCount,
      final int alignedTabletCount,
      final long parsedTabletRowCount,
      final long pointCount,
      final int minMeasurementCountInTablet,
      final int maxMeasurementCountInTablet) {
    final double writeElapsedSeconds = nanosToSeconds(writeElapsedNanos);
    final double parseElapsedSeconds = nanosToSeconds(parseElapsedNanos);
    final double pointThroughput = pointCount / Math.max(parseElapsedSeconds, 1.0e-9);
    final double fileThroughputInMiBPerSecond =
        tsFileSizeInBytes / 1024.0 / 1024.0 / Math.max(parseElapsedSeconds, 1.0e-9);

    System.out.printf(
        Locale.ROOT,
        "%nTsFileInsertionEventScanParser split performance:%n"
            + "  fileSize=%s%n"
            + "  deviceCount=%d, measurementCount=%d, rowCountPerDevice=%d, expectedPoints=%d%n"
            + "  inputTabletRowCount=%d, pipeMaxReaderChunkSize=%s%n"
            + "  writeTime=%.3fs, parseTime=%.3fs%n"
            + "  tablets=%d, alignedTablets=%d, parsedTabletRows=%d, points=%d%n"
            + "  measurementCountInTablet[min=%d, max=%d]%n"
            + "  pointThroughput=%.2f points/s, fileThroughput=%.2f MiB/s%n",
        formatBytes(tsFileSizeInBytes),
        deviceCount,
        measurementCount,
        rowCountPerDevice,
        expectedPointCount,
        inputTabletRowCount,
        formatBytes(pipeMaxReaderChunkSize),
        writeElapsedSeconds,
        parseElapsedSeconds,
        tabletCount,
        alignedTabletCount,
        parsedTabletRowCount,
        pointCount,
        minMeasurementCountInTablet,
        maxMeasurementCountInTablet,
        pointThroughput,
        fileThroughputInMiBPerSecond);
  }

  private void printTabletInsertionEventParserPerformanceResult(
      final String parserName,
      final long tsFileSizeInBytes,
      final String dataShape,
      final int inputTabletRowCount,
      final String extraConfig,
      final long expectedPointCount,
      final long writeElapsedNanos,
      final long parseElapsedNanos,
      final ParserPerformanceStats stats,
      final String columnName) {
    final double writeElapsedSeconds = nanosToSeconds(writeElapsedNanos);
    final double parseElapsedSeconds = nanosToSeconds(parseElapsedNanos);
    final double pointThroughput = stats.pointCount / Math.max(parseElapsedSeconds, 1.0e-9);
    final double fileThroughputInMiBPerSecond =
        tsFileSizeInBytes / 1024.0 / 1024.0 / Math.max(parseElapsedSeconds, 1.0e-9);
    final int minColumnCountInTablet = stats.tabletCount == 0 ? 0 : stats.minColumnCountInTablet;

    System.out.printf(
        Locale.ROOT,
        "%n%s performance:%n"
            + "  fileSize=%s%n"
            + "  %s, expectedPoints=%d%n"
            + "  inputTabletRowCount=%d%s%n"
            + "  writeTime=%.3fs, parseTime=%.3fs%n"
            + "  tablets=%d, parsedTabletRows=%d, points=%d%n"
            + "  %sCountInTablet[min=%d, max=%d]%n"
            + "  pointThroughput=%.2f points/s, fileThroughput=%.2f MiB/s%n",
        parserName,
        formatBytes(tsFileSizeInBytes),
        dataShape,
        expectedPointCount,
        inputTabletRowCount,
        extraConfig,
        writeElapsedSeconds,
        parseElapsedSeconds,
        stats.tabletCount,
        stats.tabletRowCountSum,
        stats.pointCount,
        columnName,
        minColumnCountInTablet,
        stats.maxColumnCountInTablet,
        pointThroughput,
        fileThroughputInMiBPerSecond);
  }

  private double nanosToSeconds(final long nanos) {
    return nanos / 1_000_000_000.0;
  }

  private String formatBytes(final long bytes) {
    double value = bytes;
    final String[] units = {"B", "KiB", "MiB", "GiB"};
    int unitIndex = 0;
    while (value >= 1024 && unitIndex < units.length - 1) {
      value /= 1024;
      ++unitIndex;
    }
    return String.format(Locale.ROOT, "%.2f %s", value, units[unitIndex]);
  }

  private void testTsFilePointNum(
      final File tsFile,
      final TreePattern pattern,
      final long startTime,
      final long endTime,
      final boolean isQuery,
      final int expectedCount) {
    final PipeTsFileInsertionEvent tsFileInsertionEvent =
        new PipeTsFileInsertionEvent(
            false,
            "",
            new TsFileResource(tsFile),
            null,
            true,
            false,
            false,
            null,
            null,
            0,
            null,
            null,
            null,
            null,
            null,
            null,
            true,
            Long.MIN_VALUE,
            Long.MAX_VALUE);
    try (final TsFileInsertionEventParser tsFileContainer =
        isQuery
            ? new TsFileInsertionEventQueryParser(
                tsFile, pattern, startTime, endTime, tsFileInsertionEvent)
            : new TsFileInsertionEventScanParser(
                tsFile, pattern, startTime, endTime, null, tsFileInsertionEvent, false)) {
      final AtomicInteger count1 = new AtomicInteger(0);
      final AtomicInteger count2 = new AtomicInteger(0);
      final AtomicInteger count3 = new AtomicInteger(0);

      tsFileContainer
          .toTabletInsertionEvents()
          .forEach(
              event ->
                  event
                      .processRowByRow(
                          (row, collector) -> {
                            try {
                              collector.collectRow(row);
                              count1.addAndGet(getNonNullSize(row));
                            } catch (final IOException e) {
                              throw new RuntimeException(e);
                            }
                          })
                      .forEach(
                          tabletInsertionEvent1 ->
                              tabletInsertionEvent1
                                  .processRowByRow(
                                      (row, collector) -> {
                                        try {
                                          collector.collectRow(row);
                                          count2.addAndGet(getNonNullSize(row));
                                        } catch (final IOException e) {
                                          throw new RuntimeException(e);
                                        }
                                      })
                                  .forEach(
                                      tabletInsertionEvent2 ->
                                          tabletInsertionEvent2.processTabletWithCollect(
                                              (tablet, collector) -> {
                                                try {
                                                  collector.collectTablet(tablet);
                                                  count3.addAndGet(getNonNullSize(tablet));
                                                } catch (final IOException e) {
                                                  throw new RuntimeException(e);
                                                }
                                              }))));

      Assert.assertEquals(expectedCount, count1.get());
      Assert.assertEquals(expectedCount, count2.get());
      Assert.assertEquals(expectedCount, count3.get());
    } catch (final Exception e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  private int getNonNullSize(final Row row) {
    int count = 0;
    for (int i = 0; i < row.size(); ++i) {
      if (!row.isNull(i)) {
        ++count;
      }
    }
    return count;
  }

  private int getNonNullSize(final Tablet tablet) {
    int count = 0;
    for (int i = 0; i < tablet.getRowSize(); ++i) {
      for (int j = 0; j < tablet.getSchemas().size(); ++j) {
        if (!tablet.isNull(i, j)) {
          ++count;
        }
      }
    }
    return count;
  }

  private TsFileInsertionEventParserMemoryBlock getAllocatedChunkMemory(
      final TsFileInsertionEventScanParser parser)
      throws NoSuchFieldException, IllegalAccessException {
    final Field field =
        TsFileInsertionEventScanParser.class.getDeclaredField("allocatedMemoryBlockForChunk");
    field.setAccessible(true);
    return (TsFileInsertionEventParserMemoryBlock) field.get(parser);
  }

  private void replaceAllocatedChunkMemory(
      final TsFileInsertionEventScanParser parser,
      final TsFileInsertionEventParserMemoryBlock replacement)
      throws NoSuchFieldException, IllegalAccessException {
    final Field field =
        TsFileInsertionEventScanParser.class.getDeclaredField("allocatedMemoryBlockForChunk");
    field.setAccessible(true);
    ((TsFileInsertionEventParserMemoryBlock) field.get(parser)).close();
    field.set(parser, replacement);
  }

  private void replaceAllocatedChunkMemory(
      final TsFileInsertionEventTableParser parser,
      final TsFileInsertionEventParserMemoryBlock replacement)
      throws NoSuchFieldException, IllegalAccessException {
    final Field field =
        TsFileInsertionEventTableParser.class.getDeclaredField("allocatedMemoryBlockForChunk");
    field.setAccessible(true);
    ((TsFileInsertionEventParserMemoryBlock) field.get(parser)).close();
    field.set(parser, replacement);
  }

  private void replaceAllocatedChunkMetadataMemory(
      final TsFileInsertionEventTableParser parser,
      final TsFileInsertionEventParserMemoryBlock replacement)
      throws NoSuchFieldException, IllegalAccessException {
    final Field field =
        TsFileInsertionEventTableParser.class.getDeclaredField("allocatedMemoryBlockForChunkMeta");
    field.setAccessible(true);
    ((TsFileInsertionEventParserMemoryBlock) field.get(parser)).close();
    field.set(parser, replacement);
  }

  private TsFileInsertionEventParserMemoryBlock getAllocatedBatchDataMemory(
      final TsFileInsertionEventScanParser parser)
      throws NoSuchFieldException, IllegalAccessException {
    final Field field =
        TsFileInsertionEventScanParser.class.getDeclaredField("allocatedMemoryBlockForBatchData");
    field.setAccessible(true);
    return (TsFileInsertionEventParserMemoryBlock) field.get(parser);
  }

  private TsFileInsertionEventParserMemoryBlock createMemoryBlockFailingOnFirstRead(
      final AtomicInteger memoryUsageReadCount, final String message) {
    return new TsFileInsertionEventParserMemoryBlock() {
      private long memoryUsageInBytes;

      @Override
      public long getMemoryUsageInBytes() {
        if (memoryUsageReadCount.incrementAndGet() == 1) {
          throw new PipeRuntimeOutOfMemoryCriticalException(message);
        }
        return memoryUsageInBytes;
      }

      @Override
      public void forceResize(final long newSizeInBytes) {
        memoryUsageInBytes = newSizeInBytes;
      }

      @Override
      public void close() {
        memoryUsageInBytes = 0;
      }
    };
  }

  private TsFileInsertionEventParserMemoryBlock getAllocatedTabletMemory(
      final TsFileInsertionEventParser parser) throws NoSuchFieldException, IllegalAccessException {
    final Field field =
        TsFileInsertionEventParser.class.getDeclaredField("allocatedMemoryBlockForTablet");
    field.setAccessible(true);
    return (TsFileInsertionEventParserMemoryBlock) field.get(parser);
  }

  private void replaceAllocatedTabletMemory(
      final TsFileInsertionEventParser parser,
      final TsFileInsertionEventParserMemoryBlock replacement)
      throws NoSuchFieldException, IllegalAccessException {
    final Field field =
        TsFileInsertionEventParser.class.getDeclaredField("allocatedMemoryBlockForTablet");
    field.setAccessible(true);
    ((TsFileInsertionEventParserMemoryBlock) field.get(parser)).close();
    field.set(parser, replacement);
  }

  @SuppressWarnings("unchecked")
  private AtomicReference<TsFileInsertionEventParser> getEventParser(
      final PipeTsFileInsertionEvent event) throws NoSuchFieldException, IllegalAccessException {
    final Field field = PipeTsFileInsertionEvent.class.getDeclaredField("eventParser");
    field.setAccessible(true);
    return (AtomicReference<TsFileInsertionEventParser>) field.get(event);
  }

  private long calculatePipeMaxReaderChunkSizeForSinglePageAlignedChunk(final File tsFile)
      throws Exception {
    try (final TsFileSequenceReader reader = new TsFileSequenceReader(tsFile.getAbsolutePath())) {
      final IDeviceID deviceID = reader.getDeviceMeasurementsMap().keySet().iterator().next();
      final List<AbstractAlignedChunkMetadata> alignedChunkMetadataList =
          reader.getAlignedChunkMetadata(deviceID, true);
      Assert.assertEquals(1, alignedChunkMetadataList.size());

      final AbstractAlignedChunkMetadata alignedChunkMetadata = alignedChunkMetadataList.get(0);
      final Chunk timeChunk =
          reader.readMemChunk((ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata());
      Assert.assertEquals(
          MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER, timeChunk.getHeader().getChunkType() & 0x3F);

      final List<Chunk> valueChunkList = new ArrayList<>();
      long chunkSizeLimit = PipeMemoryWeightUtil.calculateChunkRamBytesUsed(timeChunk);
      for (final IChunkMetadata valueChunkMetadata :
          alignedChunkMetadata.getValueChunkMetadataList()) {
        final Chunk valueChunk = reader.readMemChunk((ChunkMetadata) valueChunkMetadata);
        Assert.assertEquals(
            MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER, valueChunk.getHeader().getChunkType() & 0x3F);
        valueChunkList.add(valueChunk);
        chunkSizeLimit += valueChunk.getHeader().getDataSize();
      }

      long estimatedPageMemorySize = ChunkDirectTabletReader.estimatePageBytes(timeChunk);
      for (final Chunk valueChunk : valueChunkList) {
        estimatedPageMemorySize += ChunkDirectTabletReader.estimatePageBytes(valueChunk);
      }
      Assert.assertTrue(estimatedPageMemorySize > chunkSizeLimit);
      return chunkSizeLimit;
    }
  }

  private long calculatePipeMaxReaderChunkSizeForSinglePageNonAlignedChunk(final File tsFile)
      throws Exception {
    try (final TsFileSequenceReader reader = new TsFileSequenceReader(tsFile.getAbsolutePath())) {
      final IDeviceID deviceID = reader.getDeviceMeasurementsMap().keySet().iterator().next();
      final List<String> measurements = reader.getDeviceMeasurementsMap().get(deviceID);
      Assert.assertFalse(measurements.isEmpty());

      long chunkSizeLimit = 0;
      long estimatedPageMemorySize = 0;
      for (final String measurement : measurements) {
        final List<ChunkMetadata> chunkMetadataList =
            reader.getChunkMetadataList(new Path(deviceID, measurement, false));
        Assert.assertEquals(1, chunkMetadataList.size());

        final Chunk chunk = reader.readMemChunk(chunkMetadataList.get(0));
        Assert.assertEquals(
            MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER, chunk.getHeader().getChunkType() & 0x3F);
        chunkSizeLimit += chunk.getHeader().getDataSize();
        estimatedPageMemorySize += ChunkDirectTabletReader.estimatePageBytes(chunk);
      }

      Assert.assertTrue(estimatedPageMemorySize > chunkSizeLimit);
      return chunkSizeLimit;
    }
  }

  private long calculatePipeMaxReaderChunkSizeForMultiPageAlignedChunk(final File tsFile)
      throws Exception {
    try (final TsFileSequenceReader reader = new TsFileSequenceReader(tsFile.getAbsolutePath())) {
      final IDeviceID deviceID = reader.getDeviceMeasurementsMap().keySet().iterator().next();
      final List<AbstractAlignedChunkMetadata> alignedChunkMetadataList =
          reader.getAlignedChunkMetadata(deviceID, true);
      Assert.assertEquals(1, alignedChunkMetadataList.size());

      final AbstractAlignedChunkMetadata alignedChunkMetadata = alignedChunkMetadataList.get(0);
      final Chunk timeChunk =
          reader.readMemChunk((ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata());
      Assert.assertEquals(MetaMarker.CHUNK_HEADER, timeChunk.getHeader().getChunkType() & 0x3F);

      long chunkSizeLimit = PipeMemoryWeightUtil.calculateChunkRamBytesUsed(timeChunk);
      long estimatedMaxPageMemorySize = ChunkDirectTabletReader.estimatePageBytes(timeChunk);
      for (final IChunkMetadata valueChunkMetadata :
          alignedChunkMetadata.getValueChunkMetadataList()) {
        final Chunk valueChunk = reader.readMemChunk((ChunkMetadata) valueChunkMetadata);
        Assert.assertEquals(MetaMarker.CHUNK_HEADER, valueChunk.getHeader().getChunkType() & 0x3F);
        chunkSizeLimit += valueChunk.getHeader().getDataSize();
        estimatedMaxPageMemorySize += ChunkDirectTabletReader.estimatePageBytes(valueChunk);
      }

      Assert.assertTrue(estimatedMaxPageMemorySize > chunkSizeLimit);
      return chunkSizeLimit;
    }
  }

  private long calculateFirstBatchedAlignedValueChunkGroupMemoryLimit(
      final File tsFile, final int batchSize) throws Exception {
    try (final TsFileSequenceReader reader = new TsFileSequenceReader(tsFile.getAbsolutePath())) {
      final IDeviceID deviceID = reader.getDeviceMeasurementsMap().keySet().iterator().next();
      final List<AbstractAlignedChunkMetadata> alignedChunkMetadataList =
          reader.getAlignedChunkMetadata(deviceID, true);
      Assert.assertEquals(2, alignedChunkMetadataList.size());

      final AbstractAlignedChunkMetadata alignedChunkMetadata = alignedChunkMetadataList.get(0);
      final Chunk timeChunk =
          reader.readMemChunk((ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata());
      final List<IChunkMetadata> valueChunkMetadataList =
          alignedChunkMetadata.getValueChunkMetadataList();
      Assert.assertTrue(valueChunkMetadataList.size() >= batchSize * 2);

      final List<Chunk> firstValueChunkBatch = new ArrayList<>();
      final List<Chunk> firstTwoValueChunkBatches = new ArrayList<>();
      long firstBatchChunkSize = PipeMemoryWeightUtil.calculateChunkRamBytesUsed(timeChunk);
      long firstTwoBatchChunkSize = firstBatchChunkSize;
      for (int index = 0; index < batchSize * 2; ++index) {
        final Chunk valueChunk =
            reader.readMemChunk((ChunkMetadata) valueChunkMetadataList.get(index));
        if (index < batchSize) {
          firstValueChunkBatch.add(valueChunk);
          firstBatchChunkSize += valueChunk.getHeader().getDataSize();
        }
        firstTwoValueChunkBatches.add(valueChunk);
        firstTwoBatchChunkSize += valueChunk.getHeader().getDataSize();
      }

      long firstBatchPageMemorySize = ChunkDirectTabletReader.estimatePageBytes(timeChunk);
      for (final Chunk valueChunk : firstValueChunkBatch) {
        firstBatchPageMemorySize += ChunkDirectTabletReader.estimatePageBytes(valueChunk);
      }
      long firstTwoBatchPageMemorySize = ChunkDirectTabletReader.estimatePageBytes(timeChunk);
      for (final Chunk valueChunk : firstTwoValueChunkBatches) {
        firstTwoBatchPageMemorySize += ChunkDirectTabletReader.estimatePageBytes(valueChunk);
      }
      Assert.assertTrue(firstTwoBatchChunkSize > firstBatchChunkSize);
      Assert.assertTrue(firstTwoBatchPageMemorySize > firstBatchPageMemorySize);
      return Math.max(firstBatchChunkSize, firstBatchPageMemorySize);
    }
  }

  private void writeAlignedSourceTsFile(
      final File tsFile, final List<IMeasurementSchema> schemaList, final int rowCount)
      throws IOException {
    if (tsFile.exists()) {
      Assert.assertTrue(tsFile.delete());
    }
    Assert.assertEquals(0, rowCount % 2);

    final IDeviceID deviceID = IDeviceID.Factory.DEFAULT_FACTORY.create("root.sg.d");
    try (final TsFileIOWriter writer = new TsFileIOWriter(tsFile)) {
      writer.startChunkGroup(deviceID);
      final int rowCountPerChunk = rowCount / 2;
      for (int chunkIndex = 0; chunkIndex < 2; ++chunkIndex) {
        final AlignedChunkWriterImpl alignedChunkWriter = new AlignedChunkWriterImpl(schemaList);
        for (int row = 0; row < rowCountPerChunk; ++row) {
          final long time = (long) chunkIndex * rowCountPerChunk + row;
          alignedChunkWriter.getTimeChunkWriter().write(time);
          for (int measurementIndex = 0; measurementIndex < schemaList.size(); ++measurementIndex) {
            alignedChunkWriter
                .getValueChunkWriterByIndex(measurementIndex)
                .write(time, time * 100 + measurementIndex, false);
          }
        }
        alignedChunkWriter.writeToFileWriter(writer);
      }
      writer.endChunkGroup();
      writer.endFile();
    }
  }

  private void rewriteAlignedTsFileWithBatchedValueChunks(
      final File sourceTsFile,
      final File targetTsFile,
      final int measurementCount,
      final int batchSize)
      throws Exception {
    if (targetTsFile.exists()) {
      Assert.assertTrue(targetTsFile.delete());
    }

    try (final TsFileSequenceReader reader =
        new TsFileSequenceReader(sourceTsFile.getAbsolutePath())) {
      final IDeviceID deviceID = reader.getDeviceMeasurementsMap().keySet().iterator().next();
      final List<AbstractAlignedChunkMetadata> sourceAlignedChunkMetadataList =
          reader.getAlignedChunkMetadata(deviceID, true);
      Assert.assertEquals(2, sourceAlignedChunkMetadataList.size());
      for (final AbstractAlignedChunkMetadata sourceAlignedChunkMetadata :
          sourceAlignedChunkMetadataList) {
        Assert.assertEquals(
            measurementCount, sourceAlignedChunkMetadata.getValueChunkMetadataList().size());
      }

      try (final CompactionTsFileWriter writer =
          new CompactionTsFileWriter(
              targetTsFile, Long.MAX_VALUE, CompactionType.INNER_SEQ_COMPACTION)) {
        writer.startChunkGroup(deviceID);
        writer.markStartingWritingAligned();
        for (final AbstractAlignedChunkMetadata sourceAlignedChunkMetadata :
            sourceAlignedChunkMetadataList) {
          final ChunkMetadata timeChunkMetadata =
              (ChunkMetadata) sourceAlignedChunkMetadata.getTimeChunkMetadata();
          writer.writeChunk(reader.readMemChunk(timeChunkMetadata), timeChunkMetadata);
        }

        for (int start = 0; start < measurementCount; start += batchSize) {
          writeValueChunkBatch(
              reader,
              writer,
              sourceAlignedChunkMetadataList,
              start,
              Math.min(start + batchSize, measurementCount));
        }
        writer.markEndingWritingAligned();
        writer.endChunkGroup();
        writer.endFile();
      }
    }
  }

  private void writeValueChunkBatch(
      final TsFileSequenceReader reader,
      final CompactionTsFileWriter writer,
      final List<AbstractAlignedChunkMetadata> alignedChunkMetadataList,
      final int start,
      final int end)
      throws IOException {
    for (final AbstractAlignedChunkMetadata alignedChunkMetadata : alignedChunkMetadataList) {
      final List<IChunkMetadata> valueChunkMetadataList =
          alignedChunkMetadata.getValueChunkMetadataList();
      for (int index = start; index < end; ++index) {
        final ChunkMetadata valueChunkMetadata = (ChunkMetadata) valueChunkMetadataList.get(index);
        writer.writeChunk(reader.readMemChunk(valueChunkMetadata), valueChunkMetadata);
      }
    }
  }

  private static class ParserPerformanceStats {

    private long pointCount;
    private long tabletRowCountSum;
    private int tabletCount;
    private int minColumnCountInTablet = Integer.MAX_VALUE;
    private int maxColumnCountInTablet;
  }
}
