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

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.path.PatternTreeMap;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryBlock;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.utils.TestFileEncryptionParameterProvider;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.file.metadata.TsFileMetadata;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The pipe keeps the iterator of a TsFile and retries the same parse after it relieved memory
 * pressure, so a tablet that is half filled when the next page cannot be allocated must be resumed
 * instead of being dropped: the rows that are already decoded into it are not in the file position
 * of the reader any more.
 */
public class TsFileInsertionEventTableParserTabletIteratorTest {

  private static final String TABLE_NAME = "resume_table";
  private static final String VARIANT_TABLE_NAME = "variant_pipe_table";
  private static final int ROW_COUNT = 4_000;

  @Test
  public void testVariantValuesArePreservedByTheTablePipeParser() throws Exception {
    final File file =
        new File(Files.createTempDirectory("variant-pipe-parser").toFile(), "variant.tsfile");
    writeScalarTableModelTsFile(file);

    long parsedRows = 0;
    try (final TsFileSequenceReader reader = variantSchemaReader(file);
        final TsFileInsertionEventTableParserTabletIterator iterator =
            new TsFileInsertionEventTableParserTabletIterator(
                reader,
                entry -> true,
                new InMemoryBlock(),
                new InMemoryBlock(),
                new InMemoryBlock(),
                new InMemoryBlock(),
                new InMemoryBlock(),
                PatternTreeMapFactory.getModsPatternTreeMap(),
                Long.MIN_VALUE,
                Long.MAX_VALUE)) {
      Assert.assertTrue(iterator.hasNext());
      final Tablet tablet = iterator.next();
      Assert.assertEquals(VARIANT_TABLE_NAME, tablet.getTableName());
      Assert.assertEquals(TSDataType.VARIANT, tablet.getSchemas().get(1).getType());
      Assert.assertEquals(4, tablet.getRowSize());
      Assert.assertFalse(tablet.isNull(0, 1));
      Assert.assertEquals(TSDataType.INT32, getVariantValue(tablet, 0).getDataType());
      Assert.assertEquals(7, getVariantValue(tablet, 0).getInt());
      Assert.assertEquals(TSDataType.INT32, getVariantValue(tablet, 1).getDataType());
      Assert.assertEquals(42, getVariantValue(tablet, 1).getInt());
      Assert.assertTrue(tablet.isNull(2, 1));
      Assert.assertNull(getVariantValue(tablet, 2));
      Assert.assertEquals(TSDataType.INT32, getVariantValue(tablet, 3).getDataType());
      Assert.assertEquals(100, getVariantValue(tablet, 3).getInt());
      parsedRows += tablet.getRowSize();
      Assert.assertFalse(iterator.hasNext());
    }

    Assert.assertEquals(4, parsedRows);
  }

  private static TsPrimitiveType getVariantValue(final Tablet tablet, final int row) {
    return Type.fromTsDataType(TSDataType.VARIANT)
        .getValueAsTsPrimitiveType(tablet.getValues()[1], row);
  }

  private static TsFileSequenceReader variantSchemaReader(final File file) throws IOException {
    return new TsFileSequenceReader(file.getAbsolutePath()) {
      @Override
      public TsFileMetadata readFileMetadata() throws IOException {
        final TsFileMetadata metadata = super.readFileMetadata();
        // Preserve the scalar chunk header while modeling Variant metadata exposed to the parser.
        metadata
            .getTableSchemaMap()
            .put(
                VARIANT_TABLE_NAME,
                new TableSchema(
                    VARIANT_TABLE_NAME,
                    Arrays.asList(
                        new MeasurementSchema("tag0", TSDataType.STRING),
                        new MeasurementSchema("value", TSDataType.VARIANT)),
                    Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD)));
        return metadata;
      }
    };
  }

  private static void writeScalarTableModelTsFile(final File file) throws Exception {
    final List<IMeasurementSchema> schemas =
        Arrays.asList(
            new MeasurementSchema("tag0", TSDataType.STRING),
            new MeasurementSchema("value", TSDataType.INT32));
    final List<ColumnCategory> categories = Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD);
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTableSchema(new TableSchema(VARIANT_TABLE_NAME, schemas, categories));
      final Tablet tablet =
          new Tablet(
              VARIANT_TABLE_NAME,
              Arrays.asList("tag0", "value"),
              Arrays.asList(TSDataType.STRING, TSDataType.INT32),
              categories,
              4);
      for (int row = 0; row < 4; row++) {
        tablet.addTimestamp(row, row + 1L);
        tablet.addValue("tag0", row, "device0");
      }
      tablet.addValue("value", 0, 7);
      tablet.addValue("value", 1, 42);
      tablet.addValue("value", 2, (Object) null);
      tablet.addValue("value", 3, 100);
      writer.writeTable(tablet);
    }
  }

  @Test
  public void testMultipleTablesAndDevicesAreReadInPhysicalChunkOrder() throws Exception {
    final File file =
        new File(Files.createTempDirectory("table-physical-order").toFile(), "multi.tsfile");
    final List<IMeasurementSchema> schemas =
        Arrays.asList(
            new MeasurementSchema("tag0", TSDataType.STRING),
            new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
    final List<String> columnNames = Arrays.asList("tag0", "s0");
    final List<TSDataType> dataTypes = Arrays.asList(TSDataType.STRING, TSDataType.INT64);
    final List<ColumnCategory> categories = Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD);
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      for (int table = 0; table < 2; ++table) {
        writer.registerTableSchema(new TableSchema("t" + table, schemas, categories));
      }
      for (int round = 0; round < 2; ++round) {
        for (int table = 0; table < 2; ++table) {
          for (int device = 0; device < 2; ++device) {
            final Tablet tablet = new Tablet("t" + table, columnNames, dataTypes, categories, 2);
            for (int row = 0; row < 2; ++row) {
              tablet.addTimestamp(row, round * 2L + row);
              tablet.addValue(row, 0, "d" + device);
              tablet.addValue(row, 1, (long) table * 100 + device);
            }
            writer.writeTable(tablet);
            writer.flush();
          }
        }
      }
    }

    final List<Long> bodyOffsets = new ArrayList<>();
    try (final TsFileSequenceReader reader =
            new TsFileSequenceReader(file.getAbsolutePath()) {
              @Override
              public ByteBuffer readChunk(final long position, final int dataSize)
                  throws IOException {
                bodyOffsets.add(position >= 0 ? position : this.position());
                return super.readChunk(position, dataSize);
              }
            };
        final TsFileInsertionEventTableParserTabletIterator iterator =
            new TsFileInsertionEventTableParserTabletIterator(
                reader,
                entry -> true,
                new InMemoryBlock(),
                new InMemoryBlock(),
                new InMemoryBlock(),
                new InMemoryBlock(),
                new InMemoryBlock(),
                PatternTreeMapFactory.getModsPatternTreeMap(),
                Long.MIN_VALUE,
                Long.MAX_VALUE)) {
      int rows = 0;
      while (iterator.hasNext()) {
        rows += iterator.next().getRowSize();
      }
      Assert.assertEquals(16, rows);
    }
    Assert.assertEquals(16, bodyOffsets.size());
    for (int i = 1; i < bodyOffsets.size(); ++i) {
      Assert.assertTrue(
          "chunk body offsets must follow physical file order: " + bodyOffsets,
          bodyOffsets.get(i - 1) < bodyOffsets.get(i));
    }
  }

  @Test
  public void testRootPrefixedTableNameIsParsed() throws Exception {
    final File file =
        new File(Files.createTempDirectory("root-table").toFile(), "root-table.tsfile");
    writeTableModelTsFile(file, 2, 64, 0, "root.t0");
    try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath());
        final TsFileInsertionEventTableParserTabletIterator iterator =
            new TsFileInsertionEventTableParserTabletIterator(
                reader,
                entry -> true,
                new InMemoryBlock(),
                new InMemoryBlock(),
                new InMemoryBlock(),
                new InMemoryBlock(),
                new InMemoryBlock(),
                PatternTreeMapFactory.getModsPatternTreeMap(),
                Long.MIN_VALUE,
                Long.MAX_VALUE)) {
      int rows = 0;
      while (iterator.hasNext()) {
        final Tablet tablet = iterator.next();
        Assert.assertEquals("root.t0", tablet.getTableName());
        rows += tablet.getRowSize();
      }
      Assert.assertEquals(64, rows);
    }
  }

  @Test
  public void testEncryptedTableParserReadsPageAeadFile() throws Exception {
    TestFileEncryptionParameterProvider.enable();
    try {
      final File file =
          new File(Files.createTempDirectory("encrypted-table").toFile(), "encrypted.tsfile");
      final List<IMeasurementSchema> schemas =
          Arrays.asList(
              new MeasurementSchema(
                  "tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4),
              new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
      try (final EncryptParameter parameter = TestFileEncryptionParameterProvider.newParameter();
          final TsFileWriter writer = new TsFileWriter(file, parameter)) {
        writer.registerTableSchema(
            new TableSchema(
                TABLE_NAME, schemas, Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD)));
        final Tablet tablet =
            new Tablet(
                TABLE_NAME,
                Arrays.asList("tag0", "s0"),
                Arrays.asList(TSDataType.STRING, TSDataType.INT64),
                Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD),
                8);
        for (int row = 0; row < 8; ++row) {
          tablet.addTimestamp(row, row);
          tablet.addValue(row, 0, "d0");
          tablet.addValue(row, 1, (long) row);
        }
        writer.writeTable(tablet);
      }

      try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath());
          final TsFileInsertionEventTableParserTabletIterator iterator =
              new TsFileInsertionEventTableParserTabletIterator(
                  reader,
                  entry -> true,
                  new InMemoryBlock(),
                  new InMemoryBlock(),
                  new InMemoryBlock(),
                  new InMemoryBlock(),
                  new InMemoryBlock(),
                  PatternTreeMapFactory.getModsPatternTreeMap(),
                  Long.MIN_VALUE,
                  Long.MAX_VALUE)) {
        int rows = 0;
        while (iterator.hasNext()) {
          rows += iterator.next().getRowSize();
        }
        Assert.assertEquals(8, rows);
      }
    } finally {
      Assert.assertEquals(
          TestFileEncryptionParameterProvider.CREATED.get(),
          TestFileEncryptionParameterProvider.CLOSED.get());
      TestFileEncryptionParameterProvider.disable();
    }
  }

  @Test
  public void testMetadataRetryAndEarlyCloseRestoreInitialReservations() throws Exception {
    final File file = new File(Files.createTempDirectory("table-retry").toFile(), "retry.tsfile");
    writeTableModelTsFile(file, 2, 8);
    final InMemoryBlock chunks = new InMemoryBlock();
    final InMemoryBlock metadata =
        new InMemoryBlock() {
          private boolean failed;

          @Override
          public void forceResize(final long bytes) {
            if (!failed && bytes > 11) {
              failed = true;
              throw new PipeRuntimeOutOfMemoryCriticalException("metadata");
            }
            super.forceResize(bytes);
          }
        };
    chunks.forceResize(7);
    metadata.forceResize(11);
    try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath());
        final TsFileInsertionEventTableParserTabletIterator iterator =
            new TsFileInsertionEventTableParserTabletIterator(
                reader,
                entry -> true,
                new InMemoryBlock(),
                new InMemoryBlock(),
                chunks,
                metadata,
                new InMemoryBlock(),
                PatternTreeMapFactory.getModsPatternTreeMap(),
                Long.MIN_VALUE,
                Long.MAX_VALUE)) {
      Assert.assertThrows(PipeRuntimeOutOfMemoryCriticalException.class, iterator::hasNext);
      Assert.assertEquals(0, iterator.getChunkCount());
      Assert.assertTrue(iterator.hasNext());
      Assert.assertTrue(iterator.hasNext());
      Assert.assertEquals(3, iterator.getChunkCount());
      Assert.assertTrue(chunks.getMemoryUsageInBytes() > 7);
      Assert.assertTrue(metadata.getMemoryUsageInBytes() > 11);
    }
    Assert.assertEquals(7, chunks.getMemoryUsageInBytes());
    Assert.assertEquals(11, metadata.getMemoryUsageInBytes());
  }

  @Test
  public void testChunkStatsIndexMemoryIsChargedAndReleased() throws Exception {
    final File file = new File(Files.createTempDirectory("table-stats").toFile(), "stats.tsfile");
    writeTableModelTsFile(file, 2, 64);
    final InMemoryBlock metadata = new InMemoryBlock();
    try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath());
        final TsFileInsertionEventTableParserTabletIterator iterator =
            new TsFileInsertionEventTableParserTabletIterator(
                reader,
                entry -> true,
                new InMemoryBlock(),
                new InMemoryBlock(),
                new InMemoryBlock(),
                metadata,
                new InMemoryBlock(),
                PatternTreeMapFactory.getModsPatternTreeMap(),
                1,
                62)) {
      Assert.assertTrue(iterator.hasNext());
      Assert.assertTrue(metadata.getMemoryUsageInBytes() > 0);
      while (iterator.hasNext()) {
        iterator.next();
      }
    }
    Assert.assertEquals(0, metadata.getMemoryUsageInBytes());
  }

  @Test
  public void testNextAfterExhaustionThrowsNoSuchElementException() throws Exception {
    final File file = new File(Files.createTempDirectory("table-empty").toFile(), "empty.tsfile");
    writeTableModelTsFile(file, 1, 1);
    try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath());
        final TsFileInsertionEventTableParserTabletIterator iterator =
            new TsFileInsertionEventTableParserTabletIterator(
                reader,
                entry -> false,
                new InMemoryBlock(),
                new InMemoryBlock(),
                new InMemoryBlock(),
                new InMemoryBlock(),
                new InMemoryBlock(),
                PatternTreeMapFactory.getModsPatternTreeMap(),
                Long.MIN_VALUE,
                Long.MAX_VALUE)) {
      Assert.assertFalse(iterator.hasNext());
      Assert.assertThrows(java.util.NoSuchElementException.class, iterator::next);
    }
  }

  @Test
  public void testOutOfRangeFieldKeepsTagRowsAcrossDevices() throws Exception {
    final File file = new File(Files.createTempDirectory("tag-rows").toFile(), "tags.tsfile");
    final List<ColumnCategory> categories = List.of(ColumnCategory.TAG, ColumnCategory.FIELD);
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTableSchema(
          new TableSchema(
              TABLE_NAME,
              List.of(
                  new MeasurementSchema("tag0", TSDataType.STRING),
                  new MeasurementSchema("s0", TSDataType.INT64)),
              categories));
      final Tablet tablet =
          new Tablet(
              TABLE_NAME,
              List.of("tag0", "s0"),
              List.of(TSDataType.STRING, TSDataType.INT64),
              categories,
              4);
      tablet.initBitMaps();
      for (int row = 0; row < 4; ++row) {
        tablet.addTimestamp(row, row % 2);
        tablet.addValue(row, 0, "d" + row / 2);
        if (row % 2 == 0) {
          tablet.addValue(row, 1, 42L);
        } else {
          tablet.getBitMaps()[1].mark(row);
        }
      }
      writer.writeTable(tablet);
    }
    final InMemoryBlock chunks = new InMemoryBlock();
    final InMemoryBlock metadata = new InMemoryBlock();
    chunks.forceResize(7);
    metadata.forceResize(11);
    try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath());
        final TsFileInsertionEventTableParserTabletIterator iterator =
            new TsFileInsertionEventTableParserTabletIterator(
                reader,
                entry -> true,
                new InMemoryBlock(),
                new InMemoryBlock(),
                chunks,
                metadata,
                new InMemoryBlock(),
                PatternTreeMapFactory.getModsPatternTreeMap(),
                1,
                1)) {
      for (int device = 0; device < 2; ++device) {
        Assert.assertTrue(iterator.hasNext());
        final Tablet tablet = iterator.next();
        Assert.assertEquals(1, tablet.getRowSize());
        Assert.assertEquals(1, tablet.getTimestamps()[0]);
        Assert.assertEquals(1, tablet.getSchemas().size());
        Assert.assertEquals("d" + device, tablet.getValue(0, 0).toString());
      }
      Assert.assertFalse(iterator.hasNext());
      Assert.assertEquals(2, iterator.getChunkCount());
      Assert.assertEquals(2, iterator.getSubsetCount());
      Assert.assertEquals(7, chunks.getMemoryUsageInBytes());
      Assert.assertEquals(11, metadata.getMemoryUsageInBytes());
    }
  }

  @Test
  public void testSinglePageKeepsInclusiveBoundary() throws Exception {
    final File file = new File(Files.createTempDirectory("table-page").toFile(), "one.tsfile");
    writeTableModelTsFile(file, 2, 8);
    final InMemoryBlock chunkBlock = new InMemoryBlock();
    try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath());
        final TsFileInsertionEventTableParserTabletIterator iterator =
            new TsFileInsertionEventTableParserTabletIterator(
                reader,
                entry -> true,
                new InMemoryBlock(),
                new InMemoryBlock(),
                chunkBlock,
                new InMemoryBlock(),
                new InMemoryBlock(),
                PatternTreeMapFactory.getModsPatternTreeMap(),
                7,
                7)) {
      Assert.assertTrue(iterator.hasNext());
      final Tablet tablet = iterator.next();
      Assert.assertFalse(iterator.hasNext());
      Assert.assertEquals(1, tablet.getRowSize());
      Assert.assertEquals(7, tablet.getTimestamps()[0]);
      Assert.assertEquals(0, chunkBlock.getMemoryUsageInBytes());
    }
  }

  @Test
  public void testTabletIsResumedAfterOutOfMemoryOnPageTransition() throws Exception {
    final int originalPageSizeInByte =
        TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    try {
      // Small pages, so that one chunk group holds several pages and the tablet that is built from
      // the first page has to continue into the second one
      TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(8 * 1024);

      final File file =
          new File(Files.createTempDirectory("tablet-resume").toFile(), "resume.tsfile");
      writeTableModelTsFile(file);

      final TsFileInsertionEventParserMemoryBlock chunkBlock = new InMemoryBlock();
      final TsFileInsertionEventParserMemoryBlock batchDataBlock =
          new InMemoryBlock() {
            private int resizeCount;

            @Override
            public long getMemoryUsageInBytes() {
              // The block always looks empty, so that every page of the chunk group reserves the
              // page memory again and the second page is the transition that fails
              return 0;
            }

            @Override
            public void forceResize(final long newSizeInBytes) {
              // The first page reserves before and after decode. Fail before decoding page two.
              if (++resizeCount == 3) {
                throw new PipeRuntimeOutOfMemoryCriticalException("expected out of memory");
              }
              super.forceResize(newSizeInBytes);
            }
          };

      long parsedRowCount = 0;
      boolean outOfMemorySeen = false;
      try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath());
          final TsFileInsertionEventTableParserTabletIterator iterator =
              new TsFileInsertionEventTableParserTabletIterator(
                  reader,
                  (final Map.Entry<String, TableSchema> entry) -> true,
                  new InMemoryBlock(),
                  batchDataBlock,
                  chunkBlock,
                  new InMemoryBlock(),
                  new InMemoryBlock(),
                  (PatternTreeMap<ModEntry, PatternTreeMapFactory.ModsSerializer>)
                      PatternTreeMapFactory.getModsPatternTreeMap(),
                  Long.MIN_VALUE,
                  Long.MAX_VALUE)) {
        while (true) {
          try {
            if (!iterator.hasNext()) {
              break;
            }
            parsedRowCount += iterator.next().getRowSize();
          } catch (final Exception e) {
            // This is where the pipe catches the out of memory, relieves the pressure and later
            // retries the same iterator
            Assert.assertTrue(
                "the out of memory must reach the pipe, otherwise it cannot retry the parse",
                e instanceof PipeRuntimeOutOfMemoryCriticalException);
            outOfMemorySeen = true;
          }
        }
      }

      Assert.assertTrue("the parse must have run out of memory", outOfMemorySeen);
      Assert.assertEquals(
          "no row may be dropped by the retry after the memory pressure",
          ROW_COUNT,
          parsedRowCount);
    } finally {
      TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(originalPageSizeInByte);
    }
  }

  /**
   * The column that did not fit into a subset starts the next subset of the same chunk group: its
   * chunk was already read from the file, so it must not be read again at every subset boundary.
   */
  @Test
  public void testBoundaryChunkIsNotReadAgainForTheNextSubset() throws Exception {
    final long originalPipeMaxReaderChunkSize =
        CommonDescriptor.getInstance().getConfig().getPipeMaxReaderChunkSize();
    final int fieldCount = 8;
    try {
      // A budget in the range of one or two pages, so that the table is split into several subsets
      // of the same chunk group by the page dimension while the chunks stay small enough to keep
      // the boundary chunk of a column
      CommonDescriptor.getInstance().getConfig().setPipeMaxReaderChunkSize(2 * 1024L);

      final File file =
          new File(Files.createTempDirectory("boundary-chunk").toFile(), "boundary.tsfile");
      writeTableModelTsFile(file, fieldCount, 64);

      final AtomicInteger chunkReadCount = new AtomicInteger(0);
      final AtomicInteger memChunkReadCount = new AtomicInteger(0);
      long rowCount = 0;
      try (final TsFileSequenceReader countingReader =
              new TsFileSequenceReader(file.getAbsolutePath()) {
                @Override
                public ByteBuffer readChunk(final long position, final int dataSize)
                    throws IOException {
                  chunkReadCount.incrementAndGet();
                  return super.readChunk(position, dataSize);
                }

                @Override
                public Chunk readMemChunk(final ChunkMetadata metaData) throws IOException {
                  memChunkReadCount.incrementAndGet();
                  return super.readMemChunk(metaData);
                }
              };
          final TsFileInsertionEventTableParserTabletIterator iterator =
              new TsFileInsertionEventTableParserTabletIterator(
                  countingReader,
                  (final Map.Entry<String, TableSchema> entry) -> true,
                  new InMemoryBlock(),
                  new InMemoryBlock(),
                  new InMemoryBlock(),
                  new InMemoryBlock(),
                  new InMemoryBlock(),
                  PatternTreeMapFactory.getModsPatternTreeMap(),
                  Long.MIN_VALUE,
                  Long.MAX_VALUE)) {
        while (iterator.hasNext()) {
          final Tablet tablet = iterator.next();
          rowCount += tablet.getRowSize();
          for (int column = 1; column < tablet.getSchemas().size(); ++column) {
            final String name = tablet.getSchemas().get(column).getMeasurementName();
            Assert.assertEquals(Long.valueOf(name.substring(1)), tablet.getValue(0, column));
          }
        }
      }

      // Every row is emitted once per subset, so more than one subset proves that the budget did
      // split the chunk group and that the boundary was crossed
      Assert.assertTrue(rowCount > 64);
      // The time chunk and each field chunk are read exactly once, however many subsets the budget
      // splits the table into
      Assert.assertEquals(fieldCount + 1, chunkReadCount.get());
      Assert.assertEquals(0, memChunkReadCount.get());
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
    }
  }

  private static void writeTableModelTsFile(
      final File file, final int fieldCount, final int rowCount) throws Exception {
    writeTableModelTsFile(file, fieldCount, rowCount, 0);
  }

  private static void writeTableModelTsFile(
      final File file, final int fieldCount, final int rowCount, final int gap) throws Exception {
    writeTableModelTsFile(file, fieldCount, rowCount, gap, TABLE_NAME);
  }

  private static void writeTableModelTsFile(
      final File file,
      final int fieldCount,
      final int rowCount,
      final int gap,
      final String tableName)
      throws Exception {
    final List<IMeasurementSchema> schemas = new ArrayList<>();
    final List<String> columnNames = new ArrayList<>();
    final List<TSDataType> dataTypes = new ArrayList<>();
    final List<ColumnCategory> categories = new ArrayList<>();
    schemas.add(
        new MeasurementSchema("tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4));
    columnNames.add("tag0");
    dataTypes.add(TSDataType.STRING);
    categories.add(ColumnCategory.TAG);
    for (int field = 0; field < fieldCount; ++field) {
      schemas.add(
          new MeasurementSchema(
              "s" + field, TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
      columnNames.add("s" + field);
      dataTypes.add(TSDataType.INT64);
      categories.add(ColumnCategory.FIELD);
    }
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTableSchema(new TableSchema(tableName, schemas, categories));
      final Tablet tablet = new Tablet(tableName, columnNames, dataTypes, categories, rowCount);
      for (int row = 0; row < rowCount; ++row) {
        tablet.addTimestamp(row, row < rowCount / 2 ? row : row + gap);
        tablet.addValue(row, 0, "d0");
        for (int field = 0; field < fieldCount; ++field) {
          // Constant values compress to a tiny chunk while the decoded page keeps its full size, so
          // the split is driven by the page budget and the boundary chunk fits the chunk budget
          tablet.addValue(row, field + 1, (long) field);
        }
      }
      writer.writeTable(tablet);
    }
  }

  private static void writeTableModelTsFile(final File file) throws Exception {
    final List<IMeasurementSchema> schemas =
        Arrays.asList(
            new MeasurementSchema("tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.LZ4),
            new MeasurementSchema("s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTableSchema(
          new TableSchema(
              TABLE_NAME, schemas, Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD)));
      final Tablet tablet =
          new Tablet(
              TABLE_NAME,
              Arrays.asList("tag0", "s0"),
              Arrays.asList(TSDataType.STRING, TSDataType.INT64),
              Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD),
              ROW_COUNT);
      for (int row = 0; row < ROW_COUNT; ++row) {
        tablet.addTimestamp(row, row);
        tablet.addValue(row, 0, "d0");
        tablet.addValue(row, 1, (long) row);
      }
      writer.writeTable(tablet);
    }
  }

  /** A memory block that only keeps the size of its reservation. */
  private static class InMemoryBlock implements TsFileInsertionEventParserMemoryBlock {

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
      memoryUsageInBytes = 0;
    }
  }

  @Test
  public void testTagColumnExceptionFormatsItsArguments() {
    final String message =
        String.format(
            DataNodePipeMessages
                .EXCEPTION_TAG_COLUMN_OF_TABLE_IS_OF_TYPE_BUT_A_TAG_COLUMN_CAN_ONLY_BE_OF_TYPE_STRING_166AB257,
            "tag0",
            "numeric_tag_table",
            TSDataType.INT64);
    Assert.assertTrue(message.contains("tag0"));
    Assert.assertTrue(message.contains("numeric_tag_table"));
    Assert.assertTrue(message.contains("INT64"));
    Assert.assertFalse(message.contains("{}"));
  }
}
