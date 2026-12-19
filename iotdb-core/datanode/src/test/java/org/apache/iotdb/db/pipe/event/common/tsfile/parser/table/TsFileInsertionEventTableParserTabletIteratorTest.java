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
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryBlock;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;

import org.apache.tsfile.common.conf.TSFileDescriptor;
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
              // The first page fits, the second one is the page transition at which the pipe runs
              // out of memory while a tablet already holds the rows of the first page
              if (++resizeCount == 2) {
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
      long rowCount = 0;
      try (final TsFileSequenceReader countingReader =
              new TsFileSequenceReader(file.getAbsolutePath()) {
                @Override
                public Chunk readMemChunk(final ChunkMetadata metaData) throws IOException {
                  chunkReadCount.incrementAndGet();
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
          rowCount += iterator.next().getRowSize();
        }
      }

      // Every row is emitted once per subset, so more than one subset proves that the budget did
      // split the chunk group and that the boundary was crossed
      Assert.assertTrue(rowCount > 64);
      // The time chunk and each field chunk are read exactly once, however many subsets the budget
      // splits the table into
      Assert.assertEquals(fieldCount + 1, chunkReadCount.get());
    } finally {
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeMaxReaderChunkSize(originalPipeMaxReaderChunkSize);
    }
  }

  private static void writeTableModelTsFile(
      final File file, final int fieldCount, final int rowCount) throws Exception {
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
      writer.registerTableSchema(new TableSchema(TABLE_NAME, schemas, categories));
      final Tablet tablet = new Tablet(TABLE_NAME, columnNames, dataTypes, categories, rowCount);
      for (int row = 0; row < rowCount; ++row) {
        tablet.addTimestamp(row, row);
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
}
