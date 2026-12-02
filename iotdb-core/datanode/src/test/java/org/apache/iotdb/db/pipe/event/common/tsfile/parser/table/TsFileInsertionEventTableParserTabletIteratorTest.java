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

import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.path.PatternTreeMap;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryBlock;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.utils.datastructure.PatternTreeMapFactory;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * The pipe keeps the iterator of a TsFile and retries the same parse after it relieved memory
 * pressure, so a tablet that is half filled when the next page cannot be allocated must be resumed
 * instead of being dropped: the rows that are already decoded into it are not in the file position
 * of the reader any more.
 */
public class TsFileInsertionEventTableParserTabletIteratorTest {

  private static final String TABLE_NAME = "resume_table";
  private static final int ROW_COUNT = 4_000;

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
