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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet;

import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.ChunkDirectTabletReader.RowRetention.DROP_ROWS_WITHOUT_KEPT_CELL;
import static org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.ChunkDirectTabletReader.RowRetention.KEEP_ALL_NULL_ROWS;

/**
 * The chunk level delete intervals are attached to the chunks by the chunk loader of the query
 * path, so they are reproduced here by wrapping the chunks read from a TsFile instead of being
 * written into one.
 */
public class ChunkDirectTabletReaderDeleteIntervalTest {

  private static final String TABLE_NAME = "delete_interval_table";
  private static final String TAG_COLUMN = "tag0";
  private static final String FIELD_COLUMN = "s0";
  private static final String TEXT_FIELD_COLUMN = "s1";
  private static final int ROW_COUNT = 100;

  /** The rows whose time is in this interval are deleted as a whole. */
  private static final TimeRange DELETED_ROWS = new TimeRange(30, 39);

  /** The cells of the field column whose time is in this interval are deleted. */
  private static final TimeRange DELETED_CELLS = new TimeRange(60, 69);

  @Test
  public void testBitmapDropsMatchMsbFirstOracleForEveryClippedByte() {
    final RowRuns drops = new RowRuns();
    for (int present = 0; present <= 0xFF; ++present) {
      for (int from = 8; from < 16; ++from) {
        for (int to = from + 1; to <= 16; ++to) {
          drops.clear();
          ChunkDirectTabletReader.appendBitmapDrops(drops, present, 8, from, to);
          for (int row = 8; row < 16; ++row) {
            Assert.assertEquals(
                row >= from && row < to && (present & (0x80 >>> (row - 8))) == 0,
                drops.contains(row));
          }
        }
      }
    }
    drops.clear();
    ChunkDirectTabletReader.appendBitmapDrops(drops, 0xFC, 0, 3, 13);
    ChunkDirectTabletReader.appendBitmapDrops(drops, 0x1F, 8, 3, 13);
    Assert.assertEquals(1, drops.size());
    Assert.assertEquals(6, drops.start(0));
    Assert.assertEquals(11, drops.end(0));
  }

  @Test
  public void testChunkDeleteIntervalsDropRowsAndNullCells() throws Exception {
    final File file =
        new File(
            Files.createTempDirectory("table-chunk-delete-intervals").toFile(), "delete.tsfile");
    writeTableModelTsFile(file);

    final List<TSDataType> fieldDataTypes = Arrays.asList(TSDataType.INT64, TSDataType.TEXT);
    final List<TSDataType> columnDataTypes =
        Arrays.asList(TSDataType.STRING, TSDataType.INT64, TSDataType.TEXT);
    final Tablet tablet =
        new Tablet(
            TABLE_NAME,
            Arrays.asList(TAG_COLUMN, FIELD_COLUMN, TEXT_FIELD_COLUMN),
            columnDataTypes,
            Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD, ColumnCategory.FIELD),
            ROW_COUNT * 2);

    try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath())) {
      final IDeviceID deviceID = reader.getAllDevices().get(0);
      final AbstractAlignedChunkMetadata alignedChunkMetadata =
          reader.getAlignedChunkMetadata(deviceID, false).get(0);
      final List<IChunkMetadata> valueChunkMetadataList =
          alignedChunkMetadata.getValueChunkMetadataList();
      Assert.assertEquals(fieldDataTypes.size(), valueChunkMetadataList.size());

      final Chunk timeChunk =
          withDeleteIntervals(
              reader.readMemChunk((ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata()),
              Collections.singletonList(DELETED_ROWS));
      final List<Chunk> valueChunks = new ArrayList<>(fieldDataTypes.size());
      valueChunks.add(
          withDeleteIntervals(
              reader.readMemChunk((ChunkMetadata) valueChunkMetadataList.get(0)),
              Collections.singletonList(DELETED_CELLS)));
      valueChunks.add(
          withDeleteIntervals(
              reader.readMemChunk((ChunkMetadata) valueChunkMetadataList.get(1)), null));

      TabletColumnUtils.fillDeviceIdColumns(deviceID, tablet, columnDataTypes, 1);
      try (final ChunkDirectTabletReader directReader =
          new ChunkDirectTabletReader(
              timeChunk,
              valueChunks,
              fieldDataTypes,
              1,
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              false,
              null,
              null,
              ChunkDirectTabletReader.RowRetention.KEEP_ALL_NULL_ROWS,
              false)) {
        while (directReader.loadNextPage()) {
          while (directReader.hasCurrentRow()) {
            directReader.fillTablet(tablet, tablet.getMaxRowNumber() - tablet.getRowSize());
          }
        }
      }
    }

    assertTablet(tablet);
  }

  @Test
  public void testSingleColumnDeletionDropsTheTreeRowAndKeepsTheTableRow() throws Exception {
    final File file =
        new File(
            Files.createTempDirectory("table-chunk-delete-intervals").toFile(), "delete.tsfile");
    writeTableModelTsFile(file);

    try (final TsFileSequenceReader sequenceReader =
        new TsFileSequenceReader(file.getAbsolutePath())) {
      final IDeviceID deviceID = sequenceReader.getAllDevices().get(0);
      final AbstractAlignedChunkMetadata alignedChunkMetadata =
          sequenceReader.getAlignedChunkMetadata(deviceID, false).get(0);
      final Chunk timeChunk =
          withDeleteIntervals(
              sequenceReader.readMemChunk(
                  (ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata()),
              Collections.singletonList(DELETED_ROWS));
      final Chunk valueChunk =
          withDeleteIntervals(
              sequenceReader.readMemChunk(
                  (ChunkMetadata) alignedChunkMetadata.getValueChunkMetadataList().get(0)),
              Collections.singletonList(DELETED_CELLS));

      // The only cell of times 60-69 is deleted, so the tree model has no row left to emit.
      final Tablet treeTablet =
          readSingleColumn(timeChunk, valueChunk, DROP_ROWS_WITHOUT_KEPT_CELL);
      Assert.assertEquals(ROW_COUNT - 20, treeTablet.getRowSize());
      assertTimesSkip(treeTablet, true);

      timeChunk.getData().rewind();
      valueChunk.getData().rewind();
      // The table model keeps that row and stores the deleted cell as null.
      final Tablet tableTablet = readSingleColumn(timeChunk, valueChunk, KEEP_ALL_NULL_ROWS);
      Assert.assertEquals(ROW_COUNT - 10, tableTablet.getRowSize());
      assertTimesSkip(tableTablet, false);
      final BitMap nullMarks = tableTablet.getBitMaps()[0];
      for (int row = 0; row < tableTablet.getRowSize(); ++row) {
        final long time = tableTablet.getTimestamp(row);
        Assert.assertEquals(
            time >= DELETED_CELLS.getMin() && time <= DELETED_CELLS.getMax(),
            nullMarks.isMarked(row));
      }
    }
  }

  @Test
  public void testFullyDeletedPageIsNeverExposed() throws Exception {
    final File file =
        new File(
            Files.createTempDirectory("table-chunk-delete-intervals").toFile(), "delete.tsfile");
    writeTableModelTsFile(file);

    try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath())) {
      final IDeviceID deviceID = reader.getAllDevices().get(0);
      final AbstractAlignedChunkMetadata alignedChunkMetadata =
          reader.getAlignedChunkMetadata(deviceID, false).get(0);
      final Chunk timeChunk =
          withDeleteIntervals(
              reader.readMemChunk((ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata()),
              Collections.singletonList(new TimeRange(0, ROW_COUNT - 1)));
      final List<Chunk> valueChunks = new ArrayList<>();
      for (final IChunkMetadata metadata : alignedChunkMetadata.getValueChunkMetadataList()) {
        valueChunks.add(withDeleteIntervals(reader.readMemChunk((ChunkMetadata) metadata), null));
      }

      try (final ChunkDirectTabletReader directReader =
          new ChunkDirectTabletReader(
              timeChunk,
              valueChunks,
              Arrays.asList(TSDataType.INT64, TSDataType.TEXT),
              1,
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              false,
              null,
              null,
              KEEP_ALL_NULL_ROWS,
              true)) {
        // Every row is deleted, so the reader must skip the page instead of exposing an empty one.
        Assert.assertFalse(directReader.loadNextPage());
        Assert.assertFalse(directReader.hasCurrentRow());
        Assert.assertEquals(0, directReader.remainingRows());
      }
    }
  }

  @Test
  public void testFullyDeletedValuePageIsCountedAsParsedAndNotExpected() throws Exception {
    final File file =
        new File(
            Files.createTempDirectory("table-chunk-delete-intervals").toFile(), "delete.tsfile");
    writeTableModelTsFile(file);

    try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath())) {
      final IDeviceID deviceID = reader.getAllDevices().get(0);
      final AbstractAlignedChunkMetadata alignedChunkMetadata =
          reader.getAlignedChunkMetadata(deviceID, false).get(0);
      final Chunk timeChunk =
          withDeleteIntervals(
              reader.readMemChunk((ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata()),
              null);
      final IChunkMetadata valueMetadata = alignedChunkMetadata.getValueChunkMetadataList().get(0);
      final Chunk valueChunk =
          withDeleteIntervals(
              reader.readMemChunk((ChunkMetadata) valueMetadata),
              Collections.singletonList(new TimeRange(0, ROW_COUNT - 1)));

      try (final ChunkDirectTabletReader directReader =
          new ChunkDirectTabletReader(
              timeChunk,
              Collections.singletonList(valueChunk),
              Collections.singletonList(TSDataType.INT64),
              0,
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              false,
              null,
              null,
              KEEP_ALL_NULL_ROWS,
              true)) {
        long parsed = 0;
        long expected = 0;
        while (directReader.loadNextPage()) {
          parsed += directReader.parsedCounts()[0];
          expected += directReader.expectedCounts()[0];
        }
        // The skipped page is still parsed work, but none of its cells is expected to be inserted.
        Assert.assertEquals(ROW_COUNT, parsed);
        Assert.assertEquals(0, expected);
      }
    }
  }

  private static Tablet readSingleColumn(
      final Chunk timeChunk,
      final Chunk valueChunk,
      final ChunkDirectTabletReader.RowRetention retention)
      throws Exception {
    final List<IMeasurementSchema> schemas =
        Collections.singletonList(new MeasurementSchema(FIELD_COLUMN, TSDataType.INT64));
    final Tablet tablet = new Tablet(TABLE_NAME, schemas, ROW_COUNT);
    try (final ChunkDirectTabletReader reader =
        new ChunkDirectTabletReader(
            timeChunk,
            Collections.singletonList(valueChunk),
            Collections.singletonList(TSDataType.INT64),
            0,
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            false,
            null,
            null,
            retention,
            true)) {
      long parsed = 0;
      long expected = 0;
      while (reader.loadNextPage()) {
        parsed += reader.parsedCounts()[0];
        expected += reader.expectedCounts()[0];
        while (reader.hasCurrentRow()) {
          reader.fillTablet(tablet, tablet.getMaxRowNumber() - tablet.getRowSize());
        }
      }
      // Time deletion does not change the column's point counts. The value deletion does.
      Assert.assertEquals(ROW_COUNT, parsed);
      Assert.assertEquals(ROW_COUNT - 10, expected);
    }
    return tablet;
  }

  private static void assertTimesSkip(final Tablet tablet, final boolean dropDeletedCells) {
    int expectedTime = 0;
    final long[] timestamps = tablet.getTimestamps();
    for (int row = 0; row < tablet.getRowSize(); ++row) {
      while (skipped(expectedTime, dropDeletedCells)) {
        ++expectedTime;
      }
      Assert.assertEquals(expectedTime, timestamps[row]);
      ++expectedTime;
    }
    Assert.assertEquals(ROW_COUNT, expectedTime);
  }

  private static boolean skipped(final int time, final boolean dropDeletedCells) {
    final boolean timeDeleted = time >= DELETED_ROWS.getMin() && time <= DELETED_ROWS.getMax();
    final boolean cellDeleted = time >= DELETED_CELLS.getMin() && time <= DELETED_CELLS.getMax();
    return timeDeleted || (dropDeletedCells && cellDeleted);
  }

  private static Chunk withDeleteIntervals(
      final Chunk chunk, final List<TimeRange> deleteIntervals) {
    final Chunk copy =
        new Chunk(
            chunk.getHeader(),
            chunk.getData().duplicate(),
            deleteIntervals,
            chunk.getChunkStatistic(),
            chunk.getEncryptParam());
    copy.getData().rewind();
    chunk.close();
    return copy;
  }

  private static void assertTablet(final Tablet tablet) {
    // The rows deleted by the time chunk are gone, so a row that survived is shifted
    Assert.assertEquals(ROW_COUNT - 10, tablet.getRowSize());
    final long[] timestamps = tablet.getTimestamps();
    for (int row = 0; row < 30; ++row) {
      Assert.assertEquals(row, timestamps[row]);
    }
    for (int row = 30; row < tablet.getRowSize(); ++row) {
      Assert.assertEquals(row + 10, timestamps[row]);
    }

    final BitMap[] bitMaps = tablet.getBitMaps();
    Assert.assertNotNull(bitMaps);
    // The other fields of a row are kept when only this field deletes their cell
    Assert.assertNull(bitMaps[2]);
    final BitMap fieldNullMarks = bitMaps[1];
    Assert.assertNotNull(fieldNullMarks);

    final long[] fieldValues = (long[]) tablet.getValues()[1];
    final Binary[] textFieldValues = (Binary[]) tablet.getValues()[2];
    for (int row = 0; row < tablet.getRowSize(); ++row) {
      final long time = timestamps[row];
      final boolean cellDeleted = time >= DELETED_CELLS.getMin() && time <= DELETED_CELLS.getMax();
      Assert.assertEquals("s0 of time " + time, cellDeleted, fieldNullMarks.isMarked(row));
      if (!cellDeleted) {
        // The decoder of the column keeps its alignment with the rows of the page
        Assert.assertEquals(time, fieldValues[row]);
      }
      Assert.assertEquals("v" + time, textFieldValues[row].toString());
    }
  }

  private static void writeTableModelTsFile(final File file) throws Exception {
    // The timestamp of every row is its index, so that the delete intervals are easy to state
    final List<IMeasurementSchema> schemaList =
        Arrays.asList(
            new MeasurementSchema(TAG_COLUMN, TSDataType.STRING),
            new MeasurementSchema(FIELD_COLUMN, TSDataType.INT64),
            new MeasurementSchema(TEXT_FIELD_COLUMN, TSDataType.TEXT));
    final Tablet tablet =
        new Tablet(
            TABLE_NAME,
            Arrays.asList(TAG_COLUMN, FIELD_COLUMN, TEXT_FIELD_COLUMN),
            Arrays.asList(TSDataType.STRING, TSDataType.INT64, TSDataType.TEXT),
            Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD, ColumnCategory.FIELD),
            ROW_COUNT);
    for (int row = 0; row < ROW_COUNT; ++row) {
      tablet.addTimestamp(row, row);
      tablet.addValue(row, 0, "d0");
      tablet.addValue(row, 1, (long) row);
      tablet.addValue(row, 2, "v" + row);
    }

    try (final TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTableSchema(
          new TableSchema(
              TABLE_NAME,
              schemaList,
              Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD, ColumnCategory.FIELD)));
      writer.writeTable(tablet);
    }
  }
}
