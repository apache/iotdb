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

import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.datastructure.pattern.PrefixTreePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.TablePattern;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.scan.TsFileInsertionEventScanParser;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.table.TsFileInsertionEventTableParser;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.ChunkDirectTabletReader;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.SeriesChunkDirectTabletReader;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.TabletPageReader;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;

import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Decodes TsFiles whose pages are compressed with ZSTD/GZIP and whose values use the encodings that
 * compress best (TS_2DIFF, GORILLA, DICTIONARY). The parser must produce exactly the same rows and
 * values as the writer put in, for both the table and the tree model, aligned and non-aligned.
 */
public class HighCompressionParserTest {

  private static final int ROW_COUNT = 4096;
  private static final String[] TEXT_POOL = {"alpha", "beta", "gamma"};

  @Test
  public void testRejectedPageReservationDoesNotConsumeBodies() throws Exception {
    for (final boolean aligned : new boolean[] {true, false}) {
      final File file =
          Files.createTempDirectory("page-reservation").resolve("data.tsfile").toFile();
      writeTreeFile(file, aligned);
      try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
        final IDeviceID device = reader.getAllDevices().get(0);
        final Chunk time;
        final Chunk value;
        final TabletPageReader pages;
        if (aligned) {
          final var meta = reader.getAlignedChunkMetadata(device, false).get(0);
          time = reader.readMemChunk((ChunkMetadata) meta.getTimeChunkMetadata());
          value = reader.readMemChunk((ChunkMetadata) meta.getValueChunkMetadataList().get(0));
          pages =
              new ChunkDirectTabletReader(
                  time,
                  Collections.singletonList(value),
                  Collections.singletonList(TSDataType.INT64),
                  0,
                  0,
                  Long.MAX_VALUE,
                  false,
                  Collections.emptyList(),
                  null,
                  ChunkDirectTabletReader.RowRetention.DROP_ROWS_WITHOUT_KEPT_CELL,
                  false);
        } else {
          value = reader.readMemChunk(reader.readChunkMetadataInDevice(device).get("s0").get(0));
          time = value;
          pages =
              new SeriesChunkDirectTabletReader(
                  value, TSDataType.INT64, 0, Long.MAX_VALUE, false, null, false);
        }
        try (pages) {
          final AtomicLong required = new AtomicLong();
          final IllegalStateException refusal = new IllegalStateException();
          try {
            pages.loadNextPage(
                bytes -> {
                  required.set(bytes);
                  throw refusal;
                });
            Assert.fail();
          } catch (IllegalStateException e) {
            Assert.assertSame(refusal, e);
          }
          Assert.assertTrue(required.get() > 0);
          Assert.assertTrue(time.getData().hasRemaining());
          Assert.assertTrue(value.getData().hasRemaining());
          final int timePosition = time.getData().position();
          final int valuePosition = value.getData().position();
          Assert.assertFalse(pages.hasCurrentRow());
          Assert.assertTrue(
              pages.loadNextPage(
                  bytes -> {
                    Assert.assertEquals(required.get(), bytes);
                    Assert.assertEquals(timePosition, time.getData().position());
                    Assert.assertEquals(valuePosition, value.getData().position());
                  }));
          final Tablet tablet =
              new Tablet(
                  device.toString(),
                  Collections.singletonList(new MeasurementSchema("s0", TSDataType.INT64)),
                  1);
          pages.fillTablet(tablet, 1);
          Assert.assertEquals(1, tablet.getRowSize());
          Assert.assertEquals(0L, tablet.getTimestamp(0));
        }
      }
    }
  }

  @Test
  public void testTableModelWithCompressedEncodings() throws Exception {
    final File file =
        new File(Files.createTempDirectory("high-compression-table").toFile(), "table.tsfile");
    writeTableFile(file);

    int rows = 0;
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
      for (final TabletInsertionEvent event : parser.toTabletInsertionEvents()) {
        final Tablet tablet = ((PipeRawTabletInsertionEvent) event).convertToTablet();
        assertTablet(tablet);
        rows += tablet.getRowSize();
      }
    }
    Assert.assertEquals(ROW_COUNT, rows);
  }

  @Test
  public void testTreeModelAlignedWithCompressedEncodings() throws Exception {
    final File file =
        new File(Files.createTempDirectory("high-compression-tree").toFile(), "aligned.tsfile");
    writeTreeFile(file, true);
    assertTreeFile(file, true);
  }

  @Test
  public void testTreeModelNonAlignedWithCompressedEncodings() throws Exception {
    final File file =
        new File(Files.createTempDirectory("high-compression-tree").toFile(), "nonaligned.tsfile");
    writeTreeFile(file, false);
    assertTreeFile(file, false);
  }

  private static void assertTreeFile(final File file, final boolean aligned) throws Exception {
    final int[] rowsByColumn = new int[4];
    try (final TsFileInsertionEventScanParser parser =
        new TsFileInsertionEventScanParser(
            file,
            new PrefixTreePattern("root"),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            false)) {
      for (final TabletInsertionEvent event : parser.toTabletInsertionEvents()) {
        final Tablet tablet = ((PipeRawTabletInsertionEvent) event).convertToTablet();
        if (aligned) {
          for (int row = 0; row < tablet.getRowSize(); ++row) {
            assertTreeRow(tablet, row, tablet.getTimestamp(row));
          }
          rowsByColumn[0] += tablet.getRowSize();
        } else {
          Assert.assertEquals(1, tablet.getSchemas().size());
          final int series = seriesIndex(tablet.getSchemas().get(0).getMeasurementName());
          for (int row = 0; row < tablet.getRowSize(); ++row) {
            assertTreeCell(tablet, 0, row, tablet.getTimestamp(row));
          }
          rowsByColumn[series] += tablet.getRowSize();
        }
      }
    }
    if (aligned) {
      Assert.assertEquals(ROW_COUNT, rowsByColumn[0]);
    } else {
      for (final int rows : rowsByColumn) {
        Assert.assertEquals(ROW_COUNT, rows);
      }
    }
  }

  private static void assertTreeCell(
      final Tablet tablet, final int column, final int row, final long time) {
    switch (tablet.getSchemas().get(column).getType()) {
      case INT64:
        Assert.assertEquals(expectedLong(time), ((long[]) tablet.getValues()[column])[row]);
        break;
      case DOUBLE:
        Assert.assertEquals(
            expectedDouble(time), ((double[]) tablet.getValues()[column])[row], 0.0d);
        break;
      case TEXT:
        Assert.assertEquals(
            expectedText(time), ((Binary[]) tablet.getValues()[column])[row].toString());
        break;
      case INT32:
        Assert.assertEquals(expectedInt(time), ((int[]) tablet.getValues()[column])[row]);
        break;
      default:
        throw new AssertionError(tablet.getSchemas().get(column).getType());
    }
  }

  private static void assertTablet(final Tablet tablet) {
    Assert.assertEquals(5, tablet.getSchemas().size());
    for (int row = 0; row < tablet.getRowSize(); ++row) {
      final long time = tablet.getTimestamp(row);
      Assert.assertEquals(
          "d0", ((Binary[]) tablet.getValues()[columnIndex(tablet, "tag0")])[row].toString());
      Assert.assertEquals(
          expectedLong(time), ((long[]) tablet.getValues()[columnIndex(tablet, "s0")])[row]);
      Assert.assertEquals(
          expectedDouble(time),
          ((double[]) tablet.getValues()[columnIndex(tablet, "s1")])[row],
          0.0d);
      Assert.assertEquals(
          expectedText(time),
          ((Binary[]) tablet.getValues()[columnIndex(tablet, "s2")])[row].toString());
      Assert.assertEquals(
          expectedInt(time), ((int[]) tablet.getValues()[columnIndex(tablet, "s3")])[row]);
    }
  }

  private static void assertTreeRow(final Tablet tablet, final int row, final long time) {
    for (int column = 0; column < tablet.getSchemas().size(); ++column) {
      assertTreeCell(tablet, column, row, time);
    }
  }

  private static int seriesIndex(final String name) {
    switch (name) {
      case "s0":
        return 0;
      case "s1":
        return 1;
      case "s2":
        return 2;
      case "s3":
        return 3;
      default:
        throw new AssertionError("unexpected series " + name);
    }
  }

  private static int columnIndex(final Tablet tablet, final String name) {
    for (int i = 0; i < tablet.getSchemas().size(); ++i) {
      if (name.equals(tablet.getSchemas().get(i).getMeasurementName())) {
        return i;
      }
    }
    throw new AssertionError("missing column " + name);
  }

  private static long expectedLong(final long time) {
    return time / 10;
  }

  private static double expectedDouble(final long time) {
    return time * 0.5d;
  }

  private static String expectedText(final long time) {
    return TEXT_POOL[(int) (time % TEXT_POOL.length)];
  }

  private static int expectedInt(final long time) {
    return (int) (time / 100);
  }

  private static void writeTableFile(final File file) throws Exception {
    final List<IMeasurementSchema> schemas =
        Arrays.asList(
            new MeasurementSchema(
                "tag0", TSDataType.STRING, TSEncoding.PLAIN, CompressionType.ZSTD),
            new MeasurementSchema(
                "s0", TSDataType.INT64, TSEncoding.TS_2DIFF, CompressionType.ZSTD),
            new MeasurementSchema(
                "s1", TSDataType.DOUBLE, TSEncoding.GORILLA, CompressionType.ZSTD),
            new MeasurementSchema(
                "s2", TSDataType.TEXT, TSEncoding.DICTIONARY, CompressionType.ZSTD),
            new MeasurementSchema(
                "s3", TSDataType.INT32, TSEncoding.TS_2DIFF, CompressionType.GZIP));
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTableSchema(
          new TableSchema(
              "t",
              schemas,
              Arrays.asList(
                  ColumnCategory.TAG,
                  ColumnCategory.FIELD,
                  ColumnCategory.FIELD,
                  ColumnCategory.FIELD,
                  ColumnCategory.FIELD)));
      final Tablet tablet =
          new Tablet(
              "t",
              Arrays.asList("tag0", "s0", "s1", "s2", "s3"),
              Arrays.asList(
                  TSDataType.STRING,
                  TSDataType.INT64,
                  TSDataType.DOUBLE,
                  TSDataType.TEXT,
                  TSDataType.INT32),
              Arrays.asList(
                  ColumnCategory.TAG,
                  ColumnCategory.FIELD,
                  ColumnCategory.FIELD,
                  ColumnCategory.FIELD,
                  ColumnCategory.FIELD),
              ROW_COUNT);
      for (int row = 0; row < ROW_COUNT; ++row) {
        tablet.addTimestamp(row, row);
        tablet.addValue(row, 0, "d0");
        tablet.addValue(row, 1, expectedLong(row));
        tablet.addValue(row, 2, expectedDouble(row));
        tablet.addValue(row, 3, expectedText(row));
        tablet.addValue(row, 4, expectedInt(row));
      }
      writer.writeTable(tablet);
    }
  }

  private static void writeTreeFile(final File file, final boolean aligned) throws Exception {
    final List<IMeasurementSchema> schemas =
        Arrays.asList(
            new MeasurementSchema(
                "s0", TSDataType.INT64, TSEncoding.TS_2DIFF, CompressionType.ZSTD),
            new MeasurementSchema(
                "s1", TSDataType.DOUBLE, TSEncoding.GORILLA, CompressionType.ZSTD),
            new MeasurementSchema(
                "s2", TSDataType.TEXT, TSEncoding.DICTIONARY, CompressionType.ZSTD),
            new MeasurementSchema(
                "s3", TSDataType.INT32, TSEncoding.TS_2DIFF, CompressionType.GZIP));
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      if (aligned) {
        writer.registerAlignedTimeseries(new PartialPath("root.sg.d"), schemas);
      } else {
        writer.registerTimeseries(new PartialPath("root.sg.d"), schemas);
      }
      final Tablet tablet = new Tablet("root.sg.d", schemas, ROW_COUNT);
      for (int row = 0; row < ROW_COUNT; ++row) {
        tablet.addTimestamp(row, row);
        tablet.addValue(row, 0, expectedLong(row));
        tablet.addValue(row, 1, expectedDouble(row));
        tablet.addValue(row, 2, expectedText(row));
        tablet.addValue(row, 3, expectedInt(row));
      }
      if (aligned) {
        writer.writeAligned(tablet);
      } else {
        writer.writeTree(tablet);
      }
    }
  }
}
