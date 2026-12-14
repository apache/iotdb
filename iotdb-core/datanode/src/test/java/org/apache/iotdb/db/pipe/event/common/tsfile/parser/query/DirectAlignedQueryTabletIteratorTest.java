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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.query;

import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.datastructure.pattern.PrefixTreePattern;
import org.apache.iotdb.db.exception.load.LoadRuntimeOutOfMemoryException;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeTabletUtils.TabletStringInternPool;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryBlock;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.StringArrayDeviceID;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.utils.Binary;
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
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DirectAlignedQueryTabletIteratorTest {

  private static final int ROW_COUNT = 128;
  private static final IDeviceID DEVICE = new StringArrayDeviceID("root.sg.d0");
  private static final List<IMeasurementSchema> SCHEMAS =
      Arrays.asList(
          new MeasurementSchema("s0", TSDataType.INT64),
          new MeasurementSchema("s1", TSDataType.DOUBLE),
          new MeasurementSchema("s2", TSDataType.STRING));

  @Test
  public void testDirectAlignedMatchesRowRecordPath() throws Exception {
    final File file =
        new File(Files.createTempDirectory("direct-query").toFile(), "aligned.tsfile");
    writeAlignedFile(file);

    final List<TabularRow> rows = read(file, true);
    assertRowsEqual(read(file, false), rows);
    Assert.assertEquals(80, rows.size());
    for (final TabularRow row : rows) {
      Assert.assertEquals(row.time, row.s0);
      Assert.assertEquals(row.time >= 30 && row.time < 40 ? null : "v" + (row.time % 4), row.s2);
    }
  }

  private static List<TabularRow> read(final File file, final boolean direct) throws Exception {
    final Map<IDeviceID, Boolean> aligned = new LinkedHashMap<>();
    aligned.put(DEVICE, true);
    final Map<IDeviceID, List<String>> measurements = new LinkedHashMap<>();
    measurements.put(DEVICE, Arrays.asList("s0", "s2"));
    final List<TabularRow> rows = new ArrayList<>();
    try (final TsFileInsertionEventQueryParser parser =
        new TsFileInsertionEventQueryParser(
            null,
            0,
            file,
            new PrefixTreePattern("root"),
            20,
            99,
            null,
            null,
            null,
            false,
            aligned,
            measurements,
            direct)) {
      for (final TabletInsertionEvent event : parser.toTabletInsertionEvents()) {
        final Tablet tablet = ((PipeRawTabletInsertionEvent) event).convertToTablet();
        for (int row = 0; row < tablet.getRowSize(); ++row) {
          final long time = tablet.getTimestamp(row);
          final TabularRow result = new TabularRow();
          result.time = time;
          result.s0 = ((long[]) tablet.getValues()[0])[row];
          result.s2 =
              tablet.isNull(row, 1) ? null : ((Binary[]) tablet.getValues()[1])[row].toString();
          rows.add(result);
        }
      }
    }
    return rows;
  }

  private static void assertRowsEqual(
      final List<TabularRow> oldRows, final List<TabularRow> directRows) {
    Assert.assertEquals(oldRows.size(), directRows.size());
    for (int i = 0; i < oldRows.size(); ++i) {
      final TabularRow oldRow = oldRows.get(i);
      final TabularRow directRow = directRows.get(i);
      Assert.assertEquals(oldRow.time, directRow.time);
      Assert.assertEquals(oldRow.s0, directRow.s0);
      Assert.assertEquals(oldRow.s2, directRow.s2);
    }
  }

  private static void writeAlignedFile(final File file) throws Exception {
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerAlignedTimeseries(new PartialPath("root.sg.d0"), SCHEMAS);
      final Tablet tablet = new Tablet("root.sg.d0", SCHEMAS, ROW_COUNT);
      tablet.initBitMaps();
      for (int row = 0; row < ROW_COUNT; ++row) {
        tablet.addTimestamp(row, row);
        tablet.addValue(row, 0, (long) row);
        tablet.addValue(row, 1, row * 0.5D);
        tablet.addValue(row, 2, "v" + (row % 4));
        if (row >= 30 && row < 40) {
          tablet.getBitMaps()[2].mark(row);
        }
      }
      writer.writeAligned(tablet);
    }
  }

  @Test
  public void testDirectNonalignedWritesOneTabletPerSeries() throws Exception {
    final File file =
        new File(
            Files.createTempDirectory("direct-nonaligned-query").toFile(), "nonaligned.tsfile");
    writeNonalignedFile(file);

    final Map<String, Map<Long, String>> rows = readNonaligned(file);
    Assert.assertEquals(3, rows.size());
    for (int timestamp = 10; timestamp <= 50; ++timestamp) {
      Assert.assertEquals(String.valueOf(timestamp), rows.get("s0").get((long) timestamp));
      if (timestamp % 2 == 0) {
        Assert.assertEquals(String.valueOf(timestamp * 0.5D), rows.get("s1").get((long) timestamp));
      }
      if (timestamp % 3 == 0) {
        Assert.assertEquals("v" + (timestamp % 4), rows.get("s2").get((long) timestamp));
      }
    }
    Assert.assertEquals(41, rows.get("s0").size());
    Assert.assertEquals(21, rows.get("s1").size());
    Assert.assertEquals(13, rows.get("s2").size());
  }

  private static Map<String, Map<Long, String>> readNonaligned(final File file) throws Exception {
    final Map<IDeviceID, Boolean> aligned = new LinkedHashMap<>();
    aligned.put(DEVICE, false);
    final Map<IDeviceID, List<String>> measurements = new LinkedHashMap<>();
    measurements.put(DEVICE, Arrays.asList("s0", "s1", "s2"));
    final Map<String, Map<Long, String>> rows = new LinkedHashMap<>();
    try (final TsFileInsertionEventQueryParser parser =
        new TsFileInsertionEventQueryParser(
            null,
            0,
            file,
            new PrefixTreePattern("root"),
            10,
            50,
            null,
            null,
            null,
            false,
            aligned,
            measurements,
            true)) {
      for (final TabletInsertionEvent event : parser.toTabletInsertionEvents()) {
        final Tablet tablet = ((PipeRawTabletInsertionEvent) event).convertToTablet();
        Assert.assertEquals(1, tablet.getSchemas().size());
        final String measurement = tablet.getSchemas().get(0).getMeasurementName();
        final Map<Long, String> series =
            rows.computeIfAbsent(measurement, ignored -> new LinkedHashMap<>());
        for (int row = 0; row < tablet.getRowSize(); ++row) {
          series.put(
              tablet.getTimestamp(row),
              tablet.isNull(row, 0) ? null : String.valueOf(tablet.getValue(row, 0)));
        }
      }
    }
    return rows;
  }

  private static void writeNonalignedFile(final File file) throws Exception {
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTimeseries(new PartialPath("root.sg.d0"), SCHEMAS);
      final Tablet s0 = new Tablet("root.sg.d0", Collections.singletonList(SCHEMAS.get(0)), 100);
      final Tablet s1 = new Tablet("root.sg.d0", Collections.singletonList(SCHEMAS.get(1)), 50);
      final Tablet s2 = new Tablet("root.sg.d0", Collections.singletonList(SCHEMAS.get(2)), 34);
      for (int row = 0, r1 = 0, r2 = 0; row < 100; ++row) {
        s0.addTimestamp(row, row);
        s0.addValue(row, 0, (long) row);
        if (row % 2 == 0) {
          s1.addTimestamp(r1, row);
          s1.addValue(r1, 0, row * 0.5D);
          ++r1;
        }
        if (row % 3 == 0) {
          s2.addTimestamp(r2, row);
          s2.addValue(r2, 0, "v" + (row % 4));
          ++r2;
        }
      }
      writer.writeTree(s0);
      writer.writeTree(s1);
      writer.writeTree(s2);
    }
  }

  @Test
  public void testDirectReaderBudgets() throws Exception {
    for (final boolean aligned : new boolean[] {true, false}) {
      final File file = new File(Files.createTempDirectory("query-memory").toFile(), "data.tsfile");
      if (aligned) {
        writeAlignedFile(file);
      } else {
        writeNonalignedFile(file);
      }
      final TsFileInsertionEventParserMemoryBlock metadata = trackingBlock();
      final TsFileInsertionEventParserMemoryBlock chunk = trackingBlock(true);
      final TsFileInsertionEventParserMemoryBlock page = trackingBlock(true);
      final TsFileInsertionEventParserMemoryBlock tablet = trackingBlock();
      final Map<String, TSDataType> types =
          Collections.singletonMap(DEVICE + ".s0", TSDataType.INT64);
      final List<String> fields = Collections.singletonList("s0");
      try (final TsFileSequenceReader reader = spy(new TsFileSequenceReader(file.getPath()))) {
        final Iterator<Tablet> iterator =
            aligned
                ? new DirectAlignedQueryTabletIterator(
                    reader,
                    types,
                    DEVICE,
                    fields,
                    10,
                    50,
                    metadata,
                    chunk,
                    page,
                    tablet,
                    null,
                    new TabletStringInternPool())
                : new DirectNonalignedQueryTabletIterator(
                    reader,
                    types,
                    DEVICE,
                    fields,
                    10,
                    50,
                    metadata,
                    chunk,
                    page,
                    tablet,
                    null,
                    new TabletStringInternPool());
        try (final AutoCloseable resource = (AutoCloseable) iterator) {
          Assert.assertTrue(metadata.getMemoryUsageInBytes() > 0);
          // Reject the header reservation first, then the decoded page on the second attempt.
          assertMemoryPressure(iterator);
          final int selectedChunks = aligned ? 2 : 1;
          verify(reader, times(selectedChunks)).readChunkHeader(anyLong());
          verify(reader, never()).readChunk(anyLong(), anyInt());
          Assert.assertEquals(0, chunk.getMemoryUsageInBytes());
          Assert.assertEquals(0, page.getMemoryUsageInBytes());
          assertMemoryPressure(iterator);
          Assert.assertTrue(chunk.getMemoryUsageInBytes() > 0);
          Assert.assertEquals(0, page.getMemoryUsageInBytes());
          Assert.assertTrue(iterator.hasNext());
          final Tablet result = iterator.next();
          Assert.assertEquals(10, result.getTimestamp(0));
          verify(reader, times(selectedChunks)).readChunkHeader(anyLong());
          verify(reader, times(selectedChunks)).readChunk(anyLong(), anyInt());
          verify(reader, never()).readMemChunk(any(ChunkMetadata.class));
          Assert.assertTrue(tablet.getMemoryUsageInBytes() > 0);
          tablet.forceResize(0);
          Assert.assertTrue(metadata.getMemoryUsageInBytes() > 0);
          Assert.assertTrue(chunk.getMemoryUsageInBytes() > 0);
          Assert.assertTrue(page.getMemoryUsageInBytes() > 0);
        }
        Assert.assertEquals(0, metadata.getMemoryUsageInBytes());
        Assert.assertEquals(0, chunk.getMemoryUsageInBytes());
        Assert.assertEquals(0, page.getMemoryUsageInBytes());
      }
    }
  }

  private static void assertMemoryPressure(final Iterator<Tablet> iterator) {
    try {
      iterator.hasNext();
      Assert.fail();
    } catch (final LoadRuntimeOutOfMemoryException expected) {
      // The next hasNext() must retry the same reservation, not consume the data.
    }
  }

  private static TsFileInsertionEventParserMemoryBlock trackingBlock() {
    return trackingBlock(false);
  }

  private static TsFileInsertionEventParserMemoryBlock trackingBlock(final boolean failOnce) {
    final AtomicBoolean reject = new AtomicBoolean(failOnce);
    final AtomicLong usage = new AtomicLong();
    final TsFileInsertionEventParserMemoryBlock block =
        mock(TsFileInsertionEventParserMemoryBlock.class);
    when(block.getMemoryUsageInBytes()).thenAnswer(call -> usage.get());
    doAnswer(
            call -> {
              final long bytes = call.getArgument(0);
              if (bytes > 0 && reject.getAndSet(false)) {
                throw mock(LoadRuntimeOutOfMemoryException.class);
              }
              usage.set(bytes);
              return null;
            })
        .when(block)
        .forceResize(anyLong());
    return block;
  }

  private static final class TabularRow {
    private long time;
    private long s0;
    private String s2;
  }
}
