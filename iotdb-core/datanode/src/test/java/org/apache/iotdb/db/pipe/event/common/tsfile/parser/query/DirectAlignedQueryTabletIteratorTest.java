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

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.pipe.datastructure.pattern.PrefixTreePattern;
import org.apache.iotdb.db.exception.load.LoadRuntimeOutOfMemoryException;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeTabletUtils.TabletStringInternPool;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParser;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryBlock;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryManager;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.scan.TsFileInsertionEventScanParser;
import org.apache.iotdb.db.utils.TestFileEncryptionParameterProvider;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.StringArrayDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.clearInvocations;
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
  public void testNonalignedMergePreservesPhysicalOrderAcrossFlushes() throws Exception {
    final File file = Files.createTempDirectory("query-order").resolve("data.tsfile").toFile();
    final List<IMeasurementSchema> fields = SCHEMAS.subList(0, 2);
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerTimeseries(new PartialPath("root.sg.d0"), fields);
      for (int row = 0; row < 6; row++) {
        final int field = (row + 1) % 2;
        final Tablet input =
            new Tablet("root.sg.d0", Collections.singletonList(fields.get(field)), 1);
        input.addTimestamp(0, row);
        if (field == 0) {
          input.addValue(0, 0, (long) row);
        } else {
          input.addValue(0, 0, (double) row);
        }
        writer.writeTree(input);
        writer.flush();
      }
    }
    try (final TsFileInsertionEventQueryParser parser =
        new TsFileInsertionEventQueryParser(
            file,
            new PrefixTreePattern("root"),
            1,
            4,
            Collections.singletonMap(DEVICE, Arrays.asList("s1", "s0")),
            false)) {
      int row = 1;
      for (TabletInsertionEvent event : parser.toTabletInsertionEvents()) {
        final Tablet tablet = ((PipeRawTabletInsertionEvent) event).convertToTablet();
        Assert.assertEquals(1, tablet.getRowSize());
        Assert.assertEquals(row, tablet.getTimestamp(0));
        Assert.assertEquals("s" + ((row + 1) % 2), tablet.getSchemas().get(0).getMeasurementName());
        Assert.assertEquals(row, ((Number) tablet.getValue(0, 0)).intValue());
        row++;
      }
      Assert.assertEquals(5, row);
    }
  }

  @Test
  public void testExplicitQueryKeepsDirectReaderForAllSelections() throws Exception {
    final File file = Files.createTempDirectory("query-routing").resolve("data.tsfile").toFile();
    writeAlignedFile(file);
    assertDirectRoute(file, "root", Long.MIN_VALUE, null, true);
    assertDirectRoute(file, "root.sg.d0", Long.MIN_VALUE, null, true);
    try (final TsFileInsertionEventQueryParser fallback =
        new TsFileInsertionEventQueryParser(
            file,
            new PrefixTreePattern("root"),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            Collections.singletonMap(DEVICE, Arrays.asList("s0", "s1", "s2")),
            true)) {
      Assert.assertNotNull(fallback.getChunkMemoryBlock());
    }
    assertDirectRoute(file, "root.sg.d0.s0", Long.MIN_VALUE, null, true);
    assertDirectRoute(file, "root.sg.d0", 10, null, true);
    assertDirectRoute(file, "root.sg.unknown", Long.MIN_VALUE, null, false);
  }

  @Test
  public void testSelectingAllMeasurementsOfOneDeviceDoesNotScanOtherDevices() throws Exception {
    final List<IMeasurementSchema> fields = SCHEMAS.subList(0, 2);
    final File multi = Files.createTempDirectory("query-routing").resolve("multi.tsfile").toFile();
    try (final TsFileWriter writer = new TsFileWriter(multi)) {
      for (final String name : Arrays.asList("root.sg.d0", "root.sg.d1")) {
        writer.registerTimeseries(new PartialPath(name), fields);
        final Tablet input = new Tablet(name, fields, 1);
        input.addTimestamp(0, 1);
        input.addValue(0, 0, 1L);
        input.addValue(0, 1, 2.0D);
        writer.writeTree(input);
      }
    }
    try (final TsFileInsertionEventQueryParser parser =
        new TsFileInsertionEventQueryParser(
            multi, new PrefixTreePattern("root.sg.d0"), Long.MIN_VALUE, Long.MAX_VALUE, null)) {
      Assert.assertNotNull(parser.getChunkMemoryBlock());
      final Set<String> measurements = new HashSet<>();
      for (final TabletInsertionEvent event : parser.toTabletInsertionEvents()) {
        final Tablet tablet = ((PipeRawTabletInsertionEvent) event).convertToTablet();
        Assert.assertEquals("root.sg.d0", tablet.getDeviceId());
        Assert.assertEquals(1, tablet.getRowSize());
        Assert.assertTrue(measurements.add(tablet.getSchemas().get(0).getMeasurementName()));
      }
      Assert.assertEquals(new HashSet<>(Arrays.asList("s0", "s1")), measurements);
    }
    assertDirectRoute(
        multi, "root.sg.d0", Long.MIN_VALUE, Collections.singletonMap(DEVICE, false), true);
  }

  private static void assertDirectRoute(
      final File file,
      final String prefix,
      final long start,
      final Map<IDeviceID, Boolean> devices,
      final boolean hasRows)
      throws Exception {
    try (final TsFileInsertionEventQueryParser parser =
        new TsFileInsertionEventQueryParser(
            null,
            0,
            file,
            new PrefixTreePattern(prefix),
            start,
            Long.MAX_VALUE,
            null,
            null,
            null,
            false,
            devices,
            false)) {
      Assert.assertNotNull(parser.getChunkMemoryBlock());
      Assert.assertEquals(hasRows, parser.toTabletInsertionEvents().iterator().hasNext());
    }
  }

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

  @Test
  public void testEncryptedAlignedQueryDoesNotWindowEncryptedPages() throws Exception {
    final TSFileConfig config = TSFileDescriptor.getInstance().getConfig();
    final int originalMaxNumberOfPointsInPage = config.getMaxNumberOfPointsInPage();
    final int originalPageSizeInByte = config.getPageSizeInByte();
    final String originalTimeEncoder = config.getTimeEncoder();
    final CompressionType originalCompressor = config.getCompressor();
    TestFileEncryptionParameterProvider.enable();
    try {
      config.setMaxNumberOfPointsInPage(16_384);
      config.setPageSizeInByte(256 * 1024);
      config.setTimeEncoder(TSEncoding.PLAIN.name());
      config.setCompressor(CompressionType.UNCOMPRESSED.name());

      final File file =
          Files.createTempDirectory("direct-encrypted-query").resolve("encrypted.tsfile").toFile();
      final List<IMeasurementSchema> schemas =
          Arrays.asList(
              new MeasurementSchema(
                  "s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED),
              new MeasurementSchema(
                  "s1", TSDataType.DOUBLE, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED));
      final int rows = 16_384 * 3;
      try (final EncryptParameter parameter = TestFileEncryptionParameterProvider.newParameter();
          final TsFileWriter writer = new TsFileWriter(file, parameter)) {
        writer.registerAlignedTimeseries(new PartialPath("root.sg.d0"), schemas);
        final Tablet tablet = new Tablet("root.sg.d0", schemas, rows);
        for (int row = 0; row < rows; ++row) {
          tablet.addTimestamp(row, row);
          tablet.addValue(row, 0, (long) row);
          tablet.addValue(row, 1, (double) row);
        }
        writer.writeAligned(tablet);
      }

      int rowCount = 0;
      try (final TsFileInsertionEventQueryParser parser =
          new TsFileInsertionEventQueryParser(
              file,
              new PrefixTreePattern("root"),
              16_384,
              rows - 1,
              Collections.singletonMap(DEVICE, Collections.singletonList("s0")),
              false)) {
        for (final TabletInsertionEvent event : parser.toTabletInsertionEvents()) {
          final Tablet tablet = ((PipeRawTabletInsertionEvent) event).convertToTablet();
          for (int row = 0; row < tablet.getRowSize(); ++row) {
            final long time = tablet.getTimestamp(row);
            Assert.assertEquals(time, ((long[]) tablet.getValues()[0])[row]);
            ++rowCount;
          }
        }
      }
      Assert.assertEquals(rows - 16_384, rowCount);
    } finally {
      config.setMaxNumberOfPointsInPage(originalMaxNumberOfPointsInPage);
      config.setPageSizeInByte(originalPageSizeInByte);
      config.setTimeEncoder(originalTimeEncoder);
      config.setCompressor(originalCompressor.name());
      TestFileEncryptionParameterProvider.disable();
    }
  }

  @Test
  public void testQueryParserRetriesGlobalOffsetsWithoutRepeatingDevice() throws Exception {
    final File file =
        Files.createTempDirectory("query-offset-retry").resolve("data.tsfile").toFile();
    writeAlignedFile(file);
    try (final TsFileInsertionEventQueryParser parser =
        new TsFileInsertionEventQueryParser(
            file, new PrefixTreePattern("root"), Long.MIN_VALUE, Long.MAX_VALUE, null, false)) {
      final Field field =
          TsFileInsertionEventQueryParser.class.getDeclaredField("allocatedMemoryBlock");
      field.setAccessible(true);
      final TsFileInsertionEventParserMemoryBlock old =
          (TsFileInsertionEventParserMemoryBlock) field.get(parser);
      final AtomicBoolean failed = new AtomicBoolean();
      final TsFileInsertionEventParserMemoryBlock replacement =
          new TsFileInsertionEventParserMemoryBlock() {
            private long usage;

            @Override
            public long getMemoryUsageInBytes() {
              return usage;
            }

            @Override
            public void forceResize(final long newSizeInBytes) {
              if (failed.compareAndSet(false, true)) {
                throw new LoadRuntimeOutOfMemoryException("expected global offset oom");
              }
              usage = newSizeInBytes;
            }

            @Override
            public void close() {
              usage = 0;
            }
          };
      old.close();
      field.set(parser, replacement);

      final Iterator<TabletInsertionEvent> iterator = parser.toTabletInsertionEvents().iterator();
      Assert.assertThrows(LoadRuntimeOutOfMemoryException.class, iterator::hasNext);
      int rows = 0;
      while (iterator.hasNext()) {
        final Tablet tablet = ((PipeRawTabletInsertionEvent) iterator.next()).convertToTablet();
        rows += tablet.getRowSize();
      }
      Assert.assertEquals(ROW_COUNT, rows);
    }
  }

  @Test
  public void testQueryParserRecordsParseStructure() throws Exception {
    final File file = Files.createTempDirectory("query-structure").resolve("data.tsfile").toFile();
    writeAlignedFile(file);
    final TsFileInsertionEventQueryParser parser =
        new TsFileInsertionEventQueryParser(
            "structure_pipe",
            1L,
            file,
            new PrefixTreePattern("root"),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            false);
    try (parser) {
      for (final TabletInsertionEvent ignored : parser.toTabletInsertionEvents()) {
        Assert.assertNotNull(ignored);
      }
    }
    Assert.assertEquals(1L, longField(parser, "parseChunkCount"));
    Assert.assertEquals(1L, longField(parser, "parseSubsetCount"));
    Assert.assertTrue(longField(parser, "parsePageCount") > 0L);
    Assert.assertEquals(3L, longField(parser, "parseMaxSubsetColumns"));
    Assert.assertTrue(longField(parser, "parseMaxSubsetTablets") > 0L);
  }

  @Test
  public void testQueryParserRecordsParseFailure() throws Exception {
    final File missing =
        new File(Files.createTempDirectory("query-failure").toFile(), "missing.tsfile");
    QUERY_FAILURES.set(0);
    Assert.assertThrows(IOException.class, () -> new RecordingQueryParser(missing));
    Assert.assertEquals(1, QUERY_FAILURES.get());
  }

  private static final AtomicInteger QUERY_FAILURES = new AtomicInteger();

  private static final class RecordingQueryParser extends TsFileInsertionEventQueryParser {
    private RecordingQueryParser(final File file) throws IOException, IllegalPathException {
      super(
          "failure_pipe",
          1L,
          file,
          new PrefixTreePattern("root"),
          Long.MIN_VALUE,
          Long.MAX_VALUE,
          null,
          null,
          false);
    }

    @Override
    protected void recordParseFailure(final Throwable failure) {
      QUERY_FAILURES.incrementAndGet();
      super.recordParseFailure(failure);
    }
  }

  private static long longField(final Object object, final String name) throws Exception {
    final Field field = TsFileInsertionEventParser.class.getDeclaredField(name);
    field.setAccessible(true);
    return ((Number) field.get(object)).longValue();
  }

  private static List<TabularRow> read(final File file, final boolean direct) throws Exception {
    final List<TabularRow> rows = new ArrayList<>();
    if (direct) {
      try (final TsFileInsertionEventParser parser = newSelectiveQuery(file, true)) {
        collectRows(parser, rows);
      }
      return rows;
    }
    final Map<IDeviceID, Set<String>> allowed = new LinkedHashMap<>();
    allowed.put(DEVICE, new HashSet<>(Arrays.asList("s0", "s2")));
    try (final TsFileInsertionEventParser parser =
        new TsFileInsertionEventScanParser(
            null,
            0,
            file,
            new PrefixTreePattern("root"),
            20,
            99,
            -1L,
            Long.MAX_VALUE,
            null,
            null,
            false,
            null,
            false,
            TsFileInsertionEventParserMemoryManager.pipe(),
            allowed)) {
      collectRows(parser, rows);
    }
    return rows;
  }

  private static TsFileInsertionEventParser newSelectiveQuery(
      final File file, final boolean isWithMod) throws Exception {
    final Map<IDeviceID, Boolean> aligned = new LinkedHashMap<>();
    aligned.put(DEVICE, true);
    final Map<IDeviceID, List<String>> measurements = new LinkedHashMap<>();
    measurements.put(DEVICE, Arrays.asList("s0", "s2"));
    return new TsFileInsertionEventQueryParser(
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
        isWithMod);
  }

  private static void collectRows(
      final TsFileInsertionEventParser parser, final List<TabularRow> rows) {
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

  @Test
  public void testSelectiveQueryWithoutModsUsesDirectReader() throws Exception {
    final File file =
        new File(Files.createTempDirectory("selective-query").toFile(), "aligned.tsfile");
    writeAlignedFile(file);
    final List<TabularRow> rows = new ArrayList<>();
    // isWithMod=false; a measurement subset plus a time range must use the metadata-driven reader.
    try (final TsFileInsertionEventParser parser = newSelectiveQuery(file, false)) {
      collectRows(parser, rows);
    }
    assertRowsEqual(read(file, true), rows);
    Assert.assertEquals(80, rows.size());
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

  @Test
  public void testProjectedColumnOutsideWindowSkipsTimeAndValueHeaders() throws Exception {
    final File file = Files.createTempDirectory("projected-window").resolve("data.tsfile").toFile();
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerAlignedTimeseries(new PartialPath("root.sg.d0"), SCHEMAS);
      final Tablet tablet = new Tablet("root.sg.d0", SCHEMAS, 3);
      tablet.initBitMaps();
      for (int row = 0; row < 3; row++) {
        tablet.addTimestamp(row, row);
        tablet.addValue(row, 0, (long) row);
        tablet.addValue(row, 1, row * 0.5D);
        tablet.addValue(row, 2, "v");
        if (row != 0) {
          tablet.getBitMaps()[2].mark(row);
        }
      }
      writer.writeAligned(tablet);
    }
    try (final TsFileSequenceReader reader = spy(new TsFileSequenceReader(file.getPath()));
        final DirectAlignedQueryTabletIterator iterator =
            new DirectAlignedQueryTabletIterator(
                reader,
                Collections.singletonMap("root.sg.d0.s2", TSDataType.STRING),
                DEVICE,
                Collections.singletonList("s2"),
                1,
                2,
                mock(TsFileInsertionEventParserMemoryBlock.class),
                mock(TsFileInsertionEventParserMemoryBlock.class),
                mock(TsFileInsertionEventParserMemoryBlock.class),
                mock(TsFileInsertionEventParserMemoryBlock.class),
                null,
                new TabletStringInternPool())) {
      Assert.assertFalse(iterator.hasNext());
      verify(reader, never()).readChunkHeader(anyLong());
      verify(reader, never()).readChunk(anyLong(), anyInt());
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
  public void testOnlyProjectedChunksOverlappingClosedWindowAreRead() throws Exception {
    for (final boolean aligned : new boolean[] {true, false}) {
      final File file =
          Files.createTempDirectory("query-statistics").resolve("data.tsfile").toFile();
      try (final TsFileWriter writer = new TsFileWriter(file)) {
        if (aligned) {
          writer.registerAlignedTimeseries(new PartialPath("root.sg.d0"), SCHEMAS);
        } else {
          writer.registerTimeseries(new PartialPath("root.sg.d0"), SCHEMAS);
        }
        for (int group = 0; group < 3; ++group) {
          final Tablet input = new Tablet("root.sg.d0", SCHEMAS, 2);
          for (int row = 0; row < 2; ++row) {
            final long time = group * 10L + row;
            input.addTimestamp(row, time);
            input.addValue(row, 0, time);
            input.addValue(row, 1, time * 0.5D);
            input.addValue(row, 2, "v");
          }
          if (aligned) {
            writer.writeAligned(input);
          } else {
            writer.writeTree(input);
          }
          writer.flush();
        }
      }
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
                    11,
                    11,
                    trackingBlock(),
                    trackingBlock(),
                    trackingBlock(),
                    trackingBlock(),
                    null,
                    new TabletStringInternPool())
                : new DirectNonalignedQueryTabletIterator(
                    reader,
                    types,
                    DEVICE,
                    fields,
                    11,
                    11,
                    trackingBlock(),
                    trackingBlock(),
                    trackingBlock(),
                    trackingBlock(),
                    null,
                    new TabletStringInternPool());
        try (final AutoCloseable resource = (AutoCloseable) iterator) {
          final Tablet result = iterator.next();
          Assert.assertEquals(1, result.getRowSize());
          Assert.assertEquals(11, result.getTimestamp(0));
          Assert.assertEquals(11L, result.getValue(0, 0));
          Assert.assertFalse(iterator.hasNext());
          verify(reader, never()).readChunkMetadataInDevice(DEVICE);
          verify(reader, never()).getAlignedChunkMetadata(DEVICE, false);
          verify(reader, times(aligned ? 2 : 1)).readChunkHeader(anyLong());
          verify(reader, times(aligned ? 2 : 1)).readChunk(anyLong(), anyInt());
        }
      }
    }
  }

  @Test
  public void testAlignedQueryWaitsInsteadOfEmittingOneColumnOnMemoryPressure() throws Exception {
    final File file = new File(Files.createTempDirectory("query-retry").toFile(), "data.tsfile");
    writeAlignedFile(file);
    final AtomicInteger resizes = new AtomicInteger();
    final TsFileInsertionEventParserMemoryBlock chunk =
        new TsFileInsertionEventParserMemoryBlock() {
          private long usage;

          @Override
          public long getMemoryUsageInBytes() {
            return usage;
          }

          @Override
          public void forceResize(final long newSizeInBytes) {
            if (resizes.incrementAndGet() == 2) {
              throw new LoadRuntimeOutOfMemoryException("expected chunk oom");
            }
            usage = newSizeInBytes;
          }

          @Override
          public void close() {
            usage = 0;
          }
        };
    try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath());
        final DirectAlignedQueryTabletIterator iterator =
            new DirectAlignedQueryTabletIterator(
                reader,
                Map.of(
                    DEVICE + ".s0",
                    TSDataType.INT64,
                    DEVICE + ".s1",
                    TSDataType.DOUBLE,
                    DEVICE + ".s2",
                    TSDataType.STRING),
                DEVICE,
                Arrays.asList("s0", "s1", "s2"),
                Long.MIN_VALUE,
                Long.MAX_VALUE,
                trackingBlock(),
                chunk,
                trackingBlock(),
                trackingBlock(),
                null,
                new TabletStringInternPool())) {
      assertMemoryPressure(iterator);
      long rows = 0;
      boolean sawMultiColumnTablet = false;
      while (iterator.hasNext()) {
        final Tablet tablet = iterator.next();
        sawMultiColumnTablet |= tablet.getSchemas().size() > 1;
        rows += tablet.getRowSize();
      }
      Assert.assertTrue(sawMultiColumnTablet);
      Assert.assertEquals(ROW_COUNT, rows);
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

          // A single selected series must resume at the same row after both reservation failures.
          long expected = 10;
          Tablet batch = result;
          while (true) {
            for (int row = 0; row < batch.getRowSize(); ++row) {
              Assert.assertEquals(expected, batch.getTimestamp(row));
              Assert.assertEquals(expected, batch.getValue(row, 0));
              ++expected;
            }
            if (!iterator.hasNext()) {
              break;
            }
            batch = iterator.next();
          }
          Assert.assertEquals(51, expected);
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

  @Test
  public void testClippedPageWindowAndWholeChunkFallback() throws Exception {
    final TSFileConfig config = TSFileDescriptor.getInstance().getConfig();
    final int previous = config.getMaxNumberOfPointsInPage();
    try {
      config.setMaxNumberOfPointsInPage(1024);
      for (int width : new int[] {256, 5000}) {
        final File file = Files.createTempDirectory("page-window").resolve("data.tsfile").toFile();
        final List<IMeasurementSchema> fields =
            List.of(
                new MeasurementSchema(
                    "s0", TSDataType.TEXT, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED));
        try (final TsFileWriter writer = new TsFileWriter(file)) {
          writer.registerTimeseries(new PartialPath("root.sg.d0"), fields);
          final Tablet input = new Tablet("root.sg.d0", fields, 3072);
          final String text = "x".repeat(width);
          for (int row = 0; row < 3072; ++row) {
            input.addTimestamp(row, row);
            input.addValue(row, 0, text);
          }
          writer.writeTree(input);
        }
        try (final TsFileSequenceReader reader = spy(new TsFileSequenceReader(file.getPath()))) {
          final var meta =
              reader.readTimeseriesMetadataForMeasurements(DEVICE, List.of("s0"), true).get("s0");
          final DirectQueryChunk chunk =
              new DirectQueryChunk(reader, (ChunkMetadata) meta.getChunkMetadataList().get(0));
          Assert.assertSame(
              DirectQueryChunk.InvolvedPages.FULL,
              chunk.window(reader, Long.MIN_VALUE, Long.MAX_VALUE, null));
          final var window = chunk.window(reader, 1200, 1200, null);
          if (width == 256) {
            Assert.assertTrue(
                window.byteLength() > 0 && window.byteLength() < chunk.header().getDataSize());
          } else {
            Assert.assertSame(DirectQueryChunk.InvolvedPages.FULL, window);
          }
        }
      }
    } finally {
      config.setMaxNumberOfPointsInPage(previous);
    }
  }

  @Test
  public void testClippedPageWindowDecodesExactlySelectedRows() throws Exception {
    final File file =
        Files.createTempDirectory("query-page-window-decode").resolve("data.tsfile").toFile();
    final TSFileConfig config = TSFileDescriptor.getInstance().getConfig();
    final int previousPoints = config.getMaxNumberOfPointsInPage();
    final int previousPageSize = config.getPageSizeInByte();
    final String previousEncoder = config.getTimeEncoder();
    final CompressionType previousCompressor = config.getCompressor();
    try {
      config.setMaxNumberOfPointsInPage(32_768);
      config.setPageSizeInByte(1024 * 1024);
      config.setTimeEncoder(TSEncoding.PLAIN.name());
      config.setCompressor(CompressionType.UNCOMPRESSED.name());
      try (final TsFileWriter writer = new TsFileWriter(file)) {
        final List<IMeasurementSchema> fields =
            List.of(
                new MeasurementSchema(
                    "s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED));
        writer.registerAlignedTimeseries(new PartialPath("root.sg.d0"), fields);
        final Tablet input = new Tablet("root.sg.d0", fields, 90_000);
        for (int row = 0; row < 90_000; ++row) {
          input.addTimestamp(row, row);
          input.addValue(row, 0, (long) row);
        }
        writer.writeAligned(input);
      }
    } finally {
      config.setMaxNumberOfPointsInPage(previousPoints);
      config.setPageSizeInByte(previousPageSize);
      config.setTimeEncoder(previousEncoder);
      config.setCompressor(previousCompressor.name());
    }

    try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      final var metadata =
          reader.readTimeseriesMetadataForMeasurements(DEVICE, List.of("s0"), true).get("s0");
      final DirectQueryChunk chunk =
          new DirectQueryChunk(reader, (ChunkMetadata) metadata.getChunkMetadataList().get(0));
      final DirectQueryChunk.InvolvedPages window = chunk.window(reader, 40_000, 50_000, null);
      Assert.assertNotSame(DirectQueryChunk.InvolvedPages.FULL, window);
      Assert.assertEquals(1, window.firstPage());
      Assert.assertEquals(1, window.lastPage());
      Assert.assertTrue(window.byteLength() < chunk.header().getDataSize());
    }

    try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath());
        final DirectAlignedQueryTabletIterator iterator =
            new DirectAlignedQueryTabletIterator(
                reader,
                Map.of("root.sg.d0.s0", TSDataType.INT64),
                DEVICE,
                List.of("s0"),
                40_000,
                50_000,
                trackingBlock(),
                trackingBlock(),
                trackingBlock(),
                trackingBlock(),
                null,
                new TabletStringInternPool())) {
      long expected = 40_000;
      while (iterator.hasNext()) {
        final Tablet tablet = iterator.next();
        for (int row = 0; row < tablet.getRowSize(); ++row) {
          Assert.assertEquals(expected, tablet.getTimestamp(row));
          Assert.assertEquals(expected, ((Number) tablet.getValue(row, 0)).longValue());
          ++expected;
        }
      }
      Assert.assertEquals(50_001, expected);
    }
  }

  @Test
  public void testTinyBudgetResumesAlignedColumnSubsets() throws Exception {
    final File file = Files.createTempDirectory("query-subsets").resolve("data.tsfile").toFile();
    writeAlignedFile(file);
    final var config = CommonDescriptor.getInstance().getConfig();
    final long previous = config.getPipeMaxReaderChunkSize();
    try {
      config.setPipeMaxReaderChunkSize(1);
      try (final TsFileSequenceReader reader = spy(new TsFileSequenceReader(file.getPath()));
          final DirectAlignedQueryTabletIterator iterator =
              new DirectAlignedQueryTabletIterator(
                  reader,
                  Map.of(
                      DEVICE + ".s0",
                      TSDataType.INT64,
                      DEVICE + ".s1",
                      TSDataType.DOUBLE,
                      DEVICE + ".s00",
                      TSDataType.INT64),
                  DEVICE,
                  List.of("s1", "s00", "s0"),
                  10,
                  50,
                  trackingBlock(),
                  trackingBlock(true),
                  trackingBlock(true),
                  trackingBlock(),
                  null,
                  new TabletStringInternPool())) {
        assertMemoryPressure(iterator);
        assertMemoryPressure(iterator);
        final long[] next = {10, 10};
        while (iterator.hasNext()) {
          final Tablet tablet = iterator.next();
          Assert.assertEquals(1, tablet.getSchemas().size());
          final int field = tablet.getSchemas().get(0).getMeasurementName().equals("s0") ? 0 : 1;
          for (int row = 0; row < tablet.getRowSize(); ++row) {
            final long time = next[field]++;
            Assert.assertEquals(time, tablet.getTimestamp(row));
            Assert.assertEquals(
                field == 0 ? time : time * 0.5D,
                ((Number) tablet.getValue(row, 0)).doubleValue(),
                0D);
          }
        }
        Assert.assertArrayEquals(new long[] {51, 51}, next);
        verify(reader, times(3)).readChunk(anyLong(), anyInt());
      }
    } finally {
      config.setPipeMaxReaderChunkSize(previous);
    }
  }

  @Test
  public void testWideReverseProjectionUsesPhysicalOrderAcrossPageLimitedSubsets()
      throws Exception {
    final int columns = 64;
    final int rows = 128;
    final File file = Files.createTempDirectory("query-wide").resolve("data.tsfile").toFile();
    final List<IMeasurementSchema> fields = new ArrayList<>();
    final List<String> projection = new ArrayList<>();
    final Map<String, TSDataType> types = new LinkedHashMap<>();
    for (int field = columns - 1; field >= 0; --field) {
      final String name = "s" + (100 + field);
      fields.add(
          new MeasurementSchema(name, TSDataType.INT64, TSEncoding.PLAIN, CompressionType.LZ4));
      projection.add(name);
      types.put(DEVICE + "." + name, TSDataType.INT64);
    }
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      writer.registerAlignedTimeseries(new PartialPath(DEVICE.toString()), fields);
      final Tablet input = new Tablet(DEVICE.toString(), fields, rows);
      for (int row = 0; row < rows; ++row) {
        input.addTimestamp(row, row);
        for (int col = 0; col < columns; ++col) {
          input.addValue(row, col, (columns - 1L - col) * rows + row % 4);
        }
      }
      writer.writeAligned(input);
    }
    final var config = CommonDescriptor.getInstance().getConfig();
    final long previous = config.getPipeMaxReaderChunkSize();
    final int budget = 4096;
    final var chunk = trackingBlock(true);
    final var page = trackingBlock(true);
    final var tabletBlock = trackingBlock(true);
    final int[] nextRow = new int[columns];
    try {
      config.setPipeMaxReaderChunkSize(budget);
      try (final TsFileSequenceReader reader = spy(new TsFileSequenceReader(file.getPath()));
          final DirectAlignedQueryTabletIterator iterator =
              new DirectAlignedQueryTabletIterator(
                  reader,
                  types,
                  DEVICE,
                  projection,
                  Long.MIN_VALUE,
                  Long.MAX_VALUE,
                  trackingBlock(),
                  chunk,
                  page,
                  tabletBlock,
                  null,
                  new TabletStringInternPool())) {
        assertMemoryPressure(iterator);
        assertMemoryPressure(iterator);
        Assert.assertThrows(LoadRuntimeOutOfMemoryException.class, iterator::next);
        int batches = 0;
        while (iterator.hasNext()) {
          final Tablet result = iterator.next();
          ++batches;
          Assert.assertTrue(chunk.getMemoryUsageInBytes() <= budget);
          Assert.assertTrue(result.getSchemas().size() < columns);
          int previousField = -1;
          for (int col = 0; col < result.getSchemas().size(); ++col) {
            final String name = result.getSchemas().get(col).getMeasurementName();
            final int field = Integer.parseInt(name.substring(1)) - 100;
            Assert.assertTrue(field > previousField);
            previousField = field;
            for (int row = 0; row < result.getRowSize(); ++row) {
              final int time = nextRow[field]++;
              Assert.assertEquals(time, result.getTimestamp(row));
              Assert.assertEquals((long) field * rows + time % 4, result.getValue(row, col));
            }
          }
        }
        Assert.assertTrue(batches > 1);
        for (final int next : nextRow) {
          Assert.assertEquals(rows, next);
        }
        // Values are read one by one under the reader budget, not preloaded as a whole group.
        // Only the final chunk has no next header offset and uses the header fallback.
        verify(reader, times(1)).readChunkHeader(anyLong());
        final ArgumentCaptor<Long> bodies = ArgumentCaptor.forClass(Long.class);
        verify(reader, times(columns + 1)).readChunk(bodies.capture(), anyInt());
        Assert.assertTrue(bodies.getAllValues().get(0) > 0L);
        // The final body continues from the buffered stream position set by its header read.
        Assert.assertEquals(-1L, bodies.getAllValues().get(columns).longValue());
      }
      Assert.assertEquals(0, chunk.getMemoryUsageInBytes());
      Assert.assertEquals(0, page.getMemoryUsageInBytes());
    } finally {
      config.setPipeMaxReaderChunkSize(previous);
    }
  }

  @Test
  public void testFinalChunkUsesSequentialReadWhenNextGroupOffsetIsKnown() throws Exception {
    final File file = Files.createTempDirectory("query-final-run").resolve("data.tsfile").toFile();
    try (final TsFileWriter writer = new TsFileWriter(file)) {
      for (final String device : Arrays.asList(DEVICE.toString(), "root.sg.d1")) {
        writer.registerAlignedTimeseries(new PartialPath(device), SCHEMAS);
        final Tablet tablet = new Tablet(device, SCHEMAS, 8);
        for (int row = 0; row < 8; ++row) {
          tablet.addTimestamp(row, row);
          tablet.addValue(row, 0, (long) row);
          tablet.addValue(row, 1, row * 0.5D);
          tablet.addValue(row, 2, "v" + (row % 4));
        }
        writer.writeAligned(tablet);
      }
    }

    final Map<String, TSDataType> types = new LinkedHashMap<>();
    for (final IMeasurementSchema schema : SCHEMAS) {
      types.put(DEVICE + "." + schema.getMeasurementName(), schema.getType());
    }
    try (final TsFileSequenceReader reader = spy(new TsFileSequenceReader(file.getPath()))) {
      final List<Long> deviceOffsets = new ArrayList<>();
      for (final var group : reader.getAlignedChunkMetadata(DEVICE, false)) {
        deviceOffsets.add(group.getTimeChunkMetadata().getOffsetOfChunkHeader());
        for (final var value : group.getValueChunkMetadataList()) {
          if (value != null) {
            deviceOffsets.add(value.getOffsetOfChunkHeader());
          }
        }
      }
      final long finalChunkOffset = Collections.max(deviceOffsets);
      final long nextGroupHeaderOffset =
          reader
              .getAlignedChunkMetadata(new StringArrayDeviceID("root.sg.d1"), false)
              .get(0)
              .getTimeChunkMetadata()
              .getOffsetOfChunkHeader();

      try (final DirectAlignedQueryTabletIterator iterator =
          new DirectAlignedQueryTabletIterator(
              reader,
              types,
              DEVICE,
              Arrays.asList("s0", "s1", "s2"),
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              trackingBlock(),
              trackingBlock(),
              trackingBlock(),
              trackingBlock(),
              null,
              new TabletStringInternPool())) {
        iterator.setGlobalChunkHeaderOffsets(new long[] {finalChunkOffset, nextGroupHeaderOffset});
        clearInvocations(reader);
        int rows = 0;
        while (iterator.hasNext()) {
          rows += iterator.next().getRowSize();
        }
        Assert.assertEquals(8, rows);
        verify(reader, never()).readChunkHeader(anyLong());
        verify(reader, times(4)).readChunk(anyLong(), anyInt());
      }
    }
  }

  @Test
  public void testTimePageGapSkipsAlignedBodies() throws Exception {
    final File file = Files.createTempDirectory("query-gap").resolve("data.tsfile").toFile();
    final TSFileConfig config = TSFileDescriptor.getInstance().getConfig();
    final int previous = config.getMaxNumberOfPointsInPage();
    final int previousSize = config.getPageSizeInByte();
    final String previousEncoder = config.getTimeEncoder();
    final CompressionType previousCompressor = config.getCompressor();
    try {
      config.setMaxNumberOfPointsInPage(20000);
      config.setPageSizeInByte(1024 * 1024);
      config.setTimeEncoder(TSEncoding.PLAIN.name());
      config.setCompressor(CompressionType.UNCOMPRESSED.name());
      try (final TsFileWriter writer = new TsFileWriter(file)) {
        writer.registerAlignedTimeseries(new PartialPath("root.sg.d0"), SCHEMAS);
        final Tablet input = new Tablet("root.sg.d0", SCHEMAS, 120000);
        for (int row = 0; row < 120000; ++row) {
          input.addTimestamp(row, row * 2L);
          input.addValue(row, 0, (long) row);
          input.addValue(row, 1, (double) row);
          input.addValue(row, 2, "v");
        }
        writer.writeAligned(input);
      }
    } finally {
      config.setMaxNumberOfPointsInPage(previous);
      config.setPageSizeInByte(previousSize);
      config.setTimeEncoder(previousEncoder);
      config.setCompressor(previousCompressor.name());
    }
    final TsFileInsertionEventParserMemoryBlock chunk = trackingBlock(true);
    try (final TsFileSequenceReader reader = spy(new TsFileSequenceReader(file.getPath()));
        final DirectAlignedQueryTabletIterator iterator =
            new DirectAlignedQueryTabletIterator(
                reader,
                Map.of(DEVICE + ".s2", TSDataType.STRING),
                DEVICE,
                List.of("s2"),
                39999L,
                39999L,
                trackingBlock(),
                chunk,
                trackingBlock(),
                trackingBlock(),
                null,
                new TabletStringInternPool())) {
      Assert.assertFalse(iterator.hasNext());
      verify(chunk, never()).forceResize(anyLong());
      verify(reader, times(2)).readChunkHeader(anyLong());
      // The only reads are the two bounded time-page header probes straddling the gap.
      final ArgumentCaptor<Integer> lengths = ArgumentCaptor.forClass(Integer.class);
      verify(reader, times(2)).readChunk(anyLong(), lengths.capture());
      Assert.assertEquals(List.of(128, 128), lengths.getAllValues());
    }
  }
}
