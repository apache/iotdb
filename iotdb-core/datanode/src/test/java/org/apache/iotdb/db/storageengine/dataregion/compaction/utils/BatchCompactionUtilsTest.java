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

package org.apache.iotdb.db.storageengine.dataregion.compaction.utils;

import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.db.exception.StorageEngineException;
import org.apache.iotdb.db.storageengine.dataregion.compaction.AbstractCompactionTest;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.exception.BatchCompactionCannotAlignedException;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.batch.utils.AlignedSeriesBatchCompactionUtils;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.batch.utils.CompactChunkPlan;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.batch.utils.CompactPagePlan;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.batch.utils.CompactionAlignedChunkWriter;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.batch.utils.CompactionAlignedPageLazyLoadPointReader;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.batch.utils.FirstBatchCompactionAlignedChunkWriter;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.batch.utils.FollowingBatchCompactionAlignedChunkWriter;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.PageException;
import org.apache.tsfile.exception.write.WriteProcessException;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.AlignedChunkMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.IntegerStatistics;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.file.metadata.statistics.TimeStatistics;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.reader.chunk.AlignedChunkReader;
import org.apache.tsfile.read.reader.page.AlignedPageReader;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

public class BatchCompactionUtilsTest extends AbstractCompactionTest {

  @Before
  public void setUp()
      throws IOException, WriteProcessException, MetadataException, InterruptedException {
    super.setUp();
  }

  @After
  public void tearDown() throws IOException, StorageEngineException {
    super.tearDown();
  }

  @Test
  public void testSelectBatchColumn() {
    List<IMeasurementSchema> measurementSchemas = new ArrayList<>();
    for (int i = 0; i < 1000; i++) {
      if (i % 2 == 0) {
        measurementSchemas.add(new MeasurementSchema("s" + i, TSDataType.TEXT));
      } else {
        measurementSchemas.add(new MeasurementSchema("s" + i, TSDataType.INT32));
      }
    }
    AlignedSeriesBatchCompactionUtils.BatchColumnSelection batchColumnSelection =
        new AlignedSeriesBatchCompactionUtils.BatchColumnSelection(measurementSchemas, 10);
    Assert.assertTrue(batchColumnSelection.hasNext());
    batchColumnSelection.next();
    Assert.assertEquals(10, batchColumnSelection.getCurrentSelectedColumnSchemaList().size());
  }

  @Test
  public void testBatchCompactionPointReader() throws IOException {
    TsFileResource seqResource1 =
        generateSingleAlignedSeriesFile(
            "d0",
            Arrays.asList("s0", "s1", "s2"),
            new TimeRange[] {new TimeRange(1000, 2000)},
            TSEncoding.PLAIN,
            CompressionType.LZ4,
            Arrays.asList(false, true, true),
            true);
    try (TsFileSequenceReader reader =
        new TsFileSequenceReader(seqResource1.getTsFile().getAbsolutePath())) {
      AbstractAlignedChunkMetadata alignedChunkMetadata =
          reader
              .getAlignedChunkMetadata(
                  IDeviceID.Factory.DEFAULT_FACTORY.create("root.testsg.d0"), true)
              .get(0);
      ChunkMetadata timeChunkMetadata = (ChunkMetadata) alignedChunkMetadata.getTimeChunkMetadata();
      List<IChunkMetadata> valueChunkMetadataList =
          alignedChunkMetadata.getValueChunkMetadataList();
      Chunk timeChunk = reader.readMemChunk(timeChunkMetadata);
      List<Chunk> valueChunks = new ArrayList<>();
      for (IChunkMetadata valueChunkMetadata : valueChunkMetadataList) {
        if (valueChunkMetadata == null) {
          valueChunks.add(null);
          continue;
        }
        valueChunks.add(reader.readMemChunk((ChunkMetadata) valueChunkMetadata));
      }

      AlignedChunkReader alignedChunkReader = new AlignedChunkReader(timeChunk, valueChunks);
      AlignedPageReader iPageReader =
          (AlignedPageReader) alignedChunkReader.loadPageReaderList().get(0);
      CompactionAlignedPageLazyLoadPointReader batchCompactionPointReader =
          new CompactionAlignedPageLazyLoadPointReader(
              iPageReader.getTimePageReader(),
              iPageReader.getValuePageReaderList().subList(1, 2),
              false);
      int readPointNum = 0;
      while (batchCompactionPointReader.hasNextTimeValuePair()) {
        TimeValuePair timeValuePair = batchCompactionPointReader.nextTimeValuePair();
        for (Object value : timeValuePair.getValues()) {
          Assert.assertNull(value);
        }
        readPointNum++;
      }

      Assert.assertEquals(readPointNum, 1001);
    }
  }

  @Test
  public void testFirstBatchChunkWriter() throws IOException, PageException {
    TsFileResource resource = createEmptyFileAndResource(true);
    CompactChunkPlan compactChunkPlan = null;
    try (TsFileIOWriter writer = new TsFileIOWriter(resource.getTsFile())) {
      IMeasurementSchema timeSchema = new MeasurementSchema("", TSDataType.TIMESTAMP);
      List<IMeasurementSchema> valueSchemas = new ArrayList<>();
      valueSchemas.add(new MeasurementSchema("s0", TSDataType.INT32));
      FirstBatchCompactionAlignedChunkWriter chunkWriter =
          new FirstBatchCompactionAlignedChunkWriter(timeSchema, valueSchemas);
      // write data point
      chunkWriter.write(1, new TsPrimitiveType[] {new TsPrimitiveType.TsInt(10)});

      // flush page
      TimeStatistics timeStatistics = new TimeStatistics();
      timeStatistics.update(10);
      timeStatistics.update(20);
      IntegerStatistics statistics = new IntegerStatistics();
      statistics.update(10, 10);
      statistics.update(20, 20);
      chunkWriter.sealCurrentPage();
      // repeat call seal current page
      chunkWriter.sealCurrentPage();
      chunkWriter.writePageHeaderAndDataIntoTimeBuff(
          ByteBuffer.allocate(1), new PageHeader(1, 1, timeStatistics));
      chunkWriter.writePageHeaderAndDataIntoValueBuff(
          ByteBuffer.allocate(1), new PageHeader(1, 1, statistics), 0);
      compactChunkPlan = chunkWriter.getCompactedChunkRecord();
      chunkWriter.writeToFileWriter(writer);
    }
    Assert.assertFalse(compactChunkPlan.isCompactedByDirectlyFlush());
    Assert.assertEquals(1, compactChunkPlan.getTimeRange().getMin());
    Assert.assertEquals(20, compactChunkPlan.getTimeRange().getMax());
    Assert.assertEquals(2, compactChunkPlan.getPageRecords().size());
  }

  // Rows written at planned page boundaries must advance the following batch through the plan.
  @Test
  public void testFollowedBatchChunkWriter() throws PageException {
    List<CompactPagePlan> pages = new ArrayList<>();
    pages.add(new CompactPagePlan(10, 20, true));
    pages.add(new CompactPagePlan(30, 50, false));
    pages.add(new CompactPagePlan(60, 70, true));
    CompactChunkPlan firstChunk = new CompactChunkPlan(pages);
    CompactChunkPlan secondChunk = new CompactChunkPlan(100, 200);

    List<IMeasurementSchema> valueSchemas = new ArrayList<>();
    valueSchemas.add(new MeasurementSchema("s0", TSDataType.INT32));
    FollowingBatchCompactionAlignedChunkWriter chunkWriter =
        new FollowingBatchCompactionAlignedChunkWriter(valueSchemas, firstChunk);
    Assert.assertTrue(chunkWriter.isEmpty());
    Assert.assertFalse(chunkWriter.checkIsChunkSizeOverThreshold(0, 0, false));
    chunkWriter.sealCurrentPage();
    Assert.assertTrue(chunkWriter.isEmpty());
    Assert.assertEquals(0, chunkWriter.getCurrentPage());

    // flush page
    TimeStatistics timeStatistics = new TimeStatistics();
    timeStatistics.update(10);
    timeStatistics.update(20);
    IntegerStatistics statistics = new IntegerStatistics();
    statistics.update(10, 10);
    statistics.update(20, 20);
    chunkWriter.writePageHeaderAndDataIntoTimeBuff(
        ByteBuffer.allocate(1), new PageHeader(1, 1, timeStatistics));
    chunkWriter.writePageHeaderAndDataIntoValueBuff(
        ByteBuffer.allocate(1), new PageHeader(1, 1, statistics), 0);
    Assert.assertFalse(chunkWriter.isEmpty());
    Assert.assertFalse(chunkWriter.checkIsChunkSizeOverThreshold(0, 0, false));
    Assert.assertEquals(1, chunkWriter.getCurrentPage());

    // write point
    for (int i = 30; i <= 50; i++) {
      chunkWriter.write(i, new TsPrimitiveType[] {new TsPrimitiveType.TsInt(i)});
    }
    Assert.assertEquals(2, chunkWriter.getCurrentPage());
    Assert.assertFalse(chunkWriter.checkIsChunkSizeOverThreshold(0, 0, false));

    // flush page
    timeStatistics = new TimeStatistics();
    timeStatistics.update(60);
    timeStatistics.update(70);
    statistics = new IntegerStatistics();
    statistics.update(60, 60);
    statistics.update(70, 70);
    chunkWriter.writePageHeaderAndDataIntoTimeBuff(
        ByteBuffer.allocate(1), new PageHeader(1, 1, timeStatistics));
    chunkWriter.writePageHeaderAndDataIntoValueBuff(
        ByteBuffer.allocate(1), new PageHeader(1, 1, statistics), 0);
    Assert.assertFalse(chunkWriter.isEmpty());
    Assert.assertTrue(chunkWriter.checkIsChunkSizeOverThreshold(0, 0, false));
    Assert.assertEquals(3, chunkWriter.getCurrentPage());

    // next chunk
    chunkWriter.setCompactChunkPlan(secondChunk);
    Assert.assertTrue(chunkWriter.isEmpty());
    Assert.assertTrue(chunkWriter.checkIsChunkSizeOverThreshold(0, 0, false));
    try {
      chunkWriter.writePageHeaderAndDataIntoTimeBuff(
          ByteBuffer.allocate(1), new PageHeader(1, 1, timeStatistics));
      chunkWriter.writePageHeaderAndDataIntoValueBuff(
          ByteBuffer.allocate(1), new PageHeader(1, 1, statistics), 0);
    } catch (Exception ignored) {
      return;
    }
    Assert.fail();
  }

  // A following batch must fail as soon as its rows no longer match the next planned page.
  @Test
  public void testFollowedBatchChunkWriter2() throws PageException {
    List<CompactPagePlan> pages = new ArrayList<>();
    pages.add(new CompactPagePlan(30, 50, false));
    pages.add(new CompactPagePlan(70, 70, false));
    CompactChunkPlan chunk = new CompactChunkPlan(pages);

    List<IMeasurementSchema> valueSchemas = new ArrayList<>();
    valueSchemas.add(new MeasurementSchema("s0", TSDataType.INT32));
    FollowingBatchCompactionAlignedChunkWriter chunkWriter =
        new FollowingBatchCompactionAlignedChunkWriter(valueSchemas, chunk);
    Assert.assertTrue(chunkWriter.isEmpty());
    Assert.assertFalse(chunkWriter.checkIsChunkSizeOverThreshold(0, 0, false));
    chunkWriter.sealCurrentPage();
    Assert.assertTrue(chunkWriter.isEmpty());
    Assert.assertEquals(0, chunkWriter.getCurrentPage());

    // write point
    for (int i = 30; i <= 50; i++) {
      if (i == 40) {
        Assert.assertFalse(chunkWriter.checkIsUnsealedPageOverThreshold(0, 0, false));
        Assert.assertFalse(chunkWriter.checkIsChunkSizeOverThreshold(0, 0, false));
      }
      chunkWriter.write(i, new TsPrimitiveType[] {new TsPrimitiveType.TsInt(i)});
    }
    Assert.assertEquals(1, chunkWriter.getCurrentPage());
    Assert.assertFalse(chunkWriter.checkIsUnsealedPageOverThreshold(0, 0, false));
    Assert.assertFalse(chunkWriter.checkIsChunkSizeOverThreshold(0, 0, false));

    Assert.assertThrows(
        BatchCompactionCannotAlignedException.class,
        () -> chunkWriter.write(60, new TsPrimitiveType[] {new TsPrimitiveType.TsInt(60)}));
  }

  // A following batch spans two planned deserialized pages between directly flushed pages.
  @Test
  public void testFollowingBatchWriterSplitsMixedPagePlans() throws PageException {
    List<CompactPagePlan> pages = new ArrayList<>();
    pages.add(new CompactPagePlan(10, 20, true));
    pages.add(new CompactPagePlan(30, 32, false));
    pages.add(new CompactPagePlan(33, 35, false));
    pages.add(new CompactPagePlan(36, 40, true));
    CompactChunkPlan chunkPlan = new CompactChunkPlan(pages);
    List<IMeasurementSchema> valueSchemas =
        Arrays.asList(new MeasurementSchema("s0", TSDataType.INT32));
    FollowingBatchCompactionAlignedChunkWriter chunkWriter =
        new FollowingBatchCompactionAlignedChunkWriter(valueSchemas, chunkPlan);

    chunkWriter.writePageHeaderAndDataIntoTimeBuff(
        ByteBuffer.allocate(1), new PageHeader(1, 1, timeStatistics(10, 20)));
    chunkWriter.writePageHeaderAndDataIntoValueBuff(
        ByteBuffer.allocate(1), new PageHeader(1, 1, integerStatistics(10, 20)), 0);
    Assert.assertEquals(1, chunkWriter.getCurrentPage());

    long[] timestamps = {30, 31, 32, 33, 34, 35};
    ColumnBuilder valueBuilder = Type.fromTsDataType(TSDataType.INT32).createColumnBuilder(6);
    for (long timestamp : timestamps) {
      valueBuilder.writeInt((int) timestamp);
    }
    chunkWriter.writeBatches(timestamps, new Column[] {valueBuilder.build()}, timestamps.length);
    Assert.assertEquals(3, chunkWriter.getCurrentPage());

    chunkWriter.writePageHeaderAndDataIntoTimeBuff(
        ByteBuffer.allocate(1), new PageHeader(1, 1, timeStatistics(36, 40)));
    chunkWriter.writePageHeaderAndDataIntoValueBuff(
        ByteBuffer.allocate(1), new PageHeader(1, 1, integerStatistics(36, 40)), 0);
    Assert.assertEquals(4, chunkWriter.getCurrentPage());
  }

  // A directly flushed time page still defines the row range for values in a following batch.
  @Test
  public void testFollowingBatchWriterAcceptsDirectlyFlushedTimePageRows() {
    CompactChunkPlan chunkPlan =
        new CompactChunkPlan(Arrays.asList(new CompactPagePlan(30, 32, true)));
    List<IMeasurementSchema> valueSchemas =
        Arrays.asList(new MeasurementSchema("s0", TSDataType.INT32));
    FollowingBatchCompactionAlignedChunkWriter chunkWriter =
        new FollowingBatchCompactionAlignedChunkWriter(valueSchemas, chunkPlan);

    long[] timestamps = {30, 31, 32};
    ColumnBuilder valueBuilder = Type.fromTsDataType(TSDataType.INT32).createColumnBuilder(3);
    valueBuilder.writeInt(30);
    valueBuilder.appendNull();
    valueBuilder.writeInt(32);
    chunkWriter.writeBatches(timestamps, new Column[] {valueBuilder.build()}, timestamps.length);

    Assert.assertEquals(1, chunkWriter.getCurrentPage());
    Assert.assertEquals(1, chunkWriter.getValueChunkWriterByIndex(0).getNumOfPages());
  }

  // Rows beyond the final plan must fail with the alignment exception instead of indexing past it.
  @Test
  public void testFollowingBatchWriterRejectsRowsBeyondPagePlan() {
    CompactChunkPlan chunkPlan =
        new CompactChunkPlan(Arrays.asList(new CompactPagePlan(30, 31, false)));
    List<IMeasurementSchema> valueSchemas =
        Arrays.asList(new MeasurementSchema("s0", TSDataType.INT32));
    FollowingBatchCompactionAlignedChunkWriter chunkWriter =
        new FollowingBatchCompactionAlignedChunkWriter(valueSchemas, chunkPlan);
    chunkWriter.write(30, new TsPrimitiveType[] {new TsPrimitiveType.TsInt(30)});
    chunkWriter.write(31, new TsPrimitiveType[] {new TsPrimitiveType.TsInt(31)});
    Assert.assertThrows(
        BatchCompactionCannotAlignedException.class,
        () -> chunkWriter.write(32, new TsPrimitiveType[] {new TsPrimitiveType.TsInt(32)}));
  }

  // A reused timestamp buffer can contain a stale value beyond the valid prefix.
  @Test
  public void testFollowingBatchWriterIgnoresUnusedTimestamps() {
    CompactChunkPlan chunkPlan =
        new CompactChunkPlan(Arrays.asList(new CompactPagePlan(30, 31, false)));
    FollowingBatchCompactionAlignedChunkWriter chunkWriter =
        new FollowingBatchCompactionAlignedChunkWriter(
            Arrays.asList(new MeasurementSchema("s0", TSDataType.INT32)), chunkPlan);
    long[] timestamps = {30, 32};
    ColumnBuilder valueBuilder = Type.fromTsDataType(TSDataType.INT32).createColumnBuilder(1);
    valueBuilder.writeInt(30);
    chunkWriter.writeBatches(timestamps, new Column[] {valueBuilder.build()}, 1);
    Assert.assertEquals(0, chunkWriter.getCurrentPage());
    Assert.assertEquals(1, chunkWriter.getValueChunkWriterByIndex(0).getPageWriter().getSize());

    timestamps[0] = 31;
    valueBuilder = Type.fromTsDataType(TSDataType.INT32).createColumnBuilder(1);
    valueBuilder.writeInt(31);
    chunkWriter.writeBatches(timestamps, new Column[] {valueBuilder.build()}, 1);
    Assert.assertEquals(1, chunkWriter.getCurrentPage());
    Assert.assertEquals(1, chunkWriter.getValueChunkWriterByIndex(0).getNumOfPages());
  }

  // Skipping a planned page end must fail rather than assigning later rows to the wrong page.
  @Test
  public void testFollowingBatchWriterRejectsSkippedPageEnd() {
    CompactChunkPlan chunkPlan =
        new CompactChunkPlan(
            Arrays.asList(new CompactPagePlan(30, 31, false), new CompactPagePlan(32, 33, false)));
    List<IMeasurementSchema> valueSchemas =
        Arrays.asList(new MeasurementSchema("s0", TSDataType.INT32));
    FollowingBatchCompactionAlignedChunkWriter chunkWriter =
        new FollowingBatchCompactionAlignedChunkWriter(valueSchemas, chunkPlan);
    long[] timestamps = {30, 32, 33};
    ColumnBuilder valueBuilder = Type.fromTsDataType(TSDataType.INT32).createColumnBuilder(3);
    for (long timestamp : timestamps) {
      valueBuilder.writeInt((int) timestamp);
    }
    Assert.assertThrows(
        BatchCompactionCannotAlignedException.class,
        () -> chunkWriter.writeBatches(timestamps, new Column[] {valueBuilder.build()}, 3));
    Assert.assertTrue(chunkWriter.isEmpty());
    Assert.assertEquals(0, chunkWriter.getCurrentPage());
  }

  // The first timestamp of the next 64-row batch must not jump over the planned endpoint.
  @Test
  public void testFollowingBatchRejectsSkippedEndBetweenBatches() {
    CompactChunkPlan plan = new CompactChunkPlan(List.of(new CompactPagePlan(0, 64, false)));
    FollowingBatchCompactionAlignedChunkWriter writer =
        new FollowingBatchCompactionAlignedChunkWriter(
            List.of(new MeasurementSchema("s0", TSDataType.INT64)), plan);
    long[] timestamps = new long[65];
    Arrays.setAll(timestamps, i -> i);
    timestamps[64] = 65;
    Assert.assertThrows(
        BatchCompactionCannotAlignedException.class,
        () -> writer.writeBatches(timestamps, new Column[] {null}, timestamps.length));
    Assert.assertTrue(writer.isEmpty());
    Assert.assertEquals(0, writer.getValueChunkWriterByIndex(0).getPageWriter().getSize());
  }

  // A batch beginning after its planned start must fail before changing the writer state.
  @Test
  public void testFollowingBatchWriterRejectsMismatchedPageStart() {
    CompactChunkPlan chunkPlan =
        new CompactChunkPlan(Arrays.asList(new CompactPagePlan(30, 32, false)));
    List<IMeasurementSchema> valueSchemas =
        Arrays.asList(new MeasurementSchema("s0", TSDataType.INT32));
    FollowingBatchCompactionAlignedChunkWriter chunkWriter =
        new FollowingBatchCompactionAlignedChunkWriter(valueSchemas, chunkPlan);
    long[] timestamps = {31, 32};
    ColumnBuilder valueBuilder = Type.fromTsDataType(TSDataType.INT32).createColumnBuilder(2);
    valueBuilder.writeInt(31);
    valueBuilder.writeInt(32);
    Assert.assertThrows(
        BatchCompactionCannotAlignedException.class,
        () -> chunkWriter.writeBatches(timestamps, new Column[] {valueBuilder.build()}, 2));
    Assert.assertTrue(chunkWriter.isEmpty());
    Assert.assertEquals(0, chunkWriter.getCurrentPage());
  }

  // Dense and nullable slices share backing arrays with their parents. Only logical positions
  // from each slice may contribute values and nulls, including after a batch boundary.
  @Test
  public void testCompactionWriterRespectsColumnRegions() {
    FirstBatchCompactionAlignedChunkWriter writer =
        new FirstBatchCompactionAlignedChunkWriter(
            List.of(
                new MeasurementSchema("s0", TSDataType.INT64),
                new MeasurementSchema("s1", TSDataType.INT64)));
    Type type = Type.fromTsDataType(TSDataType.INT64);
    ColumnBuilder dense = type.createColumnBuilder(67);
    ColumnBuilder nullable = type.createColumnBuilder(67);
    for (int i = 0; i < 67; i++) {
      dense.writeLong(i);
      if (i == 0 || i == 65) {
        nullable.appendNull();
      } else {
        nullable.writeLong(i);
      }
    }
    long[] timestamps = new long[66];
    Arrays.setAll(timestamps, i -> 100 + i);
    writer.writeBatches(
        timestamps,
        new Column[] {dense.build().getRegion(1, 66), nullable.build().getRegion(1, 66)},
        timestamps.length);
    Statistics<?> denseStats = writer.getValueChunkWriterByIndex(0).getPageWriter().getStatistics();
    Assert.assertEquals(66, denseStats.getCount());
    Assert.assertEquals(Long.valueOf(1), denseStats.getFirstValue());
    Assert.assertEquals(Long.valueOf(66), denseStats.getLastValue());
    Statistics<?> nullableStats =
        writer.getValueChunkWriterByIndex(1).getPageWriter().getStatistics();
    Assert.assertEquals(65, nullableStats.getCount());
    Assert.assertEquals(100, nullableStats.getStartTime());
    Assert.assertEquals(165, nullableStats.getEndTime());
    Assert.assertEquals(Long.valueOf(66), nullableStats.getLastValue());
  }

  // Missing, all-null and constant columns must stay aligned with dense and sparse values across
  // multiple batches, including a short final batch.
  @Test
  public void testCompactionWriterBatchesWithMissingAndRepeatedValues() {
    int pointCount = 131;
    List<IMeasurementSchema> schemas = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      schemas.add(new MeasurementSchema("s" + i, TSDataType.INT64));
    }
    FirstBatchCompactionAlignedChunkWriter chunkWriter =
        new FirstBatchCompactionAlignedChunkWriter(schemas);
    long[] timestamps = new long[pointCount];
    Type type = Type.fromTsDataType(TSDataType.INT64);
    ColumnBuilder dense = type.createColumnBuilder(pointCount);
    ColumnBuilder allNull = type.createColumnBuilder(pointCount);
    ColumnBuilder sparse = type.createColumnBuilder(pointCount);
    for (int i = 0; i < pointCount; i++) {
      timestamps[i] = i;
      dense.writeLong(i);
      allNull.appendNull();
      if (i % 2 == 0) {
        sparse.appendNull();
      } else {
        sparse.writeLong(i);
      }
    }
    Column denseColumn = dense.build();
    Column constant = new RunLengthEncodedColumn(denseColumn.getRegion(7, 1), pointCount);
    chunkWriter.writeBatches(
        timestamps,
        new Column[] {denseColumn, null, allNull.build(), sparse.build(), constant},
        pointCount);

    Assert.assertEquals(
        pointCount, chunkWriter.getTimeChunkWriter().getPageWriter().getPointNumber());
    for (int i = 0; i < schemas.size(); i++) {
      Assert.assertEquals(
          pointCount, chunkWriter.getValueChunkWriterByIndex(i).getPageWriter().getSize());
    }
    Assert.assertEquals(
        pointCount, chunkWriter.getValueChunkWriterByIndex(0).getPageWriter().getPointNumber());
    Assert.assertEquals(
        0, chunkWriter.getValueChunkWriterByIndex(1).getPageWriter().getPointNumber());
    Assert.assertEquals(
        0, chunkWriter.getValueChunkWriterByIndex(2).getPageWriter().getPointNumber());
    Assert.assertEquals(
        pointCount / 2, chunkWriter.getValueChunkWriterByIndex(3).getPageWriter().getPointNumber());
    Assert.assertEquals(
        Long.valueOf(129),
        chunkWriter.getValueChunkWriterByIndex(3).getPageWriter().getStatistics().getLastValue());
    Assert.assertEquals(
        pointCount, chunkWriter.getValueChunkWriterByIndex(4).getPageWriter().getPointNumber());
    Assert.assertEquals(
        Long.valueOf(7),
        chunkWriter.getValueChunkWriterByIndex(4).getPageWriter().getStatistics().getLastValue());
  }

  // A batch can start on a partially filled page and leave the next page open for a scalar write.
  @Test
  public void testCompactionWriterPlansRemainingPageCapacity() {
    int originalMaxPointsInPage =
        TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();
    TSFileDescriptor.getInstance().getConfig().setMaxNumberOfPointsInPage(4);
    try {
      IMeasurementSchema timeSchema = new MeasurementSchema("", TSDataType.TIMESTAMP);
      List<IMeasurementSchema> valueSchemas =
          Arrays.asList(new MeasurementSchema("s0", TSDataType.INT32));
      CompactionAlignedChunkWriter chunkWriter =
          new CompactionAlignedChunkWriter(
              timeSchema, valueSchemas, EncryptUtils.getEncryptParameter());
      chunkWriter.write(0, new TsPrimitiveType[] {new TsPrimitiveType.TsInt(0)});

      long[] timestamps = {1, 2, 3, 4, 5, 6};
      ColumnBuilder valueBuilder = Type.fromTsDataType(TSDataType.INT32).createColumnBuilder(6);
      for (long timestamp : timestamps) {
        valueBuilder.writeInt((int) timestamp);
      }
      chunkWriter.writeBatches(timestamps, new Column[] {valueBuilder.build()}, timestamps.length);
      Assert.assertEquals(1, chunkWriter.getValueChunkWriterByIndex(0).getNumOfPages());
      Assert.assertEquals(3, chunkWriter.getValueChunkWriterByIndex(0).getPageWriter().getSize());
      Assert.assertEquals(
          1, chunkWriter.getTimeChunkWriter().getRemainingPointNumberForCurrentPage());
      chunkWriter.write(7L, 7, false);
      chunkWriter.write(7L);
      Assert.assertEquals(2, chunkWriter.getValueChunkWriterByIndex(0).getNumOfPages());
    } finally {
      TSFileDescriptor.getInstance()
          .getConfig()
          .setMaxNumberOfPointsInPage(originalMaxPointsInPage);
    }
  }

  // A byte threshold must seal pages even when the configured point limit is high.
  @Test
  public void testCompactionWriterChecksPageByteLimitInBatches() {
    int originalPageSize = TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    int originalMaxPointsInPage =
        TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();
    TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(64);
    TSFileDescriptor.getInstance().getConfig().setMaxNumberOfPointsInPage(10000);
    try {
      IMeasurementSchema timeSchema = new MeasurementSchema("", TSDataType.TIMESTAMP);
      List<IMeasurementSchema> valueSchemas =
          Arrays.asList(
              new MeasurementSchema(
                  "s0", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED));
      CompactionAlignedChunkWriter chunkWriter =
          new CompactionAlignedChunkWriter(
              timeSchema, valueSchemas, EncryptUtils.getEncryptParameter());

      int pointCount = 6000;
      long[] timestamps = new long[pointCount];
      ColumnBuilder valueBuilder =
          Type.fromTsDataType(TSDataType.INT64).createColumnBuilder(pointCount);
      for (int rowIndex = 0; rowIndex < pointCount; rowIndex++) {
        timestamps[rowIndex] = rowIndex;
        valueBuilder.writeLong(rowIndex);
      }
      chunkWriter.writeBatches(timestamps, new Column[] {valueBuilder.build()}, pointCount);

      Assert.assertTrue(chunkWriter.getValueChunkWriterByIndex(0).getNumOfPages() > 1);
      Assert.assertEquals(
          chunkWriter.getTimeChunkWriter().getPageWriter().getPointNumber(),
          chunkWriter.getValueChunkWriterByIndex(0).getPageWriter().getPointNumber());
    } finally {
      TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(originalPageSize);
      TSFileDescriptor.getInstance()
          .getConfig()
          .setMaxNumberOfPointsInPage(originalMaxPointsInPage);
    }
  }

  private TimeStatistics timeStatistics(long startTime, long endTime) {
    TimeStatistics statistics = new TimeStatistics();
    statistics.update(startTime);
    statistics.update(endTime);
    return statistics;
  }

  private IntegerStatistics integerStatistics(long startTime, long endTime) {
    IntegerStatistics statistics = new IntegerStatistics();
    statistics.update(startTime, (int) startTime);
    statistics.update(endTime, (int) endTime);
    return statistics;
  }

  @Test
  public void testMapAlignedChunkMetadata1() {
    List<IChunkMetadata> valueChunkMetadatas =
        Arrays.asList(
            new ChunkMetadata("s0", TSDataType.INT32, TSEncoding.RLE, CompressionType.LZ4, 0, null),
            new ChunkMetadata("s1", TSDataType.INT32, TSEncoding.RLE, CompressionType.LZ4, 0, null),
            new ChunkMetadata("s2", TSDataType.INT32, TSEncoding.RLE, CompressionType.LZ4, 0, null),
            null,
            new ChunkMetadata(
                "s4", TSDataType.INT32, TSEncoding.RLE, CompressionType.LZ4, 0, null));
    AlignedChunkMetadata alignedChunkMetadata =
        new AlignedChunkMetadata(new ChunkMetadata(), valueChunkMetadatas);
    List<IMeasurementSchema> measurementSchemas =
        Arrays.asList(
            new MeasurementSchema("s0", TSDataType.INT32),
            new MeasurementSchema("s1", TSDataType.INT32),
            new MeasurementSchema("s2", TSDataType.INT32),
            new MeasurementSchema("s4", TSDataType.INT32));
    AbstractAlignedChunkMetadata newAlignedChunkMetadata =
        AlignedSeriesBatchCompactionUtils.fillAlignedChunkMetadataBySchemaList(
            alignedChunkMetadata, measurementSchemas);
    Assert.assertEquals(
        Arrays.asList("s0", "s1", "s2", "s4"),
        newAlignedChunkMetadata.getValueChunkMetadataList().stream()
            .map(IChunkMetadata::getMeasurementUid)
            .collect(Collectors.toList()));
  }

  @Test
  public void testMapAlignedChunkMetadata2() {
    List<IChunkMetadata> valueChunkMetadatas =
        Arrays.asList(
            new ChunkMetadata("s4", TSDataType.INT32, TSEncoding.RLE, CompressionType.LZ4, 0, null),
            null);
    AlignedChunkMetadata alignedChunkMetadata =
        new AlignedChunkMetadata(new ChunkMetadata(), valueChunkMetadatas);
    List<IMeasurementSchema> measurementSchemas =
        Arrays.asList(
            new MeasurementSchema("s0", TSDataType.INT32),
            new MeasurementSchema("s4", TSDataType.INT32));
    AbstractAlignedChunkMetadata newAlignedChunkMetadata =
        AlignedSeriesBatchCompactionUtils.fillAlignedChunkMetadataBySchemaList(
            alignedChunkMetadata, measurementSchemas);
    Assert.assertEquals(
        Arrays.asList(null, "s4"),
        newAlignedChunkMetadata.getValueChunkMetadataList().stream()
            .map(chunkMetadata -> chunkMetadata == null ? null : chunkMetadata.getMeasurementUid())
            .collect(Collectors.toList()));
  }

  @Test
  public void testMapAlignedChunkMetadata3() {
    List<IChunkMetadata> valueChunkMetadatas =
        Arrays.asList(
            new ChunkMetadata("s0", TSDataType.INT32, TSEncoding.RLE, CompressionType.LZ4, 0, null),
            new ChunkMetadata("s1", TSDataType.INT32, TSEncoding.RLE, CompressionType.LZ4, 0, null),
            new ChunkMetadata(
                "s2", TSDataType.INT32, TSEncoding.RLE, CompressionType.LZ4, 0, null));
    AlignedChunkMetadata alignedChunkMetadata1 =
        new AlignedChunkMetadata(new ChunkMetadata(), valueChunkMetadatas);

    valueChunkMetadatas =
        Arrays.asList(
            new ChunkMetadata("s3", TSDataType.INT32, TSEncoding.RLE, CompressionType.LZ4, 0, null),
            new ChunkMetadata(
                "s4", TSDataType.INT32, TSEncoding.RLE, CompressionType.LZ4, 0, null));
    AlignedChunkMetadata alignedChunkMetadata2 =
        new AlignedChunkMetadata(new ChunkMetadata(), valueChunkMetadatas);
    List<IMeasurementSchema> measurementSchemas =
        Arrays.asList(
            new MeasurementSchema("s0", TSDataType.INT32),
            new MeasurementSchema("s1", TSDataType.INT32),
            new MeasurementSchema("s2", TSDataType.INT32),
            new MeasurementSchema("s3", TSDataType.INT32),
            new MeasurementSchema("s4", TSDataType.INT32));
    AbstractAlignedChunkMetadata newAlignedChunkMetadata1 =
        AlignedSeriesBatchCompactionUtils.fillAlignedChunkMetadataBySchemaList(
            alignedChunkMetadata1, measurementSchemas);
    Assert.assertEquals(
        Arrays.asList("s0", "s1", "s2", null, null),
        newAlignedChunkMetadata1.getValueChunkMetadataList().stream()
            .map(chunkMetadata -> chunkMetadata == null ? null : chunkMetadata.getMeasurementUid())
            .collect(Collectors.toList()));

    AbstractAlignedChunkMetadata newAlignedChunkMetadata2 =
        AlignedSeriesBatchCompactionUtils.fillAlignedChunkMetadataBySchemaList(
            alignedChunkMetadata2, measurementSchemas);
    Assert.assertEquals(
        Arrays.asList(null, null, null, "s3", "s4"),
        newAlignedChunkMetadata2.getValueChunkMetadataList().stream()
            .map(chunkMetadata -> chunkMetadata == null ? null : chunkMetadata.getMeasurementUid())
            .collect(Collectors.toList()));
  }

  @Test
  public void testMapAlignedChunkMetadata4() {
    List<IChunkMetadata> valueChunkMetadatas =
        Arrays.asList(
            null,
            new ChunkMetadata(
                "s2", TSDataType.INT32, TSEncoding.RLE, CompressionType.LZ4, 0, null));
    AlignedChunkMetadata alignedChunkMetadata1 =
        new AlignedChunkMetadata(new ChunkMetadata(), valueChunkMetadatas);

    valueChunkMetadatas =
        Arrays.asList(
            null,
            null,
            null,
            null,
            new ChunkMetadata(
                "s4", TSDataType.INT32, TSEncoding.RLE, CompressionType.LZ4, 0, null));
    AlignedChunkMetadata alignedChunkMetadata2 =
        new AlignedChunkMetadata(new ChunkMetadata(), valueChunkMetadatas);
    List<IMeasurementSchema> measurementSchemas =
        Arrays.asList(
            new MeasurementSchema("s2", TSDataType.INT32),
            new MeasurementSchema("s4", TSDataType.INT32));
    AbstractAlignedChunkMetadata newAlignedChunkMetadata1 =
        AlignedSeriesBatchCompactionUtils.fillAlignedChunkMetadataBySchemaList(
            alignedChunkMetadata1, measurementSchemas);
    Assert.assertEquals(
        Arrays.asList("s2", null),
        newAlignedChunkMetadata1.getValueChunkMetadataList().stream()
            .map(chunkMetadata -> chunkMetadata == null ? null : chunkMetadata.getMeasurementUid())
            .collect(Collectors.toList()));

    AbstractAlignedChunkMetadata newAlignedChunkMetadata2 =
        AlignedSeriesBatchCompactionUtils.fillAlignedChunkMetadataBySchemaList(
            alignedChunkMetadata2, measurementSchemas);
    Assert.assertEquals(
        Arrays.asList(null, "s4"),
        newAlignedChunkMetadata2.getValueChunkMetadataList().stream()
            .map(chunkMetadata -> chunkMetadata == null ? null : chunkMetadata.getMeasurementUid())
            .collect(Collectors.toList()));
  }
}
