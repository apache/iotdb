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

package org.apache.iotdb.db.storageengine.dataregion.read.reader.series;

import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.AlignedPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.common.PlanFragmentId;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.common.SessionInfo;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceStateMachine;
import org.apache.iotdb.db.queryengine.execution.operator.source.AlignedSeriesScanUtil;
import org.apache.iotdb.db.queryengine.plan.planner.plan.parameter.SeriesScanOptions;
import org.apache.iotdb.db.queryengine.plan.statement.component.Ordering;
import org.apache.iotdb.db.storageengine.buffer.BloomFilterCache;
import org.apache.iotdb.db.storageengine.buffer.ChunkCache;
import org.apache.iotdb.db.storageengine.buffer.TimeSeriesMetadataCache;
import org.apache.iotdb.db.storageengine.dataregion.read.QueryDataSource;
import org.apache.iotdb.db.storageengine.dataregion.read.control.FileReaderManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResourceStatus;
import org.apache.iotdb.db.utils.EnvironmentUtils;
import org.apache.iotdb.db.utils.constant.TestConstant;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.PlainDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.fileSystem.FSFactoryProducer;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.read.filter.factory.FilterFactory;
import org.apache.tsfile.read.filter.factory.TimeFilterApi;
import org.apache.tsfile.write.chunk.AlignedChunkWriterImpl;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.chunk.ValueChunkWriter;
import org.apache.tsfile.write.page.TimePageWriter;
import org.apache.tsfile.write.page.ValuePageWriter;
import org.apache.tsfile.write.writer.TsFileIOWriter;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;

import static org.apache.iotdb.db.storageengine.dataregion.compaction.utils.TsFileGeneratorUtils.createChunkWriter;
import static org.apache.iotdb.db.storageengine.dataregion.compaction.utils.TsFileGeneratorUtils.writeAlignedPoint;
import static org.apache.iotdb.db.storageengine.dataregion.compaction.utils.TsFileGeneratorUtils.writeNullPoint;
import static org.mockito.Mockito.mock;

/**
 * Tests single-measurement scans on aligned series where the time column of a chunk overlaps the
 * query time range but the queried measurement has no value in that range.
 */
public class AlignedSingleMeasurementChunkRangeScanTest {

  private static final String TEST_DATABASE = "root.sg_aligned_chunk_gap";
  private static final IDeviceID TEST_DEVICE = new PlainDeviceID(TEST_DATABASE + ".d1");

  private static List<PartialPath> writtenPaths;
  private static final List<TSDataType> DATA_TYPES =
      Arrays.asList(TSDataType.INT32, TSDataType.INT32);
  private static final List<TSEncoding> ENCODINGS =
      Arrays.asList(TSEncoding.PLAIN, TSEncoding.PLAIN);
  private static final List<CompressionType> COMPRESSION_TYPES =
      Arrays.asList(CompressionType.UNCOMPRESSED, CompressionType.UNCOMPRESSED);

  private static final List<TsFileResource> seqResources = new ArrayList<>();

  @BeforeClass
  public static void setUp() throws IOException, IllegalPathException {
    writtenPaths =
        Arrays.asList(
            new AlignedPath(((PlainDeviceID) TEST_DEVICE).toStringID(), "s1"),
            new AlignedPath(((PlainDeviceID) TEST_DEVICE).toStringID(), "s2"));

    // File 1:
    //   chunk 1: time [0, 9],   s1 values [0, 5]
    //   chunk 2: time [10, 39], s1 values [25, 39]
    // The metadata of s1 spans [0, 39]. Querying s1 over [15, 20] keeps the file, and the only
    // chunk with an overlapping time column is chunk 2, whose s1 statistics lie after the query.
    File seqFile1 = new File(TestConstant.getTestTsFilePath(TEST_DATABASE, 0, 0, 1));
    TsFileResource seqFileResource1 = new TsFileResource(seqFile1);
    if (!seqFile1.getParentFile().exists()) {
      Assert.assertTrue(seqFile1.getParentFile().mkdirs());
    }
    try (TsFileIOWriter tsFileIOWriter = new TsFileIOWriter(seqFileResource1.getTsFile())) {
      writeChunkGroup(tsFileIOWriter, 0, 9, 0, 5, 0, 9);
      writeChunkGroup(tsFileIOWriter, 10, 39, 25, 39, 10, 39);
      seqFileResource1.updateStartTime(TEST_DEVICE, 0);
      seqFileResource1.updateEndTime(TEST_DEVICE, 39);
      tsFileIOWriter.endFile();
    }
    seqFileResource1.setStatusForTest(TsFileResourceStatus.NORMAL);
    seqResources.add(seqFileResource1);

    // File 2:
    //   chunk 1: time [50, 59], s1 values [50, 55]
    //   chunk 2: time [60, 89], s1 values [60, 74]
    //   chunk 3: time [90, 99], s1 values [90, 99]
    // The metadata of s1 spans [50, 99]. Querying s1 in descending order over [80, 85] keeps the
    // file, and the only chunk with an overlapping time column is chunk 2, whose s1 statistics lie
    // before the query.
    File seqFile2 = new File(TestConstant.getTestTsFilePath(TEST_DATABASE, 0, 0, 2));
    TsFileResource seqFileResource2 = new TsFileResource(seqFile2);
    try (TsFileIOWriter tsFileIOWriter = new TsFileIOWriter(seqFileResource2.getTsFile())) {
      writeChunkGroup(tsFileIOWriter, 50, 59, 50, 55, 50, 59);
      writeChunkGroup(tsFileIOWriter, 60, 89, 60, 74, 60, 89);
      writeChunkGroup(tsFileIOWriter, 90, 99, 90, 99, 90, 99);
      seqFileResource2.updateStartTime(TEST_DEVICE, 50);
      seqFileResource2.updateEndTime(TEST_DEVICE, 99);
      tsFileIOWriter.endFile();
    }
    seqFileResource2.setStatusForTest(TsFileResourceStatus.NORMAL);
    seqResources.add(seqFileResource2);
  }

  @AfterClass
  public static void tearDown() throws IOException {
    FileReaderManager.getInstance().closeAndRemoveAllOpenedReaders();
    for (TsFileResource tsFileResource : seqResources) {
      if (tsFileResource.getTsFile().exists()) {
        tsFileResource.remove();
      }
    }
    File[] files = FSFactoryProducer.getFSFactory().listFilesBySuffix("target", ".tsfile");
    for (File file : files) {
      file.delete();
    }
    File[] resourceFiles =
        FSFactoryProducer.getFSFactory().listFilesBySuffix("target", ".resource");
    for (File resourceFile : resourceFiles) {
      resourceFile.delete();
    }
    seqResources.clear();
    ChunkCache.getInstance().clear();
    TimeSeriesMetadataCache.getInstance().clear();
    BloomFilterCache.getInstance().clear();
    EnvironmentUtils.cleanAllDir();
  }

  private static void writeChunkGroup(
      TsFileIOWriter tsFileIOWriter,
      long timeStart,
      long timeEnd,
      long s1ValueStart,
      long s1ValueEnd,
      long s2ValueStart,
      long s2ValueEnd)
      throws IOException {
    tsFileIOWriter.startChunkGroup(TEST_DEVICE);
    AlignedChunkWriterImpl alignedChunkWriter =
        (AlignedChunkWriterImpl)
            createChunkWriter(writtenPaths, DATA_TYPES, ENCODINGS, COMPRESSION_TYPES, true).get(0);

    TimePageWriter timePageWriter = alignedChunkWriter.getTimeChunkWriter().getPageWriter();
    for (long timestamp = timeStart; timestamp <= timeEnd; timestamp++) {
      timePageWriter.write(timestamp);
    }
    alignedChunkWriter.getTimeChunkWriter().sealCurrentPage();

    List<ValueChunkWriter> valueChunkWriters = alignedChunkWriter.getValueChunkWriterList();
    writeValuePage(
        valueChunkWriters.get(0).getPageWriter(), timeStart, timeEnd, s1ValueStart, s1ValueEnd);
    valueChunkWriters.get(0).sealCurrentPage();
    writeValuePage(
        valueChunkWriters.get(1).getPageWriter(), timeStart, timeEnd, s2ValueStart, s2ValueEnd);
    valueChunkWriters.get(1).sealCurrentPage();

    alignedChunkWriter.writeToFileWriter(tsFileIOWriter);
    tsFileIOWriter.endChunkGroup();
  }

  private static void writeValuePage(
      ValuePageWriter valuePageWriter,
      long timeStart,
      long timeEnd,
      long valueStart,
      long valueEnd) {
    for (long timestamp = timeStart; timestamp <= timeEnd; timestamp++) {
      if (timestamp >= valueStart && timestamp <= valueEnd) {
        writeAlignedPoint(valuePageWriter, timestamp, true);
      } else {
        writeNullPoint(valuePageWriter, timestamp);
      }
    }
  }

  private AlignedSeriesScanUtil getAlignedSeriesScanUtil(
      String measurement, Ordering ordering, Filter globalTimeFilter)
      throws IllegalPathException {
    AlignedPath scanPath =
        new AlignedPath(
            ((PlainDeviceID) TEST_DEVICE).toStringID(),
            Collections.singletonList(measurement),
            Collections.singletonList(new MeasurementSchema(measurement, TSDataType.INT32)));

    SeriesScanOptions.Builder scanOptionsBuilder = new SeriesScanOptions.Builder();
    scanOptionsBuilder.withAllSensors(new HashSet<>(scanPath.getMeasurementList()));
    scanOptionsBuilder.withGlobalTimeFilter(globalTimeFilter);

    QueryId queryId = new QueryId("stub_query");
    FragmentInstanceId instanceId =
        new FragmentInstanceId(new PlanFragmentId(queryId, 0), "stub-instance");
    FragmentInstanceStateMachine stateMachine = mock(FragmentInstanceStateMachine.class);
    FragmentInstanceContext context =
        FragmentInstanceContext.createFragmentInstanceContext(
            instanceId,
            stateMachine,
            new SessionInfo(1, "test", ZoneId.systemDefault()),
            null,
            globalTimeFilter);
    AlignedSeriesScanUtil seriesScanUtil =
        new AlignedSeriesScanUtil(scanPath, ordering, scanOptionsBuilder.build(), context);
    seriesScanUtil.initQueryDataSource(new QueryDataSource(seqResources, Collections.emptyList()));
    return seriesScanUtil;
  }

  @Test(timeout = 10000)
  public void testSkipChunkWhenMeasurementHasNoValueAfterChunkTimeRange() throws Exception {
    AlignedSeriesScanUtil seriesScanUtil =
        getAlignedSeriesScanUtil(
            "s1", Ordering.ASC, FilterFactory.and(TimeFilterApi.gtEq(15), TimeFilterApi.ltEq(20)));

    assertNext(seriesScanUtil::hasNextFile, true);
    assertNext(seriesScanUtil::hasNextChunk, false);
    Assert.assertFalse(seriesScanUtil.hasNextPage());
  }

  @Test(timeout = 10000)
  public void testSkipChunkWhenMeasurementHasNoValueBeforeChunkTimeRange() throws Exception {
    AlignedSeriesScanUtil seriesScanUtil =
        getAlignedSeriesScanUtil(
            "s1", Ordering.DESC, FilterFactory.and(TimeFilterApi.gtEq(80), TimeFilterApi.ltEq(85)));

    assertNext(seriesScanUtil::hasNextFile, true);
    assertNext(seriesScanUtil::hasNextChunk, false);
    Assert.assertFalse(seriesScanUtil.hasNextPage());
  }

  private static void assertNext(NextSupplier supplier, boolean expected) throws IOException {
    for (int i = 0; i < 100; i++) {
      Optional<Boolean> next = supplier.get();
      if (next.isPresent()) {
        Assert.assertEquals(expected, next.get());
        return;
      }
    }
    Assert.fail("SeriesScanUtil did not make progress");
  }

  @FunctionalInterface
  private interface NextSupplier {
    Optional<Boolean> get() throws IOException;
  }
}
