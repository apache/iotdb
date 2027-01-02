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
import org.apache.iotdb.commons.path.AlignedFullPath;
import org.apache.iotdb.commons.path.AlignedPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.db.queryengine.execution.operator.source.AlignedSeriesScanUtil;
import org.apache.iotdb.db.queryengine.plan.planner.plan.parameter.SeriesScanOptions;
import org.apache.iotdb.db.queryengine.plan.statement.component.Ordering;
import org.apache.iotdb.db.storageengine.dataregion.read.QueryDataSource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResourceStatus;
import org.apache.iotdb.db.utils.EnvironmentUtils;
import org.apache.iotdb.db.utils.constant.TestConstant;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.VariantColumn;
import org.apache.tsfile.write.chunk.AlignedChunkWriterImpl;
import org.apache.tsfile.write.chunk.IChunkWriter;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.apache.iotdb.db.storageengine.dataregion.compaction.utils.TsFileGeneratorUtils.createChunkWriter;
import static org.apache.iotdb.db.storageengine.dataregion.compaction.utils.TsFileGeneratorUtils.writeAlignedChunk;

/**
 * A VARIANT column's logical type is VARIANT while its actual type is the real data type the device
 * binds to it (e.g. TIMESTAMP, physically stored as INT64); the column is stored as a scalar chunk
 * of that actual type. Scanning it produces a {@link VariantColumn} whose values keep the actual
 * type as their type tag, for both plain pages and pages that have to be merged across files.
 */
public class VariantSeriesScanTest {

  private static final String TEST_DATABASE = "root.sg_variant_scan";
  private static final IDeviceID TEST_DEVICE =
      IDeviceID.Factory.DEFAULT_FACTORY.create(TEST_DATABASE + ".d1");

  private static final List<String> MEASUREMENTS = Arrays.asList("vTs", "vStr", "x");

  // The actual types bound to the VARIANT columns "vTs" and "vStr", and the ordinary INT32 field.
  private static final List<TSDataType> ACTUAL_TYPES =
      Arrays.asList(TSDataType.TIMESTAMP, TSDataType.STRING, TSDataType.INT32);

  // Logical types: the two VARIANT columns keep their logical type VARIANT, "x" stays ordinary.
  private static final List<TSDataType> QUERY_TYPES =
      Arrays.asList(TSDataType.VARIANT, TSDataType.VARIANT, TSDataType.INT32);

  private static final List<TsFileResource> seqResources = new ArrayList<>();
  private static final List<TsFileResource> unSeqResources = new ArrayList<>();

  @BeforeClass
  public static void setUp() throws IOException, IllegalPathException {
    seqResources.add(writeFile(1, 0, 9, true));
    // Overlaps with the seq file at [5, 9], which forces the scan to merge pages.
    unSeqResources.add(writeFile(2, 5, 14, false));
  }

  @AfterClass
  public static void tearDown() throws IOException {
    SeriesReaderTestUtil.tearDown(seqResources, unSeqResources);
  }

  private static TsFileResource writeFile(
      long fileIndex, long startTime, long endTime, boolean isSeq)
      throws IOException, IllegalPathException {
    File file = new File(TestConstant.getTestTsFilePath(TEST_DATABASE, 0, 0, fileIndex));
    TsFileResource resource = new TsFileResource(file);
    if (!file.getParentFile().exists()) {
      Assert.assertTrue(file.getParentFile().mkdirs());
    }
    List<PartialPath> writtenPaths = new ArrayList<>();
    for (String measurement : MEASUREMENTS) {
      writtenPaths.add(new AlignedPath(TEST_DEVICE.toString(), measurement));
    }
    List<TSEncoding> encodings = Collections.nCopies(MEASUREMENTS.size(), TSEncoding.PLAIN);
    List<CompressionType> compressions =
        Collections.nCopies(MEASUREMENTS.size(), CompressionType.UNCOMPRESSED);
    try (TsFileIOWriter writer = new TsFileIOWriter(resource.getTsFile())) {
      writer.startChunkGroup(TEST_DEVICE);
      List<TimeRange> pages = Collections.singletonList(new TimeRange(startTime, endTime));
      for (IChunkWriter chunkWriter :
          createChunkWriter(writtenPaths, ACTUAL_TYPES, encodings, compressions, true)) {
        writeAlignedChunk((AlignedChunkWriterImpl) chunkWriter, writer, pages, isSeq);
      }
      writer.endChunkGroup();
      resource.updateStartTime(TEST_DEVICE, startTime);
      resource.updateEndTime(TEST_DEVICE, endTime);
      writer.endFile();
    }
    resource.setStatusForTest(TsFileResourceStatus.NORMAL);
    return resource;
  }

  @Test
  public void testVariantColumnsAreScannedWithDeclaredTypes() throws Exception {
    AlignedSeriesScanUtil scanUtil = createScanUtil(QUERY_TYPES);
    Assert.assertEquals(QUERY_TYPES, scanUtil.getTsDataTypeList());
    Assert.assertEquals(ACTUAL_TYPES, scanUtil.getActualDataTypes());

    scanUtil.initQueryDataSource(new QueryDataSource(seqResources, unSeqResources));
    int rowCount = 0;
    long expectedTime = 0;
    while (await(scanUtil::hasNextFile)) {
      while (await(scanUtil::hasNextChunk)) {
        while (scanUtil.hasNextPage()) {
          TsBlock block = scanUtil.nextPage();
          Assert.assertEquals(3, block.getValueColumnCount());
          Assert.assertEquals(TSDataType.VARIANT, block.getColumn(0).getDataType());
          Assert.assertEquals(TSDataType.VARIANT, block.getColumn(1).getDataType());
          Assert.assertEquals(TSDataType.INT32, block.getColumn(2).getDataType());
          for (int row = 0; row < block.getPositionCount(); row++) {
            long time = block.getTimeByIndex(row);
            Assert.assertEquals(expectedTime++, time);
            VariantColumn timestampColumn = (VariantColumn) block.getColumn(0);
            Assert.assertEquals(TSDataType.TIMESTAMP, timestampColumn.getType(row));
            // rows that only exist in one file hold its value; overlapped rows may take either
            long timestampValue = timestampColumn.getLong(row);
            Assert.assertTrue(timestampValue == time || timestampValue == 100000L + time);
            VariantColumn stringColumn = (VariantColumn) block.getColumn(1);
            Assert.assertEquals(TSDataType.STRING, stringColumn.getType(row));
            Assert.assertNotNull(stringColumn.getBinary(row));
            rowCount++;
          }
        }
      }
    }
    Assert.assertEquals(15, rowCount);
  }

  @Test
  public void testOrdinaryScanHasNoActualTypes() {
    AlignedSeriesScanUtil scanUtil = createScanUtil(ACTUAL_TYPES);
    Assert.assertEquals(ACTUAL_TYPES, scanUtil.getTsDataTypeList());
    Assert.assertNull(scanUtil.getActualDataTypes());
  }

  private static AlignedSeriesScanUtil createScanUtil(List<TSDataType> queryTypes) {
    List<IMeasurementSchema> actualSchemas = new ArrayList<>();
    for (int i = 0; i < MEASUREMENTS.size(); i++) {
      actualSchemas.add(new MeasurementSchema(MEASUREMENTS.get(i), ACTUAL_TYPES.get(i)));
    }
    Set<String> allSensors = new HashSet<>(MEASUREMENTS);
    // the time column is always read together with the measurement columns
    allSensors.add("");
    AlignedFullPath scanPath =
        new AlignedFullPath(TEST_DEVICE, MEASUREMENTS, actualSchemas, allSensors);
    SeriesScanOptions.Builder scanOptionsBuilder = new SeriesScanOptions.Builder();
    scanOptionsBuilder.withAllSensors(allSensors);
    SeriesScanOptions scanOptions = scanOptionsBuilder.build();
    return new AlignedSeriesScanUtil(
        scanPath,
        Ordering.ASC,
        scanOptions,
        EnvironmentUtils.TEST_QUERY_FI_CONTEXT,
        true,
        queryTypes);
  }

  private static boolean await(ScanHasNext hasNext) throws IOException {
    while (true) {
      Optional<Boolean> result = hasNext.get();
      if (result.isPresent()) {
        return result.get();
      }
    }
  }

  @FunctionalInterface
  private interface ScanHasNext {
    Optional<Boolean> get() throws IOException;
  }
}
