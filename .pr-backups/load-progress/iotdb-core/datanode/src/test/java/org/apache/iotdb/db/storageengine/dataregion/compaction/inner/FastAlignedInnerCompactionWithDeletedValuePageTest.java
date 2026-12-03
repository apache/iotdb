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

package org.apache.iotdb.db.storageengine.dataregion.compaction.inner;

import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.path.IFullPath;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.StorageEngineException;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext;
import org.apache.iotdb.db.storageengine.buffer.BloomFilterCache;
import org.apache.iotdb.db.storageengine.buffer.ChunkCache;
import org.apache.iotdb.db.storageengine.buffer.TimeSeriesMetadataCache;
import org.apache.iotdb.db.storageengine.dataregion.compaction.AbstractCompactionTest;
import org.apache.iotdb.db.storageengine.dataregion.compaction.constant.CompactionTaskType;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.performer.impl.FastCompactionPerformer;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.task.subtask.FastCompactionTaskSummary;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.CompactionUtils;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.reader.IDataBlockReader;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.reader.SeriesDataBlockReader;
import org.apache.iotdb.db.storageengine.dataregion.modification.TreeDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.read.control.FileReaderManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.generator.TsFileNameGenerator;
import org.apache.iotdb.db.storageengine.dataregion.utils.TsFileResourceUtils;

import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.exception.write.WriteProcessException;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.reader.IPointReader;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Verify that the pages of an aligned chunk which are deleted completely on some value columns are
 * not copied to the target file directly by the fast compaction performer.
 *
 * <p>The deletions are materialized when compaction writes the target file, and the target file
 * does not inherit the historical .mods of the source files. Therefore, if a value page which has
 * deleted data is flushed directly, the deleted data becomes visible again.
 */
public class FastAlignedInnerCompactionWithDeletedValuePageTest extends AbstractCompactionTest {

  private static final String DEVICE = "d0";
  private static final List<String> MEASUREMENTS = Arrays.asList("s0", "s1", "s2");
  // two pages in one chunk, both of them are large enough to be flushed directly
  private static final long FIRST_PAGE_START_TIME = 1;
  private static final long FIRST_PAGE_END_TIME = 1000;
  private static final long SECOND_PAGE_START_TIME = 2001;
  private static final long SECOND_PAGE_END_TIME = 3000;

  private long originTargetChunkSize;
  private long originTargetChunkPointNum;
  private int originTargetPageSize;
  private int originTargetPagePointNum;
  private int originMaxAlignedSeriesNumInOneBatch;

  private FastCompactionTaskSummary summary;

  private List<String> deletedMeasurements;

  @Before
  public void setUp()
      throws IOException, MetadataException, InterruptedException, WriteProcessException {
    super.setUp();
    originTargetChunkSize = IoTDBDescriptor.getInstance().getConfig().getTargetChunkSize();
    originTargetChunkPointNum = IoTDBDescriptor.getInstance().getConfig().getTargetChunkPointNum();
    originTargetPageSize = TSFileDescriptor.getInstance().getConfig().getPageSizeInByte();
    originTargetPagePointNum =
        TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();
    originMaxAlignedSeriesNumInOneBatch =
        IoTDBDescriptor.getInstance().getConfig().getCompactionMaxAlignedSeriesNumInOneBatch();

    IoTDBDescriptor.getInstance().getConfig().setTargetChunkSize(1048576);
    IoTDBDescriptor.getInstance().getConfig().setTargetChunkPointNum(100000);
    TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(64 * 1024);
    TSFileDescriptor.getInstance().getConfig().setMaxNumberOfPointsInPage(10000);
  }

  @After
  public void tearDown() throws IOException, StorageEngineException {
    super.tearDown();
    IoTDBDescriptor.getInstance().getConfig().setTargetChunkSize(originTargetChunkSize);
    IoTDBDescriptor.getInstance().getConfig().setTargetChunkPointNum(originTargetChunkPointNum);
    TSFileDescriptor.getInstance().getConfig().setPageSizeInByte(originTargetPageSize);
    TSFileDescriptor.getInstance().getConfig().setMaxNumberOfPointsInPage(originTargetPagePointNum);
    IoTDBDescriptor.getInstance()
        .getConfig()
        .setCompactionMaxAlignedSeriesNumInOneBatch(originMaxAlignedSeriesNumInOneBatch);
  }

  /**
   * A value page of an aligned page is deleted completely, while the other value pages of the same
   * aligned page are not deleted. The aligned page can be flushed directly, but the deleted value
   * page must be written as an empty page.
   */
  @Test
  public void testFlushPageWithFullyDeletedValuePage() throws Exception {
    // compact all the value columns in one batch
    IoTDBDescriptor.getInstance().getConfig().setCompactionMaxAlignedSeriesNumInOneBatch(100);
    deletedMeasurements = Collections.singletonList("s1");
    createUnseqResourceWithDeletedFirstPage(deletedMeasurements);

    TsFileResource targetResource = performCompaction();

    // the two pages of the chunk are flushed directly, so the raw page is the one that could copy
    // the deleted data
    Assert.assertEquals(2, summary.pageNoneOverlap);
    Assert.assertEquals(0, summary.pageNoneOverlapButDeserialize);
    validate(targetResource);
  }

  /**
   * The same scenario as {@link #testFlushPageWithFullyDeletedValuePage()}, but the value columns
   * are compacted in several batches, so the deleted value pages are flushed by another batch.
   */
  @Test
  public void testFlushPageWithFullyDeletedValuePageInBatch() throws Exception {
    // s0 and s1 are compacted in the first batch, s2 is compacted in the second batch
    IoTDBDescriptor.getInstance().getConfig().setCompactionMaxAlignedSeriesNumInOneBatch(2);
    deletedMeasurements = Arrays.asList("s1", "s2");
    createUnseqResourceWithDeletedFirstPage(deletedMeasurements);

    TsFileResource targetResource = performCompaction();

    validate(targetResource);
  }

  /**
   * Create an unseq file which contains one aligned chunk with two pages, then delete all the data
   * on the first page of the given value measurements. Notice that the chunk is not deleted
   * completely, so the chunk metadata of the deleted value measurements is not removed.
   */
  private void createUnseqResourceWithDeletedFirstPage(List<String> deletedMeasurements)
      throws IOException, IllegalPathException {
    TsFileResource unseqResource =
        generateSingleAlignedSeriesFile(
            DEVICE,
            MEASUREMENTS,
            new TimeRange[][] {
              new TimeRange[] {
                new TimeRange(FIRST_PAGE_START_TIME, FIRST_PAGE_END_TIME),
                new TimeRange(SECOND_PAGE_START_TIME, SECOND_PAGE_END_TIME)
              }
            },
            TSEncoding.RLE,
            CompressionType.LZ4,
            Arrays.asList(false, false, false),
            false);
    for (String measurement : deletedMeasurements) {
      unseqResource
          .getModFileForWrite()
          .write(
              new TreeDeletionEntry(
                  new MeasurementPath(COMPACTION_TEST_SG + "." + DEVICE, measurement),
                  FIRST_PAGE_END_TIME));
    }
    unseqResource.getModFileForWrite().close();
    unseqResources.add(unseqResource);
  }

  private TsFileResource performCompaction() throws Exception {
    tsFileManager.addAll(unseqResources, false);
    TsFileResource targetResource =
        TsFileNameGenerator.getInnerCompactionTargetFileResource(unseqResources, false);

    FastCompactionPerformer performer = new FastCompactionPerformer(false);
    summary = new FastCompactionTaskSummary();
    performer.setSummary(summary);
    performer.setSourceFiles(unseqResources);
    performer.setTargetFiles(Collections.singletonList(targetResource));
    performer.perform();
    CompactionUtils.moveTargetFile(
        Collections.singletonList(targetResource),
        CompactionTaskType.INNER_SEQ,
        COMPACTION_TEST_SG);
    return targetResource;
  }

  private void validate(TsFileResource targetResource) throws Exception {
    TsFileResourceUtils.validateTsFileDataCorrectness(targetResource);
    List<TimeValuePair> sourceData = readAlignedRows(Collections.emptyList(), unseqResources);
    List<TimeValuePair> targetData =
        readAlignedRows(Collections.singletonList(targetResource), Collections.emptyList());
    Assert.assertEquals(sourceData.size(), targetData.size());
    for (int i = 0; i < sourceData.size(); i++) {
      Assert.assertEquals(sourceData.get(i).getTimestamp(), targetData.get(i).getTimestamp());
      Assert.assertArrayEquals(
          "values of time " + sourceData.get(i).getTimestamp(),
          sourceData.get(i).getValues(),
          targetData.get(i).getValues());
    }
    // the data on the first page of the deleted measurements must not be revived
    Assert.assertEquals(
        (FIRST_PAGE_END_TIME - FIRST_PAGE_START_TIME + 1)
            + (SECOND_PAGE_END_TIME - SECOND_PAGE_START_TIME + 1),
        targetData.size());
    for (TimeValuePair row : targetData) {
      if (row.getTimestamp() <= FIRST_PAGE_END_TIME) {
        for (String measurement : deletedMeasurements) {
          Assert.assertNull(
              measurement + " at time " + row.getTimestamp(),
              row.getValues()[MEASUREMENTS.indexOf(measurement)]);
        }
      }
    }
  }

  private List<TimeValuePair> readAlignedRows(
      List<TsFileResource> seqResources, List<TsFileResource> unseqResources) throws Exception {
    IFullPath path = getPaths(seqResources.isEmpty() ? unseqResources : seqResources).get(0);
    FileReaderManager.getInstance().closeAndRemoveAllOpenedReaders();
    ChunkCache.getInstance().clear();
    TimeSeriesMetadataCache.getInstance().clear();
    BloomFilterCache.getInstance().clear();
    List<TimeValuePair> rows = new ArrayList<>();
    IDataBlockReader reader =
        new SeriesDataBlockReader(
            path,
            FragmentInstanceContext.createFragmentInstanceContextForCompaction(1L),
            seqResources,
            unseqResources,
            true);
    while (reader.hasNextBatch()) {
      IPointReader pointReader = reader.nextBatch().getTsBlockAlignedRowIterator();
      while (pointReader.hasNextTimeValuePair()) {
        rows.add(pointReader.nextTimeValuePair());
      }
    }
    FileReaderManager.getInstance().closeAndRemoveAllOpenedReaders();
    return rows;
  }
}
