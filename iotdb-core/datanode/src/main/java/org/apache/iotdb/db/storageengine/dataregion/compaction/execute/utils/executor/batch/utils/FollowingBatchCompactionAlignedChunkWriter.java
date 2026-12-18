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

package org.apache.iotdb.db.storageengine.dataregion.compaction.execute.utils.executor.batch.utils;

import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.i18n.StorageEngineMessages;
import org.apache.iotdb.db.storageengine.dataregion.compaction.execute.exception.BatchCompactionCannotAlignedException;

import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.encrypt.EncryptUtils;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.exception.write.PageException;
import org.apache.tsfile.file.header.PageHeader;
import org.apache.tsfile.file.metadata.statistics.TimeStatistics;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.write.chunk.TimeChunkWriter;
import org.apache.tsfile.write.chunk.ValueChunkWriter;
import org.apache.tsfile.write.page.TimePageWriter;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;

public class FollowingBatchCompactionAlignedChunkWriter extends CompactionAlignedChunkWriter {
  private int currentPage = 0;
  private CompactChunkPlan compactChunkPlan;
  private ChunkWriterFlushCallback afterChunkWriterFlushCallback;

  @TestOnly
  public FollowingBatchCompactionAlignedChunkWriter(
      List<IMeasurementSchema> valueSchemaList, CompactChunkPlan compactChunkPlan) {
    this(valueSchemaList, compactChunkPlan, EncryptUtils.getEncryptParameter());
  }

  public FollowingBatchCompactionAlignedChunkWriter(
      List<IMeasurementSchema> valueSchemaList,
      CompactChunkPlan compactChunkPlan,
      EncryptParameter encryptParameter) {
    super(new FollowingBatchCompactionTimeChunkWriter(), valueSchemaList, encryptParameter);
    this.compactChunkPlan = compactChunkPlan;
  }

  @Override
  protected boolean checkPageSizeAndMayOpenANewPage() {
    FollowingBatchCompactionTimeChunkWriter timeWriter =
        (FollowingBatchCompactionTimeChunkWriter) timeChunkWriter;
    if (currentPage >= compactChunkPlan.getPageRecords().size()) {
      throw alignmentException(
          timeWriter.pageStatistics.getEndTime(), compactChunkPlan, currentPage);
    }
    CompactPagePlan pagePlan = compactChunkPlan.getPageRecords().get(currentPage);
    TimeStatistics pageStatistics = timeWriter.pageStatistics;
    long startTime = pageStatistics.getStartTime();
    long endTime = pageStatistics.getEndTime();
    if ((pageStatistics.getCount() == 1 && startTime != pagePlan.getTimeRange().getMin())
        || endTime > pagePlan.getTimeRange().getMax()) {
      throw alignmentException(endTime, compactChunkPlan, currentPage);
    }
    return endTime == pagePlan.getTimeRange().getMax();
  }

  @Override
  protected int getMaximumPointCountInOutputPage(
      long[] timestamps, int offset, int maxPointCount, int inputPointCount) {
    FollowingBatchCompactionTimeChunkWriter timeWriter =
        (FollowingBatchCompactionTimeChunkWriter) timeChunkWriter;
    if (currentPage >= compactChunkPlan.getPageRecords().size()) {
      throw alignmentException(timestamps[offset], compactChunkPlan, currentPage);
    }
    CompactPagePlan pagePlan = compactChunkPlan.getPageRecords().get(currentPage);
    long pageStart = pagePlan.getTimeRange().getMin();
    long pageEnd = pagePlan.getTimeRange().getMax();
    long timestamp = timestamps[offset];
    if ((timeWriter.pageStatistics.isEmpty() && timestamp != pageStart)
        || timestamp < pageStart
        || timestamp > pageEnd) {
      throw alignmentException(timestamp, compactChunkPlan, currentPage);
    }

    // Timestamps are strictly increasing. Only a batch that crosses the page end needs a search.
    int end = offset + maxPointCount;
    long lastTimestamp = timestamps[end - 1];
    if (lastTimestamp > pageEnd) {
      int pageEndIndex = Arrays.binarySearch(timestamps, offset, end, pageEnd);
      if (pageEndIndex < 0) {
        throw alignmentException(timestamps[-pageEndIndex - 1], compactChunkPlan, currentPage);
      }
      return pageEndIndex - offset + 1;
    }
    // A skipped endpoint may also fall between two consecutive batches.
    if (lastTimestamp < pageEnd && end < inputPointCount && timestamps[end] > pageEnd) {
      throw alignmentException(timestamps[end], compactChunkPlan, currentPage);
    }
    return maxPointCount;
  }

  @Override
  public void sealCurrentPage() {
    sealCurrentTimePage();
    for (ValueChunkWriter writer : valueChunkWriterList) {
      writer.sealCurrentPage();
    }
  }

  @Override
  protected void writePageToPageBuffer() {
    sealCurrentPage();
  }

  @Override
  public void sealCurrentTimePage() {
    FollowingBatchCompactionTimeChunkWriter followingBatchCompactionTimeChunkWriter =
        (FollowingBatchCompactionTimeChunkWriter) timeChunkWriter;
    TimeStatistics pageStatistics = followingBatchCompactionTimeChunkWriter.pageStatistics;
    if (pageStatistics.isEmpty()) {
      return;
    }
    if (currentPage >= compactChunkPlan.getPageRecords().size()) {
      throw alignmentException(pageStatistics.getEndTime(), compactChunkPlan, currentPage);
    }
    CompactPagePlan alignedTimePage = compactChunkPlan.getPageRecords().get(currentPage);
    if (alignedTimePage.getTimeRange().getMin() != pageStatistics.getStartTime()
        || alignedTimePage.getTimeRange().getMax() != pageStatistics.getEndTime()) {
      throw new BatchCompactionCannotAlignedException(
          pageStatistics, compactChunkPlan, currentPage);
    }
    super.sealCurrentTimePage();
    currentPage++;
  }

  @Override
  public void writePageHeaderAndDataIntoTimeBuff(ByteBuffer data, PageHeader header)
      throws PageException {
    if (currentPage >= compactChunkPlan.getPageRecords().size()
        || header.getStatistics().getStartTime()
            != compactChunkPlan.getPageRecords().get(currentPage).getTimeRange().getMin()) {
      throw new BatchCompactionCannotAlignedException(header, compactChunkPlan, currentPage);
    }
    super.writePageHeaderAndDataIntoTimeBuff(data, header);
    currentPage++;
  }

  @Override
  public void writeToFileWriter(TsFileIOWriter tsfileWriter) throws IOException {
    if (isEmpty()) {
      return;
    }
    for (ValueChunkWriter valueChunkWriter : valueChunkWriterList) {
      valueChunkWriter.writeToFileWriter(tsfileWriter);
    }
    if (afterChunkWriterFlushCallback != null) {
      afterChunkWriterFlushCallback.call(this);
    }
  }

  @Override
  public boolean checkIsChunkSizeOverThreshold(
      long size, long pointNum, boolean returnTrueIfChunkEmpty) {
    if (compactChunkPlan.isCompactedByDirectlyFlush()) {
      return true;
    }
    return currentPage >= compactChunkPlan.getPageRecords().size()
        || ((FollowingBatchCompactionTimeChunkWriter) timeChunkWriter).chunkStatistics.getEndTime()
            == compactChunkPlan.getTimeRange().getMax();
  }

  @Override
  public boolean isEmpty() {
    return timeChunkWriter.getPointNum() == 0;
  }

  @Override
  public boolean checkIsUnsealedPageOverThreshold(
      long size, long pointNum, boolean returnTrueIfPageEmpty) {
    if (currentPage >= compactChunkPlan.getPageRecords().size()) {
      return true;
    }
    CompactPagePlan compactPagePlan = compactChunkPlan.getPageRecords().get(currentPage);
    if (compactPagePlan.isCompactedByDirectlyFlush()) {
      return true;
    }
    long endTime =
        ((FollowingBatchCompactionTimeChunkWriter) timeChunkWriter).pageStatistics.getEndTime();
    return endTime == compactChunkPlan.getPageRecords().get(currentPage).getTimeRange().getMax();
  }

  public int getCurrentPage() {
    return currentPage;
  }

  public void setCompactChunkPlan(CompactChunkPlan compactChunkPlan) {
    this.compactChunkPlan = compactChunkPlan;
    this.currentPage = 0;
    this.timeChunkWriter = new FollowingBatchCompactionTimeChunkWriter();
    this.remainingPointsNumber = timeChunkWriter.getRemainingPointNumberForCurrentPage();
  }

  public void registerAfterFlushChunkWriterCallback(
      ChunkWriterFlushCallback flushChunkWriterCallback) {
    this.afterChunkWriterFlushCallback = flushChunkWriterCallback;
  }

  public static class FollowingBatchCompactionTimeChunkWriter extends TimeChunkWriter {
    private TimeStatistics chunkStatistics;
    private TimeStatistics pageStatistics;

    public FollowingBatchCompactionTimeChunkWriter() {
      chunkStatistics = new TimeStatistics();
      pageStatistics = new TimeStatistics();
    }

    @Override
    public void write(long time) {
      chunkStatistics.update(time);
      pageStatistics.update(time);
    }

    @Override
    public void write(long[] timestamps, int batchSize, int arrayOffset) {
      // This writer only tracks statistics. The first batch already supplied the serialized time
      // pages, so following batches do not encode another independent time page.
      chunkStatistics.update(timestamps, batchSize, arrayOffset);
      pageStatistics.update(timestamps, batchSize, arrayOffset);
    }

    @Override
    public boolean checkPageSizeAndMayOpenANewPage() {
      throw new RuntimeException(StorageEngineMessages.UNIMPLEMENTED);
    }

    @Override
    public long getRemainingPointNumberForCurrentPage() {
      // Following batches use the first batch's page plan as their only page boundary.
      return Long.MAX_VALUE;
    }

    @Override
    public void writePageToPageBuffer() {
      pageStatistics = new TimeStatistics();
    }

    @Override
    public void writePageHeaderAndDataIntoBuff(ByteBuffer data, PageHeader header)
        throws PageException {
      if (data == null || header.getStatistics() == null || header.getStatistics().isEmpty()) {
        return;
      }
      chunkStatistics.mergeStatistics(header.getStatistics());
    }

    @Override
    public void writeToFileWriter(TsFileIOWriter tsfileWriter) throws IOException {
      chunkStatistics = new TimeStatistics();
      pageStatistics = new TimeStatistics();
    }

    @Override
    public long getCurrentChunkSize() {
      throw new RuntimeException(StorageEngineMessages.UNIMPLEMENTED);
    }

    @Override
    public void sealCurrentPage() {
      pageStatistics = new TimeStatistics();
    }

    @Override
    public void clearPageWriter() {
      pageStatistics = new TimeStatistics();
    }

    @Override
    public TSDataType getDataType() {
      return super.getDataType();
    }

    @Override
    public long getPointNum() {
      return chunkStatistics == null ? 0 : chunkStatistics.getCount();
    }

    @Override
    public void writeAllPagesOfChunkToTsFile(TsFileIOWriter writer) throws IOException {
      this.chunkStatistics = new TimeStatistics();
      this.pageStatistics = new TimeStatistics();
    }

    @Override
    public PublicBAOS getPageBuffer() {
      throw new RuntimeException(StorageEngineMessages.UNIMPLEMENTED);
    }

    @Override
    public TimePageWriter getPageWriter() {
      throw new RuntimeException(StorageEngineMessages.UNIMPLEMENTED);
    }

    @Override
    public boolean checkIsUnsealedPageOverThreshold(long size, long pointNum) {
      throw new RuntimeException(StorageEngineMessages.UNIMPLEMENTED);
    }

    public TimeStatistics getChunkStatistics() {
      return chunkStatistics;
    }
  }
}
