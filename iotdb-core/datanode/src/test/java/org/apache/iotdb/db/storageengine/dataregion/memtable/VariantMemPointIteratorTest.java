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

package org.apache.iotdb.db.storageengine.dataregion.memtable;

import org.apache.iotdb.commons.concurrent.IoTDBThreadPoolFactory;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.common.PlanFragmentId;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceStateMachine;
import org.apache.iotdb.db.queryengine.plan.statement.component.Ordering;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.chunk.MemAlignedChunkReader;
import org.apache.iotdb.db.utils.datastructure.AlignedTVList;
import org.apache.iotdb.db.utils.datastructure.MemPointIterator;
import org.apache.iotdb.db.utils.datastructure.TVList;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.VariantColumn;
import org.apache.tsfile.read.reader.IPageReader;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.schema.VectorMeasurementSchema;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;

import static org.apache.iotdb.commons.path.AlignedPath.VECTOR_PLACEHOLDER;
import static org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext.createFragmentInstanceContext;

/**
 * A VARIANT scan reads the arrays of each column's actual type stored in the memtable and assembles
 * {@link VariantColumn}s tagged with the actual type (the device's real data type, e.g. TIMESTAMP,
 * physically stored as INT64). Ordinary columns scanned alongside keep their logical type.
 */
public class VariantMemPointIteratorTest {

  // Actual types stored in the memtable: TIMESTAMP is physically stored as INT64, STRING as TEXT.
  private static final List<TSDataType> ACTUAL_TYPES =
      Arrays.asList(TSDataType.TIMESTAMP, TSDataType.INT32, TSDataType.STRING);

  // Logical types: vTs and vStr are VARIANT columns, while the INT32 column stays ordinary.
  private static final List<TSDataType> LOGICAL_TYPES =
      Arrays.asList(TSDataType.VARIANT, TSDataType.INT32, TSDataType.VARIANT);

  private static FragmentInstanceContext fragmentInstanceContext;
  private static ExecutorService instanceNotificationExecutor;

  @BeforeClass
  public static void setUp() {
    FragmentInstanceId instanceId = new FragmentInstanceId(new PlanFragmentId("1", 0), "stub");
    instanceNotificationExecutor =
        IoTDBThreadPoolFactory.newFixedThreadPool(1, "test-variant-mem-iterator");
    fragmentInstanceContext =
        createFragmentInstanceContext(
            instanceId, new FragmentInstanceStateMachine(instanceId, instanceNotificationExecutor));
  }

  @AfterClass
  public static void tearDown() {
    instanceNotificationExecutor.shutdown();
  }

  @Test
  public void testSingleListBatch() throws IOException {
    AlignedTVList list = AlignedTVList.newAlignedList(new ArrayList<>(ACTUAL_TYPES));
    list.putAlignedValue(1, new Object[] {1000L, 7, binary("a")});
    list.putAlignedValue(2, new Object[] {null, 8, null});
    list.putAlignedValue(3, new Object[] {3000L, null, binary("c")});
    list.putAlignedValue(4, new Object[] {4000L, 9, binary("d")});

    Map<TVList, Integer> tvListMap = new LinkedHashMap<>();
    tvListMap.put(list, list.rowCount());
    assertVariantBatch(tvListMap, 4);
    assertVariantPointReader(tvListMap);
  }

  @Test
  public void testMultiOrderedListBatch() throws IOException {
    AlignedTVList first = AlignedTVList.newAlignedList(new ArrayList<>(ACTUAL_TYPES));
    first.putAlignedValue(1, new Object[] {1000L, 7, binary("a")});
    first.putAlignedValue(2, new Object[] {null, 8, null});
    AlignedTVList second = AlignedTVList.newAlignedList(new ArrayList<>(ACTUAL_TYPES));
    second.putAlignedValue(3, new Object[] {3000L, null, binary("c")});
    second.putAlignedValue(4, new Object[] {4000L, 9, binary("d")});

    Map<TVList, Integer> tvListMap = new LinkedHashMap<>();
    tvListMap.put(first, first.rowCount());
    tvListMap.put(second, second.rowCount());
    assertVariantBatch(tvListMap, 4);
    assertVariantPointReader(tvListMap);
  }

  @Test
  public void testMultiMergeSortListBatch() throws IOException {
    AlignedTVList first = AlignedTVList.newAlignedList(new ArrayList<>(ACTUAL_TYPES));
    first.putAlignedValue(1, new Object[] {1000L, 7, binary("a")});
    first.putAlignedValue(3, new Object[] {3000L, null, binary("c")});
    AlignedTVList second = AlignedTVList.newAlignedList(new ArrayList<>(ACTUAL_TYPES));
    second.putAlignedValue(2, new Object[] {null, 8, null});
    second.putAlignedValue(4, new Object[] {4000L, 9, binary("d")});

    Map<TVList, Integer> tvListMap = new LinkedHashMap<>();
    tvListMap.put(first, first.rowCount());
    tvListMap.put(second, second.rowCount());
    assertVariantBatch(tvListMap, 4);
    assertVariantPointReader(tvListMap);
  }

  @Test
  public void testNonStreamingChunkBuildsVariantBatches() throws IOException {
    AlignedTVList list = AlignedTVList.newAlignedList(new ArrayList<>(ACTUAL_TYPES));
    list.putAlignedValue(1, new Object[] {1000L, 7, binary("a")});
    list.putAlignedValue(2, new Object[] {null, 8, null});
    list.putAlignedValue(3, new Object[] {3000L, null, binary("c")});
    Map<TVList, Integer> tvListMap = new LinkedHashMap<>();
    tvListMap.put(list, list.rowCount());

    AlignedReadOnlyMemChunk chunk = createChunk(tvListMap);
    chunk.setLogicalDataTypes(LOGICAL_TYPES);
    chunk.initChunkMetaFromTvLists(null);

    // The statistics stay those of the actual types; they are computed from the row-level type
    // tags.
    Statistics<? extends Serializable>[] statistics = chunk.getValuesStatisticsList().get(0);
    Assert.assertEquals(2L, statistics[0].getCount());
    Assert.assertEquals(1000L, statistics[0].getMinValue());
    Assert.assertEquals(3000L, statistics[0].getMaxValue());
    Assert.assertEquals(2L, statistics[1].getCount());
    Assert.assertEquals(7, statistics[1].getMinValue());
    Assert.assertEquals(8, statistics[1].getMaxValue());
    Assert.assertEquals(2L, statistics[2].getCount());
    Assert.assertEquals(binary("a"), statistics[2].getMinValue());
    Assert.assertEquals(binary("c"), statistics[2].getMaxValue());

    // The pre-built batch read by MemAlignedPageReader is already a VARIANT column.
    Assert.assertEquals(3, assertVariantBlock(chunk.getMemPointIterator().getBatch(0)));

    // So is the block a page reader produces from it.
    List<IPageReader> pageReaders = new MemAlignedChunkReader(chunk, null).loadPageReaderList();
    Assert.assertEquals(1, pageReaders.size());
    IPageReader pageReader = pageReaders.get(0);
    pageReader.initTsBlockBuilder(LOGICAL_TYPES, ACTUAL_TYPES);
    Assert.assertEquals(3, assertVariantBlock(pageReader.getAllSatisfiedData()));
  }

  private static void assertVariantBatch(Map<TVList, Integer> tvListMap, int expectedRows)
      throws IOException {
    MemPointIterator iterator = createIterator(tvListMap);
    List<TsBlock> blocks = new ArrayList<>();
    while (iterator.hasNextBatch()) {
      blocks.add(iterator.nextBatch());
    }
    int rowCount = 0;
    for (TsBlock block : blocks) {
      rowCount += assertVariantBlock(block);
    }
    Assert.assertEquals(expectedRows, rowCount);
  }

  private static int assertVariantBlock(TsBlock block) {
    Assert.assertEquals(TSDataType.VARIANT, block.getColumn(0).getDataType());
    Assert.assertEquals(TSDataType.INT32, block.getColumn(1).getDataType());
    Assert.assertEquals(TSDataType.VARIANT, block.getColumn(2).getDataType());
    for (int row = 0; row < block.getPositionCount(); row++) {
      Column timestampColumn = block.getColumn(0);
      if (timestampColumn.isNull(row)) {
        Assert.assertEquals(2L, block.getTimeByIndex(row));
      } else {
        VariantColumn timestampVariant = (VariantColumn) timestampColumn;
        Assert.assertEquals(TSDataType.TIMESTAMP, timestampVariant.getType(row));
        Assert.assertEquals(block.getTimeByIndex(row) * 1000L, timestampVariant.getLong(row));
      }
      Column stringColumn = block.getColumn(2);
      if (!stringColumn.isNull(row)) {
        VariantColumn stringVariant = (VariantColumn) stringColumn;
        Assert.assertEquals(TSDataType.STRING, stringVariant.getType(row));
      }
    }
    return block.getPositionCount();
  }

  /** The merge reader reads points one by one and writes them back by their own type tag. */
  private static void assertVariantPointReader(Map<TVList, Integer> tvListMap) throws IOException {
    MemPointIterator iterator = createIterator(tvListMap);
    int rowCount = 0;
    while (iterator.hasNextTimeValuePair()) {
      TimeValuePair pair = iterator.nextTimeValuePair();
      TsPrimitiveType[] vector = pair.getValue().getVector();
      boolean hasTimestamp = pair.getTimestamp() != 2L;
      if (hasTimestamp) {
        Assert.assertEquals(TSDataType.TIMESTAMP, vector[0].getDataType());
        Assert.assertEquals(pair.getTimestamp() * 1000L, vector[0].getLong());
      } else {
        Assert.assertNull(vector[0]);
      }
      if (vector[2] != null) {
        Assert.assertEquals(TSDataType.STRING, vector[2].getDataType());
      }
      rowCount++;
    }
    Assert.assertEquals(4, rowCount);
  }

  private static MemPointIterator createIterator(Map<TVList, Integer> tvListMap)
      throws IOException {
    AlignedReadOnlyMemChunk chunk = createChunk(tvListMap);
    chunk.initChunkMetaFromTVListsWithFakeStatistics();
    MemPointIterator iterator = chunk.createMemPointIterator(Ordering.ASC, null);
    iterator.setLogicalDataTypes(LOGICAL_TYPES);
    return iterator;
  }

  private static AlignedReadOnlyMemChunk createChunk(Map<TVList, Integer> tvListMap)
      throws IOException {
    AlignedReadOnlyMemChunk chunk =
        new AlignedReadOnlyMemChunk(
            fragmentInstanceContext,
            Arrays.asList(0, 1, 2),
            getMeasurementSchema(),
            tvListMap,
            Collections.emptyList(),
            Arrays.asList(
                Collections.emptyList(), Collections.emptyList(), Collections.emptyList()));
    chunk.sortTvLists();
    return chunk;
  }

  private static VectorMeasurementSchema getMeasurementSchema() {
    String[] measurements = new String[] {"vTs", "normal", "vStr"};
    TSEncoding[] encodings =
        new TSEncoding[] {TSEncoding.PLAIN, TSEncoding.PLAIN, TSEncoding.PLAIN};
    return new VectorMeasurementSchema(
        VECTOR_PLACEHOLDER,
        measurements,
        ACTUAL_TYPES.toArray(new TSDataType[0]),
        encodings,
        CompressionType.UNCOMPRESSED);
  }

  private static Binary binary(String value) {
    return new Binary(value, StandardCharsets.UTF_8);
  }
}
