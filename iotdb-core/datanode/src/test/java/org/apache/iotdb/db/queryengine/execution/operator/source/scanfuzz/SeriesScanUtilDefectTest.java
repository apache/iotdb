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

package org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz;

import org.apache.iotdb.commons.path.AlignedFullPath;
import org.apache.iotdb.commons.path.AlignedPath;
import org.apache.iotdb.commons.path.NonAlignedFullPath;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext;
import org.apache.iotdb.db.queryengine.execution.operator.source.AlignedSeriesScanUtil;
import org.apache.iotdb.db.queryengine.execution.operator.source.FileLoaderUtils;
import org.apache.iotdb.db.queryengine.execution.operator.source.SeriesScanUtil;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanFuzzDriver.Agg;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.FileNode;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.Model;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.Row;
import org.apache.iotdb.db.queryengine.plan.planner.plan.parameter.SeriesScanOptions;
import org.apache.iotdb.db.queryengine.plan.statement.component.Ordering;
import org.apache.iotdb.db.storageengine.dataregion.modification.DeletionPredicate;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.TableDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.TagPredicate.FullExactMatch;
import org.apache.iotdb.db.storageengine.dataregion.read.QueryDataSource;
import org.apache.iotdb.db.storageengine.dataregion.read.reader.chunk.MemChunkLoader;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.utils.datastructure.TVList;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.AbstractAlignedTimeSeriesMetadata;
import org.apache.tsfile.file.metadata.AlignedTimeSeriesMetadata;
import org.apache.tsfile.file.metadata.IMetadata;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.read.filter.basic.OperatorType;
import org.apache.tsfile.read.filter.factory.FilterFactory;
import org.apache.tsfile.read.filter.factory.TimeFilterApi;
import org.apache.tsfile.read.filter.factory.ValueFilterApi;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.addDiskChunk;
import static org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.create;
import static org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.page;
import static org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.ranges;
import static org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.row;
import static org.apache.iotdb.db.queryengine.plan.statement.component.Ordering.ASC;
import static org.apache.iotdb.db.queryengine.plan.statement.component.Ordering.DESC;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Minimal regression scenarios for {@link
 * org.apache.iotdb.db.queryengine.execution.operator.source.SeriesScanUtil} and the readers it
 * uses.
 *
 * <p>Each test spells its scenario out: which files hold which rows, what was deleted, and what a
 * correct scan returns. The expectations rest on three rules of the storage engine:
 *
 * <ul>
 *   <li>At one timestamp the newer writer wins: an unordered file over a sequence file, then the
 *       later file; inside an open file, a memory table over the flushed chunks.
 *   <li>The tree model drops a row whose queried values are all null; the table model keeps it.
 *   <li>Statistics may stand in for data only when they describe exactly the rows the data yields.
 * </ul>
 */
public class SeriesScanUtilDefectTest {

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // the rows a scan returns
  /////////////////////////////////////////////////////////////////////////////////////////////////

  @Test
  public void valueDeletionOfFlushingMemoryTableIsAppliedWhenMerged() throws IOException {
    // s0 of the memory table was deleted at 1 and 2 while the table was flushing
    SeriesScanScenario s = alignedTree();
    FileNode flushed = s.addFile(true, false, 1);
    addDiskChunk(flushed, page(row(2, 200L, null)));
    FileNode flushing = s.addFile(false, true, 2);
    s.addMemChunk(flushing, page(row(1, 10L, 1L), row(2, 20L, 2L)));
    flushing.memChunks.get(0).valueDeletions.get(0).addAll(ranges(1, 2));

    assertRows(s, row(1, null, 1L), row(2, 200L, 2L));
  }

  @Test
  public void valueDeletionOfMemoryTableIsAppliedWithTwoTVLists() throws IOException {
    SeriesScanScenario s = alignedTree();
    FileNode open = s.addFile(false, true, 1);
    s.addMemChunk(open, page(row(1, 10L, 1L)), page(row(2, 20L, 2L)));
    open.memChunks.get(0).valueDeletions.get(0).addAll(ranges(1, 2));

    assertRows(s, row(1, null, 1L), row(2, null, 2L));
  }

  @Test
  public void offsetDoesNotSkipAChunkThatOverlapsUnpackedData() throws IOException {
    // the sequence file at 1 and 2 was deleted entirely; the unordered file carries the newer
    // value at 2 and 3, so the rows are 2:20, 3:30, 4:4 and an offset of 2 leaves 4:4
    SeriesScanScenario s = overlappingAfterChunklessFile();
    s.offset = 2;
    s.limit = 2;

    assertRows(s, row(4, 4L));
  }

  @Test
  public void offsetCountsRowsWithoutValues() throws IOException {
    // s1 was deleted everywhere, which leaves row 2 without any value; the rows are 1, 3, 4, 5
    SeriesScanScenario s = alignedTree();
    FileNode file = s.addFile(true, false, 1);
    addDiskChunk(
        file,
        page(row(1, 1L, null), row(2, null, 2L), row(3, 3L, null)),
        page(row(4, 4L, null), row(5, 5L, null)));
    file.valueDeletions = s.noValueDeletions();
    file.valueDeletions.get(1).addAll(ranges(1, 5));
    s.offset = 3;
    s.limit = 5;

    assertRows(s, row(5, 5L, null));
  }

  @Test
  public void mergeSortMultiAlignedTVListSkipsDeletedRowsWithoutCorruptingNextRowDesc()
      throws IOException {
    SeriesScanScenario s = create(Model.ALIGNED_TREE, DESC, TSDataType.DOUBLE);
    FileNode open = s.addFile(false, true, 1);
    s.addMemChunk(open, page(row(29, 171.9), row(30, 199.4), row(34, 1.0)), page(row(32, 2.0)));
    open.memChunks.get(0).valueDeletions.get(0).addAll(ranges(32, 35));
    FileNode other = s.addFile(false, true, 2);
    s.addMemChunk(other, page(row(31, 5.0)));

    assertRows(s, row(31, 5.0), row(30, 199.4), row(29, 171.9));
  }

  @Test
  public void mergeSortMultiAlignedTVListSkipsDeletedRowsWithoutCorruptingNextRowAsc()
      throws IOException {
    SeriesScanScenario s = create(Model.ALIGNED_TREE, ASC, TSDataType.INT64);
    FileNode open = s.addFile(false, true, 1);
    s.addMemChunk(
        open, page(row(10, 1L), row(20, 2L), row(30, 3L)), page(row(15, 4L), row(25, 5L)));
    open.memChunks.get(0).valueDeletions.get(0).addAll(ranges(10, 15));

    assertRows(s, row(20, 2L), row(25, 5L), row(30, 3L));
  }

  @Test
  public void duplicateTimestampsInSingleAlignedTVListMergePerColumn() throws IOException {
    for (Ordering ordering : new Ordering[] {ASC, DESC}) {
      SeriesScanScenario s =
          create(Model.ALIGNED_TREE, ordering, TSDataType.INT64, TSDataType.INT64);
      FileNode open = s.addFile(false, true, 1);
      s.addMemChunk(open, page(row(1, 10L, null), row(1, null, 20L)));

      assertRows(s, row(1, 10L, 20L));
    }
  }

  @Test
  public void tvListIteratorResetReplaysDeletionsInAscAndDesc() {
    TVList tvList = TVList.newList(TSDataType.INT64);
    tvList.putLong(1, 10L);
    tvList.putLong(2, 20L);
    tvList.putLong(3, 30L);
    tvList.putLong(4, 40L);
    tvList.sort();
    List<TimeRange> deletions = ranges(2, 3);
    for (Ordering ordering : new Ordering[] {ASC, DESC}) {
      TVList.TVListIterator iterator =
          tvList.iterator(
              ordering, tvList.rowCount(), null, deletions, 0, TSEncoding.PLAIN, 10, null);
      List<Long> expected = ordering.isAscending() ? Arrays.asList(1L, 4L) : Arrays.asList(4L, 1L);
      assertEquals(expected, drainTimestamps(iterator));
      iterator.reset();
      assertEquals(expected, drainTimestamps(iterator));
    }
  }

  @Test
  public void singleSparseColumnOffsetSkipsWholeFileWithoutDecoding() throws IOException {
    SeriesScanScenario s = alignedTree();
    FileNode first = s.addFile(true, false, 1);
    List<Row> firstRows = new ArrayList<>();
    for (long t = 1; t <= 20; t++) {
      firstRows.add(t % 2 == 0 ? row(t, t, null) : row(t, null, t));
    }
    addDiskChunk(first, firstRows);
    FileNode second = s.addFile(true, false, 2);
    addDiskChunk(second, page(row(21, 21L, null), row(22, 22L, null), row(23, null, 23L)));
    s.queryColumns(0);
    s.offset = 10;
    s.limit = 1;

    List<Row> rows =
        SeriesScanScenarioRunner.runWithScan(
            s,
            true,
            (scan, ctx) -> {
              List<Row> result = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(scan, 1);
              assertEquals(
                  1L, ctx.getQueryStatistics().getPageReadersDecodeAlignedDiskCount().get());
              return result;
            });
    assertEquals(Collections.singletonList(row(21, 21L)).toString(), rows.toString());
  }

  @Test
  public void disjointValueRangesUseFileStatisticsForCountTime() throws IOException {
    SeriesScanScenario s = alignedTree();
    FileNode file = s.addFile(true, false, 1);
    List<Row> rows = new ArrayList<>();
    for (long t = 1; t <= 10; t++) {
      rows.add(row(t, t, null));
    }
    for (long t = 11; t <= 20; t++) {
      rows.add(row(t, null, t));
    }
    addDiskChunk(file, rows);

    SeriesScanScenarioRunner.runWithScan(
        s,
        false,
        (scan, ctx) -> {
          assertTrue(scan.hasNextFile().orElse(false));
          assertTrue(scan.canUseCurrentFileTimeStatistics());
          assertEquals(20L, scan.currentFileTimeStatistics().getCount());
          assertEquals(0L, ctx.getQueryStatistics().getPageReadersDecodeAlignedDiskCount().get());
          return null;
        });
    assertAggregate(s, SeriesScanScenarioRunner.expectedAggregate(s));
  }

  @Test
  public void modifiedAlignedPagePreservesLimitFastPathWhenFilterColumnIsUnaffected()
      throws IOException {
    SeriesScanScenario unaffected = alignedTree();
    FileNode file1 = unaffected.addFile(true, false, 1);
    List<Row> rows = new ArrayList<>();
    for (long t = 1; t <= 50; t++) {
      rows.add(row(t, t, t));
    }
    addDiskChunk(file1, rows);
    file1.valueDeletions = unaffected.noValueDeletions();
    file1.valueDeletions.get(1).addAll(ranges(1, 1));
    CountingFilter unaffectedFilter =
        new CountingFilter(ValueFilterApi.gt(0, 0L, TSDataType.INT64));
    unaffected.pushDownFilter = unaffectedFilter;
    unaffected.limit = 1;

    assertRows(unaffected, row(1, 1L, null));
    assertEquals(0, unaffectedFilter.tsBlockEvaluations.get());

    SeriesScanScenario affected = alignedTree();
    FileNode file2 = affected.addFile(true, false, 1);
    addDiskChunk(file2, rows);
    file2.valueDeletions = affected.noValueDeletions();
    file2.valueDeletions.get(0).addAll(ranges(1, 1));
    CountingFilter affectedFilter = new CountingFilter(ValueFilterApi.gt(0, 0L, TSDataType.INT64));
    affected.pushDownFilter = affectedFilter;
    affected.limit = 1;

    assertRows(affected, row(2, 2L, 2L));
    assertEquals(1, affectedFilter.tsBlockEvaluations.get());
  }

  @Test
  public void alteredDataTypeToStringReevaluatesPushDownPredicateAndPreservesUnaffectedLimit()
      throws Exception {
    // s0 is written as INT32 with extrema [1, 100]; as STRING, both "1" and "100" sort before "2",
    // so StringNotEq("2").allSatisfy(...) returns true against the pre-alteration numeric stats.
    SeriesScanScenario stored = create(Model.ALIGNED_TREE, ASC, TSDataType.INT32, TSDataType.INT32);
    FileNode file = stored.addFile(true, false, 1);
    addDiskChunk(file, page(row(1, 1, 10), row(2, 2, 20), row(3, 100, 30)));

    FragmentInstanceContext context =
        FragmentInstanceContext.createFragmentInstanceContextForCompaction(999997L);
    context.setIgnoreAllNullRows(true);
    try (SeriesScanMaterializer.Handle handle =
        SeriesScanMaterializer.materialize(stored, context)) {
      List<String> measurements = Arrays.asList("s0", "s1");
      List<IMeasurementSchema> alteredSchemas =
          Arrays.asList(
              new MeasurementSchema("s0", TSDataType.STRING),
              new MeasurementSchema("s1", TSDataType.INT32));
      AlignedFullPath alteredPath =
          new AlignedFullPath(SeriesScanMaterializer.DEVICE_ID, measurements, alteredSchemas);

      CountingFilter notEq2 =
          new CountingFilter(
              ValueFilterApi.notEq(
                  0, new Binary("2", TSFileConfig.STRING_CHARSET), TSDataType.STRING));
      SeriesScanOptions.Builder notEqOptions = new SeriesScanOptions.Builder();
      notEqOptions.withAllSensors(new HashSet<>(measurements));
      notEqOptions.withPushDownFilter(notEq2);

      AlignedSeriesScanUtil alteredScan =
          new AlignedSeriesScanUtil(alteredPath, ASC, notEqOptions.build(), context);
      alteredScan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> filteredRows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(alteredScan, 2);
      assertEquals(
          Arrays.asList(
                  row(1, new Binary("1", TSFileConfig.STRING_CHARSET), 10),
                  row(3, new Binary("100", TSFileConfig.STRING_CHARSET), 30))
              .toString(),
          filteredRows.toString());
      assertEquals(1, notEq2.tsBlockEvaluations.get());

      // Predicate on the unaffected INT32 column s1 keeps the LIMIT fast path intact.
      CountingFilter s1Gt0 = new CountingFilter(ValueFilterApi.gt(1, 0, TSDataType.INT32));
      SeriesScanOptions.Builder limitOptions = new SeriesScanOptions.Builder();
      limitOptions.withAllSensors(new HashSet<>(measurements));
      limitOptions.withPushDownFilter(s1Gt0);
      limitOptions.withPushDownLimit(1L);

      AlignedSeriesScanUtil limitScan =
          new AlignedSeriesScanUtil(alteredPath, ASC, limitOptions.build(), context);
      limitScan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> limitedRows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(limitScan, 2);
      assertEquals(
          Collections.singletonList(row(1, new Binary("1", TSFileConfig.STRING_CHARSET), 10))
              .toString(),
          limitedRows.toString());
      assertEquals(0, s1Gt0.tsBlockEvaluations.get());
    }
  }

  @Test
  public void alteredBooleanDataTypeToStringReevaluatesPushDownPredicateAndPreservesUnaffected()
      throws Exception {
    // s0 is written as BOOLEAN (whose BooleanStatistics throws on getMinValue()). Querying s0 as
    // STRING with a pushed-down STRING predicate must check type validity before calling
    // allSatisfy(pageReader), while unaffected INT32 predicates still keep the LIMIT fast path.
    SeriesScanScenario stored =
        create(Model.ALIGNED_TREE, ASC, TSDataType.BOOLEAN, TSDataType.INT32);
    FileNode file = stored.addFile(true, false, 1);
    addDiskChunk(file, page(row(1, true, 10), row(2, false, 20), row(3, true, 30)));

    FragmentInstanceContext context =
        FragmentInstanceContext.createFragmentInstanceContextForCompaction(999996L);
    context.setIgnoreAllNullRows(true);
    try (SeriesScanMaterializer.Handle handle =
        SeriesScanMaterializer.materialize(stored, context)) {
      List<String> measurements = Arrays.asList("s0", "s1");
      List<IMeasurementSchema> alteredSchemas =
          Arrays.asList(
              new MeasurementSchema("s0", TSDataType.STRING),
              new MeasurementSchema("s1", TSDataType.INT32));
      AlignedFullPath alteredPath =
          new AlignedFullPath(SeriesScanMaterializer.DEVICE_ID, measurements, alteredSchemas);

      CountingFilter notEqFalse =
          new CountingFilter(
              ValueFilterApi.notEq(
                  0, new Binary("false", TSFileConfig.STRING_CHARSET), TSDataType.STRING));
      SeriesScanOptions.Builder notEqOptions = new SeriesScanOptions.Builder();
      notEqOptions.withAllSensors(new HashSet<>(measurements));
      notEqOptions.withPushDownFilter(notEqFalse);

      AlignedSeriesScanUtil notEqScan =
          new AlignedSeriesScanUtil(alteredPath, ASC, notEqOptions.build(), context);
      notEqScan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> notEqRows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(notEqScan, 2);
      assertEquals(
          Arrays.asList(
                  row(1, new Binary("true", TSFileConfig.STRING_CHARSET), 10),
                  row(3, new Binary("true", TSFileConfig.STRING_CHARSET), 30))
              .toString(),
          notEqRows.toString());
      assertEquals(1, notEqFalse.tsBlockEvaluations.get());

      // Equality on altered BOOLEAN -> STRING must also avoid BooleanStatistics.getMinValue().
      CountingFilter eqTrue =
          new CountingFilter(
              ValueFilterApi.eq(
                  0, new Binary("true", TSFileConfig.STRING_CHARSET), TSDataType.STRING));
      SeriesScanOptions.Builder eqOptions = new SeriesScanOptions.Builder();
      eqOptions.withAllSensors(new HashSet<>(measurements));
      eqOptions.withPushDownFilter(eqTrue);

      AlignedSeriesScanUtil eqScan =
          new AlignedSeriesScanUtil(alteredPath, ASC, eqOptions.build(), context);
      eqScan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> eqRows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(eqScan, 2);
      assertEquals(
          Arrays.asList(
                  row(1, new Binary("true", TSFileConfig.STRING_CHARSET), 10),
                  row(3, new Binary("true", TSFileConfig.STRING_CHARSET), 30))
              .toString(),
          eqRows.toString());
      assertEquals(1, eqTrue.tsBlockEvaluations.get());

      // Predicate on unaffected INT32 column s1 retains the early-stop LIMIT fast path.
      CountingFilter s1Gt0 = new CountingFilter(ValueFilterApi.gt(1, 0, TSDataType.INT32));
      SeriesScanOptions.Builder limitOptions = new SeriesScanOptions.Builder();
      limitOptions.withAllSensors(new HashSet<>(measurements));
      limitOptions.withPushDownFilter(s1Gt0);
      limitOptions.withPushDownLimit(1L);

      AlignedSeriesScanUtil limitScan =
          new AlignedSeriesScanUtil(alteredPath, ASC, limitOptions.build(), context);
      limitScan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> limitedRows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(limitScan, 2);
      assertEquals(
          Collections.singletonList(row(1, new Binary("true", TSFileConfig.STRING_CHARSET), 10))
              .toString(),
          limitedRows.toString());
      assertEquals(0, s1Gt0.tsBlockEvaluations.get());

      // Compound AND whose left branch (s1 >= 20) does not allSatisfy this page must still detect
      // the altered BOOLEAN column s0 on the right branch rather than short-circuiting.
      Filter shortCircuitAnd =
          FilterFactory.and(
              ValueFilterApi.gtEq(1, 20, TSDataType.INT32),
              ValueFilterApi.notEq(
                  0, new Binary("false", TSFileConfig.STRING_CHARSET), TSDataType.STRING));
      SeriesScanOptions.Builder andOptions = new SeriesScanOptions.Builder();
      andOptions.withAllSensors(new HashSet<>(measurements));
      andOptions.withPushDownFilter(shortCircuitAnd);

      AlignedSeriesScanUtil andScan =
          new AlignedSeriesScanUtil(alteredPath, ASC, andOptions.build(), context);
      andScan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> andRows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(andScan, 2);
      assertEquals(
          Collections.singletonList(row(3, new Binary("true", TSFileConfig.STRING_CHARSET), 30))
              .toString(),
          andRows.toString());
    }

    // Compound filter combining a value-deleted column (s1) and an altered BOOLEAN column (s0)
    // must never invoke BooleanStatistics.getMinValue() on the second pass either.
    SeriesScanScenario compound =
        create(Model.ALIGNED_TREE, ASC, TSDataType.BOOLEAN, TSDataType.INT32);
    FileNode deletedFile = compound.addFile(true, false, 1);
    addDiskChunk(deletedFile, page(row(1, true, 10), row(2, false, 20), row(3, true, 30)));
    deletedFile.valueDeletions = compound.noValueDeletions();
    deletedFile.valueDeletions.get(1).addAll(ranges(1, 1));
    FragmentInstanceContext compoundContext =
        FragmentInstanceContext.createFragmentInstanceContextForCompaction(999995L);
    compoundContext.setIgnoreAllNullRows(true);
    try (SeriesScanMaterializer.Handle handle =
        SeriesScanMaterializer.materialize(compound, compoundContext)) {
      List<String> measurements = Arrays.asList("s0", "s1");
      List<IMeasurementSchema> alteredSchemas =
          Arrays.asList(
              new MeasurementSchema("s0", TSDataType.STRING),
              new MeasurementSchema("s1", TSDataType.INT32));
      AlignedFullPath alteredPath =
          new AlignedFullPath(SeriesScanMaterializer.DEVICE_ID, measurements, alteredSchemas);
      Filter compoundFilter =
          FilterFactory.and(
              ValueFilterApi.gt(1, 0, TSDataType.INT32),
              ValueFilterApi.notEq(
                  0, new Binary("false", TSFileConfig.STRING_CHARSET), TSDataType.STRING));
      SeriesScanOptions.Builder options = new SeriesScanOptions.Builder();
      options.withAllSensors(new HashSet<>(measurements));
      options.withPushDownFilter(compoundFilter);

      AlignedSeriesScanUtil scan =
          new AlignedSeriesScanUtil(alteredPath, ASC, options.build(), compoundContext);
      scan.initQueryDataSource(new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> rows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(scan, 2);
      assertEquals(
          Collections.singletonList(row(3, new Binary("true", TSFileConfig.STRING_CHARSET), 30))
              .toString(),
          rows.toString());
    }
  }

  @Test
  public void zeroOffsetSkipsPaginationStatisticsOnSparseAlignedScan() throws Exception {
    int columnCount = 64;
    int pageCount = 16;
    int rowsPerPage = 64;
    TSDataType[] types = new TSDataType[columnCount];
    Arrays.fill(types, TSDataType.INT64);
    SeriesScanScenario s = create(Model.ALIGNED_TREE, ASC, types);
    FileNode file = s.addFile(true, false, 1);
    SeriesScanScenario.Source chunk = addDiskChunk(file);
    long time = 1;
    for (int p = 0; p < pageCount; p++) {
      chunk.startNewPage();
      for (int r = 0; r < rowsPerPage; r++) {
        Object[] values = new Object[columnCount];
        values[(int) ((time - 1) % columnCount)] = time;
        chunk.addRow(new Row(time, values));
        time++;
      }
    }

    FragmentInstanceContext context =
        FragmentInstanceContext.createFragmentInstanceContextForCompaction(999998L);
    context.setIgnoreAllNullRows(true);
    try (SeriesScanMaterializer.Handle handle = SeriesScanMaterializer.materialize(s, context)) {
      AtomicInteger zeroOffsetStatsChecks = new AtomicInteger();
      SeriesScanOptions.Builder zeroOffsetOptions = new SeriesScanOptions.Builder();
      zeroOffsetOptions.withAllSensors(new HashSet<>(handle.measurements()));
      AlignedSeriesScanUtil zeroOffsetScan =
          new AlignedSeriesScanUtil(
              (AlignedFullPath) handle.path, ASC, zeroOffsetOptions.build(), context) {
            @Override
            protected boolean canUseTimeStatistics(IMetadata metadata) {
              zeroOffsetStatsChecks.incrementAndGet();
              return super.canUseTimeStatistics(metadata);
            }
          };
      zeroOffsetScan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> allRows =
          SeriesScanFuzzDriver.scanLikeSeriesScanOperator(zeroOffsetScan, columnCount);
      assertEquals(pageCount * rowsPerPage, allRows.size());
      assertEquals(0, zeroOffsetStatsChecks.get());

      // Sanity check: a non-zero OFFSET still exercises the pagination statistics path.
      AtomicInteger nonZeroOffsetStatsChecks = new AtomicInteger();
      SeriesScanOptions.Builder nonZeroOffsetOptions = new SeriesScanOptions.Builder();
      nonZeroOffsetOptions.withAllSensors(new HashSet<>(handle.measurements()));
      nonZeroOffsetOptions.withPushDownOffset(10L);
      nonZeroOffsetOptions.withPushDownLimit(5L);
      AlignedSeriesScanUtil nonZeroOffsetScan =
          new AlignedSeriesScanUtil(
              (AlignedFullPath) handle.path, ASC, nonZeroOffsetOptions.build(), context) {
            @Override
            protected boolean canUseTimeStatistics(IMetadata metadata) {
              nonZeroOffsetStatsChecks.incrementAndGet();
              return super.canUseTimeStatistics(metadata);
            }
          };
      nonZeroOffsetScan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> pagedRows =
          SeriesScanFuzzDriver.scanLikeSeriesScanOperator(nonZeroOffsetScan, columnCount);
      assertEquals(5, pagedRows.size());
      assertEquals(11L, pagedRows.get(0).time);
      assertTrue(nonZeroOffsetStatsChecks.get() > 0);
    }
  }

  @Test
  public void alignedTimeStatisticsRejectAllNullQueriedColumns() throws IOException {
    SeriesScanScenario s = alignedTree();
    FileNode file = s.addFile(true, false, 1);
    addDiskChunk(file, page(row(1, null, 1L), row(2, null, 2L)));
    s.queryColumns(0);

    assertAggregate(s, aggregate(TSDataType.INT64));

    // Also verify directly when an aligned metadata object has measurementCount > 0 and all
    // queried columns are null/empty (nonNullCount == 0): must reject rather than returning the
    // unprojected timeStatistics count.
    Statistics<? extends Serializable> timeStats = Statistics.getStatsByType(TSDataType.VECTOR);
    timeStats.update(1L);
    timeStats.update(2L);
    TimeseriesMetadata timeMeta = new TimeseriesMetadata();
    timeMeta.setMeasurementId("");
    timeMeta.setTsDataType(TSDataType.VECTOR);
    timeMeta.setStatistics(timeStats);
    AlignedTimeSeriesMetadata allNullMetadata =
        new AlignedTimeSeriesMetadata(timeMeta, Collections.singletonList(null));

    MeasurementSchema s0Schema = new MeasurementSchema("s0", TSDataType.INT64);
    AlignedFullPath path =
        new AlignedFullPath(
            SeriesScanMaterializer.DEVICE_ID,
            Collections.singletonList("s0"),
            Collections.singletonList(s0Schema));
    FragmentInstanceContext context =
        FragmentInstanceContext.createFragmentInstanceContextForCompaction(999999L);
    context.setIgnoreAllNullRows(true);
    SeriesScanOptions.Builder optionsBuilder = new SeriesScanOptions.Builder();
    optionsBuilder.withAllSensors(Collections.singleton("s0"));
    AlignedSeriesScanUtil scanUtil =
        new AlignedSeriesScanUtil(path, ASC, optionsBuilder.build(), context) {
          @Override
          protected AbstractAlignedTimeSeriesMetadata loadTimeSeriesMetadata(
              TsFileResource resource, boolean isSeq) {
            return allNullMetadata;
          }
        };
    TsFileResource dummyResource = new TsFileResource(new File("1-1-0-0.tsfile"));
    dummyResource.updateStartTime(SeriesScanMaterializer.DEVICE_ID, 1L);
    dummyResource.updateEndTime(SeriesScanMaterializer.DEVICE_ID, 2L);
    scanUtil.initQueryDataSource(
        new QueryDataSource(Collections.singletonList(dummyResource), Collections.emptyList()));

    assertTrue(scanUtil.hasNextFile().orElse(false));
    assertFalse(scanUtil.canUseCurrentFileTimeStatistics());
  }

  @Test
  public void pushDownFilterIsAppliedToDeletedValues() throws IOException {
    // the table model keeps the row at 2 once its only value is deleted, and a null is not
    // "!= 173"
    SeriesScanScenario s = create(Model.ALIGNED_TABLE, ASC, TSDataType.INT64);
    FileNode file = s.addFile(true, false, 1);
    addDiskChunk(file, page(row(1, 10L), row(2, 20L), row(3, 30L)));
    file.valueDeletions = s.noValueDeletions();
    file.valueDeletions.get(0).addAll(ranges(2, 2));
    s.pushDownFilter = ValueFilterApi.notEq(0, 173L, TSDataType.INT64);

    assertRows(s, row(1, 10L), row(3, 30L));
  }

  @Test
  public void alteredNonAlignedDataTypeToStringReevaluatesPushDownPredicate() throws Exception {
    // Non-aligned INT32 -> STRING: [1, 2, 100] with WHERE s0 != '2' and WHERE s0 < '2'.
    SeriesScanScenario storedInt = create(Model.NON_ALIGNED, ASC, TSDataType.INT32);
    FileNode intFile = storedInt.addFile(true, false, 1);
    addDiskChunk(intFile, page(row(1, 1), row(2, 2), row(3, 100)));

    FragmentInstanceContext intContext =
        FragmentInstanceContext.createFragmentInstanceContextForCompaction(999994L);
    try (SeriesScanMaterializer.Handle handle =
        SeriesScanMaterializer.materialize(storedInt, intContext)) {
      NonAlignedFullPath alteredPath =
          new NonAlignedFullPath(
              SeriesScanMaterializer.DEVICE_ID, new MeasurementSchema("s0", TSDataType.STRING));

      CountingFilter notEq2 =
          new CountingFilter(
              ValueFilterApi.notEq(
                  0, new Binary("2", TSFileConfig.STRING_CHARSET), TSDataType.STRING));
      SeriesScanOptions.Builder notEqOptions = new SeriesScanOptions.Builder();
      notEqOptions.withAllSensors(Collections.singleton("s0"));
      notEqOptions.withPushDownFilter(notEq2);
      SeriesScanUtil notEqScan =
          new SeriesScanUtil(alteredPath, ASC, notEqOptions.build(), intContext);
      notEqScan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> notEqRows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(notEqScan, 1);
      assertEquals(
          Arrays.asList(
                  row(1, new Binary("1", TSFileConfig.STRING_CHARSET)),
                  row(3, new Binary("100", TSFileConfig.STRING_CHARSET)))
              .toString(),
          notEqRows.toString());
      assertEquals(1, notEq2.tsBlockEvaluations.get());

      // DESC + LIMIT/OFFSET on non-aligned altered column.
      SeriesScanOptions.Builder descOptions = new SeriesScanOptions.Builder();
      descOptions.withAllSensors(Collections.singleton("s0"));
      descOptions.withPushDownFilter(
          ValueFilterApi.lt(0, new Binary("2", TSFileConfig.STRING_CHARSET), TSDataType.STRING));
      descOptions.withPushDownLimit(1L);
      descOptions.withPushDownOffset(1L);
      SeriesScanUtil descScan =
          new SeriesScanUtil(alteredPath, DESC, descOptions.build(), intContext);
      descScan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> descRows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(descScan, 1);
      assertEquals(
          Collections.singletonList(row(1, new Binary("1", TSFileConfig.STRING_CHARSET)))
              .toString(),
          descRows.toString());
    }

    // Non-aligned BOOLEAN -> STRING: must not throw BooleanStatistics.getMinValue() (724 error).
    SeriesScanScenario storedBool = create(Model.NON_ALIGNED, ASC, TSDataType.BOOLEAN);
    FileNode boolFile = storedBool.addFile(true, false, 1);
    addDiskChunk(boolFile, page(row(1, true), row(2, false), row(3, true)));

    FragmentInstanceContext boolContext =
        FragmentInstanceContext.createFragmentInstanceContextForCompaction(999993L);
    try (SeriesScanMaterializer.Handle handle =
        SeriesScanMaterializer.materialize(storedBool, boolContext)) {
      NonAlignedFullPath alteredPath =
          new NonAlignedFullPath(
              SeriesScanMaterializer.DEVICE_ID, new MeasurementSchema("s0", TSDataType.STRING));

      Filter notEqFalse =
          ValueFilterApi.notEq(
              0, new Binary("false", TSFileConfig.STRING_CHARSET), TSDataType.STRING);
      SeriesScanOptions.Builder notEqOptions = new SeriesScanOptions.Builder();
      notEqOptions.withAllSensors(Collections.singleton("s0"));
      notEqOptions.withPushDownFilter(notEqFalse);
      SeriesScanUtil notEqScan =
          new SeriesScanUtil(alteredPath, ASC, notEqOptions.build(), boolContext);
      notEqScan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> notEqRows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(notEqScan, 1);
      assertEquals(
          Arrays.asList(
                  row(1, new Binary("true", TSFileConfig.STRING_CHARSET)),
                  row(3, new Binary("true", TSFileConfig.STRING_CHARSET)))
              .toString(),
          notEqRows.toString());

      // Compound TimeFilter AND altered value filter must not short-circuit on time >= 2.
      Filter timeAndValue = FilterFactory.and(TimeFilterApi.gtEq(2L), notEqFalse);
      SeriesScanOptions.Builder compoundOptions = new SeriesScanOptions.Builder();
      compoundOptions.withAllSensors(Collections.singleton("s0"));
      compoundOptions.withPushDownFilter(timeAndValue);
      SeriesScanUtil compoundScan =
          new SeriesScanUtil(alteredPath, ASC, compoundOptions.build(), boolContext);
      compoundScan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> compoundRows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(compoundScan, 1);
      assertEquals(
          Collections.singletonList(row(3, new Binary("true", TSFileConfig.STRING_CHARSET)))
              .toString(),
          compoundRows.toString());
    }
  }

  @Test
  public void tableRowDeletionKeepsPushDownFastPathWhenCoveredByTimeDeletions() throws Exception {
    int totalRows = 100;
    // Case 1: single native row-level TableDeletionEntry [10, 20] applies to both time and all
    // value columns and keeps the statistics fast path.
    SeriesScanScenario coveredSingle =
        create(Model.ALIGNED_TABLE, ASC, TSDataType.INT64, TSDataType.INT64);
    FileNode singleFile = coveredSingle.addFile(true, false, 1);
    SeriesScanScenario.Source singleChunk = addDiskChunk(singleFile);
    for (int t = 1; t <= totalRows; t++) {
      singleChunk.addRow(row(t, (long) t, (long) (t * 10)));
    }
    singleFile.timeDeletions = ranges(10, 20);

    FragmentInstanceContext context =
        FragmentInstanceContext.createFragmentInstanceContextForCompaction(999992L);
    context.setIgnoreAllNullRows(false);
    try (SeriesScanMaterializer.Handle handle =
        SeriesScanMaterializer.materialize(coveredSingle, context)) {
      List<ModEntry> timeMods =
          context.getPathModifications(
              handle.seqResources().get(0), handle.deviceId, AlignedPath.VECTOR_PLACEHOLDER);
      assertEquals(1, timeMods.size());
      assertTrue(timeMods.get(0) instanceof TableDeletionEntry);

      CountingFilter s0GtEq0 = new CountingFilter(ValueFilterApi.gtEq(0, 0L, TSDataType.INT64));
      SeriesScanOptions.Builder options = new SeriesScanOptions.Builder();
      options.withAllSensors(new HashSet<>(handle.measurements()));
      options.withPushDownFilter(s0GtEq0);

      AlignedSeriesScanUtil scan =
          new AlignedSeriesScanUtil((AlignedFullPath) handle.path, ASC, options.build(), context);
      scan.initQueryDataSource(new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> rows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(scan, 2);
      assertEquals(totalRows - 11, rows.size());
      assertEquals(0, s0GtEq0.tsBlockEvaluations.get());
    }

    // Case 2: two adjacent row-deletion intervals [10, 15] and [16, 20] with distinct predicates
    // stay unmerged in time modifications while covering value deletion [10, 20].
    SeriesScanScenario coveredSplit =
        create(Model.ALIGNED_TABLE, ASC, TSDataType.INT64, TSDataType.INT64);
    FileNode splitFile = coveredSplit.addFile(true, false, 1);
    SeriesScanScenario.Source splitChunk = addDiskChunk(splitFile);
    for (int t = 1; t <= totalRows; t++) {
      splitChunk.addRow(row(t, (long) t, (long) (t * 10)));
    }
    splitFile.extraMods.add(
        new TableDeletionEntry(
            new DeletionPredicate(SeriesScanMaterializer.TABLE_NAME), new TimeRange(10, 15)));
    splitFile.extraMods.add(
        new TableDeletionEntry(
            new DeletionPredicate(
                SeriesScanMaterializer.TABLE_NAME,
                new FullExactMatch(SeriesScanMaterializer.TABLE_DEVICE_ID)),
            new TimeRange(16, 20)));
    splitFile.valueDeletions = coveredSplit.noValueDeletions();
    splitFile.valueDeletions.get(0).addAll(ranges(10, 20));

    FragmentInstanceContext splitContext =
        FragmentInstanceContext.createFragmentInstanceContextForCompaction(999991L);
    splitContext.setIgnoreAllNullRows(false);
    try (SeriesScanMaterializer.Handle handle =
        SeriesScanMaterializer.materialize(coveredSplit, splitContext)) {
      List<ModEntry> splitTimeMods =
          splitContext.getPathModifications(
              handle.seqResources().get(0), handle.deviceId, AlignedPath.VECTOR_PLACEHOLDER);
      assertEquals(2, splitTimeMods.size());

      CountingFilter s0GtEq0 = new CountingFilter(ValueFilterApi.gtEq(0, 0L, TSDataType.INT64));
      SeriesScanOptions.Builder options = new SeriesScanOptions.Builder();
      options.withAllSensors(new HashSet<>(handle.measurements()));
      options.withPushDownFilter(s0GtEq0);

      AlignedSeriesScanUtil scan =
          new AlignedSeriesScanUtil(
              (AlignedFullPath) handle.path, ASC, options.build(), splitContext);
      scan.initQueryDataSource(new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> rows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(scan, 2);
      assertEquals(totalRows - 11, rows.size());
      assertEquals(0, s0GtEq0.tsBlockEvaluations.get());
    }

    // Case 3: value deletions extending outside page bounds [10, 100] are clipped to the page and
    // remain covered by in-page row deletions [10, 20] and [90, 100].
    SeriesScanScenario clipped =
        create(Model.ALIGNED_TABLE, ASC, TSDataType.INT64, TSDataType.INT64);
    FileNode clippedFile = clipped.addFile(true, false, 1);
    SeriesScanScenario.Source clippedChunk = addDiskChunk(clippedFile);
    for (int t = 10; t <= totalRows; t++) {
      clippedChunk.addRow(row(t, (long) t, (long) (t * 10)));
    }
    clippedFile.timeDeletions = ranges(10, 20, 90, 100);
    clippedFile.valueDeletions = clipped.noValueDeletions();
    clippedFile.valueDeletions.get(0).addAll(ranges(0, 20, 90, 120));

    FragmentInstanceContext clippedContext =
        FragmentInstanceContext.createFragmentInstanceContextForCompaction(999989L);
    clippedContext.setIgnoreAllNullRows(false);
    try (SeriesScanMaterializer.Handle handle =
        SeriesScanMaterializer.materialize(clipped, clippedContext)) {
      CountingFilter s0GtEq0 = new CountingFilter(ValueFilterApi.gtEq(0, 0L, TSDataType.INT64));
      SeriesScanOptions.Builder options = new SeriesScanOptions.Builder();
      options.withAllSensors(new HashSet<>(handle.measurements()));
      options.withPushDownFilter(s0GtEq0);

      AlignedSeriesScanUtil scan =
          new AlignedSeriesScanUtil(
              (AlignedFullPath) handle.path, ASC, options.build(), clippedContext);
      scan.initQueryDataSource(new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> rows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(scan, 2);
      assertEquals(69, rows.size());
      assertEquals(0, s0GtEq0.tsBlockEvaluations.get());
    }

    // Case 4: partial coverage (row deletion [10, 15] + column deletion [10, 20]) leaves s0 null on
    // surviving rows [16, 20], so s0 != 999 must fall back and exclude rows [16, 20], whereas
    // s1 >= 0 (covered s1) keeps the fast path and returns all 94 surviving rows.
    SeriesScanScenario partial =
        create(Model.ALIGNED_TABLE, ASC, TSDataType.INT64, TSDataType.INT64);
    FileNode partialFile = partial.addFile(true, false, 1);
    SeriesScanScenario.Source partialChunk = addDiskChunk(partialFile);
    for (int t = 1; t <= totalRows; t++) {
      partialChunk.addRow(row(t, (long) t, (long) (t * 10)));
    }
    partialFile.timeDeletions = ranges(10, 15);
    partialFile.valueDeletions = partial.noValueDeletions();
    partialFile.valueDeletions.get(0).addAll(ranges(10, 20));

    FragmentInstanceContext partialContext =
        FragmentInstanceContext.createFragmentInstanceContextForCompaction(999990L);
    partialContext.setIgnoreAllNullRows(false);
    try (SeriesScanMaterializer.Handle handle =
        SeriesScanMaterializer.materialize(partial, partialContext)) {
      CountingFilter s0NotEq999 =
          new CountingFilter(ValueFilterApi.notEq(0, 999L, TSDataType.INT64));
      SeriesScanOptions.Builder options = new SeriesScanOptions.Builder();
      options.withAllSensors(new HashSet<>(handle.measurements()));
      options.withPushDownFilter(s0NotEq999);

      AlignedSeriesScanUtil scan =
          new AlignedSeriesScanUtil(
              (AlignedFullPath) handle.path, ASC, options.build(), partialContext);
      scan.initQueryDataSource(new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> rows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(scan, 2);
      assertEquals(totalRows - 11, rows.size());
      assertEquals(1, s0NotEq999.tsBlockEvaluations.get());

      CountingFilter s1GtEq0 = new CountingFilter(ValueFilterApi.gtEq(1, 0L, TSDataType.INT64));
      SeriesScanOptions.Builder s1Options = new SeriesScanOptions.Builder();
      s1Options.withAllSensors(new HashSet<>(handle.measurements()));
      s1Options.withPushDownFilter(s1GtEq0);

      AlignedSeriesScanUtil s1Scan =
          new AlignedSeriesScanUtil(
              (AlignedFullPath) handle.path, ASC, s1Options.build(), partialContext);
      s1Scan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> s1Rows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(s1Scan, 2);
      assertEquals(totalRows - 6, s1Rows.size());
      assertEquals(0, s1GtEq0.tsBlockEvaluations.get());
    }
  }

  @Test
  public void manyDisjointTableRowDeletionsKeepPushDownFastPath() throws Exception {
    int totalRows = 10_000;
    int columnCount = 10;
    int disjointDeletions = 4_000;
    TSDataType[] types = new TSDataType[columnCount];
    Arrays.fill(types, TSDataType.INT64);

    SeriesScanScenario scenario = create(Model.ALIGNED_TABLE, ASC, types);
    FileNode file = scenario.addFile(true, false, 1);
    SeriesScanScenario.Source chunk = addDiskChunk(file);
    for (int t = 0; t < totalRows; t++) {
      Object[] values = new Object[columnCount];
      for (int c = 0; c < columnCount; c++) {
        values[c] = (long) (t * 10 + c);
      }
      chunk.addRow(new Row(t, values));
    }
    List<TimeRange> evenRowDeletes = new ArrayList<>(disjointDeletions);
    for (int i = 0; i < disjointDeletions; i++) {
      long evenTime = i * 2L;
      evenRowDeletes.add(new TimeRange(evenTime, evenTime));
    }
    file.timeDeletions = evenRowDeletes;

    FragmentInstanceContext coveredContext =
        FragmentInstanceContext.createFragmentInstanceContextForCompaction(999988L);
    coveredContext.setIgnoreAllNullRows(false);
    try (SeriesScanMaterializer.Handle handle =
        SeriesScanMaterializer.materialize(scenario, coveredContext)) {
      TsFileResource resource = handle.seqResources().get(0);
      assertEquals(
          disjointDeletions,
          coveredContext
              .getPathModifications(resource, handle.deviceId, AlignedPath.VECTOR_PLACEHOLDER)
              .size());
      assertEquals(
          disjointDeletions,
          coveredContext.getPathModifications(resource, handle.deviceId, "s0").size());

      SeriesScanOptions.Builder limitOneOptions = new SeriesScanOptions.Builder();
      limitOneOptions.withAllSensors(new HashSet<>(handle.measurements()));
      limitOneOptions.withPushDownFilter(ValueFilterApi.gtEq(0, 0L, TSDataType.INT64));
      limitOneOptions.withPushDownLimit(1L);
      AlignedSeriesScanUtil limitOneScan =
          new AlignedSeriesScanUtil(
              (AlignedFullPath) handle.path, ASC, limitOneOptions.build(), coveredContext);
      limitOneScan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> firstRows =
          SeriesScanFuzzDriver.scanLikeSeriesScanOperator(limitOneScan, columnCount);
      assertEquals(1, firstRows.size());
      assertEquals(1L, firstRows.get(0).time);

      CountingFilter fullScanFilter =
          new CountingFilter(ValueFilterApi.gtEq(0, 0L, TSDataType.INT64));
      SeriesScanOptions.Builder fullOptions = new SeriesScanOptions.Builder();
      fullOptions.withAllSensors(new HashSet<>(handle.measurements()));
      fullOptions.withPushDownFilter(fullScanFilter);
      AlignedSeriesScanUtil fullScan =
          new AlignedSeriesScanUtil(
              (AlignedFullPath) handle.path, ASC, fullOptions.build(), coveredContext);
      fullScan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> allSurvivingRows =
          SeriesScanFuzzDriver.scanLikeSeriesScanOperator(fullScan, columnCount);
      assertEquals(totalRows - disjointDeletions, allSurvivingRows.size());
      assertEquals(0, fullScanFilter.tsBlockEvaluations.get());
    }

    // Adding an uncovered single-column deletion at odd timestamp 5001 forces fallback on s0 while
    // s1 keeps the covered fast path.
    file.valueDeletions = scenario.noValueDeletions();
    file.valueDeletions.get(0).add(new TimeRange(5_001L, 5_001L));

    FragmentInstanceContext uncoveredContext =
        FragmentInstanceContext.createFragmentInstanceContextForCompaction(999987L);
    uncoveredContext.setIgnoreAllNullRows(false);
    try (SeriesScanMaterializer.Handle handle =
        SeriesScanMaterializer.materialize(scenario, uncoveredContext)) {
      CountingFilter s0NotEqNeg1 =
          new CountingFilter(ValueFilterApi.notEq(0, -1L, TSDataType.INT64));
      SeriesScanOptions.Builder s0Options = new SeriesScanOptions.Builder();
      s0Options.withAllSensors(new HashSet<>(handle.measurements()));
      s0Options.withPushDownFilter(s0NotEqNeg1);
      AlignedSeriesScanUtil s0Scan =
          new AlignedSeriesScanUtil(
              (AlignedFullPath) handle.path, ASC, s0Options.build(), uncoveredContext);
      s0Scan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> s0Rows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(s0Scan, columnCount);
      assertEquals(totalRows - disjointDeletions - 1, s0Rows.size());
      assertEquals(1, s0NotEqNeg1.tsBlockEvaluations.get());

      CountingFilter s1GtEq0 = new CountingFilter(ValueFilterApi.gtEq(1, 0L, TSDataType.INT64));
      SeriesScanOptions.Builder s1Options = new SeriesScanOptions.Builder();
      s1Options.withAllSensors(new HashSet<>(handle.measurements()));
      s1Options.withPushDownFilter(s1GtEq0);
      AlignedSeriesScanUtil s1Scan =
          new AlignedSeriesScanUtil(
              (AlignedFullPath) handle.path, ASC, s1Options.build(), uncoveredContext);
      s1Scan.initQueryDataSource(
          new QueryDataSource(handle.seqResources(), handle.unseqResources()));
      List<Row> s1Rows = SeriesScanFuzzDriver.scanLikeSeriesScanOperator(s1Scan, columnCount);
      assertEquals(totalRows - disjointDeletions, s1Rows.size());
      assertEquals(0, s1GtEq0.tsBlockEvaluations.get());
    }
  }

  @Test
  public void nativeTableRowDeletionsReproduceHorizonBugsAfterChunklessFile() throws Exception {
    // Two separate chunks at timestamps 0 and 2 deleted by two disjoint native TableDeletionEntry
    // row deletions keep the leading seq file alive through file-level metadata filtering, so it
    // only becomes chunkless upon chunk expansion (exercising both D3 and D7 under native table
    // deletions).
    SeriesScanScenario s = create(Model.ALIGNED_TABLE, ASC, TSDataType.INT64);
    FileNode deleted = s.addFile(true, false, 1);
    addDiskChunk(deleted, page(row(0, 0L)));
    addDiskChunk(deleted, page(row(2, 2L)));
    deleted.timeDeletions = ranges(0, 0, 2, 2);

    FileNode unordered = s.addFile(false, false, 2);
    addDiskChunk(unordered, page(row(2, 20L), row(3, 30L)));

    FileNode later = s.addFile(true, false, 3);
    addDiskChunk(later, page(row(3, 3L), row(4, 4L)));

    FragmentInstanceContext inspectContext =
        FragmentInstanceContext.createFragmentInstanceContextForCompaction(999986L);
    inspectContext.setIgnoreAllNullRows(false);
    try (SeriesScanMaterializer.Handle handle =
        SeriesScanMaterializer.materialize(s, inspectContext)) {
      assertEquals(SeriesScanMaterializer.TABLE_DEVICE_ID, handle.deviceId);
      TsFileResource firstSeq = handle.seqResources().get(0);
      List<ModEntry> timeMods =
          inspectContext.getPathModifications(
              firstSeq, handle.deviceId, AlignedPath.VECTOR_PLACEHOLDER);
      List<ModEntry> valueMods =
          inspectContext.getPathModifications(firstSeq, handle.deviceId, "s0");
      assertEquals(2, timeMods.size());
      assertEquals(2, valueMods.size());
      assertTrue(timeMods.get(0) instanceof TableDeletionEntry);
      assertTrue(timeMods.get(1) instanceof TableDeletionEntry);

      AbstractAlignedTimeSeriesMetadata metadata =
          FileLoaderUtils.loadAlignedTimeSeriesMetadata(
              firstSeq, (AlignedFullPath) handle.path, inspectContext, null, true, false, null);
      assertNotNull(metadata);
      assertTrue(metadata.loadChunkMetadataList().isEmpty());
    }

    assertAggregate(s, aggregate(TSDataType.INT64, row(2, 20L), row(3, 30L), row(4, 4L)));

    s.limit = 2;
    s.offset = 2;
    assertRows(s, row(4, 4L));
  }

  @Test
  public void memChunkLoaderUnsupportedOperationsIncludeContext() {
    MemChunkLoader loader = new MemChunkLoader(null, null);
    try {
      loader.loadChunk(null);
      throw new AssertionError("Expected UnsupportedOperationException from loadChunk");
    } catch (UnsupportedOperationException e) {
      assertTrue(e.getMessage() != null && e.getMessage().contains("loadChunk"));
    }
    try {
      loader.getChunkReader(null, null);
      throw new AssertionError("Expected UnsupportedOperationException from getChunkReader");
    } catch (UnsupportedOperationException e) {
      assertTrue(e.getMessage() != null && e.getMessage().contains("getChunkReader"));
    }
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // what an aggregation computes from statistics
  /////////////////////////////////////////////////////////////////////////////////////////////////

  @Test
  public void statisticsOfOverlappingChunksAreNotUsedAfterChunklessFile() throws IOException {
    // the rows are 2:20, 3:30, 4:4
    SeriesScanScenario s = overlappingAfterChunklessFile();

    assertAggregate(s, aggregate(TSDataType.INT64, row(2, 20L), row(3, 30L), row(4, 4L)));
  }

  @Test
  public void timeStatisticsDoNotCountRowsWithoutQueriedValues() throws IOException {
    // only s0 is read; it has no value at 2, so the scan returns two timestamps
    SeriesScanScenario s = alignedTree();
    FileNode file = s.addFile(true, false, 1);
    addDiskChunk(file, page(row(1, 1L, null), row(2, null, 2L), row(3, 3L, null)));
    s.queryColumns(0);

    assertAggregate(s, aggregate(TSDataType.INT64, row(1, 1L), row(3, 3L)));
  }

  @Test
  public void timeStatisticsDoNotCountRowsWhoseValuesWereAllDeleted() throws IOException {
    // s1 was deleted everywhere, which leaves row 2 without any value
    SeriesScanScenario s = alignedTree();
    FileNode file = s.addFile(true, false, 1);
    addDiskChunk(file, page(row(1, 1L, null), row(2, null, 2L), row(3, 3L, null)));
    file.valueDeletions = s.noValueDeletions();
    file.valueDeletions.get(1).addAll(ranges(1, 3));

    assertAggregate(
        s, aggregate(TSDataType.INT64, TSDataType.INT64, row(1, 1L, null), row(3, 3L, null)));
  }

  @Test
  public void timeStatisticsDoNotCountADeletedRowOfADroppedValuePage() throws IOException {
    // the row at 1 is deleted. s1 has no other value in that page, so its page is deleted as a
    // whole and dropped instead of being marked modified; the time page is never marked either
    SeriesScanScenario s = alignedTree();
    FileNode file = s.addFile(true, false, 1);
    addDiskChunk(
        file, page(row(1, null, 1L), row(2, 2L, null), row(3, 3L, null)), page(row(4, 4L, null)));
    file.timeDeletions = ranges(1, 1);

    assertAggregate(
        s,
        aggregate(
            TSDataType.INT64,
            TSDataType.INT64,
            row(2, 2L, null),
            row(3, 3L, null),
            row(4, 4L, null)));
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////

  /** An aligned device with two int sensors, read in full. */
  private static SeriesScanScenario alignedTree() {
    return create(Model.ALIGNED_TREE, ASC, TSDataType.INT64, TSDataType.INT64);
  }

  /** A deleted sequence file, an unordered file overlapping its end, a later sequence file. */
  private static SeriesScanScenario overlappingAfterChunklessFile() {
    SeriesScanScenario s = create(Model.NON_ALIGNED, ASC, TSDataType.INT64);
    FileNode deleted = s.addFile(true, false, 1);
    addDiskChunk(deleted, page(row(1, 1L), row(2, 2L)));
    deleted.timeDeletions = ranges(1, 2);
    FileNode unordered = s.addFile(false, false, 2);
    addDiskChunk(unordered, page(row(2, 20L), row(3, 30L)));
    FileNode later = s.addFile(true, false, 3);
    addDiskChunk(later, page(row(3, 3L), row(4, 4L)));
    return s;
  }

  private static Agg aggregate(TSDataType type, Row... rows) {
    Agg result = new Agg(Collections.singletonList(type));
    for (Row r : rows) {
      result.addRow(r);
    }
    return result;
  }

  private static Agg aggregate(TSDataType first, TSDataType second, Row... rows) {
    Agg result = new Agg(Arrays.asList(first, second));
    for (Row r : rows) {
      result.addRow(r);
    }
    return result;
  }

  /** The scan must return exactly these rows, in this order. */
  private static void assertRows(SeriesScanScenario s, Row... expected) throws IOException {
    assertRows(s, Arrays.asList(expected));
  }

  private static void assertRows(SeriesScanScenario s, List<Row> expected) throws IOException {
    // the expectation is written by hand; the oracle has to read the scenario the same way
    String oracleDifference = SeriesScanFuzzDriver.firstDifference(expected, s.expectedRows());
    if (oracleDifference != null) {
      throw new AssertionError(
          "the oracle reads the scenario differently: " + oracleDifference + "\n" + s.describe());
    }
    List<Row> actual = SeriesScanScenarioRunner.scanRows(s);
    String difference = SeriesScanFuzzDriver.firstDifference(expected, actual);
    if (difference != null) {
      throw new AssertionError(
          difference
              + "\n    expected "
              + expected
              + "\n    actual   "
              + actual
              + "\n"
              + s.describe());
    }
  }

  /** An aggregation that uses statistics whenever the scan says they are usable must add up. */
  private static void assertAggregate(SeriesScanScenario s, Agg expected) throws IOException {
    Agg actual = SeriesScanScenarioRunner.aggregateWithStatistics(s);
    String mismatch = expected.mismatch(actual);
    if (mismatch != null) {
      throw new AssertionError(
          "expected " + expected + " but got " + actual + " (" + mismatch + ")\n" + s.describe());
    }
  }

  private static List<Long> drainTimestamps(TVList.TVListIterator iterator) {
    List<Long> timestamps = new ArrayList<>();
    while (iterator.hasNextTimeValuePair()) {
      timestamps.add(iterator.nextTimeValuePair().getTimestamp());
    }
    return timestamps;
  }

  /** Filter wrapper that counts TsBlock-level evaluations while delegating everything else. */
  private static final class CountingFilter extends Filter {
    private final Filter delegate;
    final AtomicInteger tsBlockEvaluations = new AtomicInteger();

    CountingFilter(Filter delegate) {
      this.delegate = delegate;
    }

    @Override
    public boolean satisfy(long time, Object value) {
      return delegate.satisfy(time, value);
    }

    @Override
    public boolean satisfyBoolean(long time, boolean value) {
      return delegate.satisfyBoolean(time, value);
    }

    @Override
    public boolean satisfyInteger(long time, int value) {
      return delegate.satisfyInteger(time, value);
    }

    @Override
    public boolean satisfyLong(long time, long value) {
      return delegate.satisfyLong(time, value);
    }

    @Override
    public boolean satisfyFloat(long time, float value) {
      return delegate.satisfyFloat(time, value);
    }

    @Override
    public boolean satisfyDouble(long time, double value) {
      return delegate.satisfyDouble(time, value);
    }

    @Override
    public boolean satisfyBinary(long time, Binary value) {
      return delegate.satisfyBinary(time, value);
    }

    @Override
    public boolean satisfyString(long time, String value) {
      return delegate.satisfyString(time, value);
    }

    @Override
    public boolean satisfyRow(long time, Object[] values) {
      return delegate.satisfyRow(time, values);
    }

    @Override
    public boolean satisfyBooleanRow(long time, boolean[] values) {
      return delegate.satisfyBooleanRow(time, values);
    }

    @Override
    public boolean satisfyIntegerRow(long time, int[] values) {
      return delegate.satisfyIntegerRow(time, values);
    }

    @Override
    public boolean satisfyLongRow(long time, long[] values) {
      return delegate.satisfyLongRow(time, values);
    }

    @Override
    public boolean satisfyFloatRow(long time, float[] values) {
      return delegate.satisfyFloatRow(time, values);
    }

    @Override
    public boolean satisfyDoubleRow(long time, double[] values) {
      return delegate.satisfyDoubleRow(time, values);
    }

    @Override
    public boolean satisfyBinaryRow(long time, Binary[] values) {
      return delegate.satisfyBinaryRow(time, values);
    }

    @Override
    @Deprecated
    public boolean[] satisfyTsBlock(TsBlock tsBlock) {
      tsBlockEvaluations.incrementAndGet();
      return delegate.satisfyTsBlock(tsBlock);
    }

    @Override
    public boolean[] satisfyTsBlock(boolean[] selection, TsBlock tsBlock) {
      tsBlockEvaluations.incrementAndGet();
      return delegate.satisfyTsBlock(selection, tsBlock);
    }

    @Override
    public boolean canSkip(IMetadata metadata) {
      return delegate.canSkip(metadata);
    }

    @Override
    public boolean allSatisfy(IMetadata metadata) {
      return delegate.allSatisfy(metadata);
    }

    @Override
    public boolean satisfyStartEndTime(long startTime, long endTime) {
      return delegate.satisfyStartEndTime(startTime, endTime);
    }

    @Override
    public boolean containStartEndTime(long startTime, long endTime) {
      return delegate.containStartEndTime(startTime, endTime);
    }

    @Override
    public List<TimeRange> getTimeRanges() {
      return delegate.getTimeRanges();
    }

    @Override
    public Filter reverse() {
      return delegate.reverse();
    }

    @Override
    public OperatorType getOperatorType() {
      return delegate.getOperatorType();
    }
  }
}
