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

package org.apache.iotdb.db.queryengine.execution.operator.process;

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.parameter.InputLocation;
import org.apache.iotdb.commons.queryengine.utils.TimestampPrecisionUtils;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertTabletStatement;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.BinaryColumn;
import org.apache.tsfile.read.common.block.column.BooleanColumn;
import org.apache.tsfile.read.common.block.column.DictionaryColumn;
import org.apache.tsfile.read.common.block.column.DoubleColumn;
import org.apache.tsfile.read.common.block.column.FloatColumn;
import org.apache.tsfile.read.common.block.column.IntColumn;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.apache.tsfile.read.common.block.column.NullColumn;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.DateUtils;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class TableInsertTabletStatementGeneratorTest {

  @Test
  public void testProcessTsBlockConvertsCompatibleColumns() throws Exception {
    List<TSDataType> sourceTypes =
        Arrays.asList(
            TSDataType.INT32,
            TSDataType.TIMESTAMP,
            TSDataType.INT32,
            TSDataType.INT32,
            TSDataType.DATE);
    List<TSDataType> targetTypes =
        Arrays.asList(
            TSDataType.INT64,
            TSDataType.INT64,
            TSDataType.DOUBLE,
            TSDataType.TEXT,
            TSDataType.STRING);
    TableInsertTabletStatementGenerator generator = createGenerator(sourceTypes, targetTypes);
    int date = DateUtils.parseDateExpressionToInt(LocalDate.of(2024, 1, 1));

    assertEquals(
        1,
        generator.processTsBlock(
            createTsBlock(
                new IntColumn(1, Optional.empty(), new int[] {123}),
                new LongColumn(1, Optional.empty(), new long[] {456L}),
                new IntColumn(1, Optional.empty(), new int[] {789}),
                new IntColumn(1, Optional.empty(), new int[] {123}),
                new IntColumn(1, Optional.empty(), new int[] {date}, TSDataType.DATE)),
            0));

    InsertTabletStatement statement = generator.constructInsertTabletStatement();
    assertEquals(1, statement.getRowCount());
    assertArrayEquals(new long[] {1L}, statement.getTimes());
    assertArrayEquals(new long[] {123L}, (long[]) statement.getColumns()[0]);
    assertArrayEquals(new long[] {456L}, (long[]) statement.getColumns()[1]);
    assertArrayEquals(new double[] {789.0}, (double[]) statement.getColumns()[2], 0.0);
    assertEquals("123", ((Binary[]) statement.getColumns()[3])[0].toString());
    assertEquals("2024-01-01", ((Binary[]) statement.getColumns()[4])[0].toString());
    assertFalse(statement.getBitMaps()[3].isMarked(0));
    assertFalse(statement.getBitMaps()[4].isMarked(0));
  }

  @Test
  public void testAllNullColumnsRemainNullWithoutConversion() throws Exception {
    List<TSDataType> sourceTypes = Arrays.asList(TSDataType.DATE, TSDataType.DATE);
    List<TSDataType> targetTypes = Arrays.asList(TSDataType.TEXT, TSDataType.STRING);
    TableInsertTabletStatementGenerator generator = createGenerator(sourceTypes, targetTypes);

    assertEquals(
        1,
        generator.processTsBlock(
            createTsBlock(
                new NullColumn(1),
                new RunLengthEncodedColumn(
                    new IntColumn(1, Optional.of(new boolean[] {true}), new int[] {0}), 1)),
            0));

    InsertTabletStatement statement = generator.constructInsertTabletStatement();
    assertEquals(1, statement.getRowCount());
    assertTrue(statement.getBitMaps()[0].isMarked(0));
    assertTrue(statement.getBitMaps()[1].isMarked(0));
  }

  @Test
  public void testLogicalDateConvertedToTextWhenPhysicalColumnIsInt32() throws Exception {
    List<TSDataType> sourceTypes = Arrays.asList(TSDataType.DATE, TSDataType.DATE, TSDataType.DATE);
    List<TSDataType> targetTypes =
        Arrays.asList(TSDataType.STRING, TSDataType.TEXT, TSDataType.STRING);
    TableInsertTabletStatementGenerator generator = createGenerator(sourceTypes, targetTypes);

    int date1 = DateUtils.parseDateExpressionToInt(LocalDate.of(2024, 1, 1));
    int date2 = DateUtils.parseDateExpressionToInt(LocalDate.of(2024, 2, 29));
    // Simulate upstream exchange / cast / literal columns whose runtime Column type is INT32.
    IntColumn plainInt32Date =
        new IntColumn(
            3, Optional.of(new boolean[] {false, true, false}), new int[] {date1, 0, date2});
    Column rleInt32Date =
        new RunLengthEncodedColumn(new IntColumn(1, Optional.empty(), new int[] {date1}), 3);
    Column dictInt32Date =
        new IntColumn(2, Optional.empty(), new int[] {date1, date2})
            .getPositions(new int[] {0, 1, 0}, 0, 3);
    Column timeColumn = new LongColumn(3, Optional.empty(), new long[] {1L, 2L, 3L});
    TsBlock block =
        new TsBlock(
            timeColumn, new Column[] {timeColumn, plainInt32Date, rleInt32Date, dictInt32Date});

    assertEquals(3, generator.processTsBlock(block, 0));
    // Conversion must not mutate the source column in place.
    assertEquals(TSDataType.INT32, plainInt32Date.getDataType());

    InsertTabletStatement statement = generator.constructInsertTabletStatement();
    assertEquals(3, statement.getRowCount());
    assertEquals("2024-01-01", ((Binary[]) statement.getColumns()[0])[0].toString());
    assertTrue(statement.getBitMaps()[0].isMarked(1));
    assertEquals("2024-02-29", ((Binary[]) statement.getColumns()[0])[2].toString());
    assertEquals("2024-01-01", ((Binary[]) statement.getColumns()[1])[0].toString());
    assertEquals("2024-01-01", ((Binary[]) statement.getColumns()[1])[1].toString());
    assertEquals("2024-01-01", ((Binary[]) statement.getColumns()[2])[0].toString());
    assertEquals("2024-02-29", ((Binary[]) statement.getColumns()[2])[1].toString());
    assertEquals("2024-01-01", ((Binary[]) statement.getColumns()[2])[2].toString());
  }

  @Test
  public void testNullTimestampRejectedBeforeWritingRow() throws Exception {
    TableInsertTabletStatementGenerator generator =
        createGenerator(
            Collections.singletonList(TSDataType.INT32),
            Collections.singletonList(TSDataType.INT64));

    Column nullLongTime = new LongColumn(1, Optional.of(new boolean[] {true}), new long[] {0L});
    TsBlock longNullBlock =
        new TsBlock(
            nullLongTime,
            new Column[] {nullLongTime, new IntColumn(1, Optional.empty(), new int[] {42})});
    SemanticException longEx =
        assertThrows(SemanticException.class, () -> generator.processTsBlock(longNullBlock, 0));
    assertEquals(DataNodeQueryMessages.TIMESTAMP_CANNOT_BE_NULL, longEx.getMessage());
    assertEquals(0, generator.getRowCount());
    assertEquals(0, generator.getWrittenCount());

    Column nullIntTime = new IntColumn(1, Optional.of(new boolean[] {true}), new int[] {0});
    TsBlock intNullBlock =
        new TsBlock(
            new LongColumn(1, Optional.empty(), new long[] {0L}),
            new Column[] {nullIntTime, new IntColumn(1, Optional.empty(), new int[] {42})});
    SemanticException intEx =
        assertThrows(SemanticException.class, () -> generator.processTsBlock(intNullBlock, 0));
    assertEquals(DataNodeQueryMessages.TIMESTAMP_CANNOT_BE_NULL, intEx.getMessage());
    assertEquals(0, generator.getRowCount());
    assertEquals(0, generator.getWrittenCount());
  }

  @Test
  public void testOutOfPrecisionTimestampRejected() throws Exception {
    String previousPrecision = TimestampPrecisionUtils.TIMESTAMP_PRECISION;
    boolean previousCheckEnabled =
        CommonDescriptor.getInstance().getConfig().isTimestampPrecisionCheckEnabled();
    TimestampPrecisionUtils.TIMESTAMP_PRECISION = "ms";
    CommonDescriptor.getInstance().getConfig().setTimestampPrecisionCheckEnabled(true);
    try {
      long[] outOfRangeValues = new long[] {1_700_000_000_000_000L, -1_700_000_000_000_000L};
      for (long outOfRangeValue : outOfRangeValues) {
        TableInsertTabletStatementGenerator int64Generator =
            createGenerator(
                Collections.singletonList(TSDataType.INT32),
                Collections.singletonList(TSDataType.INT64),
                10,
                TSDataType.INT64);
        Column plainInt64Time = new LongColumn(1, Optional.empty(), new long[] {outOfRangeValue});
        TsBlock plainInt64Block =
            new TsBlock(
                plainInt64Time,
                new Column[] {plainInt64Time, new IntColumn(1, Optional.empty(), new int[] {7})});
        SemanticException plainException =
            assertThrows(
                SemanticException.class, () -> int64Generator.processTsBlock(plainInt64Block, 0));
        assertTrue(
            plainException.getMessage(),
            plainException.getMessage().contains(Long.toString(outOfRangeValue)));
        assertEquals(0, int64Generator.getRowCount());
        assertEquals(0, int64Generator.getWrittenCount());

        Column rleInt64Time =
            new RunLengthEncodedColumn(
                new LongColumn(1, Optional.empty(), new long[] {outOfRangeValue}), 2);
        TsBlock rleInt64Block =
            new TsBlock(
                new LongColumn(2, Optional.empty(), new long[] {1L, 2L}),
                new Column[] {rleInt64Time, new IntColumn(2, Optional.empty(), new int[] {7, 8})});
        SemanticException rleException =
            assertThrows(
                SemanticException.class, () -> int64Generator.processTsBlock(rleInt64Block, 0));
        assertTrue(
            rleException.getMessage(),
            rleException.getMessage().contains(Long.toString(outOfRangeValue)));
        assertEquals(0, int64Generator.getRowCount());
        assertEquals(0, int64Generator.getWrittenCount());
      }

      // Native TIMESTAMP source bypasses precision check even when precision check is enabled.
      TableInsertTabletStatementGenerator tsGenerator =
          createGenerator(
              Collections.singletonList(TSDataType.INT32),
              Collections.singletonList(TSDataType.INT64),
              10,
              TSDataType.TIMESTAMP);
      Column plainTsTime =
          new LongColumn(
              2, Optional.empty(), new long[] {1_700_000_000_000_000L, -1_700_000_000_000_000L});
      TsBlock plainTsBlock =
          new TsBlock(
              plainTsTime,
              new Column[] {plainTsTime, new IntColumn(2, Optional.empty(), new int[] {42, 43})});
      assertEquals(2, tsGenerator.processTsBlock(plainTsBlock, 0));
      Column rleTsTime =
          new RunLengthEncodedColumn(
              new LongColumn(1, Optional.empty(), new long[] {1_700_000_000_000_000L}), 3);
      TsBlock rleTsBlock =
          new TsBlock(
              new LongColumn(3, Optional.empty(), new long[] {1L, 2L, 3L}),
              new Column[] {rleTsTime, new IntColumn(3, Optional.empty(), new int[] {44, 45, 46})});
      assertEquals(3, tsGenerator.processTsBlock(rleTsBlock, 0));
      InsertTabletStatement tsStatement = tsGenerator.constructInsertTabletStatement();
      assertEquals(5, tsStatement.getRowCount());
      assertEquals(5L, tsGenerator.getWrittenCount());
      assertArrayEquals(
          new long[] {
            -1_700_000_000_000_000L,
            1_700_000_000_000_000L,
            1_700_000_000_000_000L,
            1_700_000_000_000_000L,
            1_700_000_000_000_000L
          },
          tsStatement.getTimes());
      assertArrayEquals(new long[] {43, 42, 44, 45, 46}, (long[]) tsStatement.getColumns()[0]);

      // Promoted INT32 source (plain and RLE) checks precision and succeeds for valid int32 values.
      TableInsertTabletStatementGenerator int32Generator =
          createGenerator(
              Collections.singletonList(TSDataType.INT32),
              Collections.singletonList(TSDataType.INT64),
              10,
              TSDataType.INT32);
      Column plainInt32Time =
          new IntColumn(2, Optional.empty(), new int[] {500, Integer.MAX_VALUE});
      TsBlock plainInt32Block =
          new TsBlock(
              new LongColumn(2, Optional.empty(), new long[] {1L, 2L}),
              new Column[] {plainInt32Time, new IntColumn(2, Optional.empty(), new int[] {1, 2})});
      assertEquals(2, int32Generator.processTsBlock(plainInt32Block, 0));
      Column rleInt32Time =
          new RunLengthEncodedColumn(new IntColumn(1, Optional.empty(), new int[] {600}), 2);
      TsBlock rleInt32Block =
          new TsBlock(
              new LongColumn(2, Optional.empty(), new long[] {1L, 2L}),
              new Column[] {rleInt32Time, new IntColumn(2, Optional.empty(), new int[] {3, 4})});
      assertEquals(2, int32Generator.processTsBlock(rleInt32Block, 0));
      InsertTabletStatement int32Statement = int32Generator.constructInsertTabletStatement();
      assertEquals(4, int32Statement.getRowCount());
      assertArrayEquals(
          new long[] {500L, 600L, 600L, Integer.MAX_VALUE}, int32Statement.getTimes());
      assertArrayEquals(new long[] {1, 3, 4, 2}, (long[]) int32Statement.getColumns()[0]);

      // Native TIMESTAMP source must still reject NULL timestamps in plain, NullColumn, and RLE
      // paths.
      TableInsertTabletStatementGenerator nullCheckGenerator =
          createGenerator(
              Collections.singletonList(TSDataType.INT32),
              Collections.singletonList(TSDataType.INT64),
              10,
              TSDataType.TIMESTAMP);
      Column nullableTsTime =
          new LongColumn(
              2, Optional.of(new boolean[] {false, true}), new long[] {1_700_000_000_000_000L, 0L});
      TsBlock nullableTsBlock =
          new TsBlock(
              nullableTsTime,
              new Column[] {
                nullableTsTime, new IntColumn(2, Optional.empty(), new int[] {10, 20})
              });
      SemanticException nullableEx =
          assertThrows(
              SemanticException.class, () -> nullCheckGenerator.processTsBlock(nullableTsBlock, 0));
      assertEquals(DataNodeQueryMessages.TIMESTAMP_CANNOT_BE_NULL, nullableEx.getMessage());
      assertEquals(0, nullCheckGenerator.getRowCount());
      assertEquals(0, nullCheckGenerator.getWrittenCount());

      TsBlock nullColBlock =
          new TsBlock(
              new LongColumn(1, Optional.empty(), new long[] {1L}),
              new Column[] {new NullColumn(1), new IntColumn(1, Optional.empty(), new int[] {10})});
      SemanticException nullColEx =
          assertThrows(
              SemanticException.class, () -> nullCheckGenerator.processTsBlock(nullColBlock, 0));
      assertEquals(DataNodeQueryMessages.TIMESTAMP_CANNOT_BE_NULL, nullColEx.getMessage());
      assertEquals(0, nullCheckGenerator.getRowCount());
      assertEquals(0, nullCheckGenerator.getWrittenCount());

      Column nullRleTsTime =
          new RunLengthEncodedColumn(
              new LongColumn(1, Optional.of(new boolean[] {true}), new long[] {0L}), 2);
      TsBlock nullRleTsBlock =
          new TsBlock(
              new LongColumn(2, Optional.empty(), new long[] {1L, 2L}),
              new Column[] {nullRleTsTime, new IntColumn(2, Optional.empty(), new int[] {10, 20})});
      SemanticException nullRleEx =
          assertThrows(
              SemanticException.class, () -> nullCheckGenerator.processTsBlock(nullRleTsBlock, 0));
      assertEquals(DataNodeQueryMessages.TIMESTAMP_CANNOT_BE_NULL, nullRleEx.getMessage());
      assertEquals(0, nullCheckGenerator.getRowCount());
      assertEquals(0, nullCheckGenerator.getWrittenCount());

      // When precision checking is disabled, promoted INT64 (plain and RLE) succeeds.
      CommonDescriptor.getInstance().getConfig().setTimestampPrecisionCheckEnabled(false);
      TableInsertTabletStatementGenerator disabledCheckGenerator =
          createGenerator(
              Collections.singletonList(TSDataType.INT32),
              Collections.singletonList(TSDataType.INT64),
              10,
              TSDataType.INT64);
      Column plainOutOfRange =
          new LongColumn(1, Optional.empty(), new long[] {1_700_000_000_000_000L});
      assertEquals(
          1,
          disabledCheckGenerator.processTsBlock(
              new TsBlock(
                  plainOutOfRange,
                  new Column[] {
                    plainOutOfRange, new IntColumn(1, Optional.empty(), new int[] {1})
                  }),
              0));
      Column rleOutOfRange =
          new RunLengthEncodedColumn(
              new LongColumn(1, Optional.empty(), new long[] {-1_700_000_000_000_000L}), 2);
      assertEquals(
          2,
          disabledCheckGenerator.processTsBlock(
              new TsBlock(
                  new LongColumn(2, Optional.empty(), new long[] {1L, 2L}),
                  new Column[] {
                    rleOutOfRange, new IntColumn(2, Optional.empty(), new int[] {2, 3})
                  }),
              0));
      InsertTabletStatement disabledStatement =
          disabledCheckGenerator.constructInsertTabletStatement();
      assertEquals(3, disabledStatement.getRowCount());
      assertEquals(3L, disabledCheckGenerator.getWrittenCount());
      assertArrayEquals(
          new long[] {-1_700_000_000_000_000L, -1_700_000_000_000_000L, 1_700_000_000_000_000L},
          disabledStatement.getTimes());
      assertArrayEquals(new long[] {2, 3, 1}, (long[]) disabledStatement.getColumns()[0]);
    } finally {
      TimestampPrecisionUtils.TIMESTAMP_PRECISION = previousPrecision;
      CommonDescriptor.getInstance()
          .getConfig()
          .setTimestampPrecisionCheckEnabled(previousCheckEnabled);
    }
  }

  @Test
  public void testMultipleTargetsReadSameInputChannel() throws Exception {
    Map<String, InputLocation> locations = new LinkedHashMap<>();
    locations.put("time", new InputLocation(0, 0));
    locations.put("wide", new InputLocation(0, 1));
    locations.put("formatted", new InputLocation(0, 1));

    Map<String, TSDataType> targets = new LinkedHashMap<>();
    targets.put("wide", TSDataType.INT64);
    targets.put("formatted", TSDataType.STRING);

    TableInsertTabletStatementGenerator generator =
        new TableInsertTabletStatementGenerator(
            "testdb",
            new PartialPath("target_table"),
            locations,
            targets,
            Arrays.asList(TSDataType.INT32, TSDataType.INT32),
            Arrays.asList(TsTableColumnCategory.FIELD, TsTableColumnCategory.FIELD),
            true,
            10,
            "time",
            TSDataType.TIMESTAMP);

    Column timeColumn = new LongColumn(2, Optional.empty(), new long[] {10L, 20L});
    Column sharedInt = new IntColumn(2, Optional.empty(), new int[] {123, 456});
    TsBlock block = new TsBlock(timeColumn, new Column[] {timeColumn, sharedInt});

    assertEquals(2, generator.processTsBlock(block, 0));
    InsertTabletStatement statement = generator.constructInsertTabletStatement();
    assertEquals(2, statement.getRowCount());
    assertArrayEquals(new long[] {10L, 20L}, statement.getTimes());
    assertArrayEquals(new long[] {123L, 456L}, (long[]) statement.getColumns()[0]);
    assertEquals("123", ((Binary[]) statement.getColumns()[1])[0].toString());
    assertEquals("456", ((Binary[]) statement.getColumns()[1])[1].toString());
  }

  @Test
  public void testMultiTabletBatchConvertsEachRowOnce() throws Exception {
    int totalRows = 1000;
    int rowLimit = 100;
    Map<String, InputLocation> locations = new LinkedHashMap<>();
    locations.put("time", new InputLocation(0, 0));
    locations.put("s0", new InputLocation(0, 1));
    Map<String, TSDataType> targets = new LinkedHashMap<>();
    targets.put("s0", TSDataType.STRING);

    TableInsertTabletStatementGenerator generator =
        new TableInsertTabletStatementGenerator(
            "testdb",
            new PartialPath("target_table"),
            locations,
            targets,
            Collections.singletonList(TSDataType.INT32),
            Collections.singletonList(TsTableColumnCategory.FIELD),
            true,
            rowLimit,
            "time",
            TSDataType.TIMESTAMP);

    long[] timestamps = new long[totalRows];
    int[] values = new int[totalRows];
    for (int i = 0; i < totalRows; i++) {
      timestamps[i] = i + 1L;
      values[i] = i * 10;
    }
    Column timeColumn = new LongColumn(totalRows, Optional.empty(), timestamps);
    AtomicInteger intReadCount = new AtomicInteger(0);
    AtomicInteger binaryConvertCount = new AtomicInteger(0);
    CountingIntColumn countingValues =
        new CountingIntColumn(values, null, TSDataType.INT32, intReadCount, binaryConvertCount);
    TsBlock remaining = new TsBlock(timeColumn, new Column[] {timeColumn, countingValues});

    int batchCount = 0;
    int verifiedRows = 0;
    while (!remaining.isEmpty()) {
      int nextIndex = generator.processTsBlock(remaining, 0);
      assertEquals(rowLimit, nextIndex);
      assertTrue(generator.isFull());
      InsertTabletStatement statement = generator.constructInsertTabletStatement();
      assertEquals(rowLimit, statement.getRowCount());
      Binary[] binaries = (Binary[]) statement.getColumns()[0];
      for (int i = 0; i < rowLimit; i++) {
        int globalRow = batchCount * rowLimit + i;
        assertEquals(globalRow + 1L, statement.getTimes()[i]);
        assertEquals(Integer.toString(globalRow * 10), binaries[i].toString());
      }
      verifiedRows += rowLimit;
      batchCount++;
      generator.reset();
      remaining = remaining.subTsBlock(nextIndex);
    }

    assertEquals(10, batchCount);
    assertEquals(totalRows, verifiedRows);
    assertEquals(totalRows, generator.getWrittenCount());
    // Each row must be converted only for the tablet that consumes it (1000 instead of 5500).
    assertEquals(totalRows, binaryConvertCount.get());
  }

  @Test
  public void testRleAndDictionaryEncodings() throws Exception {
    int rows = 100;
    int date1 = DateUtils.parseDateExpressionToInt(LocalDate.of(2024, 1, 1));
    int date2 = DateUtils.parseDateExpressionToInt(LocalDate.of(2024, 2, 29));

    List<TSDataType> sourceTypes =
        Arrays.asList(
            TSDataType.DATE,
            TSDataType.DATE,
            TSDataType.INT32,
            TSDataType.INT32,
            TSDataType.INT32,
            TSDataType.STRING);
    List<TSDataType> targetTypes =
        Arrays.asList(
            TSDataType.STRING,
            TSDataType.STRING,
            TSDataType.STRING,
            TSDataType.STRING,
            TSDataType.INT64,
            TSDataType.STRING);
    TableInsertTabletStatementGenerator generator = createGenerator(sourceTypes, targetTypes, rows);

    AtomicInteger rleDateReads = new AtomicInteger(0);
    Column rleDate =
        new RunLengthEncodedColumn(
            new CountingIntColumn(
                new int[] {date1}, null, TSDataType.INT32, rleDateReads, new AtomicInteger(0)),
            rows);

    int[] ids = new int[rows];
    for (int i = 0; i < rows; i++) {
      ids[i] = i % 3;
    }
    Column dictDate =
        DictionaryColumn.create(
            rows,
            new IntColumn(
                3, Optional.of(new boolean[] {false, false, true}), new int[] {date1, date2, 0}),
            ids);

    AtomicInteger rleIntBinaryReads = new AtomicInteger(0);
    Column rleInt =
        new RunLengthEncodedColumn(
            new CountingIntColumn(
                new int[] {77}, null, TSDataType.INT32, new AtomicInteger(0), rleIntBinaryReads),
            rows);

    Column dictInt =
        DictionaryColumn.create(
            rows,
            new IntColumn(
                3, Optional.of(new boolean[] {false, false, true}), new int[] {10, 20, 0}),
            ids);

    Column rleWide =
        new RunLengthEncodedColumn(new IntColumn(1, Optional.empty(), new int[] {55}), rows);
    Column dictNullWrapped = DictionaryColumn.create(rows, new NullColumn(1), new int[rows]);
    Column rleTime =
        new RunLengthEncodedColumn(new LongColumn(1, Optional.empty(), new long[] {999L}), rows);

    TsBlock block =
        new TsBlock(
            rleTime,
            new Column[] {rleTime, rleDate, dictDate, rleInt, dictInt, rleWide, dictNullWrapped});
    assertEquals(rows, generator.processTsBlock(block, 0));

    // RLE converts once per batch rather than once per row.
    assertEquals(1, rleDateReads.get());
    assertEquals(1, rleIntBinaryReads.get());

    InsertTabletStatement statement = generator.constructInsertTabletStatement();
    assertEquals(rows, statement.getRowCount());
    assertTrue(generator.ramBytesUsed() > 0);
    for (int i = 0; i < rows; i++) {
      assertEquals(999L, statement.getTimes()[i]);
      assertFalse(statement.getBitMaps()[0].isMarked(i));
      assertEquals("2024-01-01", ((Binary[]) statement.getColumns()[0])[i].toString());
      if (i % 3 == 2) {
        assertTrue(statement.getBitMaps()[1].isMarked(i));
        assertTrue(statement.getBitMaps()[3].isMarked(i));
      } else {
        assertFalse(statement.getBitMaps()[1].isMarked(i));
        assertEquals(
            i % 3 == 0 ? "2024-01-01" : "2024-02-29",
            ((Binary[]) statement.getColumns()[1])[i].toString());
        assertFalse(statement.getBitMaps()[3].isMarked(i));
        assertEquals(
            i % 3 == 0 ? "10" : "20", ((Binary[]) statement.getColumns()[3])[i].toString());
      }
      assertFalse(statement.getBitMaps()[2].isMarked(i));
      assertEquals("77", ((Binary[]) statement.getColumns()[2])[i].toString());
      assertFalse(statement.getBitMaps()[4].isMarked(i));
      assertEquals(55L, ((long[]) statement.getColumns()[4])[i]);
      assertTrue(statement.getBitMaps()[5].isMarked(i));
    }

    // NullColumn and null RLE timestamps must also be rejected cleanly.
    generator.reset();
    Column nullTime = new NullColumn(2);
    TsBlock nullTimeBlock =
        new TsBlock(
            new LongColumn(2, Optional.empty(), new long[] {1L, 2L}),
            new Column[] {
              nullTime,
              rleDate.getRegion(0, 2),
              dictDate.getRegion(0, 2),
              rleInt.getRegion(0, 2),
              dictInt.getRegion(0, 2),
              rleWide.getRegion(0, 2),
              dictNullWrapped.getRegion(0, 2)
            });
    SemanticException nullColEx =
        assertThrows(SemanticException.class, () -> generator.processTsBlock(nullTimeBlock, 0));
    assertEquals(DataNodeQueryMessages.TIMESTAMP_CANNOT_BE_NULL, nullColEx.getMessage());

    Column nullRleTime =
        new RunLengthEncodedColumn(
            new LongColumn(1, Optional.of(new boolean[] {true}), new long[] {0L}), 2);
    TsBlock nullRleTimeBlock =
        new TsBlock(
            new LongColumn(2, Optional.empty(), new long[] {1L, 2L}),
            new Column[] {
              nullRleTime,
              rleDate.getRegion(0, 2),
              dictDate.getRegion(0, 2),
              rleInt.getRegion(0, 2),
              dictInt.getRegion(0, 2),
              rleWide.getRegion(0, 2),
              dictNullWrapped.getRegion(0, 2)
            });
    SemanticException nullRleEx =
        assertThrows(SemanticException.class, () -> generator.processTsBlock(nullRleTimeBlock, 0));
    assertEquals(DataNodeQueryMessages.TIMESTAMP_CANNOT_BE_NULL, nullRleEx.getMessage());
  }

  @Test
  public void testEdgeCompatibleConversionsAndDateBoundaries() throws Exception {
    // Contract verification for TIMESTAMP -> STRING/TEXT, BLOB <-> STRING/TEXT, non-string ->
    // TAG/ATTRIBUTE, DATE formatting edge cases, and non-zero lastReadIndex / rowCount offsets.
    Map<String, InputLocation> locations = new LinkedHashMap<>();
    locations.put("time", new InputLocation(0, 0));
    locations.put("tag_from_int", new InputLocation(0, 1));
    locations.put("attr_from_date", new InputLocation(0, 2));
    locations.put("ts_str", new InputLocation(0, 3));
    locations.put("ts_text", new InputLocation(0, 3));
    locations.put("blob_to_str", new InputLocation(0, 4));
    locations.put("str_to_blob", new InputLocation(0, 5));
    locations.put("bool_str", new InputLocation(0, 6));
    locations.put("float_str", new InputLocation(0, 7));
    locations.put("double_str", new InputLocation(0, 8));
    locations.put("local_date_str", new InputLocation(0, 9));

    Map<String, TSDataType> targets = new LinkedHashMap<>();
    targets.put("tag_from_int", TSDataType.STRING);
    targets.put("attr_from_date", TSDataType.STRING);
    targets.put("ts_str", TSDataType.STRING);
    targets.put("ts_text", TSDataType.TEXT);
    targets.put("blob_to_str", TSDataType.STRING);
    targets.put("str_to_blob", TSDataType.BLOB);
    targets.put("bool_str", TSDataType.STRING);
    targets.put("float_str", TSDataType.STRING);
    targets.put("double_str", TSDataType.STRING);
    targets.put("local_date_str", TSDataType.STRING);

    TableInsertTabletStatementGenerator generator =
        new TableInsertTabletStatementGenerator(
            "testdb",
            new PartialPath("edge_table"),
            locations,
            targets,
            Arrays.asList(
                TSDataType.INT32,
                TSDataType.DATE,
                TSDataType.TIMESTAMP,
                TSDataType.TIMESTAMP,
                TSDataType.BLOB,
                TSDataType.STRING,
                TSDataType.BOOLEAN,
                TSDataType.FLOAT,
                TSDataType.DOUBLE,
                TSDataType.DATE),
            Arrays.asList(
                TsTableColumnCategory.TAG,
                TsTableColumnCategory.ATTRIBUTE,
                TsTableColumnCategory.FIELD,
                TsTableColumnCategory.FIELD,
                TsTableColumnCategory.FIELD,
                TsTableColumnCategory.FIELD,
                TsTableColumnCategory.FIELD,
                TsTableColumnCategory.FIELD,
                TsTableColumnCategory.FIELD,
                TsTableColumnCategory.FIELD),
            true,
            10,
            "time",
            TSDataType.TIMESTAMP);

    byte[] rawNonUtf8 = new byte[] {(byte) 0xDE, (byte) 0xAD, (byte) 0xBE, (byte) 0xEF};
    byte[] utf8Bytes = "hello".getBytes(StandardCharsets.UTF_8);
    int yearMin = DateUtils.parseDateExpressionToInt(LocalDate.of(1000, 1, 1));
    int yearMax = DateUtils.parseDateExpressionToInt(LocalDate.of(9999, 12, 31));
    int leapDay = DateUtils.parseDateExpressionToInt(LocalDate.of(2024, 2, 29));
    int negativeFallbackDate = -10101;

    Column times = new LongColumn(4, Optional.empty(), new long[] {10L, 20L, 30L, 40L});
    Column intTags = new IntColumn(4, Optional.empty(), new int[] {1, 2, 3, 4});
    Column erasedDates =
        new IntColumn(
            4, Optional.empty(), new int[] {yearMin, yearMax, leapDay, negativeFallbackDate});
    Column tsCol =
        new LongColumn(
            4, Optional.empty(), new long[] {1704067200000L, 1704067200001L, 0L, 1704067200003L});
    Column blobCol =
        new BinaryColumn(
            4,
            Optional.empty(),
            new Binary[] {
              new Binary(rawNonUtf8),
              new Binary(rawNonUtf8),
              new Binary(rawNonUtf8),
              new Binary(rawNonUtf8)
            });
    Column strCol =
        new BinaryColumn(
            4,
            Optional.empty(),
            new Binary[] {
              new Binary(utf8Bytes),
              new Binary(utf8Bytes),
              new Binary(utf8Bytes),
              new Binary(utf8Bytes)
            });
    Column boolCol =
        new BooleanColumn(4, Optional.empty(), new boolean[] {true, false, true, false});
    Column floatCol = new FloatColumn(4, Optional.empty(), new float[] {1.5f, 2.5f, 3.5f, 4.5f});
    Column doubleCol = new DoubleColumn(4, Optional.empty(), new double[] {1.25, 2.25, 3.25, 4.25});
    // Local IntColumn carrying TSDataType.DATE tag must also format as YYYY-MM-DD directly.
    Column localDates =
        new IntColumn(
            4,
            Optional.empty(),
            new int[] {yearMin, yearMax, leapDay, negativeFallbackDate},
            TSDataType.DATE);

    TsBlock block =
        new TsBlock(
            times,
            new Column[] {
              times,
              intTags,
              erasedDates,
              tsCol,
              blobCol,
              strCol,
              boolCol,
              floatCol,
              doubleCol,
              localDates
            });

    // Feed in two slices (first 1 row, then remaining 3 rows starting at lastReadIndex=1) to verify
    // non-zero rowCount and lastReadIndex offsets.
    assertEquals(1, generator.processTsBlock(block.getRegion(0, 1), 0));
    assertEquals(4, generator.processTsBlock(block, 1));

    InsertTabletStatement statement = generator.constructInsertTabletStatement();
    assertEquals(4, statement.getRowCount());
    assertArrayEquals(new long[] {10L, 20L, 30L, 40L}, statement.getTimes());
    assertEquals("1", ((Binary[]) statement.getColumns()[0])[0].toString());
    assertEquals("4", ((Binary[]) statement.getColumns()[0])[3].toString());
    assertEquals("1000-01-01", ((Binary[]) statement.getColumns()[1])[0].toString());
    assertEquals("9999-12-31", ((Binary[]) statement.getColumns()[1])[1].toString());
    assertEquals("2024-02-29", ((Binary[]) statement.getColumns()[1])[2].toString());
    assertEquals(
        TSDataType.getDateStringValue(negativeFallbackDate),
        ((Binary[]) statement.getColumns()[1])[3].toString());
    // TIMESTAMP -> STRING / TEXT follows TSDataType storage promotion (epoch numeric string).
    assertEquals("1704067200000", ((Binary[]) statement.getColumns()[2])[0].toString());
    assertEquals("1704067200000", ((Binary[]) statement.getColumns()[3])[0].toString());
    // BLOB <-> STRING preserves raw bytes identically.
    assertArrayEquals(rawNonUtf8, ((Binary[]) statement.getColumns()[4])[0].getValues());
    assertArrayEquals(utf8Bytes, ((Binary[]) statement.getColumns()[5])[0].getValues());
    assertEquals("true", ((Binary[]) statement.getColumns()[6])[0].toString());
    assertEquals("false", ((Binary[]) statement.getColumns()[6])[1].toString());
    assertEquals("1.5", ((Binary[]) statement.getColumns()[7])[0].toString());
    assertEquals("1.25", ((Binary[]) statement.getColumns()[8])[0].toString());
    assertEquals("1000-01-01", ((Binary[]) statement.getColumns()[9])[0].toString());
    assertEquals("9999-12-31", ((Binary[]) statement.getColumns()[9])[1].toString());
    assertEquals("2024-02-29", ((Binary[]) statement.getColumns()[9])[2].toString());
    assertEquals(
        TSDataType.getDateStringValue(negativeFallbackDate),
        ((Binary[]) statement.getColumns()[9])[3].toString());
  }

  @Test
  public void testCrossBatchTagSwapDoesNotCorruptSourceDataTypes() throws Exception {
    int date1 = DateUtils.parseDateExpressionToInt(LocalDate.of(2024, 1, 1));
    int date2 = DateUtils.parseDateExpressionToInt(LocalDate.of(2024, 1, 2));

    // Scenario 1: FIELD (DATE -> STRING, physical INT32 after Exchange/CAST) before STRING TAG.
    Map<String, InputLocation> stringTagLocations = new LinkedHashMap<>();
    stringTagLocations.put("time", new InputLocation(0, 0));
    stringTagLocations.put("d_str", new InputLocation(0, 1));
    stringTagLocations.put("device_id", new InputLocation(0, 2));
    Map<String, TSDataType> stringTagTargets = new LinkedHashMap<>();
    stringTagTargets.put("d_str", TSDataType.STRING);
    stringTagTargets.put("device_id", TSDataType.STRING);

    TableInsertTabletStatementGenerator stringTagGenerator =
        new TableInsertTabletStatementGenerator(
            "testdb",
            new PartialPath("target_table"),
            stringTagLocations,
            stringTagTargets,
            Arrays.asList(TSDataType.DATE, TSDataType.STRING),
            Arrays.asList(TsTableColumnCategory.FIELD, TsTableColumnCategory.TAG),
            true,
            1,
            "time",
            TSDataType.TIMESTAMP);

    Column time1 = new LongColumn(1, Optional.empty(), new long[] {1L});
    Column erasedDate1 = new IntColumn(1, Optional.empty(), new int[] {date1});
    Column dev1 =
        new BinaryColumn(
            1, Optional.empty(), new Binary[] {new Binary("d1", StandardCharsets.UTF_8)});
    assertEquals(
        1,
        stringTagGenerator.processTsBlock(
            new TsBlock(time1, new Column[] {time1, erasedDate1, dev1}), 0));
    InsertTabletStatement batch1 = stringTagGenerator.constructInsertTabletStatement();
    assertEquals("2024-01-01", ((Binary[]) batch1.getColumns()[0])[0].toString());
    assertEquals("d1", ((Binary[]) batch1.getColumns()[1])[0].toString());
    // Simulate WrappedInsertStatement.reorderTagColumnsWithSwap() moving TAG to index 0.
    batch1.swapColumn(1, 0);

    stringTagGenerator.reset();
    Column time2 = new LongColumn(1, Optional.empty(), new long[] {2L});
    Column erasedDate2 = new IntColumn(1, Optional.empty(), new int[] {date2});
    Column dev2 =
        new BinaryColumn(
            1, Optional.empty(), new Binary[] {new Binary("d2", StandardCharsets.UTF_8)});
    assertEquals(
        1,
        stringTagGenerator.processTsBlock(
            new TsBlock(time2, new Column[] {time2, erasedDate2, dev2}), 0));
    InsertTabletStatement batch2 = stringTagGenerator.constructInsertTabletStatement();
    assertArrayEquals(new String[] {"d_str", "device_id"}, batch2.getMeasurements());
    assertEquals("2024-01-02", ((Binary[]) batch2.getColumns()[0])[0].toString());
    assertEquals("d2", ((Binary[]) batch2.getColumns()[1])[0].toString());

    // Scenario 2: FIELD (DATE -> STRING) before non-string TAG (INT32 -> STRING).
    TableInsertTabletStatementGenerator intTagGenerator =
        new TableInsertTabletStatementGenerator(
            "testdb",
            new PartialPath("target_table"),
            stringTagLocations,
            stringTagTargets,
            Arrays.asList(TSDataType.DATE, TSDataType.INT32),
            Arrays.asList(TsTableColumnCategory.FIELD, TsTableColumnCategory.TAG),
            true,
            1,
            "time",
            TSDataType.TIMESTAMP);

    Column intTag1 = new IntColumn(1, Optional.empty(), new int[] {7});
    assertEquals(
        1,
        intTagGenerator.processTsBlock(
            new TsBlock(
                time1,
                new Column[] {
                  time1,
                  new IntColumn(1, Optional.empty(), new int[] {date1}, TSDataType.DATE),
                  intTag1
                }),
            0));
    InsertTabletStatement intTagBatch1 = intTagGenerator.constructInsertTabletStatement();
    assertEquals("2024-01-01", ((Binary[]) intTagBatch1.getColumns()[0])[0].toString());
    assertEquals("7", ((Binary[]) intTagBatch1.getColumns()[1])[0].toString());
    intTagBatch1.swapColumn(1, 0);

    intTagGenerator.reset();
    Column intTag2 = new IntColumn(1, Optional.empty(), new int[] {42});
    assertEquals(
        1,
        intTagGenerator.processTsBlock(
            new TsBlock(time2, new Column[] {time2, erasedDate2, intTag2}), 0));
    InsertTabletStatement intTagBatch2 = intTagGenerator.constructInsertTabletStatement();
    assertArrayEquals(new String[] {"d_str", "device_id"}, intTagBatch2.getMeasurements());
    assertEquals("2024-01-02", ((Binary[]) intTagBatch2.getColumns()[0])[0].toString());
    assertEquals("42", ((Binary[]) intTagBatch2.getColumns()[1])[0].toString());
  }

  @Test
  public void testNonPositiveRowLimitRejected() {
    for (int invalidRowLimit : new int[] {0, -1}) {
      IllegalArgumentException exception =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  createGenerator(
                      Collections.singletonList(TSDataType.INT32),
                      Collections.singletonList(TSDataType.INT64),
                      invalidRowLimit));
      assertEquals(
          String.format(
              DataNodeQueryMessages.EXCEPTION_ROWLIMIT_MUST_BE_POSITIVE_BUT_WAS_ARG_E10AF0CD,
              invalidRowLimit),
          exception.getMessage());
    }
  }

  @Test
  public void testLossyIntegerToFloatingPointPromotions() throws Exception {
    TableInsertTabletStatementGenerator generator =
        createGenerator(
            Arrays.asList(TSDataType.INT64, TSDataType.TIMESTAMP, TSDataType.INT32),
            Arrays.asList(TSDataType.DOUBLE, TSDataType.DOUBLE, TSDataType.FLOAT));

    boolean[] rowNulls = new boolean[] {false, false, false, true};
    LongColumn timeColumn = new LongColumn(4, Optional.empty(), new long[] {1L, 2L, 3L, 4L});
    LongColumn int64Column =
        new LongColumn(
            4,
            Optional.of(rowNulls),
            new long[] {9007199254740992L, 9007199254740993L, -9007199254740993L, 0L});
    LongColumn timestampColumn =
        new LongColumn(
            4, Optional.of(rowNulls), new long[] {9007199254740992L, 9007199254740993L, 0L, 0L});
    IntColumn int32Column =
        new IntColumn(4, Optional.of(rowNulls), new int[] {16777216, 16777217, -16777217, 0});
    TsBlock block =
        new TsBlock(
            timeColumn, new Column[] {timeColumn, int64Column, timestampColumn, int32Column});

    int nextIndex = generator.processTsBlock(block, 0);
    assertEquals(4, nextIndex);

    InsertTabletStatement statement = generator.constructInsertTabletStatement();
    assertEquals(4, statement.getRowCount());
    assertEquals(4L, generator.getWrittenCount());

    double[] int64ToDouble = (double[]) statement.getColumns()[0];
    assertEquals(9007199254740992.0d, int64ToDouble[0], 0.0d);
    assertEquals(9007199254740992.0d, int64ToDouble[1], 0.0d);
    assertEquals(-9007199254740992.0d, int64ToDouble[2], 0.0d);
    assertFalse(statement.getBitMaps()[0].isMarked(0));
    assertTrue(statement.getBitMaps()[0].isMarked(3));

    double[] timestampToDouble = (double[]) statement.getColumns()[1];
    assertEquals(9007199254740992.0d, timestampToDouble[0], 0.0d);
    assertEquals(9007199254740992.0d, timestampToDouble[1], 0.0d);
    assertEquals(0.0d, timestampToDouble[2], 0.0d);
    assertFalse(statement.getBitMaps()[1].isMarked(0));
    assertTrue(statement.getBitMaps()[1].isMarked(3));

    float[] int32ToFloat = (float[]) statement.getColumns()[2];
    assertEquals(16777216.0f, int32ToFloat[0], 0.0f);
    assertEquals(16777216.0f, int32ToFloat[1], 0.0f);
    assertEquals(-16777216.0f, int32ToFloat[2], 0.0f);
    assertFalse(statement.getBitMaps()[2].isMarked(0));
    assertTrue(statement.getBitMaps()[2].isMarked(3));
  }

  private static TableInsertTabletStatementGenerator createGenerator(
      List<TSDataType> sourceTypes, List<TSDataType> targetTypes) throws Exception {
    return createGenerator(sourceTypes, targetTypes, 10);
  }

  private static TableInsertTabletStatementGenerator createGenerator(
      List<TSDataType> sourceTypes, List<TSDataType> targetTypes, int rowLimit) throws Exception {
    return createGenerator(sourceTypes, targetTypes, rowLimit, TSDataType.TIMESTAMP);
  }

  private static TableInsertTabletStatementGenerator createGenerator(
      List<TSDataType> sourceTypes,
      List<TSDataType> targetTypes,
      int rowLimit,
      TSDataType timeSourceDataType)
      throws Exception {
    Map<String, InputLocation> locations = new LinkedHashMap<>();
    Map<String, TSDataType> targets = new LinkedHashMap<>();
    List<TSDataType> inputTypes = new ArrayList<>();
    List<TsTableColumnCategory> categories = new ArrayList<>();
    locations.put("time", new InputLocation(0, 0));
    for (int i = 0; i < sourceTypes.size(); i++) {
      String measurement = "s" + i;
      locations.put(measurement, new InputLocation(0, i + 1));
      targets.put(measurement, targetTypes.get(i));
      inputTypes.add(sourceTypes.get(i));
      categories.add(TsTableColumnCategory.FIELD);
    }
    return new TableInsertTabletStatementGenerator(
        "testdb",
        new PartialPath("target_table"),
        locations,
        targets,
        inputTypes,
        categories,
        true,
        rowLimit,
        "time",
        timeSourceDataType);
  }

  private static TsBlock createTsBlock(Column... sourceColumns) {
    LongColumn timeColumn = new LongColumn(1, Optional.empty(), new long[] {1L});
    Column[] valueColumns = new Column[sourceColumns.length + 1];
    valueColumns[0] = timeColumn;
    System.arraycopy(sourceColumns, 0, valueColumns, 1, sourceColumns.length);
    return new TsBlock(timeColumn, valueColumns);
  }

  private static final class CountingIntColumn extends IntColumn {
    private final int[] backingValues;
    private final boolean[] backingNulls;
    private final AtomicInteger intReadCount;
    private final AtomicInteger binaryReadCount;

    private CountingIntColumn(
        int[] values,
        boolean[] valueIsNull,
        TSDataType dataType,
        AtomicInteger intReadCount,
        AtomicInteger binaryReadCount) {
      super(values.length, Optional.ofNullable(valueIsNull), values, dataType);
      this.backingValues = values;
      this.backingNulls = valueIsNull;
      this.intReadCount = intReadCount;
      this.binaryReadCount = binaryReadCount;
    }

    @Override
    public int getInt(int position) {
      intReadCount.incrementAndGet();
      return super.getInt(position);
    }

    @Override
    public Binary getBinary(int position) {
      binaryReadCount.incrementAndGet();
      return super.getBinary(position);
    }

    @Override
    public Column subColumn(int fromIndex) {
      int[] slicedValues = Arrays.copyOfRange(backingValues, fromIndex, backingValues.length);
      boolean[] slicedNulls =
          backingNulls == null
              ? null
              : Arrays.copyOfRange(backingNulls, fromIndex, backingNulls.length);
      return new CountingIntColumn(
          slicedValues, slicedNulls, getDataType(), intReadCount, binaryReadCount);
    }
  }
}
