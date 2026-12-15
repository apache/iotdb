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

package org.apache.iotdb.db.queryengine.execution.operator.process.tvf;

import org.apache.iotdb.calc.execution.operator.Operator;
import org.apache.iotdb.calc.execution.operator.process.function.PartitionRecognizer;
import org.apache.iotdb.calc.execution.operator.process.function.TableFunctionOperator;
import org.apache.iotdb.calc.execution.operator.process.function.partition.PartitionState;
import org.apache.iotdb.calc.execution.operator.process.function.partition.Slice;
import org.apache.iotdb.commons.concurrent.IoTDBThreadPoolFactory;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.relational.function.tvf.PatternMatchTableFunction;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.common.PlanFragmentId;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.driver.DriverContext;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceStateMachine;
import org.apache.iotdb.db.queryengine.execution.operator.OperatorContext;
import org.apache.iotdb.udf.api.IoTDBLocal;
import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.relational.table.TableFunctionProcessorProvider;
import org.apache.iotdb.udf.api.relational.table.argument.Argument;
import org.apache.iotdb.udf.api.relational.table.argument.ScalarArgument;
import org.apache.iotdb.udf.api.relational.table.argument.TableArgument;
import org.apache.iotdb.udf.api.relational.table.processor.TableFunctionDataProcessor;
import org.apache.iotdb.udf.api.type.Type;

import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.utils.Binary;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.iotdb.calc.plan.planner.CommonOperatorUtils.TIME_COLUMN_TEMPLATE;
import static org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext.createFragmentInstanceContext;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

public class TableFunctionOperatorTest {
  private static final ExecutorService instanceNotificationExecutor =
      IoTDBThreadPoolFactory.newFixedThreadPool(
          1, "TableFunctionOperator-test-instance-notification");
  private static final Binary D1_BINARY = new Binary("d1", TSFileConfig.STRING_CHARSET);
  private static final Binary D2_BINARY = new Binary("d2", TSFileConfig.STRING_CHARSET);
  private static final Binary D3_BINARY = new Binary("d3", TSFileConfig.STRING_CHARSET);
  private static final Binary D5_BINARY = new Binary("d5", TSFileConfig.STRING_CHARSET);

  @AfterClass
  public static void tearDown() {
    instanceNotificationExecutor.shutdown();
  }

  // child output
  // Time,              deviceId,   temp,     hum
  // 1717171200000         d1       27.1      60
  // 1719763200000         d1       27.2      60
  // ------------------------------------------------ TsBlock-1
  // 1722441600000         d1       27.3      61
  // 1725120000000         d2       29.3      62
  // 1725130000000         d2       29.3      62
  // 1725140000000         d2       29.3      63
  // ------------------------------------------------ TsBlock-2
  // empty block
  // ------------------------------------------------ TsBlock-3
  // null block
  // ------------------------------------------------ TsBlock-4
  // 1722441600000         d3       27.1      63
  // 1722441800000         d3       26.9      64
  // 1722551600000         d5       25.8      64
  // ------------------------------------------------ TsBlock-5
  // 1722552800000         d5       26.9      65
  // 1722553000000         d5       25.8      65
  // ------------------------------------------------ TsBlock-6
  private Operator constructChildOperator(DriverContext driverContext) {
    return new Operator() {

      private final long[][] timeArray =
          new long[][] {
            {1717171200000L, 1719763200000L},
            {1722441600000L, 1725120000000L, 1725130000000L, 1725140000000L},
            {},
            null,
            {1722441600000L, 1722441800000L, 1722551600000L},
            {1722552800000L, 1722553000000L},
          };

      private final double[][] tempArray =
          new double[][] {
            {27.1, 27.2}, {27.3, 29.3, 29.3, 29.3}, {}, null, {27.1, 26.9, 25.8}, {26.9, 25.8},
          };

      private final int[][] humArray =
          new int[][] {
            {60, 60}, {61, 62, 62, 63}, {}, null, {63, 64, 64}, {65, 65},
          };

      private final Binary[][] deviceIdArray =
          new Binary[][] {
            {D1_BINARY, D1_BINARY},
            {D1_BINARY, D2_BINARY, D2_BINARY, D2_BINARY},
            {},
            null,
            {D3_BINARY, D3_BINARY, D5_BINARY},
            {D5_BINARY, D5_BINARY},
          };

      private int index = 0;

      @Override
      public OperatorContext getOperatorContext() {
        return driverContext.getOperatorContexts().get(0);
      }

      @Override
      public TsBlock next() {
        if (timeArray[index] == null) {
          index++;
          return null;
        }
        TsBlockBuilder builder =
            new TsBlockBuilder(
                timeArray[index].length,
                Arrays.asList(
                    TSDataType.TIMESTAMP, TSDataType.STRING, TSDataType.DOUBLE, TSDataType.INT32));
        for (int i = 0, size = timeArray[index].length; i < size; i++) {
          builder.getColumnBuilder(0).writeLong(timeArray[index][i]);
          builder.getColumnBuilder(1).writeBinary(deviceIdArray[index][i]);
          builder.getColumnBuilder(2).writeDouble(tempArray[index][i]);
          builder.getColumnBuilder(3).writeInt(humArray[index][i]);
        }
        builder.declarePositions(timeArray[index].length);
        index++;
        return builder.build(
            new RunLengthEncodedColumn(TIME_COLUMN_TEMPLATE, builder.getPositionCount()));
      }

      @Override
      public boolean hasNext() throws Exception {
        return index < timeArray.length;
      }

      @Override
      public void close() throws Exception {}

      @Override
      public boolean isFinished() throws Exception {
        return index >= tempArray.length;
      }

      @Override
      public long calculateMaxPeekMemory() {
        return 0;
      }

      @Override
      public long calculateMaxReturnSize() {
        return 0;
      }

      @Override
      public long calculateRetainedSizeAfterCallingNext() {
        return 0;
      }

      @Override
      public long ramBytesUsed() {
        return 0;
      }
    };
  }

  @Test
  public void testPartitionRecognizer() {
    QueryId queryId = new QueryId("stub_query");
    FragmentInstanceId instanceId =
        new FragmentInstanceId(new PlanFragmentId(queryId, 0), "stub-instance");
    FragmentInstanceStateMachine stateMachine =
        new FragmentInstanceStateMachine(instanceId, instanceNotificationExecutor);
    FragmentInstanceContext fragmentInstanceContext =
        createFragmentInstanceContext(instanceId, stateMachine);
    DriverContext driverContext = new DriverContext(fragmentInstanceContext, 0);
    try (Operator childOperator = constructChildOperator(driverContext)) {
      PartitionRecognizer partitionRecognizer =
          new PartitionRecognizer(
              Collections.singletonList(1),
              Arrays.asList(0, 1, 3),
              Arrays.asList(0, 1, 2, 3),
              Arrays.asList(
                  TSDataType.TIMESTAMP, TSDataType.STRING, TSDataType.DOUBLE, TSDataType.INT32));
      PartitionState state = partitionRecognizer.nextState();
      Assert.assertEquals(PartitionState.INIT_STATE, state);
      Assert.assertEquals(PartitionState.INIT_STATE, partitionRecognizer.nextState());
      // 1. add first TsBlock, expected NEW_PARTITION and NEED_MORE_DATA
      Assert.assertTrue(childOperator.hasNext());
      partitionRecognizer.addTsBlock(childOperator.next());
      state = partitionRecognizer.nextState();
      Assert.assertEquals(PartitionState.StateType.NEW_PARTITION, state.getStateType());
      checkIteratorSimply(
          state.getSlice(),
          Arrays.asList(
              Arrays.asList(1717171200000L, D1_BINARY, 60),
              Arrays.asList(1719763200000L, D1_BINARY, 60)));
      state = partitionRecognizer.nextState();
      Assert.assertEquals(PartitionState.StateType.NEED_MORE_DATA, state.getStateType());
      // 2. add second TsBlock, expected ITERATING, NEW_PARTITION and NEED_MORE_DATA
      Assert.assertTrue(childOperator.hasNext());
      partitionRecognizer.addTsBlock(childOperator.next());
      state = partitionRecognizer.nextState();
      Assert.assertEquals(PartitionState.StateType.ITERATING, state.getStateType());
      checkIteratorSimply(
          state.getSlice(),
          Collections.singletonList(Arrays.asList(1722441600000L, D1_BINARY, 61)));
      state = partitionRecognizer.nextState();
      Assert.assertEquals(PartitionState.StateType.NEW_PARTITION, state.getStateType());
      checkIteratorSimply(
          state.getSlice(),
          Arrays.asList(
              Arrays.asList(1725120000000L, D2_BINARY, 62),
              Arrays.asList(1725130000000L, D2_BINARY, 62),
              Arrays.asList(1725140000000L, D2_BINARY, 63)));
      state = partitionRecognizer.nextState();
      Assert.assertEquals(PartitionState.StateType.NEED_MORE_DATA, state.getStateType());
      // 3. add third and fourth TsBlock, expected NEED_MORE_DATA
      Assert.assertTrue(childOperator.hasNext());
      partitionRecognizer.addTsBlock(childOperator.next());
      state = partitionRecognizer.nextState();
      Assert.assertEquals(PartitionState.StateType.NEED_MORE_DATA, state.getStateType());
      Assert.assertTrue(childOperator.hasNext());
      partitionRecognizer.addTsBlock(childOperator.next());
      state = partitionRecognizer.nextState();
      Assert.assertEquals(PartitionState.StateType.NEED_MORE_DATA, state.getStateType());
      // 4. add fifth TsBlock, expected NEW_PARTITION, NEW_PARTITION and NEED_MORE_DATA
      Assert.assertTrue(childOperator.hasNext());
      partitionRecognizer.addTsBlock(childOperator.next());
      state = partitionRecognizer.nextState();
      Assert.assertEquals(PartitionState.StateType.NEW_PARTITION, state.getStateType());
      checkIteratorSimply(
          state.getSlice(),
          Arrays.asList(
              Arrays.asList(1722441600000L, D3_BINARY, 63),
              Arrays.asList(1722441800000L, D3_BINARY, 64)));
      state = partitionRecognizer.nextState();
      Assert.assertEquals(PartitionState.StateType.NEW_PARTITION, state.getStateType());
      checkIteratorSimply(
          state.getSlice(),
          Collections.singletonList(Arrays.asList(1722551600000L, D5_BINARY, 64)));
      state = partitionRecognizer.nextState();
      Assert.assertEquals(PartitionState.StateType.NEED_MORE_DATA, state.getStateType());
      // 5. add sixth TsBlock, expected ITERATING and  NEED_MORE_DATA
      Assert.assertTrue(childOperator.hasNext());
      partitionRecognizer.addTsBlock(childOperator.next());
      state = partitionRecognizer.nextState();
      Assert.assertEquals(PartitionState.StateType.ITERATING, state.getStateType());
      checkIteratorSimply(
          state.getSlice(),
          Arrays.asList(
              Arrays.asList(1722552800000L, D5_BINARY, 65),
              Arrays.asList(1722553000000L, D5_BINARY, 65)));
      state = partitionRecognizer.nextState();
      Assert.assertEquals(PartitionState.StateType.NEED_MORE_DATA, state.getStateType());
      // no more data, expected FINISHED
      Assert.assertFalse(childOperator.hasNext());
      partitionRecognizer.noMoreData();
      state = partitionRecognizer.nextState();
      Assert.assertEquals(PartitionState.StateType.FINISHED, state.getStateType());
    } catch (Exception e) {
      e.printStackTrace();
      fail(e.getMessage());
    }
  }

  @Test
  public void testResultTsBlockUsesAbstractOperatorSplitting() throws Exception {
    assertResultTsBlockUsesAbstractOperatorSplitting(false, false);
    assertResultTsBlockUsesAbstractOperatorSplitting(true, false);
  }

  @Test
  public void testFinishResultUsesAbstractOperatorSplitting() throws Exception {
    assertResultTsBlockUsesAbstractOperatorSplitting(false, true);
    assertResultTsBlockUsesAbstractOperatorSplitting(true, true);
  }

  private void assertResultTsBlockUsesAbstractOperatorSplitting(
      boolean withPassThrough, boolean outputInFinish) throws Exception {
    int originalMaxBlockSize =
        TSFileDescriptor.getInstance().getConfig().getMaxTsBlockSizeInBytes();
    int maxBlockSize = 128;
    // AbstractOperator uses at least one byte as the estimated size of each row, so producing more
    // rows than the configured byte limit guarantees that the result must be split.
    int outputRowCount = maxBlockSize * 2;
    try {
      OperatorContext operatorContext =
          createOperatorContext(
              "abstract_operator_split_" + withPassThrough + "_" + outputInFinish);
      TableFunctionProcessorProvider provider =
          new TableFunctionProcessorProvider() {
            @Override
            public TableFunctionDataProcessor getDataProcessor() {
              return new TableFunctionDataProcessor() {
                @Override
                public void process(
                    Record input,
                    List<ColumnBuilder> properColumnBuilders,
                    ColumnBuilder passThroughIndexBuilder) {
                  if (!outputInFinish) {
                    appendRows(properColumnBuilders, passThroughIndexBuilder);
                  }
                }

                @Override
                public void finish(
                    List<ColumnBuilder> properColumnBuilders,
                    ColumnBuilder passThroughIndexBuilder) {
                  if (outputInFinish) {
                    appendRows(properColumnBuilders, passThroughIndexBuilder);
                  }
                }

                private void appendRows(
                    List<ColumnBuilder> properColumnBuilders,
                    ColumnBuilder passThroughIndexBuilder) {
                  for (int i = 0; i < outputRowCount; i++) {
                    properColumnBuilders.get(0).writeLong(i);
                    if (passThroughIndexBuilder != null) {
                      passThroughIndexBuilder.writeLong(0);
                    }
                  }
                }
              };
            }
          };

      Operator singleRowChild = constructLongChildOperator(operatorContext, new long[] {1});

      // FragmentInstanceContext initialization reloads the TsFile configuration, so apply the test
      // limit immediately before constructing the operator that captures it.
      TSFileDescriptor.getInstance().getConfig().setMaxTsBlockSizeInBytes(maxBlockSize);
      int returnedRows = 0;
      int returnedBlocks = 0;
      try (TableFunctionOperator operator =
          new TableFunctionOperator(
              operatorContext,
              provider,
              singleRowChild,
              Collections.singletonList(TSDataType.INT64),
              withPassThrough
                  ? Arrays.asList(TSDataType.INT64, TSDataType.INT64)
                  : Collections.singletonList(TSDataType.INT64),
              1,
              Collections.singletonList(0),
              withPassThrough ? Collections.singletonList(0) : Collections.emptyList(),
              withPassThrough,
              Collections.emptyList(),
              false,
              mock(IoTDBLocal.class))) {
        assertEquals(maxBlockSize, operator.calculateMaxReturnSize());
        while (!operator.isFinished()) {
          operator.isBlocked();
          TsBlock block = operator.next();
          if (block == null) {
            continue;
          }
          returnedBlocks++;
          for (int i = 0; i < block.getPositionCount(); i++) {
            assertEquals(returnedRows, block.getColumn(0).getLong(i));
            if (withPassThrough) {
              assertEquals(1, block.getColumn(1).getLong(i));
            }
            returnedRows++;
          }
        }
      }

      assertEquals(outputRowCount, returnedRows);
      Assert.assertTrue("Returned block count: " + returnedBlocks, returnedBlocks > 1);
    } finally {
      TSFileDescriptor.getInstance().getConfig().setMaxTsBlockSizeInBytes(originalMaxBlockSize);
    }
  }

  @Test
  public void testPartitionResultsAreDrainedBeforeProcessingNextPartition() throws Exception {
    int originalMaxBlockSize =
        TSFileDescriptor.getInstance().getConfig().getMaxTsBlockSizeInBytes();
    int maxBlockSize = 128;
    int outputRowCount = maxBlockSize * 2;
    try {
      OperatorContext operatorContext = createOperatorContext("abstract_operator_split_partitions");
      AtomicInteger processorCount = new AtomicInteger();
      TableFunctionProcessorProvider provider =
          new TableFunctionProcessorProvider() {
            @Override
            public TableFunctionDataProcessor getDataProcessor() {
              int resultOffset = processorCount.getAndIncrement() * outputRowCount;
              return new TableFunctionDataProcessor() {
                @Override
                public void process(
                    Record input,
                    List<ColumnBuilder> properColumnBuilders,
                    ColumnBuilder passThroughIndexBuilder) {
                  for (int i = 0; i < outputRowCount; i++) {
                    properColumnBuilders.get(0).writeLong(resultOffset + i);
                  }
                }
              };
            }
          };
      Operator twoPartitionChild = constructLongChildOperator(operatorContext, new long[] {1, 2});

      TSFileDescriptor.getInstance().getConfig().setMaxTsBlockSizeInBytes(maxBlockSize);
      int returnedRows = 0;
      int returnedBlocks = 0;
      try (TableFunctionOperator operator =
          new TableFunctionOperator(
              operatorContext,
              provider,
              twoPartitionChild,
              Collections.singletonList(TSDataType.INT64),
              Collections.singletonList(TSDataType.INT64),
              1,
              Collections.singletonList(0),
              Collections.emptyList(),
              false,
              Collections.singletonList(0),
              false,
              mock(IoTDBLocal.class))) {
        while (!operator.isFinished()) {
          operator.isBlocked();
          TsBlock block = operator.next();
          if (block == null) {
            continue;
          }
          returnedBlocks++;
          for (int i = 0; i < block.getPositionCount(); i++) {
            assertEquals(returnedRows++, block.getColumn(0).getLong(i));
          }
        }
      }

      assertEquals(2, processorCount.get());
      assertEquals(2 * outputRowCount, returnedRows);
      Assert.assertTrue("Returned block count: " + returnedBlocks, returnedBlocks > 2);
    } finally {
      TSFileDescriptor.getInstance().getConfig().setMaxTsBlockSizeInBytes(originalMaxBlockSize);
    }
  }

  @Test
  public void testCloseReleasesPendingResultState() throws Exception {
    int originalMaxBlockSize =
        TSFileDescriptor.getInstance().getConfig().getMaxTsBlockSizeInBytes();
    int maxBlockSize = 128;
    int outputRowCount = maxBlockSize * 2;
    try {
      OperatorContext operatorContext =
          createOperatorContext("close_pending_table_function_result");
      AtomicBoolean processorDestroyed = new AtomicBoolean();
      TableFunctionProcessorProvider provider =
          new TableFunctionProcessorProvider() {
            @Override
            public TableFunctionDataProcessor getDataProcessor() {
              return new TableFunctionDataProcessor() {
                @Override
                public void process(
                    Record input,
                    List<ColumnBuilder> properColumnBuilders,
                    ColumnBuilder passThroughIndexBuilder) {
                  for (int i = 0; i < outputRowCount; i++) {
                    properColumnBuilders.get(0).writeLong(i);
                  }
                }

                @Override
                public void beforeDestroy() {
                  processorDestroyed.set(true);
                }
              };
            }
          };
      AtomicBoolean childClosed = new AtomicBoolean();
      Operator child = constructLongChildOperator(operatorContext, new long[] {1}, childClosed);
      IoTDBLocal ioTDBLocal = mock(IoTDBLocal.class);

      TSFileDescriptor.getInstance().getConfig().setMaxTsBlockSizeInBytes(maxBlockSize);
      TableFunctionOperator operator =
          new TableFunctionOperator(
              operatorContext,
              provider,
              child,
              Collections.singletonList(TSDataType.INT64),
              // the extra output column is a pass-through column, which makes the operator cache
              // the input slices until the partition ends, so closing it has retained memory to
              // release and ramBytesUsed() has a measurable difference
              Arrays.asList(TSDataType.INT64, TSDataType.INT64),
              1,
              Collections.singletonList(0),
              Collections.singletonList(0),
              false,
              Collections.emptyList(),
              false,
              ioTDBLocal);
      operator.isBlocked();
      Assert.assertNotNull(operator.next());
      long retainedSizeBeforeClose = operator.ramBytesUsed();

      operator.close();

      Assert.assertTrue(childClosed.get());
      Assert.assertTrue(processorDestroyed.get());
      verify(ioTDBLocal).close();
      Assert.assertTrue(operator.ramBytesUsed() < retainedSizeBeforeClose);
    } finally {
      TSFileDescriptor.getInstance().getConfig().setMaxTsBlockSizeInBytes(originalMaxBlockSize);
    }
  }

  @Test
  public void testPatternMatchPassThroughCacheEviction() throws Exception {
    OperatorContext operatorContext = createOperatorContext("pattern_match_cache_eviction");
    // 200 blocks x 103 rows = 20,600 rows in a single partition. Block size 103 is coprime with
    // the 10-row waveform period so matches regularly cross slice boundaries.
    int blockCount = 200;
    int rowsPerBlock = 103;
    int totalRows = blockCount * rowsPerBlock;
    double[] motif = {1.0, 2.0, 3.0, 2.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0};
    long[] totalInputBytes = {0L};

    Operator child =
        new Operator() {
          private int blockIdx = 0;

          @Override
          public OperatorContext getOperatorContext() {
            return operatorContext;
          }

          @Override
          public TsBlock next() {
            TsBlockBuilder builder =
                new TsBlockBuilder(
                    rowsPerBlock,
                    Arrays.asList(TSDataType.TIMESTAMP, TSDataType.DOUBLE, TSDataType.INT64));
            int base = blockIdx * rowsPerBlock;
            for (int i = 0; i < rowsPerBlock; i++) {
              int globalRow = base + i;
              builder.getColumnBuilder(0).writeLong(globalRow + 1L);
              if (globalRow % 500 == 257) {
                builder.getColumnBuilder(1).appendNull();
              } else {
                builder.getColumnBuilder(1).writeDouble(motif[globalRow % motif.length]);
              }
              builder.getColumnBuilder(2).writeLong(globalRow * 7L + 13L);
              builder.declarePosition();
            }
            blockIdx++;
            TsBlock block =
                builder.build(
                    new RunLengthEncodedColumn(TIME_COLUMN_TEMPLATE, builder.getPositionCount()));
            totalInputBytes[0] += block.getRetainedSizeInBytes();
            return block;
          }

          @Override
          public boolean hasNext() {
            return blockIdx < blockCount;
          }

          @Override
          public void close() {}

          @Override
          public boolean isFinished() {
            return blockIdx >= blockCount;
          }

          @Override
          public long calculateMaxPeekMemory() {
            return 0;
          }

          @Override
          public long calculateMaxReturnSize() {
            return 0;
          }

          @Override
          public long calculateRetainedSizeAfterCallingNext() {
            return 0;
          }

          @Override
          public long ramBytesUsed() {
            return 0;
          }
        };

    PatternMatchTableFunction function = new PatternMatchTableFunction();
    Map<String, Argument> arguments = new HashMap<>();
    arguments.put(
        "DATA",
        new TableArgument(
            Arrays.asList(Optional.of("time"), Optional.of("value"), Optional.of("tag_id")),
            Arrays.asList(Type.TIMESTAMP, Type.DOUBLE, Type.INT64),
            Collections.emptyList(),
            Collections.singletonList("time"),
            false));
    arguments.put("TIME_COL", new ScalarArgument(Type.STRING, "time"));
    arguments.put("DATA_COL", new ScalarArgument(Type.STRING, "value"));
    arguments.put("PATTERN", new ScalarArgument(Type.STRING, "1.0,2.0,3.0,2.0,1.0"));
    arguments.put("SMOOTH", new ScalarArgument(Type.DOUBLE, 0.0));
    arguments.put("THRESHOLD", new ScalarArgument(Type.DOUBLE, 1.0));
    arguments.put("WIDTH", new ScalarArgument(Type.DOUBLE, 100.0));
    arguments.put("HEIGHT", new ScalarArgument(Type.DOUBLE, 100.0));
    arguments.put("SMOOTH_ON_PATTERN", new ScalarArgument(Type.BOOLEAN, false));
    TableFunctionProcessorProvider provider =
        function.getProcessorProvider(function.analyze(arguments).getTableFunctionHandle());

    long peakRamBytes = 0L;
    long outputRows = 0L;
    try (TableFunctionOperator operator =
        new TableFunctionOperator(
            operatorContext,
            provider,
            child,
            Arrays.asList(TSDataType.TIMESTAMP, TSDataType.DOUBLE, TSDataType.INT64),
            Arrays.asList(
                TSDataType.INT32,
                TSDataType.DOUBLE,
                TSDataType.TIMESTAMP,
                TSDataType.DOUBLE,
                TSDataType.INT64),
            2,
            Arrays.asList(0, 1),
            Arrays.asList(0, 1, 2),
            true,
            Collections.emptyList(),
            false,
            mock(IoTDBLocal.class))) {
      while (!operator.isFinished()) {
        operator.isBlocked();
        TsBlock block = operator.next();
        peakRamBytes = Math.max(peakRamBytes, operator.ramBytesUsed());
        if (block == null) {
          continue;
        }
        for (int i = 0; i < block.getPositionCount(); i++) {
          long time = block.getColumn(2).getLong(i);
          int globalRow = (int) (time - 1L);
          Assert.assertFalse(block.getColumn(3).isNull(i));
          assertEquals(motif[globalRow % motif.length], block.getColumn(3).getDouble(i), 1e-9);
          assertEquals(globalRow * 7L + 13L, block.getColumn(4).getLong(i));
          assertEquals(0.0, block.getColumn(1).getDouble(i), 1e-9);
          outputRows++;
        }
      }
    }

    Assert.assertTrue("Expected matches across " + totalRows + " rows", outputRows > 9000);
    // Without watermark-based eviction, PartitionCache retains all 200 slices (~totalInputBytes).
    // With eviction, peak retained memory stays a tiny fraction of the partition size.
    Assert.assertTrue(
        "Expected peakRamBytes ("
            + peakRamBytes
            + ") to be much smaller than totalInputBytes ("
            + totalInputBytes[0]
            + ")",
        peakRamBytes * 10 < totalInputBytes[0]);
  }

  private Operator constructLongChildOperator(
      OperatorContext operatorContext, long[] values, AtomicBoolean closed) {
    return new Operator() {
      private boolean consumed;

      @Override
      public OperatorContext getOperatorContext() {
        return operatorContext;
      }

      @Override
      public TsBlock next() {
        TsBlockBuilder builder =
            new TsBlockBuilder(values.length, Collections.singletonList(TSDataType.INT64));
        for (long value : values) {
          builder.getColumnBuilder(0).writeLong(value);
          builder.declarePosition();
        }
        consumed = true;
        return builder.build(
            new RunLengthEncodedColumn(TIME_COLUMN_TEMPLATE, builder.getPositionCount()));
      }

      @Override
      public boolean hasNext() {
        return !consumed;
      }

      @Override
      public void close() {
        closed.set(true);
      }

      @Override
      public boolean isFinished() {
        return consumed;
      }

      @Override
      public long calculateMaxPeekMemory() {
        return 0;
      }

      @Override
      public long calculateMaxReturnSize() {
        return 0;
      }

      @Override
      public long calculateRetainedSizeAfterCallingNext() {
        return 0;
      }

      @Override
      public long ramBytesUsed() {
        return 0;
      }
    };
  }

  private Operator constructLongChildOperator(OperatorContext operatorContext, long[] values) {
    return constructLongChildOperator(operatorContext, values, new AtomicBoolean());
  }

  private OperatorContext createOperatorContext(String queryName) {
    QueryId queryId = new QueryId(queryName);
    FragmentInstanceId instanceId =
        new FragmentInstanceId(new PlanFragmentId(queryId, 0), "stub-instance");
    FragmentInstanceStateMachine stateMachine =
        new FragmentInstanceStateMachine(instanceId, instanceNotificationExecutor);
    FragmentInstanceContext fragmentInstanceContext =
        createFragmentInstanceContext(instanceId, stateMachine);
    DriverContext driverContext = new DriverContext(fragmentInstanceContext, 0);
    return driverContext.addOperatorContext(
        0, new PlanNodeId("tvf"), TableFunctionOperator.class.getSimpleName());
  }

  private void checkIteratorSimply(Slice slice, List<List<Object>> expected) {
    Iterator<Record> recordIterable = slice.getRequiredRecordIterator(false);
    int i = 0;
    while (recordIterable.hasNext()) {
      Record record = recordIterable.next();
      List<Object> recordList = expected.get(i);
      Assert.assertEquals(recordList.size(), record.size());
      for (int j = 0; j < recordList.size(); j++) {
        assertEquals(recordList.get(j), record.getObject(j));
      }
      i++;
    }
    Assert.assertEquals(expected.size(), i);
  }
}
