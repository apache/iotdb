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

package org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped;

import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.AggregationMask;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.MaskedRecordIterator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.RecordIterator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.array.ObjectBigArray;
import org.apache.iotdb.calc.i18n.CalcMessages;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.udf.api.IoTDBLocal;
import org.apache.iotdb.udf.api.State;
import org.apache.iotdb.udf.api.customizer.parameter.FunctionArguments;
import org.apache.iotdb.udf.api.exception.UDFException;
import org.apache.iotdb.udf.api.relational.AggregateFunction;
import org.apache.iotdb.udf.api.utils.ResultValue;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.block.column.BinaryColumn;
import org.apache.tsfile.read.common.block.column.BinaryColumnBuilder;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.RamUsageEstimator;

import java.util.Arrays;
import java.util.List;

import static org.apache.iotdb.rpc.TSStatusCode.EXECUTE_UDF_ERROR;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;

public class GroupedUserDefinedAggregateAccumulator implements GroupedAccumulator {

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(GroupedUserDefinedAggregateAccumulator.class);
  private final AggregateFunction aggregateFunction;
  private final FunctionArguments functionArguments;
  private final ObjectBigArray<State> stateArray;
  private final List<Type> inputDataTypes;
  private final IoTDBLocal ioTDBLocal;
  // Track changes on the touched groups only. The hash builder requests the total after each page.
  private long retainedStateBytes;
  private boolean init = false;

  public GroupedUserDefinedAggregateAccumulator(
      AggregateFunction aggregateFunction,
      FunctionArguments functionArguments,
      List<Type> inputDataTypes,
      IoTDBLocal ioTDBLocal) {
    checkArgument(
        ioTDBLocal != null, CalcMessages.EXCEPTION_IOTDBLOCAL_MUST_NOT_BE_NULL_FOR_UDAF_CF7EF593);
    this.aggregateFunction = aggregateFunction;
    this.functionArguments = functionArguments;
    this.stateArray = new ObjectBigArray<>();
    this.inputDataTypes = inputDataTypes;
    this.ioTDBLocal = ioTDBLocal;
  }

  private void initIfNeeded() {
    if (init) {
      return;
    }
    try {
      aggregateFunction.beforeStart(functionArguments, ioTDBLocal);
      init = true;
    } catch (UDFException e) {
      throw new IoTDBRuntimeException(e, EXECUTE_UDF_ERROR.getStatusCode());
    }
  }

  @Override
  public long getEstimatedSize() {
    return INSTANCE_SIZE + stateArray.sizeOf() + retainedStateBytes;
  }

  @Override
  public void setGroupCount(long groupCount) {
    stateArray.ensureCapacity(groupCount);
  }

  private State getOrCreateState(int groupId) {
    State state = stateArray.get(groupId);
    if (state == null) {
      state = aggregateFunction.createState();
      stateArray.set(groupId, state);
      retainedStateBytes += state.getEstimatedSize();
    }
    return state;
  }

  @Override
  public void addInput(int[] groupIds, Column[] arguments, AggregationMask mask) {
    initIfNeeded();
    RecordIterator iterator =
        mask.isSelectAll()
            ? new RecordIterator(
                Arrays.asList(arguments), inputDataTypes, arguments[0].getPositionCount())
            : new MaskedRecordIterator(Arrays.asList(arguments), inputDataTypes, mask);

    int[] selected = mask.isSelectAll() ? null : mask.getSelectedPositions();
    int index = 0;
    while (iterator.hasNext()) {
      State state = getOrCreateState(groupIds[selected == null ? index : selected[index]]);
      long before = state.getEstimatedSize();
      aggregateFunction.addInput(state, iterator.next(), ioTDBLocal);
      retainedStateBytes += state.getEstimatedSize() - before;
      index++;
    }
  }

  @Override
  public void addIntermediate(int[] groupIds, Column argument) {
    initIfNeeded();
    checkArgument(
        argument instanceof BinaryColumn
            || (argument instanceof RunLengthEncodedColumn
                && ((RunLengthEncodedColumn) argument).getValue() instanceof BinaryColumn),
        CalcMessages
            .EXCEPTION_INTERMEDIATE_INPUT_AND_OUTPUT_OF_UDAF_SHOULD_BE_BINARYCOLUMN_6F28900F);

    for (int i = 0; i < groupIds.length; i++) {
      if (!argument.isNull(i)) {
        State otherState = aggregateFunction.createState();
        Binary otherStateBinary = argument.getBinary(i);
        otherState.deserialize(otherStateBinary.getValues());
        State state = getOrCreateState(groupIds[i]);
        long before = state.getEstimatedSize();
        aggregateFunction.combineState(state, otherState, ioTDBLocal);
        retainedStateBytes += state.getEstimatedSize() - before;
      }
    }
  }

  @Override
  public void evaluateIntermediate(int groupId, ColumnBuilder columnBuilder) {
    initIfNeeded();
    checkArgument(
        columnBuilder instanceof BinaryColumnBuilder,
        CalcMessages
            .EXCEPTION_INTERMEDIATE_INPUT_AND_OUTPUT_OF_UDAF_SHOULD_BE_BINARYCOLUMN_6F28900F);
    if (stateArray.get(groupId) == null) {
      throw new IllegalStateException(
          String.format(CalcMessages.STATE_FOR_GROUP_NOT_FOUND, groupId));
    }
    byte[] bytes = stateArray.get(groupId).serialize();
    columnBuilder.writeBinary(new Binary(bytes));
  }

  @Override
  public void evaluateFinal(int groupId, ColumnBuilder columnBuilder) {
    initIfNeeded();
    ResultValue resultValue = new ResultValue(columnBuilder);
    aggregateFunction.outputFinal(getOrCreateState(groupId), resultValue, ioTDBLocal);
  }

  @Override
  public void prepareFinal() {
    // do nothing
  }

  @Override
  public void reset() {
    stateArray.reset();
    retainedStateBytes = 0;
  }

  @Override
  public void close() {
    initIfNeeded();
    aggregateFunction.beforeDestroy(ioTDBLocal);
    ioTDBLocal.close();
    stateArray.forEach(
        state -> {
          if (state != null) {
            state.destroyState();
          }
        });
  }
}
