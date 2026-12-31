/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.calc.execution.operator.process.window.function.value;

import org.apache.iotdb.calc.execution.operator.process.window.function.WindowFunction;
import org.apache.iotdb.calc.execution.operator.process.window.partition.Partition;
import org.apache.iotdb.calc.i18n.CalcMessages;
import org.apache.iotdb.calc.utils.TypeServices;
import org.apache.iotdb.commons.exception.SemanticException;

import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.type.Type;

public abstract class ValueWindowFunction implements WindowFunction {
  @Override
  public void reset() {
    // do nothing, value functions are stateless
  }

  @Override
  public void transform(
      Partition partition,
      ColumnBuilder builder,
      int index,
      int frameStart,
      int frameEnd,
      int peerGroupStart,
      int peerGroupEnd) {
    transform(partition, builder, index, frameStart, frameEnd);
  }

  public abstract void transform(
      Partition partition, ColumnBuilder builder, int index, int frameStart, int frameEnd);

  protected static long getOffset(Partition partition, int offsetChannel, int index) {
    long offset = offsetChannel >= 0 ? partition.getLong(offsetChannel, index) : 1;
    if (offset < 0) {
      throw new SemanticException(CalcMessages.EXCEPTION_OFFSET_MUST_BE_AT_LEAST_0_D5F2323B);
    }
    return offset;
  }

  protected void writeDefaultValue(
      Partition partition, int defaultValChannel, int index, ColumnBuilder builder) {
    TypeServices.DEFAULT_VALUE_WRITER_SERVICE
        .call(Type.fromTsDataType(builder.getDataType()))
        .write(partition, defaultValChannel, index, builder);
  }

  @Override
  public boolean needPeerGroup() {
    return false;
  }
}
