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

import org.apache.iotdb.calc.execution.operator.process.window.partition.Partition;

import org.apache.tsfile.block.column.ColumnBuilder;

import java.util.List;

public class LeadFunction extends ValueWindowFunction {
  private final int channel;
  private final int offsetChannel;
  private final int defaultValChannel;
  private final boolean ignoreNull;

  public LeadFunction(List<Integer> argumentChannels, boolean ignoreNull) {
    this.channel = argumentChannels.get(0);
    this.offsetChannel = argumentChannels.size() > 1 ? argumentChannels.get(1) : -1;
    this.defaultValChannel = argumentChannels.size() > 2 ? argumentChannels.get(2) : -1;
    this.ignoreNull = ignoreNull;
  }

  @Override
  public void transform(
      Partition partition, ColumnBuilder builder, int index, int frameStart, int frameEnd) {
    if (offsetChannel >= 0 && partition.isNull(offsetChannel, index)) {
      builder.appendNull();
      return;
    }

    int length = partition.getPositionCount();
    long offset = getOffset(partition, offsetChannel, index);

    int pos;
    if (ignoreNull && offset > 0) {
      int nonNullCount = 0;
      pos = index + 1;
      while (pos < length) {
        if (!partition.isNull(channel, pos)) {
          nonNullCount++;
          if (nonNullCount == offset) {
            break;
          }
        }

        pos++;
      }
    } else {
      pos = offset >= length - index ? length : index + (int) offset;
    }

    if (pos < length) {
      if (!partition.isNull(channel, pos)) {
        partition.writeTo(builder, channel, pos);
      } else {
        builder.appendNull();
      }
    } else if (defaultValChannel >= 0) {
      writeDefaultValue(partition, defaultValChannel, index, builder);
    } else {
      builder.appendNull();
    }
  }

  @Override
  public boolean needFrame() {
    return false;
  }
}
