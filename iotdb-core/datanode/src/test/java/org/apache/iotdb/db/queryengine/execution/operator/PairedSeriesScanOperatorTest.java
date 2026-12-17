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

package org.apache.iotdb.db.queryengine.execution.operator;

import org.apache.iotdb.calc.execution.operator.Operator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.PairedSeriesScanOperator;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class PairedSeriesScanOperatorTest {
  @Test
  public void testYieldAndSplitOutput() throws Exception {
    int shorterSize = 128;
    Operator first = scan();
    Operator second = scan();
    when(first.hasNextWithTimer()).thenReturn(true, false);
    when(first.nextWithTimer()).thenReturn(points(1, shorterSize + 1));
    // The second scan yields once before returning data. The first scan must keep its block.
    when(second.hasNextWithTimer()).thenReturn(true, true, false);
    when(second.nextWithTimer()).thenReturn(null, points(2, shorterSize));
    try (PairedSeriesScanOperator paired =
        new PairedSeriesScanOperator(
            mock(OperatorContext.class),
            new ArrayList<>(List.of(first, second)),
            List.of(TSDataType.INT64, TSDataType.INT64))) {
      assertTrue(paired.calculateMaxPeekMemory() >= paired.calculateMaxReturnSize());
      assertTrue(paired.calculateRetainedSizeAfterCallingNext() > 0);
      assertTrue(paired.ramBytesUsed() > 0);
      paired.isBlocked().get();
      assertNull(paired.next());
      for (int i = 0; i <= shorterSize; i++) {
        paired.isBlocked().get();
        TsBlock row = paired.next();
        assertEquals(1, row.getPositionCount());
        assertEquals(2 * i + 1, row.getColumn(0).getLong(0));
        assertEquals(10 * (2 * i + 1), row.getColumn(1).getLong(0));
        if (i == shorterSize) {
          assertTrue(row.getColumn(2).isNull(0));
          assertTrue(row.getColumn(3).isNull(0));
        } else {
          assertEquals(2 * i + 2, row.getColumn(2).getLong(0));
          assertEquals(10 * (2 * i + 2), row.getColumn(3).getLong(0));
        }
      }
      paired.isBlocked().get();
      assertNull(paired.next());
      assertTrue(paired.isFinished());
      assertEquals(0, paired.calculateRetainedSizeAfterCallingNext());
      assertEquals(paired.calculateMaxReturnSize(), paired.calculateMaxPeekMemory());
    }
    verify(first).nextWithTimer();
    verify(first).close();
    verify(second).close();
  }

  private static Operator scan() {
    Operator child = mock(Operator.class);
    when(child.isBlocked()).thenAnswer(invocation -> Operator.NOT_BLOCKED);
    // Keep the combined return budget below two rows to exercise retained output.
    when(child.calculateMaxReturnSize()).thenReturn(16L);
    return child;
  }

  private static TsBlock points(long start, int count) {
    TsBlockBuilder builder = new TsBlockBuilder(List.of(TSDataType.INT64));
    for (int i = 0; i < count; i++) {
      long time = start + 2L * i;
      builder.getTimeColumnBuilder().writeLong(time);
      builder.getColumnBuilder(0).writeLong(10 * time);
      builder.declarePosition();
    }
    return builder.build();
  }
}
