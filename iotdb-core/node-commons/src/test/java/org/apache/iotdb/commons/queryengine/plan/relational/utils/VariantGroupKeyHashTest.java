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

package org.apache.iotdb.commons.queryengine.plan.relational.utils;

import org.apache.iotdb.commons.queryengine.execution.operator.source.relational.aggregation.grouped.hash.FlatHashStrategy;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.read.common.block.column.IntColumn;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.junit.Test;

import java.util.List;
import java.util.Optional;

import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class VariantGroupKeyHashTest {

  private static Column variantColumn() {
    // Row 0: INT32 100 (device-level INT32 type); row 1: INT64 100; row 2: INT64 101.
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeInt(100).writeLong(100L).writeLong(101L);
    return builder.build();
  }

  @Test
  public void testInt32AndInt64SameValueHashTheSameUnderSuperType() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 3);
    builder.writeInt(100).writeLong(100L).writeLong(101L);
    Column[] columns = {builder.build()};

    FlatHashStrategy strategy = TypeUtil.getFlatHashStrategy(List.of(INT64));
    // Both rows read through the INT64 superType getter, so they hash and encode identically.
    assertEquals(strategy.hash(columns, 0), strategy.hash(columns, 1));
    assertNotEquals(strategy.hash(columns, 0), strategy.hash(columns, 2));

    byte[] leftFixed = new byte[strategy.getTotalFlatFixedLength()];
    strategy.writeFlat(columns, 0, leftFixed, 0, new byte[0], 0);
    byte[] rightFixed = new byte[strategy.getTotalFlatFixedLength()];
    strategy.writeFlat(columns, 1, rightFixed, 0, new byte[0], 0);
    assertArrayEquals(leftFixed, rightFixed);

    assertTrue(strategy.valueNotDistinctFrom(leftFixed, 0, new byte[0], columns, 1));
    assertFalse(strategy.valueNotDistinctFrom(leftFixed, 0, new byte[0], columns, 2));
  }

  @Test
  public void testPlainColumnsStillGroupAsBefore() {
    Column[] intColumns = {new IntColumn(1, Optional.empty(), new int[] {100})};
    Column[] longColumns = {new LongColumn(1, Optional.empty(), new long[] {100L})};
    FlatHashStrategy intStrategy = TypeUtil.getFlatHashStrategy(List.of(INT64));
    FlatHashStrategy longStrategy = TypeUtil.getFlatHashStrategy(List.of(INT64));
    assertEquals(intStrategy.hash(intColumns, 0), longStrategy.hash(longColumns, 0));
  }
}
