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

package org.apache.iotdb.calc.transformation.dag.column;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.write.UnSupportedDataTypeException;
import org.junit.Test;

import java.util.Optional;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class DeclaredTypeVariantColumnTest {

  @Test
  public void testPlainColumnPassesThrough() {
    Column column = new LongColumn(2, Optional.empty(), new long[] {1, 2});
    assertSame(column, DeclaredTypeVariantColumn.adapt(column, TSDataType.INT64));
  }

  @Test
  public void testVariantColumnIsViewedAsDeclaredType() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.writeInt(5).writeLong(10L);

    Column view = DeclaredTypeVariantColumn.adapt(builder.build(), TSDataType.INT64);
    assertEquals(TSDataType.INT64, view.getDataType());
    // the INT32 value is read through the INT64 declared type
    assertEquals(5L, view.getLong(0));
    assertEquals(10L, view.getLong(1));
  }

  @Test
  public void testAllNullVariantBlockAdaptsThroughRle() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 2);
    builder.appendNull().appendNull();
    Column allNull = builder.build();
    assertTrue(allNull instanceof RunLengthEncodedColumn);

    Column view = DeclaredTypeVariantColumn.adapt(allNull, TSDataType.INT64);
    assertEquals(TSDataType.INT64, view.getDataType());
    assertTrue(view.isNull(0));
    assertTrue(view.isNull(1));
  }

  @Test
  public void testUnresolvedVariantIsRejected() {
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 1);
    builder.writeInt(5);
    Column column = builder.build();

    assertThrows(
        UnSupportedDataTypeException.class,
        () -> DeclaredTypeVariantColumn.adapt(column, TSDataType.VARIANT));
    assertThrows(
        UnSupportedDataTypeException.class, () -> DeclaredTypeVariantColumn.adapt(column, null));
  }
}
