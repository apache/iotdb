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

package org.apache.iotdb.db.utils;

import org.apache.iotdb.db.queryengine.plan.relational.metadata.VariantAlignedDeviceEntry;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.read.common.block.column.IntColumn;
import org.apache.tsfile.read.common.block.column.LongColumn;
import org.apache.tsfile.read.common.block.column.NullColumn;
import org.apache.tsfile.read.common.block.column.VariantColumn;
import org.apache.tsfile.read.common.type.VariantType;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.Optional;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** Scan output conversion from a device's physical scalar column back into a VARIANT column. */
public class VariantColumnConversionTest {

  private static Column toVariant(Column source, int positionCount) {
    return TypeServices.Transformation.ALTERED_DATA_TYPE_COLUMN_TRANSFORMER_SERVICE
        .call(VariantType.VARIANT)
        .transform(source, positionCount);
  }

  @Test
  public void testScalarColumnIsTaggedWithItsType() {
    Column ints =
        new IntColumn(3, Optional.of(new boolean[] {false, true, false}), new int[] {7, 0, 42});
    VariantColumn converted = (VariantColumn) toVariant(ints, 3);
    assertEquals(TSDataType.INT32, converted.getType(0));
    assertEquals(7, converted.getInt(0));
    assertTrue(converted.isNull(1));
    assertEquals(42, converted.getInt(2));

    Column longs = new LongColumn(2, Optional.empty(), new long[] {7L, 42L});
    VariantColumn convertedLongs = (VariantColumn) toVariant(longs, 2);
    assertEquals(TSDataType.INT64, convertedLongs.getType(0));
    assertEquals(42L, convertedLongs.getLong(1));
  }

  @Test
  public void testAllNullSourcesBecomeAllNullVariantColumn() {
    VariantColumn fromNull = (VariantColumn) toVariant(new NullColumn(3), 3);
    assertEquals(3, fromNull.getPositionCount());
    assertTrue(fromNull.isNull(0));
    assertTrue(fromNull.isNull(2));

    Column allNullInts =
        new IntColumn(2, Optional.of(new boolean[] {true, true}), new int[] {0, 0});
    VariantColumn fromNulls = (VariantColumn) toVariant(allNullInts, 2);
    assertEquals(2, fromNulls.getPositionCount());
    assertTrue(fromNulls.isNull(0));
  }

  @Test
  public void testVariantAlignedDeviceEntryResolvesTypeByName() {
    IDeviceID deviceID = IDeviceID.Factory.DEFAULT_FACTORY.create("root.db.t.a");
    VariantAlignedDeviceEntry entry =
        new VariantAlignedDeviceEntry(
            deviceID,
            new org.apache.tsfile.utils.Binary[0],
            new String[] {"v1", "v2"},
            new TSDataType[] {TSDataType.INT32, TSDataType.DOUBLE});
    assertEquals(TSDataType.INT32, entry.findVariantColumnType("v1"));
    assertEquals(TSDataType.DOUBLE, entry.findVariantColumnType("v2"));
    assertNull(entry.findVariantColumnType("other"));

    ByteBuffer buffer = ByteBuffer.allocate(1024);
    entry.serialize(buffer);
    buffer.flip();
    VariantAlignedDeviceEntry deserialized =
        (VariantAlignedDeviceEntry)
            org.apache.iotdb.db.queryengine.plan.relational.metadata.DeviceEntry.deserialize(
                buffer);
    assertEquals(TSDataType.INT32, deserialized.findVariantColumnType("v1"));
    assertEquals(TSDataType.DOUBLE, deserialized.findVariantColumnType("v2"));
  }
}
