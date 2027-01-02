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

import org.apache.iotdb.db.queryengine.plan.relational.metadata.DeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.VariantAlignedDeviceEntry;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.Binary;
import org.junit.Test;

import java.nio.ByteBuffer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** A device entry carries the bound type of each VARIANT column by its scan request position. */
public class VariantAlignedDeviceEntryTest {

  @Test
  public void testVariantColumnTypesArePositional() {
    IDeviceID deviceID = IDeviceID.Factory.DEFAULT_FACTORY.create("root.db.t.a");
    VariantAlignedDeviceEntry entry =
        new VariantAlignedDeviceEntry(
            deviceID, new Binary[0], new TSDataType[] {TSDataType.INT32, TSDataType.DOUBLE});
    assertEquals(TSDataType.INT32, entry.getVariantColumnType(0));
    assertEquals(TSDataType.DOUBLE, entry.getVariantColumnType(1));
    assertTrue(entry.hasVariantColumnType(1));
    assertFalse(entry.hasVariantColumnType(2));

    ByteBuffer buffer = ByteBuffer.allocate(1024);
    entry.serialize(buffer);
    buffer.flip();
    VariantAlignedDeviceEntry deserialized =
        (VariantAlignedDeviceEntry) DeviceEntry.deserialize(buffer);
    assertEquals(TSDataType.INT32, deserialized.getVariantColumnType(0));
    assertEquals(TSDataType.DOUBLE, deserialized.getVariantColumnType(1));
  }
}
