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

package org.apache.iotdb.commons.pipe.sink.payload.thrift.common;

import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.ByteBuffer;

public class PipeTransferBodyReaderTest {

  @Test
  public void testCappedInitialCapacity() {
    Assert.assertEquals(0, PipeTransferBodyReader.cappedInitialCapacity(0));
    Assert.assertEquals(50, PipeTransferBodyReader.cappedInitialCapacity(50));
    Assert.assertEquals(100, PipeTransferBodyReader.cappedInitialCapacity(100));
    Assert.assertEquals(100, PipeTransferBodyReader.cappedInitialCapacity(1_000_000_000));
  }

  @Test
  public void testReadValidFields() {
    final ByteBuffer buffer = ByteBuffer.allocate(64);
    ReadWriteIOUtils.write(3, buffer);
    ReadWriteIOUtils.write(7L, buffer);
    buffer.flip();

    Assert.assertEquals(3, PipeTransferBodyReader.readNonNegativeInt(buffer));
    Assert.assertEquals(7L, PipeTransferBodyReader.readLong(buffer));
  }

  @Test
  public void testRejectOversizedStringLength() {
    final ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES);
    buffer.putInt(1_000_000_000);
    buffer.flip();

    Assert.assertThrows(
        IllegalArgumentException.class, () -> PipeTransferBodyReader.readString(buffer));
  }

  @Test
  public void testRejectOversizedBinaryLength() {
    final ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES);
    buffer.putInt(1_000_000_000);
    buffer.flip();

    Assert.assertThrows(
        IllegalArgumentException.class, () -> PipeTransferBodyReader.readBinary(buffer));
  }

  @Test
  public void testRejectNegativeSize() {
    final ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES);
    buffer.putInt(-1);
    buffer.flip();

    Assert.assertThrows(
        IllegalArgumentException.class, () -> PipeTransferBodyReader.readNonNegativeInt(buffer));
  }
}
