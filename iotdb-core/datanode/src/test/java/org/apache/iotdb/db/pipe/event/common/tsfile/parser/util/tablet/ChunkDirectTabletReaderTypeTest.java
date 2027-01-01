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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet;

import org.apache.iotdb.db.i18n.DataNodeQueryMessages;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.common.Chunk;
import org.junit.Assert;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;

public class ChunkDirectTabletReaderTypeTest {

  @Test
  public void testReaderAcceptsTheDataTypesOfTheTableModel() throws Exception {
    for (final TSDataType dataType :
        Arrays.asList(
            TSDataType.BOOLEAN,
            TSDataType.INT32,
            TSDataType.INT64,
            TSDataType.FLOAT,
            TSDataType.DOUBLE,
            TSDataType.DATE,
            TSDataType.TEXT,
            TSDataType.STRING,
            TSDataType.BLOB,
            TSDataType.OBJECT,
            TSDataType.VARIANT)) {
      try (final ChunkDirectTabletReader reader = createReader(dataType)) {
        Assert.assertFalse(reader.hasCurrentRow());
      }
    }
  }

  @Test
  public void testReaderRejectsTheDataTypesWithoutATabletCell() throws Exception {
    for (final TSDataType dataType : Arrays.asList(TSDataType.VECTOR, TSDataType.UNKNOWN)) {
      try (final ChunkDirectTabletReader ignored = createReader(dataType)) {
        Assert.fail("the reader must reject the column of type " + dataType);
      } catch (final UnsupportedOperationException e) {
        Assert.assertEquals(
            String.format(
                DataNodeQueryMessages.EXCEPTION_UNSUPPORTED_DATA_TYPE_ARG_751BF348, dataType),
            e.getMessage());
      }
    }
  }

  private static ChunkDirectTabletReader createReader(final TSDataType dataType) {
    final ChunkHeader timeHeader =
        new ChunkHeader(
            "time", 0, TSDataType.INT64, CompressionType.UNCOMPRESSED, TSEncoding.PLAIN, 0);
    return new ChunkDirectTabletReader(
        new Chunk(timeHeader, ByteBuffer.allocate(0)),
        Collections.singletonList(null),
        Collections.singletonList(dataType),
        0,
        Long.MIN_VALUE,
        Long.MAX_VALUE,
        false,
        null,
        null,
        ChunkDirectTabletReader.RowRetention.KEEP_ALL_NULL_ROWS,
        false);
  }
}
