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

package org.apache.iotdb.db.pipe.sink.protocol.thrift.sync;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.pipe.receiver.PipeReceiverStatusHandler;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.common.PipeTransferIntegrityUtils;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.response.PipeTransferFilePieceResp;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.utils.Pair;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.io.RandomAccessFile;
import java.lang.reflect.Method;
import java.nio.file.Files;

public class IoTDBDataRegionSyncSinkCrcMismatchTest {

  @Test
  public void testIgnoredCrcMismatchStopsFilePieceTransfer() throws Exception {
    final File file = Files.createTempFile("sync-pipe-transfer-crc", ".tsfile").toFile();
    final TestSyncSink sink = new TestSyncSink();
    final PipeReceiverStatusHandler statusHandler = Mockito.mock(PipeReceiverStatusHandler.class);
    sink.setStatusHandler(statusHandler);
    final TSStatus status =
        new TSStatus(TSStatusCode.PIPE_TRANSFER_FILE_ERROR.getStatusCode())
            .setMessage(PipeTransferIntegrityUtils.CRC_MISMATCH_MARKER);
    try {
      final Method method =
          IoTDBDataRegionSyncSink.class.getDeclaredMethod(
              "handleTransferFilePieceResp",
              File.class,
              Pair.class,
              RandomAccessFile.class,
              long.class,
              PipeTransferFilePieceResp.class);
      method.setAccessible(true);

      final long position =
          (long)
              method.invoke(
                  sink,
                  file,
                  null,
                  null,
                  1L,
                  PipeTransferFilePieceResp.toTPipeTransferResp(status));

      Assert.assertEquals(-1L, position);
      Mockito.verify(statusHandler).handle(status, status.getMessage(), file.getName());
    } finally {
      Files.deleteIfExists(file.toPath());
    }
  }

  private static final class TestSyncSink extends IoTDBDataRegionSyncSink {
    private void setStatusHandler(final PipeReceiverStatusHandler statusHandler) {
      receiverStatusHandler = statusHandler;
    }
  }
}
