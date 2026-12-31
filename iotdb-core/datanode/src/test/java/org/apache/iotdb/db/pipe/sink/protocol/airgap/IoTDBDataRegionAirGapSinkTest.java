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

package org.apache.iotdb.db.pipe.sink.protocol.airgap;

import org.apache.iotdb.commons.pipe.agent.plugin.builtin.BuiltinPipePlugin;
import org.apache.iotdb.commons.pipe.config.constant.PipeSinkConstant;
import org.apache.iotdb.commons.pipe.config.plugin.configuraion.PipeTaskRuntimeConfiguration;
import org.apache.iotdb.commons.pipe.config.plugin.env.PipeTaskSinkRuntimeEnvironment;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeRequestType;
import org.apache.iotdb.db.pipe.event.common.heartbeat.PipeHeartbeatEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTabletBatchReq;
import org.apache.iotdb.db.pipe.sink.payload.evolvable.request.PipeTransferTsFilePieceReq;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

public class IoTDBDataRegionAirGapSinkTest {

  @Test
  public void testCompletionBarrierRetriesUnacknowledgedBatch() throws Exception {
    try (final RecordingIoTDBDataRegionAirGapSink sink = new RecordingIoTDBDataRegionAirGapSink()) {
      final PipeParameters parameters = buildParameters(false);
      parameters.getAttribute().put(PipeSinkConstant.CONNECTOR_IOTDB_BATCH_SIZE_KEY, "1");
      sink.validate(new PipeParameterValidator(parameters));
      sink.customize(
          parameters,
          new PipeTaskRuntimeConfiguration(new PipeTaskSinkRuntimeEnvironment("pipe", 1L, 1)));
      sink.prepareSocket();

      final PipeRawTabletInsertionEvent tablet = createPipeRawTabletInsertionEvent(null, 1L, 1L);
      sink.failNextSend = true;
      Assert.assertThrows(PipeConnectionException.class, () -> sink.transfer(tablet));
      Assert.assertFalse(tablet.isReleased());
      Assert.assertEquals(1, sink.getBatchSize());

      sink.transfer(new PipeHeartbeatEvent("1", false, true));
      Assert.assertEquals(0, sink.getBatchSize());
      Assert.assertTrue(tablet.isReleased());
      Assert.assertEquals(2, sink.sentRequests.size());
      Assert.assertArrayEquals(sink.sentRequests.get(0), sink.sentRequests.get(1));
    }
  }

  @Test
  public void testTransferTabletBatchOverAirGap() throws Exception {
    try (final RecordingIoTDBDataRegionAirGapSink sink = new RecordingIoTDBDataRegionAirGapSink()) {
      final PipeParameters parameters = buildParameters(false);
      sink.validate(new PipeParameterValidator(parameters));
      sink.customize(
          parameters,
          new PipeTaskRuntimeConfiguration(new PipeTaskSinkRuntimeEnvironment("pipe", 1L, 1)));
      sink.prepareSocket();

      sink.transfer(createPipeRawTabletInsertionEvent(null, 1L, 1L));
      sink.transfer(createPipeRawTabletInsertionEvent(null, 1L, 2L));

      Thread.sleep(300L);
      sink.transfer(new PipeHeartbeatEvent("1", false));

      Assert.assertEquals(1, sink.sentRequests.size());

      final TPipeTransferReq req = toTPipeTransferReq(sink.sentRequests.get(0));
      Assert.assertEquals(PipeRequestType.TRANSFER_TABLET_BATCH.getType(), req.type);

      final PipeTransferTabletBatchReq batchReq =
          PipeTransferTabletBatchReq.fromTPipeTransferReq(req);
      Assert.assertEquals(2, batchReq.getTabletReqs().size());
    }
  }

  @Test
  public void testTransferTsFileBatchOverAirGap() throws Exception {
    try (final RecordingIoTDBDataRegionAirGapSink sink = new RecordingIoTDBDataRegionAirGapSink()) {
      final PipeParameters parameters = buildParameters(true);
      sink.validate(new PipeParameterValidator(parameters));
      sink.customize(
          parameters,
          new PipeTaskRuntimeConfiguration(new PipeTaskSinkRuntimeEnvironment("pipe", 1L, 1)));
      sink.prepareSocket();

      sink.transfer(createPipeRawTabletInsertionEvent(null, 1L, 1L));
      sink.transfer(createPipeRawTabletInsertionEvent(null, 1L, 2L));

      Thread.sleep(300L);
      sink.transfer(new PipeHeartbeatEvent("1", false));

      Assert.assertEquals(0, sink.getBatchSize());
      sink.transfer(new PipeHeartbeatEvent("-1", false));

      final List<Short> requestTypes = new ArrayList<>();
      long transferredTsFileBytes = 0;
      for (final byte[] requestBytes : sink.sentRequests) {
        final TPipeTransferReq req = toTPipeTransferReq(requestBytes);
        requestTypes.add(req.type);
        if (req.type == PipeRequestType.TRANSFER_TS_FILE_PIECE.getType()) {
          transferredTsFileBytes +=
              PipeTransferTsFilePieceReq.fromTPipeTransferReq(req).getFilePiece().length;
        }
      }

      Assert.assertTrue(requestTypes.contains(PipeRequestType.TRANSFER_TS_FILE_PIECE.getType()));
      Assert.assertTrue(
          requestTypes.contains(PipeRequestType.TRANSFER_TS_FILE_SEAL_WITH_MOD.getType()));
      Assert.assertFalse(requestTypes.contains(PipeRequestType.TRANSFER_TABLET_RAW.getType()));
      Assert.assertFalse(requestTypes.contains(PipeRequestType.TRANSFER_TABLET_BATCH.getType()));
      Assert.assertEquals(transferredTsFileBytes, sink.rateLimitedBytes.get());
    }
  }

  private PipeParameters buildParameters(final boolean useTsFileBatch) {
    final Map<String, String> attributes = new HashMap<>();
    attributes.put(
        PipeSinkConstant.CONNECTOR_KEY,
        BuiltinPipePlugin.IOTDB_AIR_GAP_CONNECTOR.getPipePluginName());
    attributes.put(PipeSinkConstant.CONNECTOR_IOTDB_NODE_URLS_KEY, "127.0.0.1:6668");
    attributes.put(PipeSinkConstant.CONNECTOR_IOTDB_BATCH_DELAY_MS_KEY, "200");
    attributes.put(PipeSinkConstant.CONNECTOR_IOTDB_BATCH_SIZE_KEY, "1048576");
    if (useTsFileBatch) {
      attributes.put(PipeSinkConstant.CONNECTOR_FORMAT_KEY, "tsfile");
    }
    return new PipeParameters(attributes);
  }

  private PipeRawTabletInsertionEvent createPipeRawTabletInsertionEvent(
      final String pipeName, final long creationTime, final long value) {
    final List<MeasurementSchema> schemaList =
        Arrays.asList(new MeasurementSchema("s1", TSDataType.INT64));
    final Tablet tablet = new Tablet("root.db.d1", schemaList, 1);
    tablet.addTimestamp(0, value);
    tablet.addValue("s1", 0, value);
    tablet.rowSize = 1;
    return new PipeRawTabletInsertionEvent(
        tablet, false, pipeName, creationTime, null, null, false);
  }

  private static TPipeTransferReq toTPipeTransferReq(final byte[] requestBytes) {
    final ByteBuffer buffer = ByteBuffer.wrap(requestBytes);

    final TPipeTransferReq req = new TPipeTransferReq();
    req.version = ReadWriteIOUtils.readByte(buffer);
    req.type = ReadWriteIOUtils.readShort(buffer);
    req.body = buffer.slice();
    return req;
  }

  private static class RecordingIoTDBDataRegionAirGapSink extends IoTDBDataRegionAirGapSink {

    private final List<byte[]> sentRequests = new ArrayList<>();
    private final AtomicLong rateLimitedBytes = new AtomicLong(0);
    private boolean failNextSend;

    private void prepareSocket() {
      sockets.set(0, new TestingAirGapSocket());
      isSocketAlive.set(0, true);
    }

    @Override
    protected int nextSocketIndex() {
      return 0;
    }

    @Override
    protected boolean sendBytes(final AirGapSocket socket, final byte[] bytes) throws IOException {
      sentRequests.add(Arrays.copyOf(bytes, bytes.length));
      if (failNextSend) {
        failNextSend = false;
        throw new IOException("Receiver ACK was lost");
      }
      return true;
    }

    @Override
    protected void mayLimitRateAndRecordIO(final long requiredBytes) {
      rateLimitedBytes.addAndGet(requiredBytes);
    }

    @Override
    boolean mayLimitRateAndRecordIO(final long requiredBytes, final BooleanSupplier canContinue) {
      rateLimitedBytes.addAndGet(requiredBytes);
      return canContinue.getAsBoolean();
    }

    private static class TestingAirGapSocket extends AirGapSocket {

      private TestingAirGapSocket() {
        super("127.0.0.1", 6668);
      }

      @Override
      public synchronized void setSoTimeout(final int timeout) {
        // No-op for unit test.
      }
    }
  }
}
