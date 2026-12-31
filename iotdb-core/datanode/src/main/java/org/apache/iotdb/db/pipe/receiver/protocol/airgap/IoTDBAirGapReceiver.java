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

package org.apache.iotdb.db.pipe.receiver.protocol.airgap;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.concurrent.WrappedRunnable;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.sink.payload.airgap.AirGapELanguageConstant;
import org.apache.iotdb.commons.pipe.sink.payload.airgap.AirGapOneByteResponse;
import org.apache.iotdb.commons.pipe.sink.payload.airgap.AirGapPseudoTPipeTransferRequest;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.receiver.protocol.thrift.IoTDBDataNodeReceiverAgent;
import org.apache.iotdb.db.protocol.session.ClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferResp;

import org.apache.tsfile.utils.BytesUtils;
import org.apache.tsfile.utils.ReadWriteIOUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.zip.CRC32;

import static org.apache.iotdb.commons.utils.BasicStructureSerDeUtil.INT_LEN;
import static org.apache.iotdb.commons.utils.BasicStructureSerDeUtil.LONG_LEN;

public class IoTDBAirGapReceiver extends WrappedRunnable {

  private static final Logger LOGGER = LoggerFactory.getLogger(IoTDBAirGapReceiver.class);

  private final Socket socket;
  private final long receiverId;

  private final IoTDBDataNodeReceiverAgent agent;

  private boolean isELanguagePayload;

  public IoTDBAirGapReceiver(final Socket socket, final long receiverId) {
    this.socket = socket;
    this.receiverId = receiverId;

    agent = PipeDataNodeAgent.receiver().thrift();
  }

  @Override
  public void runMayThrow() throws Throwable {
    socket.setSoTimeout(PipeConfig.getInstance().getPipeSinkTransferTimeoutMs());
    socket.setKeepAlive(true);

    LOGGER.info("Pipe air gap receiver {} started. Socket: {}", receiverId, socket);

    SessionManager.getInstance().registerSession(new ClientSession(socket));

    try {
      while (!socket.isClosed()) {
        isELanguagePayload = false;
        receive();
      }
      LOGGER.info(
          "Pipe air gap receiver {} closed because socket is closed. Socket: {}",
          receiverId,
          socket);
    } catch (final Exception e) {
      LOGGER.warn(
          "Pipe air gap receiver {} closed because of exception. Socket: {}",
          receiverId,
          socket,
          e);
      throw e;
    } finally {
      // session will be closed and removed here
      PipeDataNodeAgent.receiver().thrift().handleClientExit();
      socket.close();
    }
  }

  private void receive() throws IOException {
    final ReadProgressInputStream readProgressInputStream =
        new ReadProgressInputStream(socket.getInputStream());
    final InputStream inputStream = new BufferedInputStream(readProgressInputStream);

    try {
      final byte[] data = readData(inputStream);

      // If check sum failed, it indicates that the length we read may not be correct.
      // Namely, there may be remaining bytes in the socket stream, which will fail any subsequent
      // attempts to read from that.
      // We directly close the socket here.
      if (!checkSum(data)) {
        LOGGER.warn(
            "Pipe air gap receiver {} closed because of checksum failed. Socket: {}",
            receiverId,
            socket);
        try {
          fail();
        } finally {
          socket.close();
        }
        return;
      }

      // Removed the used checksum
      final ByteBuffer byteBuffer = ByteBuffer.wrap(data, LONG_LEN, data.length - LONG_LEN);

      // Pseudo request, to reuse logic in IoTDBThriftReceiverAgent
      final AirGapPseudoTPipeTransferRequest req =
          (AirGapPseudoTPipeTransferRequest)
              new AirGapPseudoTPipeTransferRequest()
                  .setStrictUnidirectional(true)
                  .setVersion(ReadWriteIOUtils.readByte(byteBuffer))
                  .setType(ReadWriteIOUtils.readShort(byteBuffer))
                  .setBody(byteBuffer.slice());
      handleReq(req, System.currentTimeMillis());
    } catch (final SocketTimeoutException e) {
      // It is normal for an air gap sender to remain idle. Only close the connection when the
      // timeout occurs after a request has started, because the stream can no longer be decoded
      // reliably in that case. Do not send FAIL without receiving a complete request.
      if (readProgressInputStream.hasReadAnyByte()) {
        LOGGER.warn(
            "Pipe air gap receiver {}: Exception during handling receiving. Socket: {}",
            receiverId,
            socket,
            e);
        socket.close();
      }
    } catch (final PipeConnectionException e) {
      LOGGER.info(
          "Pipe air gap receiver {}: Socket {} closed when listening to data. Because: {}",
          receiverId,
          socket,
          e.getMessage());
      socket.close();
    } catch (final Exception e) {
      LOGGER.warn(
          "Pipe air gap receiver {}: Exception during handling receiving. Socket: {}",
          receiverId,
          socket,
          e);
      fail();
    }
  }

  private void handleReq(final AirGapPseudoTPipeTransferRequest req, final long startTime)
      throws IOException {
    final TPipeTransferResp resp = agent.receive(duplicateReq(req));

    final TSStatus status = resp.getStatus();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      ok();
    } else if (status.getCode() == TSStatusCode.REDIRECTION_RECOMMEND.getStatusCode()
        || status.getCode()
            == TSStatusCode.PIPE_RECEIVER_IDEMPOTENT_CONFLICT_EXCEPTION.getStatusCode()) {
      ok();
    } else if (status.getCode()
        == TSStatusCode.PIPE_RECEIVER_TEMPORARY_UNAVAILABLE_EXCEPTION.getStatusCode()) {
      try {
        Thread.sleep(PipeConfig.getInstance().getPipeAirGapRetryLocalIntervalMs());
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      if (System.currentTimeMillis() - startTime
          < PipeConfig.getInstance().getPipeAirGapRetryMaxMs()) {
        handleReq(req, startTime);
      } else {
        LOGGER.warn(
            "Pipe air gap receiver {}: Temporary unavailable retry timed out, returning FAIL to sender.",
            receiverId);
        fail();
      }
    } else {
      LOGGER.warn(
          "Pipe air gap receiver {}: Handle data failed, status: {}, req: {}",
          receiverId,
          resp.getStatus(),
          req);
      fail();
    }
  }

  private AirGapPseudoTPipeTransferRequest duplicateReq(
      final AirGapPseudoTPipeTransferRequest req) {
    return (AirGapPseudoTPipeTransferRequest)
        new AirGapPseudoTPipeTransferRequest()
            .setStrictUnidirectional(req.isStrictUnidirectional())
            .setVersion(req.getVersion())
            .setType(req.getType())
            .setBody(req.body.duplicate());
  }

  private void ok() throws IOException {
    final OutputStream outputStream = socket.getOutputStream();
    outputStream.write(AirGapOneByteResponse.OK);
    outputStream.flush();
  }

  private void fail() throws IOException {
    final OutputStream outputStream = socket.getOutputStream();
    outputStream.write(AirGapOneByteResponse.FAIL);
    outputStream.flush();
  }

  private boolean checkSum(byte[] bytes) {
    try {
      final CRC32 crc32 = new CRC32();
      crc32.update(bytes, LONG_LEN, bytes.length - LONG_LEN);

      final long expectedChecksum = BytesUtils.bytesToLong(BytesUtils.subBytes(bytes, 0, LONG_LEN));
      final long actualChecksum = crc32.getValue();
      if (expectedChecksum != actualChecksum) {
        LOGGER.warn(
            "Pipe air gap receiver {}: checksum failed, expected: {}, actual: {}",
            receiverId,
            expectedChecksum,
            actualChecksum);
      }
      return expectedChecksum == actualChecksum;
    } catch (final Exception e) {
      // ArrayIndexOutOfBoundsException when bytes.length < LONG_LEN
      return false;
    }
  }

  byte[] readData(final InputStream inputStream) throws IOException {
    final int length = readLength(inputStream);

    if (length <= 0) {
      // Will fail() after checkSum()
      return new byte[0];
    }

    final int maxLength = PipeConfig.getInstance().getPipeAirGapReceiverMaxPayloadSizeInBytes();
    if (length > maxLength) {
      throw new IOException(
          String.format(
              "AirGap payload length (%d) exceeds maximum allowed (%d). Closing connection from %s",
              length, maxLength, socket.getRemoteSocketAddress()));
    }

    final byte[] resultBuffer = new byte[length];
    readTillFull(inputStream, resultBuffer);
    if (isELanguagePayload) {
      skipTillEnough(inputStream, AirGapELanguageConstant.E_LANGUAGE_SUFFIX.length);
    }
    return resultBuffer;
  }

  private int readLength(final InputStream inputStream) throws IOException {
    return readLength(inputStream, false);
  }

  /**
   * Read the length of the following data. The thread may typically block here when there is no
   * data to read.
   */
  private int readLength(final InputStream inputStream, final boolean isELanguage)
      throws IOException {
    final byte[] doubleIntLengthBytes = new byte[2 * INT_LEN];
    readTillFull(inputStream, doubleIntLengthBytes);

    // Check the header of the request, if it is an E-Language request, skip the E-Language header.
    // We assert AirGapELanguageConstant.E_LANGUAGE_PREFIX.length > 2 * INT_LEN here.
    if (Arrays.equals(
        doubleIntLengthBytes,
        BytesUtils.subBytes(AirGapELanguageConstant.E_LANGUAGE_PREFIX, 0, 2 * INT_LEN))) {
      if (isELanguage) {
        throw new IOException(
            String.format(
                "Detected suspicious nested E-Language prefix. Closing connection from %s",
                socket.getRemoteSocketAddress()));
      }
      isELanguagePayload = true;
      skipTillEnough(
          inputStream, (long) AirGapELanguageConstant.E_LANGUAGE_PREFIX.length - 2 * INT_LEN);
      return readLength(inputStream, true);
    }

    final byte[] dataLengthBytes = BytesUtils.subBytes(doubleIntLengthBytes, 0, INT_LEN);
    // For double check
    return Arrays.equals(
            dataLengthBytes, BytesUtils.subBytes(doubleIntLengthBytes, INT_LEN, INT_LEN))
        ? BytesUtils.bytesToInt(dataLengthBytes)
        : 0;
  }

  /**
   * Read to the buffer until it is full.
   *
   * @param inputStream the input socket stream
   * @param readBuffer the buffer to read into
   * @throws IOException if any IOException occurs
   * @throws PipeConnectionException if the socket is closed during listening
   */
  private void readTillFull(final InputStream inputStream, final byte[] readBuffer)
      throws IOException, PipeConnectionException {
    int alreadyReadBytes = 0;
    while (alreadyReadBytes < readBuffer.length) {
      final int readBytes =
          inputStream.read(readBuffer, alreadyReadBytes, readBuffer.length - alreadyReadBytes);
      // In socket input stream readBytes == -1 indicates EOF, namely the
      // socket is closed
      if (readBytes == -1) {
        throw new PipeConnectionException("Socket closed when executing readTillFull.");
      }
      alreadyReadBytes += readBytes;
    }
  }

  /**
   * Skip given number of bytes of the buffer until enough bytes is skipped.
   *
   * @param inputStream the input socket stream
   * @param length the length to skip
   * @throws IOException if any IOException occurs
   * @throws PipeConnectionException if the socket is closed during skipping
   */
  private void skipTillEnough(final InputStream inputStream, final long length)
      throws IOException, PipeConnectionException {
    long currentSkippedBytes = 0;
    while (currentSkippedBytes < length) {
      final long skippedBytes = inputStream.skip(length - currentSkippedBytes);
      // In socket input stream skippedBytes == 0 indicates EOF, namely the
      // socket is closed
      if (skippedBytes == 0) {
        throw new PipeConnectionException("Socket closed when executing skipTillEnough.");
      }
      currentSkippedBytes += skippedBytes;
    }
  }

  private static class ReadProgressInputStream extends FilterInputStream {

    private boolean hasReadAnyByte;

    private ReadProgressInputStream(final InputStream inputStream) {
      super(inputStream);
    }

    @Override
    public int read() throws IOException {
      final int result = super.read();
      if (result >= 0) {
        hasReadAnyByte = true;
      }
      return result;
    }

    @Override
    public int read(final byte[] buffer, final int offset, final int length) throws IOException {
      final int result = super.read(buffer, offset, length);
      if (result > 0) {
        hasReadAnyByte = true;
      }
      return result;
    }

    private boolean hasReadAnyByte() {
      return hasReadAnyByte;
    }
  }
}
