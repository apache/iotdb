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

package org.apache.iotdb.commons.pipe.sink.payload.thrift.request;

import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;

import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;

public class PipeTransferSliceReq extends TPipeTransferReq {

  private transient long orderId;

  private transient short originReqType;
  private transient int originBodySize;

  private transient byte[] sliceBody;

  private transient int sliceIndex;
  private transient int sliceCount;

  private record SliceRequestParameters(
      long orderId,
      short originReqType,
      int sliceIndex,
      int sliceCount,
      ByteBuffer duplicatedOriginBody,
      int startIndexInBody,
      int endIndexInBody,
      boolean udp) {}

  public int getOrderId() {
    return (int) orderId;
  }

  public long getUdpOrderId() {
    return orderId;
  }

  public short getOriginReqType() {
    return originReqType;
  }

  public int getOriginBodySize() {
    return originBodySize;
  }

  public byte[] getSliceBody() {
    return sliceBody;
  }

  public int getSliceIndex() {
    return sliceIndex;
  }

  public int getSliceCount() {
    return sliceCount;
  }

  /////////////////////////////// Thrift ///////////////////////////////

  public static PipeTransferSliceReq toTPipeTransferReq(
      final int orderId,
      final short originReqType,
      final int sliceIndex,
      final int sliceCount,
      final ByteBuffer duplicatedOriginBody,
      final int startIndexInBody,
      final int endIndexInBody)
      throws IOException {
    return toTPipeTransferReq(
        new SliceRequestParameters(
            Integer.toUnsignedLong(orderId),
            originReqType,
            sliceIndex,
            sliceCount,
            duplicatedOriginBody,
            startIndexInBody,
            endIndexInBody,
            false));
  }

  public static PipeTransferSliceReq toTPipeTransferReq(
      final long orderId,
      final short originReqType,
      final int sliceIndex,
      final int sliceCount,
      final ByteBuffer duplicatedOriginBody,
      final int startIndexInBody,
      final int endIndexInBody)
      throws IOException {
    return toTPipeTransferReq(
        new SliceRequestParameters(
            orderId,
            originReqType,
            sliceIndex,
            sliceCount,
            duplicatedOriginBody,
            startIndexInBody,
            endIndexInBody,
            true));
  }

  private static PipeTransferSliceReq toTPipeTransferReq(final SliceRequestParameters parameters)
      throws IOException {
    final long orderId = parameters.orderId();
    final short originReqType = parameters.originReqType();
    final int sliceIndex = parameters.sliceIndex();
    final int sliceCount = parameters.sliceCount();
    final ByteBuffer duplicatedOriginBody = parameters.duplicatedOriginBody();
    final int startIndexInBody = parameters.startIndexInBody();
    final int endIndexInBody = parameters.endIndexInBody();
    final boolean udp = parameters.udp();
    final PipeTransferSliceReq sliceReq = new PipeTransferSliceReq();

    sliceReq.orderId = orderId;

    sliceReq.originReqType = originReqType;
    sliceReq.originBodySize = duplicatedOriginBody.limit();

    sliceReq.sliceBody = new byte[endIndexInBody - startIndexInBody];
    duplicatedOriginBody.position(startIndexInBody);
    duplicatedOriginBody.get(sliceReq.sliceBody);

    sliceReq.sliceIndex = sliceIndex;
    sliceReq.sliceCount = sliceCount;

    sliceReq.version =
        (udp ? IoTDBSinkRequestVersion.VERSION_3 : IoTDBSinkRequestVersion.VERSION_1).getVersion();
    sliceReq.type = PipeRequestType.TRANSFER_SLICE.getType();
    try (final PublicBAOS byteArrayOutputStream = new PublicBAOS();
        final DataOutputStream outputStream = new DataOutputStream(byteArrayOutputStream)) {
      ReadWriteIOUtils.write(sliceReq.getOrderId(), outputStream);

      ReadWriteIOUtils.write(sliceReq.originReqType, outputStream);
      ReadWriteIOUtils.write(sliceReq.originBodySize, outputStream);

      ReadWriteIOUtils.write(new Binary(sliceReq.sliceBody), outputStream);

      ReadWriteIOUtils.write(sliceReq.sliceIndex, outputStream);
      ReadWriteIOUtils.write(sliceReq.sliceCount, outputStream);
      if (udp) {
        ReadWriteIOUtils.write((int) (orderId >>> Integer.SIZE), outputStream);
      }

      sliceReq.body =
          ByteBuffer.wrap(byteArrayOutputStream.getBuf(), 0, byteArrayOutputStream.size());
    }

    return sliceReq;
  }

  public static PipeTransferSliceReq fromTPipeTransferReq(final TPipeTransferReq transferReq) {
    return fromTPipeTransferReq(transferReq, false);
  }

  public static PipeTransferSliceReq fromTPipeTransferReq(
      final TPipeTransferReq transferReq, final boolean udp) {
    final PipeTransferSliceReq sliceReq = new PipeTransferSliceReq();

    sliceReq.orderId = Integer.toUnsignedLong(ReadWriteIOUtils.readInt(transferReq.body));

    sliceReq.originReqType = ReadWriteIOUtils.readShort(transferReq.body);
    sliceReq.originBodySize = ReadWriteIOUtils.readInt(transferReq.body);

    sliceReq.sliceBody = ReadWriteIOUtils.readBinary(transferReq.body).getValues();

    sliceReq.sliceIndex = ReadWriteIOUtils.readInt(transferReq.body);
    sliceReq.sliceCount = ReadWriteIOUtils.readInt(transferReq.body);
    if (udp && transferReq.version == IoTDBSinkRequestVersion.VERSION_3.getVersion()) {
      sliceReq.orderId |= (long) ReadWriteIOUtils.readInt(transferReq.body) << Integer.SIZE;
    }

    sliceReq.version = transferReq.version;
    sliceReq.type = transferReq.type;
    if (transferReq.isSetCrc32()) {
      sliceReq.setCrc32(transferReq.getCrc32());
    }

    return sliceReq;
  }

  /////////////////////////////// Object ///////////////////////////////

  @Override
  public boolean equals(final Object obj) {
    if (this == obj) {
      return true;
    }
    if (obj == null || getClass() != obj.getClass()) {
      return false;
    }
    final PipeTransferSliceReq that = (PipeTransferSliceReq) obj;
    return Objects.equals(orderId, that.orderId)
        && Objects.equals(originReqType, that.originReqType)
        && Objects.equals(originBodySize, that.originBodySize)
        && Arrays.equals(sliceBody, that.sliceBody)
        && Objects.equals(sliceIndex, that.sliceIndex)
        && Objects.equals(sliceCount, that.sliceCount)
        && Objects.equals(version, that.version)
        && Objects.equals(type, that.type)
        && Objects.equals(body, that.body);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        orderId,
        originReqType,
        originBodySize,
        Arrays.hashCode(sliceBody),
        sliceIndex,
        sliceCount,
        version,
        type,
        body);
  }
}
