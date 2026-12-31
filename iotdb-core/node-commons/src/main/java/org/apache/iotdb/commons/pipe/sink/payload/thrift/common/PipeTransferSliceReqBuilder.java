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

import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.IoTDBSinkRequestVersion;
import org.apache.iotdb.commons.pipe.sink.payload.thrift.request.PipeTransferSliceReq;
import org.apache.iotdb.service.rpc.thrift.TPipeTransferReq;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

public final class PipeTransferSliceReqBuilder {

  private static final AtomicInteger SLICE_ORDER_ID_GENERATOR = new AtomicInteger(0);

  private PipeTransferSliceReqBuilder() {
    // Utility class
  }

  public static int getBodySizeLimit() {
    return PipeConfig.getInstance().getPipeSinkRequestSliceThresholdBytes();
  }

  public static boolean shouldSlice(final TPipeTransferReq req, final int bodySizeLimit) {
    return req.getVersion() == IoTDBSinkRequestVersion.VERSION_1.getVersion()
        && req.body.limit() >= bodySizeLimit;
  }

  public static int nextSliceOrderId() {
    return SLICE_ORDER_ID_GENERATOR.getAndIncrement();
  }

  public static int getSliceCount(final TPipeTransferReq req, final int bodySizeLimit) {
    return req.body.limit() / bodySizeLimit + (req.body.limit() % bodySizeLimit == 0 ? 0 : 1);
  }

  public static PipeTransferSliceReq buildSliceReq(
      final TPipeTransferReq originalReq,
      final int sliceOrderId,
      final int sliceIndex,
      final int sliceCount,
      final int bodySizeLimit)
      throws IOException {
    final int startIndexInBody = sliceIndex * bodySizeLimit;
    final int endIndexInBody =
        startIndexInBody + Math.min(bodySizeLimit, originalReq.body.limit() - startIndexInBody);
    final PipeTransferSliceReq sliceReq =
        PipeTransferSliceReq.toTPipeTransferReq(
            sliceOrderId,
            originalReq.getType(),
            sliceIndex,
            sliceCount,
            originalReq.body.duplicate(),
            startIndexInBody,
            endIndexInBody);
    if (originalReq.isSetCrc32()) {
      PipeTransferIntegrityUtils.setCrc32(sliceReq);
    }
    return sliceReq;
  }

  public static PipeTransferSliceReq buildSliceReq(
      final TPipeTransferReq originalReq,
      final long sliceOrderId,
      final int sliceIndex,
      final int sliceCount,
      final int bodySizeLimit)
      throws IOException {
    final int startIndexInBody = sliceIndex * bodySizeLimit;
    final int endIndexInBody =
        startIndexInBody + Math.min(bodySizeLimit, originalReq.body.limit() - startIndexInBody);
    final PipeTransferSliceReq sliceReq =
        PipeTransferSliceReq.toTPipeTransferReq(
            sliceOrderId,
            originalReq.getType(),
            sliceIndex,
            sliceCount,
            originalReq.body.duplicate(),
            startIndexInBody,
            endIndexInBody);
    if (originalReq.isSetCrc32()) {
      PipeTransferIntegrityUtils.setCrc32(sliceReq);
    }
    return sliceReq;
  }
}
