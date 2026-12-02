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

package org.apache.iotdb.commons.pipe.sink.payload.pipeconsensus.request;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.consensus.pipe.thrift.TCommitId;
import org.apache.iotdb.consensus.pipe.thrift.TPipeConsensusTransferReq;

import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

public abstract class PipeConsensusTransferFileSealReq
    extends org.apache.iotdb.consensus.pipe.thrift.TPipeConsensusTransferReq {

  private transient String fileName;
  private transient long fileLength;
  private transient long pointCount;

  /** Optional parameters of the sealed file, e.g., the seal metadata of AIR. Never null. */
  private transient Map<String, String> parameters = Collections.emptyMap();

  public final String getFileName() {
    return fileName;
  }

  public final long getFileLength() {
    return fileLength;
  }

  public final long getPointCount() {
    return pointCount;
  }

  public final Map<String, String> getParameters() {
    return parameters;
  }

  protected abstract PipeConsensusRequestType getPlanType();

  /////////////////////////////// Thrift ///////////////////////////////

  protected PipeConsensusTransferFileSealReq convertToTPipeConsensusTransferReq(
      String fileName,
      long fileLength,
      long pointCount,
      TCommitId commitId,
      TConsensusGroupId consensusGroupId,
      ProgressIndex progressIndex,
      int thisDataNodeId)
      throws IOException {
    return convertToTPipeConsensusTransferReq(
        fileName,
        fileLength,
        pointCount,
        Collections.emptyMap(),
        commitId,
        consensusGroupId,
        progressIndex,
        thisDataNodeId);
  }

  protected PipeConsensusTransferFileSealReq convertToTPipeConsensusTransferReq(
      String fileName,
      long fileLength,
      long pointCount,
      Map<String, String> parameters,
      TCommitId commitId,
      TConsensusGroupId consensusGroupId,
      ProgressIndex progressIndex,
      int thisDataNodeId)
      throws IOException {

    this.fileName = fileName;
    this.fileLength = fileLength;
    this.pointCount = pointCount;
    this.parameters = parameters;

    this.commitId = commitId;
    this.consensusGroupId = consensusGroupId;
    this.dataNodeId = thisDataNodeId;
    this.version = PipeConsensusRequestVersion.VERSION_1.getVersion();
    this.type = getPlanType().getType();
    try (final PublicBAOS byteArrayOutputStream = new PublicBAOS();
        final DataOutputStream outputStream = new DataOutputStream(byteArrayOutputStream)) {
      ReadWriteIOUtils.write(fileName, outputStream);
      ReadWriteIOUtils.write(fileLength, outputStream);
      ReadWriteIOUtils.write(pointCount, outputStream);
      // The parameters are appended only if present, so a request without parameters keeps the
      // previous body and receivers read them only if the body has remaining bytes
      if (!parameters.isEmpty()) {
        ReadWriteIOUtils.write(parameters.size(), outputStream);
        for (final Map.Entry<String, String> entry : parameters.entrySet()) {
          ReadWriteIOUtils.write(entry.getKey(), outputStream);
          ReadWriteIOUtils.write(entry.getValue(), outputStream);
        }
      }
      this.body = ByteBuffer.wrap(byteArrayOutputStream.getBuf(), 0, byteArrayOutputStream.size());
    }
    try (final PublicBAOS byteArrayOutputStream = new PublicBAOS();
        final DataOutputStream outputStream = new DataOutputStream(byteArrayOutputStream)) {
      progressIndex.serialize(outputStream);
      this.progressIndex =
          ByteBuffer.wrap(byteArrayOutputStream.getBuf(), 0, byteArrayOutputStream.size());
    }

    return this;
  }

  public PipeConsensusTransferFileSealReq translateFromTPipeConsensusTransferReq(
      TPipeConsensusTransferReq req) {

    fileName = ReadWriteIOUtils.readString(req.body);
    fileLength = ReadWriteIOUtils.readLong(req.body);
    pointCount = ReadWriteIOUtils.readLong(req.body);

    parameters = new HashMap<>();
    if (req.body.hasRemaining()) {
      final int size = ReadWriteIOUtils.readInt(req.body);
      for (int i = 0; i < size; ++i) {
        final String key = ReadWriteIOUtils.readString(req.body);
        final String value = ReadWriteIOUtils.readString(req.body);
        parameters.put(key, value);
      }
    }

    version = req.version;
    type = req.type;
    body = req.body;
    commitId = req.commitId;
    dataNodeId = req.dataNodeId;
    consensusGroupId = req.consensusGroupId;
    progressIndex = req.progressIndex;

    return this;
  }

  /////////////////////////////// Object ///////////////////////////////

  @Override
  public boolean equals(Object obj) {
    if (this == obj) {
      return true;
    }
    if (obj == null || getClass() != obj.getClass()) {
      return false;
    }
    PipeConsensusTransferFileSealReq that = (PipeConsensusTransferFileSealReq) obj;
    return fileName.equals(that.fileName)
        && fileLength == that.fileLength
        && pointCount == that.pointCount
        && Objects.equals(parameters, that.parameters)
        && version == that.version
        && type == that.type
        && body.equals(that.body)
        && Objects.equals(commitId, that.commitId)
        && Objects.equals(consensusGroupId, that.consensusGroupId)
        && Objects.equals(dataNodeId, that.dataNodeId)
        && Objects.equals(progressIndex, that.progressIndex);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        fileName,
        fileLength,
        pointCount,
        parameters,
        version,
        type,
        body,
        commitId,
        consensusGroupId,
        dataNodeId,
        progressIndex);
  }
}
