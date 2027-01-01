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

package org.apache.iotdb.db.schemaengine.schemaregion.variantcolumn;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.utils.PublicBAOS;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Serializes the variant column binding conflicts reported by the second RPC into the {@code
 * responseData} of {@link org.apache.iotdb.common.rpc.thrift.TSStatus}.
 *
 * <p>Each fragment instance reports the conflicts of the devices in its schema region through the
 * {@code responseData} of its own success status. The payload is a sequence of records without an
 * outer count; each record carries the device id and the bound type of every variant column known
 * to the SchemaRegion for that device.
 */
public final class VariantColumnUpdateSerde {

  private VariantColumnUpdateSerde() {}

  /**
   * @param corrections device id segments -> the latest bound type of every known variant column of
   *     the device
   * @return the serialized payload, or null if there is no conflict to report
   */
  public static ByteBuffer serialize(final Map<IDeviceID, Map<String, TSDataType>> corrections) {
    if (corrections == null || corrections.isEmpty()) {
      return null;
    }
    final PublicBAOS byteStream = new PublicBAOS();
    final DataOutputStream out = new DataOutputStream(byteStream);
    try {
      for (final Map.Entry<IDeviceID, Map<String, TSDataType>> deviceEntry :
          corrections.entrySet()) {
        final IDeviceID deviceID = deviceEntry.getKey();
        out.writeInt(deviceID.segmentNum());
        for (int i = 0; i < deviceID.segmentNum(); i++) {
          ReadWriteIOUtils.write((String) deviceID.segment(i), out);
        }
        final Map<String, TSDataType> variantColumnTypes = deviceEntry.getValue();
        out.writeInt(variantColumnTypes.size());
        for (final Map.Entry<String, TSDataType> entry : variantColumnTypes.entrySet()) {
          ReadWriteIOUtils.write(entry.getKey(), out);
          out.writeByte(
              (entry.getValue() == null ? TSDataType.UNKNOWN : entry.getValue()).getType());
        }
      }
      out.flush();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    return byteStream.size() == 0
        ? null
        : ByteBuffer.wrap(byteStream.getBuf(), 0, byteStream.size());
  }

  public static Map<IDeviceID, Map<String, TSDataType>> deserialize(final byte[] payload) {
    if (payload == null || payload.length == 0) {
      return Collections.emptyMap();
    }
    final DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
    final Map<IDeviceID, Map<String, TSDataType>> corrections = new HashMap<>();
    try {
      while (in.available() > 0) {
        final int segmentCount = in.readInt();
        final String[] segments = new String[segmentCount];
        for (int i = 0; i < segmentCount; i++) {
          segments[i] = ReadWriteIOUtils.readString(in);
        }
        final int size = in.readInt();
        final Map<String, TSDataType> variantColumnTypes = new HashMap<>(size);
        for (int i = 0; i < size; i++) {
          final String columnName = ReadWriteIOUtils.readString(in);
          variantColumnTypes.put(columnName, TSDataType.getTsDataType(in.readByte()));
        }
        corrections.put(IDeviceID.Factory.DEFAULT_FACTORY.create(segments), variantColumnTypes);
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    return corrections;
  }
}
