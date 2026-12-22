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

import org.apache.iotdb.commons.i18n.PipeMessages;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.nio.ByteBuffer;

/**
 * Reads the self-describing fields of a pipe transfer request body. Every declared length is
 * checked against the bytes actually remaining before any allocation, and collection sizes are only
 * used to bound their initial capacity.
 */
public final class PipeTransferBodyReader {

  private static final int MAX_INITIAL_CAPACITY = 100;

  private PipeTransferBodyReader() {
    // Utility class
  }

  public static short readShort(final ByteBuffer buffer) {
    ensureRemaining(buffer, Short.BYTES);
    return ReadWriteIOUtils.readShort(buffer);
  }

  public static int readInt(final ByteBuffer buffer) {
    ensureRemaining(buffer, Integer.BYTES);
    return ReadWriteIOUtils.readInt(buffer);
  }

  public static int readNonNegativeInt(final ByteBuffer buffer) {
    ensureRemaining(buffer, Integer.BYTES);
    final int value = ReadWriteIOUtils.readInt(buffer);
    if (value < 0) {
      throw new IllegalArgumentException(
          String.format(
              PipeMessages.EXCEPTION_PIPE_TRANSFER_BODY_CONTAINS_A_NEGATIVE_SIZE_ARG_30D0111D,
              value));
    }
    return value;
  }

  public static long readLong(final ByteBuffer buffer) {
    ensureRemaining(buffer, Long.BYTES);
    return ReadWriteIOUtils.readLong(buffer);
  }

  public static String readString(final ByteBuffer buffer) {
    ensureRemaining(buffer, Integer.BYTES);
    final int length = ReadWriteIOUtils.readInt(buffer);
    if (length < 0) {
      return null;
    }
    checkLength(buffer, length);
    if (length == 0) {
      return "";
    }
    final byte[] bytes = new byte[length];
    buffer.get(bytes, 0, length);
    return new String(bytes, TSFileConfig.STRING_CHARSET);
  }

  public static byte[] readBinary(final ByteBuffer buffer) {
    ensureRemaining(buffer, Integer.BYTES);
    final int length = ReadWriteIOUtils.readInt(buffer);
    if (length < 0) {
      throw new IllegalArgumentException(
          String.format(
              PipeMessages.EXCEPTION_PIPE_TRANSFER_BODY_CONTAINS_A_NEGATIVE_SIZE_ARG_30D0111D,
              length));
    }
    checkLength(buffer, length);
    final byte[] bytes = new byte[length];
    buffer.get(bytes, 0, length);
    return bytes;
  }

  /**
   * Uses an untrusted count only as an upper bound for an initial capacity. The caller still
   * iterates over the full count, and malformed bodies fail while reading their first missing
   * element.
   */
  public static int cappedInitialCapacity(final int size) {
    return Math.max(0, Math.min(size, MAX_INITIAL_CAPACITY));
  }

  private static void ensureRemaining(final ByteBuffer buffer, final int needed) {
    if (buffer.remaining() < needed) {
      throw new IllegalArgumentException(
          String.format(
              PipeMessages
                  .EXCEPTION_PIPE_TRANSFER_BODY_INSUFFICIENT_BYTES_NEED_ARG_REMAINING_ARG_5D68E787,
              needed,
              buffer.remaining()));
    }
  }

  private static void checkLength(final ByteBuffer buffer, final int length) {
    if (length > buffer.remaining()) {
      throw new IllegalArgumentException(
          String.format(
              PipeMessages
                  .EXCEPTION_PIPE_TRANSFER_BODY_DECLARES_LENGTH_ARG_BUT_ONLY_ARG_BYTES_REMAIN_C54C2400,
              length,
              buffer.remaining()));
    }
  }
}
