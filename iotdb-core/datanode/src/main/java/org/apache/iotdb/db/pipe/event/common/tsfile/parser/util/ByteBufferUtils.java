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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.util;

import java.io.InputStream;
import java.nio.ByteBuffer;

/** Small {@link ByteBuffer} helpers shared by the TsFile parsers. */
public final class ByteBufferUtils {

  public static final byte[] EMPTY_BYTES = new byte[0];

  private ByteBufferUtils() {}

  public static InputStream inputStream(final ByteBuffer buffer) {
    return new ByteBufferInputStream(buffer);
  }

  /** Reads a {@link ByteBuffer} through the {@link InputStream} API without copying. */
  public static final class ByteBufferInputStream extends InputStream {

    private final ByteBuffer buffer;

    private ByteBufferInputStream(final ByteBuffer buffer) {
      this.buffer = buffer;
    }

    @Override
    public int read() {
      return buffer.hasRemaining() ? buffer.get() & 0xFF : -1;
    }

    @Override
    public int read(final byte[] bytes, final int offset, final int length) {
      if (!buffer.hasRemaining()) {
        return -1;
      }
      final int count = Math.min(length, buffer.remaining());
      buffer.get(bytes, offset, count);
      return count;
    }

    @Override
    public int available() {
      return buffer.remaining();
    }
  }
}
