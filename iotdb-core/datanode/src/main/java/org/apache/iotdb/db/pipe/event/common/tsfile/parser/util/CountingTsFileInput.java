/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * License); you may not use this file except in compliance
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

import org.apache.tsfile.read.reader.TsFileInput;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;

/** Counts the bytes that a parser actually consumes from a {@link TsFileInput}. */
public final class CountingTsFileInput implements TsFileInput {

  private final TsFileInput delegate;
  private long bytesRead;

  public CountingTsFileInput(final TsFileInput delegate) {
    this.delegate = delegate;
  }

  public long getBytesRead() {
    return bytesRead;
  }

  @Override
  public long size() throws IOException {
    return delegate.size();
  }

  @Override
  public long position() throws IOException {
    return delegate.position();
  }

  @Override
  public TsFileInput position(final long newPosition) throws IOException {
    delegate.position(newPosition);
    return this;
  }

  @Override
  public int read(final ByteBuffer buffer) throws IOException {
    final int read = delegate.read(buffer);
    if (read > 0) {
      bytesRead += read;
    }
    return read;
  }

  @Override
  public int read(final ByteBuffer buffer, final long position) throws IOException {
    final int read = delegate.read(buffer, position);
    if (read > 0) {
      bytesRead += read;
    }
    return read;
  }

  @Override
  public InputStream wrapAsInputStream() throws IOException {
    return delegate.wrapAsInputStream();
  }

  @Override
  public void close() throws IOException {
    delegate.close();
  }

  @Override
  public String getFilePath() {
    return delegate.getFilePath();
  }
}
