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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.table;

import org.apache.tsfile.read.reader.TsFileInput;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;

/**
 * A {@link TsFileInput} that serves the small positioned reads of the parser from one read-ahead
 * window.
 *
 * <p>The parser reads a chunk group chunk by chunk: for every column it reads the header of the
 * chunk with two positioned reads and then the body of the chunk with one more. The body of a chunk
 * of a small chunk group is a few hundred bytes, so most of the reads of a file that a memtable
 * flush left with many small chunk groups are small reads, and every one of them is a system call
 * on a file that the operating system has already cached.
 *
 * <p>The window is filled with one read and then serves every read that falls inside it, so the
 * number of system calls follows the number of groups instead of the number of columns. A read that
 * is at least as large as the window, which is the case for the chunks of a large chunk group,
 * bypasses the window and goes to the file directly, so that the copy is not paid for the data that
 * a single read already amortizes.
 *
 * <p>The window is not thread safe: one instance belongs to one parser, which reads the file from
 * one thread.
 */
class BufferedTsFileInput implements TsFileInput {

  /** Large enough for the chunks of a small chunk group, small enough to stay out of the way. */
  static final int WINDOW_SIZE = 64 * 1024;

  private final TsFileInput delegate;
  private final ByteBuffer window = ByteBuffer.allocate(WINDOW_SIZE);
  // A view of the window, reused to copy out of it without allocating a buffer per read
  private final ByteBuffer view = window.duplicate();

  private long windowStart = -1;
  private int windowLength;

  BufferedTsFileInput(final TsFileInput delegate) {
    this.delegate = delegate;
  }

  @Override
  public int read(final ByteBuffer dst, final long position) throws IOException {
    final int length = dst.remaining();
    if (length == 0) {
      return 0;
    }

    if (length >= WINDOW_SIZE) {
      // The read is large enough to amortize itself, do not copy it through the window
      windowStart = -1;
      return delegate.read(dst, position);
    }

    if (!contains(position, length) && !fill(position)) {
      return -1;
    }

    final int offset = (int) (position - windowStart);
    final int count = Math.min(length, windowLength - offset);
    view.clear();
    view.position(offset);
    view.limit(offset + count);
    dst.put(view);
    return count;
  }

  @Override
  public int read(final ByteBuffer dst) throws IOException {
    // The parser reads at a position, so the window is never in the way of a sequential read
    return delegate.read(dst);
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

  private boolean contains(final long position, final int length) {
    return windowStart >= 0
        && position >= windowStart
        && position + length <= windowStart + windowLength;
  }

  /**
   * Reads the window that starts at the given position.
   *
   * @return whether the window holds at least one byte, i.e. whether the position is inside the
   *     file
   */
  private boolean fill(final long position) throws IOException {
    windowStart = -1;
    windowLength = 0;
    window.clear();
    while (window.hasRemaining()) {
      final int read = delegate.read(window, position + window.position());
      if (read <= 0) {
        break;
      }
    }
    windowLength = window.position();
    windowStart = position;
    return windowLength > 0;
  }
}
