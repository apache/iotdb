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
package org.apache.iotdb.session.util;

import org.apache.tsfile.utils.PublicBAOS;

import java.util.Arrays;

/**
 * A {@link PublicBAOS} that exposes its backing buffer so PLAIN tablet column writers can fill it
 * directly instead of copying every cell through an intermediate buffer or a per-byte {@code
 * write}.
 */
public final class TabletValueBuffer extends PublicBAOS {
  private static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;

  public TabletValueBuffer() {
    super();
  }

  public TabletValueBuffer(int size) {
    super(size);
  }

  /** The backing array; only the first {@link #length()} bytes hold data. */
  public byte[] buffer() {
    return buf;
  }

  public int length() {
    return count;
  }

  public void setLength(int length) {
    count = length;
  }

  /** Grows the backing buffer to hold at least {@code minCapacity} bytes. */
  public void ensureSize(int minCapacity) {
    if (minCapacity <= buf.length) {
      return;
    }
    long grown = Math.max((long) buf.length * 2, minCapacity);
    buf = Arrays.copyOf(buf, (int) Math.min(grown, MAX_ARRAY_SIZE));
  }
}
