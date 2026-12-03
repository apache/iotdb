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
package org.apache.iotdb.db.storageengine.dataregion.flush;

import org.apache.tsfile.write.chunk.IChunkWriter;

import java.util.concurrent.CompletionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * A small pool of chunk writers shared by the encoding sub task and the IO sub task of one flush.
 *
 * <p>A chunk writer keeps the encoded pages of a chunk in memory until {@code writeToFileWriter}
 * releases them. Tsfile reinitializes the writer after writing, so the same writer can encode the
 * next chunk of the same series; reusing it also reuses its page and chunk buffers instead of
 * growing them again for every chunk.
 *
 * <p>The pool is bounded: the encoding thread blocks in {@link #acquire()} when all writers are
 * still being written, which keeps the memory bounded and preserves the encoding/IO overlap with
 * two writers.
 */
public final class ChunkWriterPool {

  private final int capacity;
  private final Supplier<IChunkWriter> factory;
  private final LinkedBlockingQueue<IChunkWriter> freeWriters;
  private final AtomicInteger createdWriters = new AtomicInteger();

  public ChunkWriterPool(int capacity, Supplier<IChunkWriter> factory) {
    if (capacity < 1) {
      throw new IllegalArgumentException("capacity must be positive");
    }
    this.capacity = capacity;
    this.factory = factory;
    this.freeWriters = new LinkedBlockingQueue<>(capacity);
  }

  /**
   * Returns a reusable writer, creates one while the pool has never handed out {@code capacity}
   * writers, or waits until the IO sub task returns one.
   */
  public IChunkWriter acquire() {
    IChunkWriter writer = freeWriters.poll();
    if (writer != null) {
      return writer;
    }
    while (true) {
      int created = createdWriters.get();
      if (created < capacity) {
        if (createdWriters.compareAndSet(created, created + 1)) {
          return factory.get();
        }
      } else {
        try {
          return freeWriters.take();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new CompletionException(e);
        }
      }
    }
  }

  /** Returns a writer after the IO sub task has written its chunk. */
  public void release(IChunkWriter writer) {
    freeWriters.offer(writer);
  }
}
