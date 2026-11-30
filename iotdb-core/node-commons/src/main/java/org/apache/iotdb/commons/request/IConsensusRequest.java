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

package org.apache.iotdb.commons.request;

import java.nio.ByteBuffer;

public interface IConsensusRequest {
  /**
   * Serialize all the data to a ByteBuffer.
   *
   * <p>In a specific implementation, ByteBuf or PublicBAOS can be used to reduce the number of
   * memory copies.
   *
   * <p>To improve efficiency, a specific implementation could return a DirectByteBuffer to reduce
   * the memory copy required to send an RPC
   *
   * <p>Note: The implementation needs to ensure that the data in the returned Bytebuffer cannot be
   * changed or an error may occur
   */
  ByteBuffer serializeToByteBuffer();

  default long getMemorySize() {
    // return 0 by default
    return 0;
  }

  /**
   * Whether a consensus implementation may forward this write to another leader. Requests based on
   * the local leader's runtime state must not be forwarded after that leader steps down.
   */
  default boolean isForwardable() {
    return true;
  }

  /**
   * Returns whether this request materializes its bytes only when it is about to be sent, instead
   * of when it is handed over to the replication layer.
   *
   * <p>A deferred request keeps its source objects while it waits in the replication queues, so
   * {@link #getMemorySize()} must account for them and the request must be able to rebuild the same
   * bytes on demand. Consensus implementations may postpone {@link #serializeToByteBuffer()} for
   * such requests and keep the source objects alive until then.
   */
  default boolean isSerializationDeferred() {
    return false;
  }

  /** Prepares a local consensus write before the state machine lock is acquired. */
  default void prepareForConsensusWrite() {}

  /** Releases any temporary state used only for one local consensus write. */
  default void finishConsensusWrite() {}

  default void markAsGeneratedByRemoteConsensusLeader() {
    // do nothing by default
  }
}
