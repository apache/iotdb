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

package org.apache.iotdb.db.storageengine.dataregion;

/**
 * Handles read lease operations requested through the internal query read RPCs.
 *
 * <p>The internal RPC service validates the request parameters and resolves the target {@link
 * DataRegion} before invoking this handler. {@code pinId} is non-empty, {@code waitMillis} is
 * non-negative, and {@code ttlMillis} is positive when {@link #tryPin(DataRegion, String, long,
 * long)} or {@link #renew(DataRegion, String, long)} is called.
 */
public interface IQueryReadLeaseHandler {

  /**
   * Acquires a read lease or waits up to {@code waitMillis} for conflicting work to finish.
   *
   * @return {@code true} if the lease is held when the method returns, {@code false} on timeout
   */
  boolean tryPin(DataRegion region, String pinId, long waitMillis, long ttlMillis);

  /**
   * Extends an existing read lease.
   *
   * @return {@code true} if the lease is still held and extended, {@code false} if it is missing
   */
  boolean renew(DataRegion region, String pinId, long ttlMillis);

  /** Releases the read lease identified by {@code pinId}; does nothing if it is absent. */
  void unpin(DataRegion region, String pinId);
}
