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

package org.apache.iotdb.db.queryengine.plan.scheduler;

/**
 * Coordinates optional work around a scheduler's fragment-instance dispatch lifecycle.
 *
 * <p>A coordinator is created by {@link IQueryDispatchExtension} for one scheduler and is invoked
 * on the thread that calls {@link IScheduler#start()} or {@link IScheduler#stop(Throwable)}. The
 * scheduler calls:
 *
 * <ol>
 *   <li>{@link #beforeDispatch()} once before dispatching fragment instances. Returning {@code
 *       false} skips dispatch; the coordinator is responsible for moving the query state machine to
 *       an appropriate state.
 *   <li>{@link #validateAfterDispatch()} after a successful dispatch and before the dispatch is
 *       completed, unless the scheduler was already stopped. Returning {@code false} abandons the
 *       dispatch without completing it; the coordinator is responsible for moving the query state
 *       machine to an appropriate state.
 *   <li>{@link #afterRunning()} after the query state machine transitions to running.
 *   <li>{@link #release()} when dispatch fails, does not complete, or the scheduler is stopped. The
 *       method may be called more than once and must be idempotent.
 * </ol>
 */
public interface IQueryDispatchCoordinator {

  default boolean beforeDispatch() {
    return true;
  }

  default boolean validateAfterDispatch() {
    return true;
  }

  default void afterRunning() {}

  default void release() {}
}
