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

import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/** Registry for the optional {@link IQueryDispatchExtension}. */
public final class QueryDispatchExtensions {

  private static final AtomicReference<IQueryDispatchExtension> EXTENSION = new AtomicReference<>();

  private QueryDispatchExtensions() {
    // Empty constructor
  }

  /**
   * Registers the process-wide query dispatch extension.
   *
   * @throws IllegalStateException if an extension has already been registered
   */
  public static void registerExtension(IQueryDispatchExtension extension) {
    Objects.requireNonNull(extension);
    if (!EXTENSION.compareAndSet(null, extension)) {
      throw new IllegalStateException(
          DataNodeQueryMessages.EXCEPTION_QUERY_DISPATCH_EXTENSION_IS_ALREADY_REGISTERED_B35169AD);
    }
  }

  static IQueryDispatchExtension getExtension() {
    return EXTENSION.get();
  }

  @TestOnly
  public static void clearExtension() {
    EXTENSION.set(null);
  }
}
