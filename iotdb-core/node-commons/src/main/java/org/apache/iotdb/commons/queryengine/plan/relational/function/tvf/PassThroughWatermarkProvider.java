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

package org.apache.iotdb.commons.queryengine.plan.relational.function.tvf;

/**
 * Optional internal contract for {@code TableFunctionDataProcessor} implementations whose
 * pass-through row index references never move below a monotonically non-decreasing lower bound.
 * Allows {@code TableFunctionOperator} to evict expired slices from {@code PartitionCache} early.
 */
public interface PassThroughWatermarkProvider {

  /**
   * Returns the minimum 0-based partition row index that this processor may still emit into {@code
   * passThroughIndexBuilder} in subsequent {@code process} or {@code finish} calls.
   */
  long getMinRetainedPassThroughIndex();
}
