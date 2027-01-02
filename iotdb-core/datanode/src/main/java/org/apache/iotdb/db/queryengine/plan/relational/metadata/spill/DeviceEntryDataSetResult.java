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

package org.apache.iotdb.db.queryengine.plan.relational.metadata.spill;

import org.apache.iotdb.commons.queryengine.plan.relational.metadata.VariantColumnSummary;

import java.util.List;

public final class DeviceEntryDataSetResult {

  private final String database;
  private final DeviceEntryDataSet dataSet;
  private final boolean containsNonAlignedDevice;
  private final List<VariantColumnSummary> variantColumnSummaries;

  public DeviceEntryDataSetResult(
      String database, DeviceEntryDataSet dataSet, boolean containsNonAlignedDevice) {
    this(database, dataSet, containsNonAlignedDevice, List.of());
  }

  public DeviceEntryDataSetResult(
      String database,
      DeviceEntryDataSet dataSet,
      boolean containsNonAlignedDevice,
      List<VariantColumnSummary> variantColumnSummaries) {
    this.database = database;
    this.dataSet = dataSet;
    this.containsNonAlignedDevice = containsNonAlignedDevice;
    this.variantColumnSummaries = variantColumnSummaries;
  }

  public String getDatabase() {
    return database;
  }

  public DeviceEntryDataSet getDataSet() {
    return dataSet;
  }

  public boolean containsNonAlignedDevice() {
    return containsNonAlignedDevice;
  }

  public List<VariantColumnSummary> getVariantColumnSummaries() {
    return variantColumnSummaries;
  }
}
