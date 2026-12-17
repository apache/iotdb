/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.variant;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.RamUsageEstimator;

import java.util.List;

public class TableVariantColumnCache implements IVariantColumnCache {

  static final int INSTANCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(TableVariantColumnCache.class);

  // Indexed by the variant column position in TsTable. TSDataType.UNKNOWN means the slot has been
  // fetched and is confirmed not bound at SchemaRegion. The array is never modified after creation
  // and every update replaces the whole reference, so volatile publishes both the new array and
  // its contents without a lock.
  private volatile byte[] columnTypes;

  public TableVariantColumnCache(final List<TSDataType> dataType) {
    columnTypes = toBytes(dataType);
  }

  @Override
  public List<TSDataType> getVarColumnType(final List<Integer> columns) {
    final byte[] types = columnTypes;
    return columns.stream().map(index -> getColumnType(types, index)).toList();
  }

  // Returns null for cache miss: the column is not covered by the cached snapshot yet.
  private static TSDataType getColumnType(final byte[] types, final int index) {
    if (index < 0 || index >= types.length) {
      return null;
    }
    return TSDataType.getTsDataType(types[index]);
  }

  @Override
  public int updateVarColumnType(final List<TSDataType> dataType) {
    final byte[] oldTypes = columnTypes;
    final int oldSize = (int) RamUsageEstimator.sizeOf(oldTypes);
    columnTypes = toBytes(dataType);
    return (int) RamUsageEstimator.sizeOf(columnTypes) - oldSize;
  }

  private static byte[] toBytes(final List<TSDataType> dataType) {
    final byte[] types = new byte[dataType.size()];
    for (int i = 0; i < dataType.size(); i++) {
      types[i] = dataType.get(i).getType();
    }
    return types;
  }

  @Override
  public int estimateSize() {
    return INSTANCE_SIZE + (int) RamUsageEstimator.sizeOf(columnTypes);
  }
}
