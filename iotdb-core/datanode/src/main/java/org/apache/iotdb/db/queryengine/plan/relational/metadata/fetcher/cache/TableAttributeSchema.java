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

package org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache;

import org.apache.iotdb.db.schemaengine.schemaregion.attribute.update.UpdateDetailContainer;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;

import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.RamUsageEstimator;

import javax.annotation.Nonnull;

import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class TableAttributeSchema implements IDeviceSchema {

  static final int INSTANCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(TableAttributeSchema.class)
          + (int) RamUsageEstimator.shallowSizeOfInstance(ConcurrentHashMap.class);

  private static final int PROJECTION_REFERENCE_SIZE =
      (int) RamUsageEstimator.shallowSizeOfInstance(AtomicReference.class);

  private final Map<String, Binary> attributeMap = new ConcurrentHashMap<>();

  // null denotes a complete row. Absence from the value map denotes SQL NULL only
  // for attributes covered by this projection.
  private final AtomicReference<Set<String>> fetchedColumns;

  TableAttributeSchema(Set<String> fetchedColumns) {
    this.fetchedColumns =
        fetchedColumns == null ? null : new AtomicReference<>(Set.copyOf(fetchedColumns));
  }

  boolean covers(Collection<String> columns) {
    return fetchedColumns == null || (columns != null && fetchedColumns.get().containsAll(columns));
  }

  // Cache updates for a given device are serialized by the dual-key cache. Publish new
  // coverage after writing the values so lock-free readers cannot observe unfetched NULLs.
  int putFetchedAttributes(
      String database, String tableName, Map<String, Binary> values, Set<String> columns) {
    int diff = updateAttribute(database, tableName, values);
    if (columns != null) {
      for (String column : columns) {
        if (!values.containsKey(column)) {
          diff -= removeAttribute(column);
        }
      }
      if (fetchedColumns != null && !fetchedColumns.get().containsAll(columns)) {
        int previousSize = baseSize();
        Set<String> union = new HashSet<>(fetchedColumns.get());
        union.addAll(columns);
        fetchedColumns.set(Set.copyOf(union));
        diff += baseSize() - previousSize;
      }
    }
    return diff;
  }

  public int updateAttribute(
      final String database, final String tableName, final @Nonnull Map<String, Binary> updateMap) {
    final AtomicInteger diff = new AtomicInteger(0);
    updateMap.forEach(
        (k, v) -> {
          if (v != Binary.EMPTY_VALUE) {
            if (!attributeMap.containsKey(k)) {
              k = DataNodeTableCache.getInstance().tryGetInternColumnName(database, tableName, k);
              // Removing attribute column, do not put cache
              if (Objects.isNull(k)) {
                return;
              }
            }
            final Binary previousValue = attributeMap.put(k, v);
            final long newValueSize = UpdateDetailContainer.sizeOf(v);
            diff.addAndGet(
                (int)
                    (Objects.nonNull(previousValue)
                        ? newValueSize - UpdateDetailContainer.sizeOf(previousValue)
                        : RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY + newValueSize));
          } else {
            final Binary previousValue = attributeMap.remove(k);
            if (Objects.nonNull(previousValue)) {
              diff.addAndGet(
                  (int)
                      (-RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY
                          - UpdateDetailContainer.sizeOf(previousValue)));
            }
          }
        });
    // Typically the "update" and "invalidate" won't be concurrently called
    // Here we reserve the check for consistency and potential safety
    return diff.get();
  }

  public int removeAttribute(final String attribute) {
    final Binary previousValue = attributeMap.remove(attribute);
    return Objects.nonNull(previousValue)
        ? (int)
            (RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY
                + UpdateDetailContainer.sizeOf(previousValue))
        : 0;
  }

  public Map<String, Binary> getAttributeMap() {
    return attributeMap;
  }

  // DDL invalidation forgets the projection as well as the value. An ordinary SQL NULL
  // only releases the value and keeps the column readable from cache.
  int invalidateColumn(String column) {
    int released = removeAttribute(column);
    if (fetchedColumns != null && fetchedColumns.get().contains(column)) {
      int previousSize = baseSize();
      Set<String> remaining = new HashSet<>(fetchedColumns.get());
      remaining.remove(column);
      fetchedColumns.set(Set.copyOf(remaining));
      released += previousSize - baseSize();
    }
    return released;
  }

  int baseSize() {
    // Column names are owned by the table. Conservatively charge the shared projection to each row.
    if (fetchedColumns == null) {
      return INSTANCE_SIZE;
    }
    Set<String> columns = fetchedColumns.get();
    return INSTANCE_SIZE
        + PROJECTION_REFERENCE_SIZE
        + (columns.isEmpty()
            ? 0
            : (int)
                (RamUsageEstimator.shallowSizeOf(columns)
                    + RamUsageEstimator.NUM_BYTES_OBJECT_REF * 2L * columns.size()));
  }

  @Override
  public int estimateSize() {
    return baseSize()
        + (int) RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY * attributeMap.size()
        + attributeMap.values().stream()
            .mapToInt(attrValue -> (int) attrValue.ramBytesUsed())
            .reduce(0, Integer::sum);
  }
}
