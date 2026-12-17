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

import org.apache.iotdb.db.queryengine.common.schematree.DeviceSchemaInfo;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.variant.IVariantColumnCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.variant.TableVariantColumnCache;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.schema.IMeasurementSchema;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.iotdb.commons.schema.SchemaConstant.NON_TEMPLATE;

@ThreadSafe
public class TableDeviceCacheEntry {

  // A shared marker preserves the cache hit without allocating an empty attribute schema per
  // device.
  private enum EmptyAttributeSchema implements IDeviceSchema {
    INSTANCE;

    @Override
    public int estimateSize() {
      return 0;
    }
  }

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(TableDeviceCacheEntry.class)
          + 3 * RamUsageEstimator.shallowSizeOfInstance(AtomicReference.class);

  // the cached attributeMap may not be the latest, but there won't be any correctness problems
  // because when missing getting the key-value from this attributeMap, caller will try to get or
  // create from remote
  // there may exist key is not null, but value is null in this map, which means that the key's
  // corresponding value is null, doesn't mean that the key doesn't exist
  private final AtomicReference<IDeviceSchema> deviceSchema = new AtomicReference<>();
  private final AtomicReference<TableDeviceLastCache> lastCache = new AtomicReference<>();
  private final AtomicReference<IVariantColumnCache> variantColumnCache = new AtomicReference<>();

  /////////////////////////////// Attribute ///////////////////////////////

  int setAttribute(
      final String database,
      final String tableName,
      final @Nonnull Map<String, Binary> attributeSetMap) {
    return createAttributeSchemaIfNeeded() + updateAttribute(database, tableName, attributeSetMap);
  }

  int updateAttribute(
      final String database, final String tableName, final @Nonnull Map<String, Binary> updateMap) {
    // Shall only call this for original table device
    final IDeviceSchema currentSchema = deviceSchema.get();
    if (!(currentSchema instanceof TableAttributeSchema schema)) {
      // Incremental updates are not complete snapshots and cannot promote an empty marker.
      return 0;
    }
    final int result = schema.updateAttribute(database, tableName, updateMap);
    return Objects.nonNull(deviceSchema.get()) ? result : 0;
  }

  private int createAttributeSchemaIfNeeded() {
    IDeviceSchema schema = deviceSchema.get();
    while (schema == null || schema == EmptyAttributeSchema.INSTANCE) {
      if (deviceSchema.compareAndSet(schema, new TableAttributeSchema())) {
        return TableAttributeSchema.INSTANCE_SIZE;
      }
      schema = deviceSchema.get();
    }
    return 0;
  }

  int setNoAttributeSchema() {
    IDeviceSchema schema = deviceSchema.get();
    while (schema == null || schema instanceof TableAttributeSchema) {
      if (deviceSchema.compareAndSet(schema, EmptyAttributeSchema.INSTANCE)) {
        return Objects.nonNull(schema) ? schema.estimateSize() : 0;
      }
      schema = deviceSchema.get();
    }
    return 0;
  }

  int setNoAttributeSchemaIfAttributeSchemaExists() {
    IDeviceSchema schema = deviceSchema.get();
    while (schema instanceof TableAttributeSchema) {
      if (deviceSchema.compareAndSet(schema, EmptyAttributeSchema.INSTANCE)) {
        return schema.estimateSize();
      }
      schema = deviceSchema.get();
    }
    return 0;
  }

  int invalidateAttribute() {
    IDeviceSchema schema;
    do {
      schema = deviceSchema.get();
      if (!(schema instanceof TableAttributeSchema) && schema != EmptyAttributeSchema.INSTANCE) {
        return 0;
      }
    } while (!deviceSchema.compareAndSet(schema, null));
    return schema.estimateSize();
  }

  int invalidateAttributeColumn(final String attribute) {
    final IDeviceSchema schema = deviceSchema.get();
    return schema instanceof TableAttributeSchema
        ? ((TableAttributeSchema) schema).removeAttribute(attribute)
        : 0;
  }

  /**
   * EmptyAttributeSchema.INSTANCE means that TsTable had no attribute column when this entry was
   * cached And it means the device exists, so when tableHasAttributeColumns (from TsTable) is
   * false, means no attribute need to validate if tableHasAttributeColumns is true, means that
   * attribute info in cache is outdated
   */
  Map<String, Binary> getAttributeMap(final boolean tableHasAttributeColumns) {
    final IDeviceSchema map = deviceSchema.get();
    // Cache miss
    if (Objects.isNull(map)) {
      return null;
    }
    // The empty marker only proves the table had no attributes when this entry was cached.
    if (map == EmptyAttributeSchema.INSTANCE && tableHasAttributeColumns) {
      return null;
    }
    return map instanceof TableAttributeSchema
        ? ((TableAttributeSchema) map).getAttributeMap()
        : Collections.emptyMap();
  }

  /////////////////////////////// Tree model ///////////////////////////////

  int setDeviceSchema(final String database, final DeviceSchemaInfo deviceSchemaInfo) {
    // Safe here because tree schema is invalidated by the whole entry
    if (deviceSchemaInfo.getTemplateId() == NON_TEMPLATE) {
      final int result =
          (deviceSchema.compareAndSet(
                  null, new TreeDeviceNormalSchema(database, deviceSchemaInfo.isAligned()))
              ? TreeDeviceNormalSchema.INSTANCE_SIZE
              : 0);
      return deviceSchema.get() instanceof TreeDeviceNormalSchema
          ? result
              + ((TreeDeviceNormalSchema) deviceSchema.get())
                  .update(deviceSchemaInfo.getMeasurementSchemaInfoList())
          : 0;
    } else {
      return deviceSchema.compareAndSet(
              null, new TreeDeviceTemplateSchema(database, deviceSchemaInfo.getTemplateId()))
          ? TreeDeviceTemplateSchema.INSTANCE_SIZE
          : 0;
    }
  }

  IDeviceSchema getDeviceSchema() {
    return deviceSchema.get();
  }

  int invalidateTreeSchema() {
    IDeviceSchema schema;
    do {
      schema = deviceSchema.get();
      if (!(schema instanceof TreeDeviceNormalSchema)
          && !(schema instanceof TreeDeviceTemplateSchema)) {
        return 0;
      }
    } while (!deviceSchema.compareAndSet(schema, null));
    return schema.estimateSize();
  }

  /////////////////////////////// Last Cache ///////////////////////////////

  int initOrInvalidateLastCache(
      final String database,
      final String tableName,
      final String[] measurements,
      final boolean invalidateLastCacheValue,
      final boolean isTableModel) {
    int result =
        lastCache.compareAndSet(null, new TableDeviceLastCache(isTableModel))
            ? TableDeviceLastCache.INSTANCE_SIZE
            : 0;
    final TableDeviceLastCache cache = lastCache.get();
    result +=
        Objects.nonNull(cache)
            ? cache.initOrInvalidateLastCache(
                database, tableName, measurements, invalidateLastCacheValue)
            : 0;
    return Objects.nonNull(lastCache.get()) ? result : 0;
  }

  int tryUpdateLastCache(
      final String[] measurements,
      final @Nullable IMeasurementSchema[] measurementSchemas,
      final TimeValuePair[] timeValuePairs,
      boolean invalidateNull) {
    final TableDeviceLastCache cache = lastCache.get();
    final int result =
        Objects.nonNull(cache)
            ? cache.tryUpdate(measurements, measurementSchemas, timeValuePairs, invalidateNull)
            : 0;
    return Objects.nonNull(lastCache.get()) ? result : 0;
  }

  int updateOrDeleteLastCache(
      final String[] measurements,
      final IMeasurementSchema[] measurementSchemas,
      final TimeValuePair[] timeValuePairs) {
    final TableDeviceLastCache cache = lastCache.get();
    final int result =
        Objects.nonNull(cache)
            ? cache.updateOrDelete(measurements, measurementSchemas, timeValuePairs)
            : 0;
    return Objects.nonNull(lastCache.get()) ? result : 0;
  }

  int tryUpdateLastCache(
      final String[] measurements,
      final @Nullable IMeasurementSchema[] measurementSchemas,
      final LastCacheUpdateSource updateSource) {
    final TableDeviceLastCache cache = lastCache.get();
    final int result =
        Objects.nonNull(cache)
            ? cache.tryUpdate(measurements, measurementSchemas, updateSource)
            : 0;
    return Objects.nonNull(lastCache.get()) ? result : 0;
  }

  int invalidateLastCache(final String measurement) {
    final TableDeviceLastCache cache = lastCache.get();
    final int result = Objects.nonNull(cache) ? cache.invalidate(measurement) : 0;
    return Objects.nonNull(lastCache.get()) ? result : 0;
  }

  TimeValuePair getTimeValuePair(final String measurement) {
    final TableDeviceLastCache cache = lastCache.get();
    return Objects.nonNull(cache) ? cache.getTimeValuePair(measurement) : null;
  }

  boolean updateInputMap(final @Nonnull Map<String, Pair<TSDataType, TimeValuePair>> updateMap) {
    // Shall only call this for original table device
    for (final String measurement : updateMap.keySet()) {
      final TimeValuePair result = getTimeValuePair(measurement);
      if (result == null) {
        return false;
      }
      updateMap.get(measurement).setRight(result);
    }
    return true;
  }

  // Shall pass in "" if last by time
  Optional<Pair<OptionalLong, TsPrimitiveType[]>> getLastRow(
      final String sourceMeasurement, final List<String> targetMeasurements) {
    final TableDeviceLastCache cache = lastCache.get();
    return Objects.nonNull(cache)
        ? cache.getLastRow(sourceMeasurement, targetMeasurements)
        : Optional.empty();
  }

  int invalidateLastCache() {
    TableDeviceLastCache cacheEntry;
    do {
      cacheEntry = lastCache.get();
      if (Objects.isNull(cacheEntry)) {
        return 0;
      }
    } while (!lastCache.compareAndSet(cacheEntry, null));
    return cacheEntry.estimateSize();
  }

  /////////////////////////////// Variant Column ///////////////////////////////

  List<TSDataType> getVariantColumnType(final List<Integer> columns) {
    final IVariantColumnCache variantCache = variantColumnCache.get();
    return Objects.nonNull(variantCache) ? variantCache.getVarColumnType(columns) : null;
  }

  /**
   * Returns the attribute map and the variant column types of this device in one lookup.
   *
   * @return null if the device-level info is absent from the cache; otherwise the left value is the
   *     attribute map (null when the cached attribute info is outdated and shall be fetched), and
   *     the right value is the variant column types aligned with {@code variantColumnIndices} (null
   *     when the variant cache is not loaded, and an element is null when the slot is beyond the
   *     cached snapshot)
   */
  Pair<Map<String, Binary>, List<TSDataType>> getAttributeAndVariantType(
      final boolean tableHasAttributeColumns, final List<Integer> variantColumnIndices) {
    if (Objects.isNull(deviceSchema.get())) {
      return null;
    }
    final Map<String, Binary> attributeMap = getAttributeMap(tableHasAttributeColumns);
    if (variantColumnIndices.isEmpty()) {
      return new Pair<>(attributeMap, Collections.emptyList());
    }
    return new Pair<>(attributeMap, getVariantColumnType(variantColumnIndices));
  }

  int updateVarColumnType(final List<TSDataType> dataType) {
    int size = 0;
    IVariantColumnCache varColumnCache = variantColumnCache.get();
    while (varColumnCache == null) {
      if (variantColumnCache.compareAndSet(null, new TableVariantColumnCache(dataType))) {
        size += variantColumnCache.get().estimateSize();
      }
      varColumnCache = variantColumnCache.get();
    }
    size += varColumnCache.updateVarColumnType(dataType);
    return size;
  }

  int invalidateVariantColumnCache() {
    IVariantColumnCache variantCache;
    do {
      variantCache = variantColumnCache.get();
      if (Objects.isNull(variantCache)) {
        return 0;
      }
    } while (!variantColumnCache.compareAndSet(variantCache, null));
    return variantCache.estimateSize();
  }

  /////////////////////////////// Management ///////////////////////////////

  int estimateSize() {
    final IDeviceSchema schema = deviceSchema.get();
    final TableDeviceLastCache cache = lastCache.get();
    final IVariantColumnCache variantCache = variantColumnCache.get();
    return (int)
        (INSTANCE_SIZE
            + (Objects.nonNull(schema) ? schema.estimateSize() : 0)
            + (Objects.nonNull(cache) ? cache.estimateSize() : 0)
            + (Objects.nonNull(variantCache) ? variantCache.estimateSize() : 0));
  }
}
