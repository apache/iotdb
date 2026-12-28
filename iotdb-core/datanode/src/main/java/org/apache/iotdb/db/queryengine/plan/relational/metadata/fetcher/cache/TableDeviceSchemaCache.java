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

import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.memory.IMemoryBlock;
import org.apache.iotdb.commons.memory.MemoryBlockType;
import org.apache.iotdb.commons.path.ExtendedPartialPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.path.PathPatternUtil;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.commons.schema.table.PreDeleteTsTable;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnKind;
import org.apache.iotdb.commons.service.metric.MetricService;
import org.apache.iotdb.commons.utils.PathUtils;
import org.apache.iotdb.db.conf.DataNodeMemoryConfig;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.schematree.DeviceSchemaInfo;
import org.apache.iotdb.db.queryengine.plan.analyze.cache.schema.dualkeycache.IDualKeyCache;
import org.apache.iotdb.db.queryengine.plan.analyze.cache.schema.dualkeycache.impl.DualKeyCacheBuilder;
import org.apache.iotdb.db.queryengine.plan.analyze.cache.schema.dualkeycache.impl.DualKeyCachePolicy;
import org.apache.iotdb.db.schemaengine.lease.MetadataLeaseManager;
import org.apache.iotdb.db.schemaengine.schemaregion.SchemaRegion;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.rpc.subscription.annotation.TableModel;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.StringArrayDeviceID;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Predicate;
import java.util.function.ToIntFunction;
import java.util.stream.IntStream;

import static org.apache.iotdb.commons.conf.IoTDBConstant.ONE_LEVEL_PATH_WILDCARD;

/**
 * The {@link TableDeviceSchemaCache} caches some of the devices and their: attributes of tables /
 * measurement info / template info. The last value of one device is also cached here. Here are the
 * semantics of attributes, other semantics are omitted:
 *
 * <p>1. If a deviceId misses cache, it does not necessarily mean that the device does not exist,
 * Since the cache records only part of the devices.
 *
 * <p>2. If a device is in cache, the attributes will be finally identical to the {@link
 * SchemaRegion}'s version. In reading this may temporarily return false result, and in writing when
 * the new attribute differs from the original ones, we send the new attributes to the {@link
 * SchemaRegion} anyway. This may not update the attributes in {@link SchemaRegion} since the
 * attributes in cache may be stale, but it's okay and {@link SchemaRegion} will just do nothing.
 *
 * <p>3. When the attributeMap does not contain an attributeKey, then the value is {@code null}.
 * Note that we do not tell whether an attributeKey exists here, and it shall be judged from table
 * schema.
 */
@ThreadSafe
public class TableDeviceSchemaCache {

  // Table device patterns start with root.database.table.
  private static final int FIRST_TAG_NODE_INDEX = 3;

  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  private static final DataNodeMemoryConfig memoryConfig =
      IoTDBDescriptor.getInstance().getMemoryConfig();
  private static final Logger logger = LoggerFactory.getLogger(TableDeviceSchemaCache.class);

  /**
   * In table model: {@literal <}{@link QualifiedObjectName}, {@link IDeviceID}, lastCache /
   * attributes{@literal >}
   *
   * <p>In tree model: {@literal <}Pair{@literal <}{@code null}, tableName(translated){@literal >},
   * {@link IDeviceID}(translated), Map{@literal <}Measurement, Schema{@literal
   * >}/templateInfo{@literal >}
   */
  private final IDualKeyCache<TableId, IDeviceID, TableDeviceCacheEntry> dualKeyCache;

  private final Map<String, String> treeModelDatabasePool = new ConcurrentHashMap<>();

  private final ReentrantReadWriteLock readWriteLock = new ReentrantReadWriteLock(false);

  @Nullable private final IMemoryBlock memoryBlock;

  private TableDeviceSchemaCache() {
    this(
        memoryConfig
            .getSchemaCacheMemoryManager()
            .exactAllocate(DataNodeMemoryConfig.SCHEMA_CACHE, MemoryBlockType.STATIC),
        true);
  }

  private TableDeviceSchemaCache(final IMemoryBlock memoryBlock, final boolean bindMetrics) {
    this(memoryBlock.getTotalMemorySizeInBytes(), memoryBlock, bindMetrics);
  }

  private TableDeviceSchemaCache(
      final long memoryCapacity,
      final @Nullable IMemoryBlock memoryBlock,
      final boolean bindMetrics) {
    this.memoryBlock = memoryBlock;
    dualKeyCache =
        new DualKeyCacheBuilder<TableId, IDeviceID, TableDeviceCacheEntry>()
            .cacheEvictionPolicy(
                DualKeyCachePolicy.valueOf(config.getDataNodeSchemaCacheEvictionPolicy()))
            .memoryCapacity(memoryCapacity)
            .firstKeySizeComputer(TableId::estimateSize)
            .secondKeySizeComputer(deviceID -> (int) deviceID.ramBytesUsed())
            .valueSizeComputer(TableDeviceCacheEntry::estimateSize)
            .build();
    if (Objects.nonNull(this.memoryBlock)) {
      this.memoryBlock.allocate(this.memoryBlock.getTotalMemorySizeInBytes());
    }
    if (bindMetrics) {
      MetricService.getInstance().addMetricSet(new TableDeviceSchemaCacheMetrics(this));
    }
  }

  static TableDeviceSchemaCache createForTest(final long memoryCapacity) {
    return new TableDeviceSchemaCache(memoryCapacity, null, false);
  }

  public static TableDeviceSchemaCache getInstance() {
    return TableDeviceSchemaCacheHolder.INSTANCE;
  }

  private static class TableDeviceSchemaCacheHolder {
    private static final TableDeviceSchemaCache INSTANCE = new TableDeviceSchemaCache();
  }

  /////////////////////////////// Attribute ///////////////////////////////

  // The input deviceId shall have its tailing nulls trimmed
  public Map<String, Binary> getDeviceAttribute(final String database, final IDeviceID deviceId) {
    return getDeviceAttribute(
        database, deviceId, hasAttributeColumns(database, deviceId.getTableName()));
  }

  // The input deviceId shall have its tailing nulls trimmed
  public Map<String, Binary> getDeviceAttribute(
      final String database, final IDeviceID deviceId, final boolean tableHasAttributeColumns) {
    final TableDeviceCacheEntry entry =
        dualKeyCache.get(new TableId(database, deviceId.getTableName()), deviceId);
    return entry == null ? null : entry.getAttributeMap(tableHasAttributeColumns);
  }

  // The input deviceId shall have its tailing nulls trimmed
  /** Returns the attribute map and the variant column types of one device in one lookup. */
  public Pair<Map<String, Binary>, List<TSDataType>> getAttributeAndVariantType(
      final String database,
      final IDeviceID deviceId,
      final boolean tableHasAttributeColumns,
      final List<Integer> variantColumnIndices) {
    final TableDeviceCacheEntry entry =
        dualKeyCache.get(new TableId(database, deviceId.getTableName()), deviceId);
    return entry == null
        ? null
        : entry.getAttributeAndVariantType(tableHasAttributeColumns, variantColumnIndices);
  }

  public AttributeAndVariantColumnInfo getAttributeAndVariantColumnInfo(
      final String database, final String tableName) {
    final TsTable.AttributeAndVariantInfo info;
    final Pair<Long, Long> tableVersion;
    readWriteLock.readLock().lock();
    try {
      final TsTable table = DataNodeTableCache.getInstance().getTable(database, tableName, false);
      info =
          Objects.isNull(table)
              ? new TsTable.AttributeAndVariantInfo(true, Collections.emptyMap())
              : table.getAttributeAndVariantColumnInfo();
      tableVersion = Objects.isNull(table) ? null : table.getInstanceVersion();
    } finally {
      readWriteLock.readLock().unlock();
    }
    return new AttributeAndVariantColumnInfo(
        info.hasAttributeColumn, info.variantColumnIndexMap, tableVersion);
  }

  public static class AttributeAndVariantColumnInfo {

    private final boolean hasAttributeColumn;
    private final Map<String, Integer> variantColumnIndexMap;
    private final Pair<Long, Long> tableVersion;

    private AttributeAndVariantColumnInfo(
        final boolean hasAttributeColumn,
        final Map<String, Integer> variantColumnIndexMap,
        final Pair<Long, Long> tableVersion) {
      this.hasAttributeColumn = hasAttributeColumn;
      this.variantColumnIndexMap = variantColumnIndexMap;
      this.tableVersion = tableVersion;
    }

    public boolean hasAttributeColumn() {
      return hasAttributeColumn;
    }

    /** VARIANT column name -> its index among the VARIANT columns in table column order. */
    public Map<String, Integer> getVariantColumnIndexMap() {
      return variantColumnIndexMap;
    }

    /** Total number of variant columns in the table. */
    public int getVariantColumnSize() {
      return variantColumnIndexMap.size();
    }

    /** Version of the TsTable snapshot the index map was read from, null if the table is absent. */
    public Pair<Long, Long> getTableVersion() {
      return tableVersion;
    }
  }

  public boolean hasAttributeColumns(final String database, final String tableName) {
    final TsTable table = DataNodeTableCache.getInstance().getTable(database, tableName, false);
    return Objects.isNull(table) || hasAttributeColumns(table);
  }

  private boolean hasAttributeColumns(final TsTable table) {
    return table.getAttributeAndVariantColumnInfo().hasAttributeColumn;
  }

  // The input deviceId shall have its tailing nulls trimmed
  public void putAttributes(
      final String database, final IDeviceID deviceId, final Map<String, Binary> attributeMap) {
    readWriteLock.readLock().lock();
    try {
      if (isDataNodeFenced()) {
        return;
      }
      // Avoid stale table
      final TsTable table =
          DataNodeTableCache.getInstance().getTable(database, deviceId.getTableName(), false);
      if (Objects.isNull(table)) {
        return;
      }
      final boolean tableHasAttributeColumns = hasAttributeColumns(table);
      dualKeyCache.update(
          new TableId(database, deviceId.getTableName()),
          deviceId,
          new TableDeviceCacheEntry(),
          // Query fetches can return empty maps for tables that have no ATTRIBUTE columns.
          entry ->
              tableHasAttributeColumns
                  ? entry.setAttribute(database, deviceId.getTableName(), attributeMap)
                  : -entry.setNoAttributeSchema(),
          true);
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  public void updateAttributes(
      final String database, final IDeviceID deviceId, final Map<String, Binary> attributeMap) {
    if (isDataNodeFenced()) {
      return;
    }
    dualKeyCache.update(
        new TableId(database, deviceId.getTableName()),
        deviceId,
        null,
        entry -> entry.updateAttribute(database, deviceId.getTableName(), attributeMap),
        false);
  }

  public void putNoAttributeSchema(final String database, final IDeviceID deviceId) {
    readWriteLock.readLock().lock();
    try {
      if (isDataNodeFenced()) {
        return;
      }
      final TsTable table =
          DataNodeTableCache.getInstance().getTable(database, deviceId.getTableName(), false);
      if (Objects.isNull(table) || hasAttributeColumns(table)) {
        return;
      }
      dualKeyCache.update(
          new TableId(database, deviceId.getTableName()),
          deviceId,
          new TableDeviceCacheEntry(),
          entry -> -entry.setNoAttributeSchema(),
          true);
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  public void invalidateAttributes(final String database, final String tableName) {
    dualKeyCache.update(
        new TableId(database, tableName), deviceId -> true, entry -> -entry.invalidateAttribute());
  }

  /**
   * Invalidate the attribute cache of one device. The "deviceId" shall equal to {@code null} when
   * invalidate the cache of the whole table.
   *
   * @param database the device's database, without "root"
   * @param deviceId {@link IDeviceID}
   */
  public void invalidateAttributes(final String database, final IDeviceID deviceId) {
    dualKeyCache.update(
        new TableId(database, deviceId.getTableName()),
        deviceId,
        null,
        entry -> -entry.invalidateAttribute(),
        false);
  }

  /////////////////////////////// Variant Column ///////////////////////////////

  /**
   * Get the bound data types of the given variant columns of one device.
   *
   * @param columns the variant column positions in TsTable
   * @return the bound types in the same order as {@code columns}, or null if the device's variant
   *     column cache is not loaded. An element is null when that column has not been fetched into
   *     the cache yet (cache miss), and {@link TSDataType#UNKNOWN} when it has been fetched and is
   *     confirmed not bound at SchemaRegion
   */
  public List<TSDataType> getVarColumnType(
      final String database, final IDeviceID deviceId, final List<Integer> columns) {
    final TableDeviceCacheEntry entry =
        dualKeyCache.get(new TableId(database, deviceId.getTableName()), deviceId);
    return Objects.nonNull(entry) ? entry.getVariantColumnType(columns) : null;
  }

  /**
   * Replaces the cached variant column types of one device with a full snapshot fetched from
   * SchemaRegion. The types are aligned with the latest TsTable; the update is skipped when the
   * table is gone or its version no longer equals {@code tableVersion}.
   *
   * @param tableVersion version of the TsTable snapshot the fetched types correspond to
   * @param variantColumnTypes bound type of each fetched variant column by column name; columns no
   *     longer present in the latest table are ignored and latest variant columns absent from the
   *     map are cached as {@link TSDataType#UNKNOWN}
   */
  public void updateVarColumnType(
      final String database,
      final IDeviceID deviceId,
      final Pair<Long, Long> tableVersion,
      final Map<String, TSDataType> variantColumnTypes) {
    readWriteLock.readLock().lock();
    try {
      final TsTable table =
          DataNodeTableCache.getInstance().getTable(database, deviceId.getTableName(), false);
      // Skip the backfill when the table is gone or changed since the snapshot was taken, including
      // a dropped column being re-added with the same name
      if (Objects.isNull(table) || !tableVersion.equals(table.getInstanceVersion())) {
        return;
      }
      final Map<String, Integer> variantColumnIndexMap =
          table.getAttributeAndVariantColumnInfo().variantColumnIndexMap;
      if (variantColumnIndexMap.isEmpty()) {
        return;
      }
      final List<TSDataType> types =
          new ArrayList<>(Collections.nCopies(variantColumnIndexMap.size(), TSDataType.UNKNOWN));
      variantColumnTypes.forEach(
          (columnName, boundType) -> {
            final Integer index = variantColumnIndexMap.get(columnName);
            if (Objects.nonNull(index) && Objects.nonNull(boundType)) {
              types.set(index, boundType);
            }
          });
      dualKeyCache.update(
          new TableId(database, deviceId.getTableName()),
          deviceId,
          new TableDeviceCacheEntry(),
          entry -> entry.updateVarColumnType(types),
          true);
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  /////////////////////////////// Last Cache ///////////////////////////////

  /**
   * Whether the last cache of the given table shall be maintained, i.e. whether {@link
   * #declareLastCache} would touch the cache. The result is only advisory: the table may be dropped
   * between this check and {@link #declareLastCache}.
   */
  public boolean isLastCacheEnabled(final String database, final String tableName) {
    final TsTable table = DataNodeTableCache.getInstance().getTable(database, tableName, false);
    return Objects.nonNull(table) && table.getCachedNeedLastCache();
  }

  /**
   * Declare the last cache of the fetched measurements before a LAST and LAST BY query accesses
   * data.
   *
   * <p>The entry is created if absent, and the measurements without a cached last value get a
   * placeholder. It does not indicate that the measurements are all {@code null}s, just to allow
   * the writing to update the cache, then avoid that the query puts a stale value to cache and
   * breaks the consistency.
   *
   * <p>Only the last cache is touched here: the device schema shall never be set by a LAST query,
   * otherwise a query analyzed before a deletion may restore a stale schema into this cache.
   *
   * @param database the device's database, without "root" in table model
   * @param deviceId {@link IDeviceID}
   * @param measurements the fetched measurements, "" for the time column
   * @param isTableModel whether the device belongs to the table model, which decides the first key
   *     of the cache and whether the measurement names are interned
   */
  public void declareLastCache(
      final String database,
      final IDeviceID deviceId,
      final String[] measurements,
      final boolean isTableModel) {
    readWriteLock.readLock().lock();
    try {
      if (isDataNodeFenced()) {
        return;
      }
      if (!isTableModel) {
        declareLastCacheInternal(database, deviceId, measurements, false);
        return;
      }

      // Avoid stale table
      if (!isLastCacheEnabled(database, deviceId.getTableName())) {
        return;
      }
      declareLastCacheInternal(database, deviceId, measurements, true);
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  private void declareLastCacheInternal(
      final String database,
      final IDeviceID deviceId,
      final String[] measurements,
      final boolean isTableModel) {
    dualKeyCache.update(
        new TableId(isTableModel ? database : null, deviceId.getTableName()),
        deviceId,
        new TableDeviceCacheEntry(),
        entry ->
            entry.initOrInvalidateLastCache(
                database, deviceId.getTableName(), measurements, false, isTableModel),
        true);
  }

  /**
   * Update the last cache in writing or the second push of last cache query. If a measurement is
   * with all {@code null}s or is a tag/attribute column, its {@link TimeValuePair}[] shall be
   * {@code null}. For correctness, this will put the cache lazily and only update the existing last
   * caches of measurements.
   *
   * @param database the device's database, without "root"
   * @param deviceId {@link IDeviceID}
   * @param measurements the fetched measurements
   * @param timeValuePairs the {@link TimeValuePair}s with indexes corresponding to the measurements
   * @param invalidateNull when true invalidate cache entries where timeValuePairs[i] == null; when
   *     false ignore cache entries where timeValuePairs[i] == null
   */
  public void updateLastCacheIfExists(
      final String database,
      final IDeviceID deviceId,
      final String[] measurements,
      final TimeValuePair[] timeValuePairs,
      boolean invalidateNull) {
    updateLastCacheIfExists(database, deviceId, measurements, null, timeValuePairs, invalidateNull);
  }

  public void updateLastCacheIfExists(
      final String database,
      final IDeviceID deviceId,
      final String[] measurements,
      final @Nullable IMeasurementSchema[] measurementSchemas,
      final TimeValuePair[] timeValuePairs) {
    updateLastCacheIfExists(
        database, deviceId, measurements, measurementSchemas, timeValuePairs, false);
  }

  public void updateLastCacheIfExists(
      final String database,
      final IDeviceID deviceId,
      final String[] measurements,
      final @Nullable IMeasurementSchema[] measurementSchemas,
      final TimeValuePair[] timeValuePairs,
      boolean invalidateNull) {
    if (isDataNodeFenced()) {
      return;
    }
    dualKeyCache.update(
        new TableId(database, deviceId.getTableName()),
        deviceId,
        null,
        entry ->
            entry.tryUpdateLastCache(
                measurements, measurementSchemas, timeValuePairs, invalidateNull),
        false);
  }

  public void updateLastCacheIfExists(
      final String database,
      final IDeviceID deviceId,
      final String[] measurements,
      final @Nullable IMeasurementSchema[] measurementSchemas,
      final LastCacheUpdateSource updateSource) {
    if (isDataNodeFenced()) {
      return;
    }
    dualKeyCache.update(
        new TableId(database, deviceId.getTableName()),
        deviceId,
        null,
        entry -> entry.tryUpdateLastCache(measurements, measurementSchemas, updateSource),
        false);
  }

  /**
   * Update the last cache in writing or the second push of last cache query. If a measurement is
   * with all {@code null}s or is a tag/attribute column, its {@link TimeValuePair}[] shall be
   * {@code null}. For correctness, this will put the cache lazily and only update the existing last
   * caches of measurements.
   *
   * @param database the device's database, without "root"
   * @param deviceId {@link IDeviceID}
   * @param measurements the fetched measurements
   * @param timeValuePairs the {@link TimeValuePair}s with indexes corresponding to the measurements
   */
  public void updateLastCacheIfExists(
      final String database,
      final IDeviceID deviceId,
      final String[] measurements,
      final TimeValuePair[] timeValuePairs) {
    updateLastCacheIfExists(database, deviceId, measurements, timeValuePairs, false);
  }

  /**
   * Get the last {@link TimeValuePair} of a measurement, the measurement shall never be "time".
   *
   * @param database the device's database, without "root", {@code null} for tree model
   * @param deviceId {@link IDeviceID}
   * @param measurement the measurement to get
   * @return {@code null} iff cache miss, {@link TableDeviceLastCache#PLACEHOLDER_EMPTY_COLUMN} iff
   *     cache hit but the measurement has no values at all, and the result value otherwise.
   */
  public TimeValuePair getLastEntry(
      final @Nullable String database, final IDeviceID deviceId, final String measurement) {
    final TableDeviceCacheEntry entry =
        dualKeyCache.get(new TableId(database, deviceId.getTableName()), deviceId);
    return Objects.nonNull(entry) ? entry.getTimeValuePair(measurement) : null;
  }

  /**
   * Get the last values of the given measurements.
   *
   * @return {@code null} iff the device entry is absent; otherwise one element per measurement,
   *     {@code null} for a cache miss, {@link TableDeviceLastCache#PLACEHOLDER_EMPTY_COLUMN} for a
   *     measurement with no values, and the cached value otherwise.
   */
  public TimeValuePair[] getLastEntries(
      final @Nullable String database, final IDeviceID deviceId, final String[] measurements) {
    final TableDeviceCacheEntry entry =
        dualKeyCache.get(new TableId(database, deviceId.getTableName()), deviceId);
    return Objects.nonNull(entry)
        ? Arrays.stream(measurements).map(entry::getTimeValuePair).toArray(TimeValuePair[]::new)
        : null;
  }

  /**
   * Get the last value of measurements last by a target measurement. If the caller wants to last by
   * time or get the time last by another source measurement, the measurement shall be "" to
   * indicate the time column.
   *
   * @param database the device's database, without "root"
   * @param deviceId {@link IDeviceID}
   * @param sourceMeasurement the measurement to get
   * @return {@code Optional.empty()} iff the last cache is miss at all; Or the optional of a pair,
   *     the {@link Pair#left} will be the source measurement's last time, (OptionalLong.empty() iff
   *     the source measurement is all {@code null}); {@link Pair#right} will be an {@link
   *     TsPrimitiveType} array, whose element will be {@code null} if cache miss, {@link
   *     TableDeviceLastCache#PLACEHOLDER_NO_VALUE} iff cache hit and the measurement is known to be
   *     {@code null} when last by the source measurement's time, {@link
   *     TableDeviceLastCache#PLACEHOLDER_STALE_VALUE} iff cache hit but the target measurement is
   *     stale under a newer source time, and the result value otherwise.
   */
  public Optional<Pair<OptionalLong, TsPrimitiveType[]>> getLastRow(
      final String database,
      final IDeviceID deviceId,
      final String sourceMeasurement,
      final List<String> targetMeasurements) {
    final TableDeviceCacheEntry entry =
        dualKeyCache.get(new TableId(database, deviceId.getTableName()), deviceId);
    return Objects.nonNull(entry)
        ? entry.getLastRow(sourceMeasurement, targetMeasurements)
        : Optional.empty();
  }

  /**
   * Invalidate the last cache of one table.
   *
   * @param database the device's database, without "root"
   * @param table tableName
   */
  public void invalidateLastCache(final String database, final String table) {
    dualKeyCache.update(
        new TableId(database, table), deviceId -> true, entry -> -entry.invalidateLastCache());
  }

  /**
   * Invalidate the last cache of one device.
   *
   * @param database the device's database, without "root"
   * @param deviceId IDeviceID
   */
  public void invalidateLastCache(final String database, final IDeviceID deviceId) {
    dualKeyCache.update(
        new TableId(database, deviceId.getTableName()),
        deviceId,
        null,
        entry -> -entry.invalidateLastCache(),
        false);
  }

  /////////////////////////////// Tree model ///////////////////////////////

  public void putDeviceSchema(final String database, final DeviceSchemaInfo deviceSchemaInfo) {
    if (isDataNodeFenced()) {
      return;
    }
    final PartialPath devicePath = deviceSchemaInfo.getDevicePath();
    final IDeviceID deviceID = devicePath.getIDeviceID();
    final String previousDatabase = treeModelDatabasePool.putIfAbsent(database, database);

    dualKeyCache.update(
        new TableId(null, deviceID.getTableName()),
        deviceID,
        new TableDeviceCacheEntry(),
        entry ->
            entry.setDeviceSchema(
                Objects.nonNull(previousDatabase) ? previousDatabase : database, deviceSchemaInfo),
        true);
  }

  public IDeviceSchema getDeviceSchema(final String[] devicePath) {
    return getDeviceSchema(
        IDeviceID.Factory.DEFAULT_FACTORY.create(
            StringArrayDeviceID.splitDeviceIdString(devicePath)));
  }

  public IDeviceSchema getDeviceSchema(final IDeviceID deviceID) {
    final TableDeviceCacheEntry entry =
        dualKeyCache.get(new TableId(null, deviceID.getTableName()), deviceID);
    return Objects.nonNull(entry) ? entry.getDeviceSchema() : null;
  }

  /**
   * Remove the whole TableDeviceCacheEntry of the devices, including their device schemas,
   * attributes and last caches, under a single acquisition of the cache write lock. Used when a
   * LAST query ends abnormally after declaring the caches.
   */
  public void invalidateDeviceEntries(final Map<TableId, Set<IDeviceID>> tableIdToDeviceIDs) {
    readWriteLock.writeLock().lock();
    try {
      tableIdToDeviceIDs.forEach(
          (tableId, deviceIDs) ->
              deviceIDs.forEach(deviceID -> dualKeyCache.invalidate(tableId, deviceID)));
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  void updateLastCache(
      final IDeviceID deviceID,
      final String[] measurements,
      final TimeValuePair[] timeValuePairs,
      final IMeasurementSchema[] measurementSchemas) {
    if (isDataNodeFenced()) {
      return;
    }
    dualKeyCache.update(
        new TableId(null, deviceID.getTableName()),
        deviceID,
        null,
        entry -> entry.tryUpdateLastCache(measurements, measurementSchemas, timeValuePairs, false),
        false);
  }

  /**
   * Put back the last values calculated by a LAST / LAST_BY query into the last cache.
   *
   * <p>Only the last cache is touched here: the device schema shall never be set by a LAST query.
   *
   * <p>Only an existing entry is updated: if the entry declared before the query has been cleaned
   * by a deletion, the value is skipped. An all-null result caches {@link
   * TableDeviceLastCache#PLACEHOLDER_EMPTY_COLUMN} on the placeholder, or removes the cached value
   * if a concrete value has been cached. A concrete value arriving while the entry already holds an
   * all-null result is dropped instead of overwriting it, so the put-back order of concurrent LAST
   * queries does not matter.
   */
  public void putBackLastCache(
      final String database,
      final IDeviceID deviceId,
      final String[] measurements,
      final @Nullable IMeasurementSchema[] measurementSchemas,
      final TimeValuePair[] timeValuePairs,
      final boolean isTableModel) {
    if (isDataNodeFenced()) {
      return;
    }
    dualKeyCache.update(
        new TableId(isTableModel ? database : null, deviceId.getTableName()),
        deviceId,
        null,
        entry -> entry.updateOrDeleteLastCache(measurements, measurementSchemas, timeValuePairs),
        false);
  }

  void updateLastCache(
      final IDeviceID deviceID,
      final String[] measurements,
      final LastCacheUpdateSource updateSource,
      final IMeasurementSchema[] measurementSchemas) {
    if (isDataNodeFenced()) {
      return;
    }
    dualKeyCache.update(
        new TableId(null, deviceID.getTableName()),
        deviceID,
        null,
        entry -> entry.tryUpdateLastCache(measurements, measurementSchemas, updateSource),
        false);
  }

  public boolean getLastCache(
      final Map<TableId, Map<IDeviceID, Map<String, Pair<TSDataType, TimeValuePair>>>> inputMap) {
    return dualKeyCache.batchApply(inputMap, TableDeviceCacheEntry::updateInputMap);
  }

  /** A fenced DataNode must not write schema or last-cache data until the lease recovers. */
  protected boolean isDataNodeFenced() {
    return MetadataLeaseManager.getInstance().isFenced();
  }

  // WARNING: This is not guaranteed to affect table model's cache
  void invalidateLastCache(final PartialPath devicePath, final String measurement) {
    final ToIntFunction<TableDeviceCacheEntry> updateFunction =
        PathPatternUtil.hasWildcard(measurement)
            ? entry -> -entry.invalidateLastCache()
            : entry -> -entry.invalidateLastCache(measurement);

    if (!devicePath.hasWildcard()) {
      final IDeviceID deviceID = devicePath.getIDeviceID();
      dualKeyCache.update(
          new TableId(null, deviceID.getTableName()), deviceID, null, updateFunction, false);
    } else {
      // This may take quite a long time to perform, yet we assume that the "invalidateLastCache" is
      // only called by deletions, which has a low frequency; and it has avoided that
      // the un-related paths being cleared, like "root.*.b.c.**" affects
      // "root.*.d.c.**", thereby lower the query performance.
      dualKeyCache.update(
          tableId -> {
            try {
              return devicePath.matchPrefixPath(new PartialPath(tableId.getTableName()));
            } catch (final IllegalPathException e) {
              logger.warn(
                  DataNodeQueryMessages
                      .ILLEGAL_TABLEID_ARG_FOUND_IN_CACHE_WHEN_INVALIDATING_BY_PATH_ARG_INVALIDATE_IT_ANYWAY,
                  tableId.getTableName(),
                  devicePath);
              return true;
            }
          },
          cachedDeviceID -> {
            try {
              return devicePath.matchFullPath(cachedDeviceID);
            } catch (final IllegalPathException e) {
              logger.warn(
                  DataNodeQueryMessages
                      .ILLEGAL_DEVICEID_ARG_FOUND_IN_CACHE_WHEN_INVALIDATING_BY_PATH_ARG_INVALIDATE_IT_ANYWAY,
                  cachedDeviceID,
                  devicePath);
              return true;
            }
          },
          updateFunction);
    }
  }

  // WARNING: This is not guaranteed to affect table model's cache
  void invalidateCache(
      final @Nonnull PartialPath devicePath, final boolean isMultiLevelWildcardMeasurement) {
    if (!devicePath.hasWildcard()) {
      final IDeviceID deviceID = devicePath.getIDeviceID();
      dualKeyCache.invalidate(new TableId(null, deviceID.getTableName()), deviceID);
    } else {
      // This may take quite a long time to perform, yet we assume that the "invalidateLastCache" is
      // only called by deletions, which has a low frequency; and it has avoided that
      // the un-related paths being cleared, like "root.*.b.c.**" affects
      // "root.*.d.c.**", thereby lower the query performance.
      dualKeyCache.invalidate(
          tableId -> {
            try {
              return devicePath.matchPrefixPath(new PartialPath(tableId.getTableName()));
            } catch (final IllegalPathException e) {
              logger.warn(
                  DataNodeQueryMessages
                      .ILLEGAL_TABLEID_ARG_FOUND_IN_CACHE_WHEN_INVALIDATING_BY_PATH_ARG_INVALIDATE_IT_ANYWAY,
                  tableId.getTableName(),
                  devicePath);
              return true;
            }
          },
          cachedDeviceID -> {
            try {
              return isMultiLevelWildcardMeasurement
                  ? devicePath.matchPrefixPath(cachedDeviceID)
                  : devicePath.matchFullPath(cachedDeviceID);
            } catch (final IllegalPathException e) {
              logger.warn(
                  DataNodeQueryMessages
                      .ILLEGAL_DEVICEID_ARG_FOUND_IN_CACHE_WHEN_INVALIDATING_BY_PATH_ARG_INVALIDATE_IT_ANYWAY,
                  cachedDeviceID,
                  devicePath);
              return true;
            }
          });
    }
  }

  /////////////////////////////// Management  ///////////////////////////////

  long getHitCount() {
    return dualKeyCache.stats().hitCount();
  }

  long getRequestCount() {
    return dualKeyCache.stats().requestCount();
  }

  public long getMemoryUsage() {
    return dualKeyCache.stats().memoryUsage();
  }

  long capacity() {
    return dualKeyCache.stats().capacity();
  }

  long entriesCount() {
    return dualKeyCache.stats().entriesCount();
  }

  void invalidateLastCache(final @Nonnull String database) {
    readWriteLock.writeLock().lock();

    try {
      if (PathUtils.isTableModelDatabase(database)) {
        dualKeyCache.update(
            tableId -> tableId.belongTo(database),
            deviceID -> true,
            entry -> -entry.invalidateLastCache());
      } else {
        dualKeyCache.update(
            tableId ->
                Objects.isNull(tableId.getDatabase())
                    && tableId.getTableName().startsWith(database),
            deviceID -> true,
            entry -> -entry.invalidateLastCache());
        dualKeyCache.update(
            tableId ->
                Objects.isNull(tableId.getDatabase())
                    && database.startsWith(tableId.getTableName()),
            deviceID -> deviceID.matchDatabaseName(database),
            entry -> -entry.invalidateLastCache());
      }
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  public void invalidate(final @Nonnull String database) {
    readWriteLock.writeLock().lock();
    try {
      if (PathUtils.isTableModelDatabase(database)) {
        dualKeyCache.invalidate(tableId -> tableId.belongTo(database), deviceID -> true);
      } else {
        dualKeyCache.invalidate(
            tableId ->
                Objects.isNull(tableId.getDatabase())
                    && tableId.getTableName().startsWith(database),
            deviceID -> true);
        dualKeyCache.invalidate(
            tableId ->
                Objects.isNull(tableId.getDatabase())
                    && database.startsWith(tableId.getTableName()),
            deviceID -> deviceID.matchDatabaseName(database));
      }
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  // Only used by table model
  public void invalidateAndPreDelete(final String database, final String tableName) {
    readWriteLock.writeLock().lock();
    try {
      // Table cache's invalidate must be guarded by this lock
      DataNodeTableCache.getInstance()
          .preUpdateTable(database, new PreDeleteTsTable(tableName), null);
      dualKeyCache.invalidate(new TableId(database, tableName));
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  // The fuzzy filters are not considered because:
  // 1. We can actually invalidate more cache entries than we need.
  // 2. Constructing the filterOperators may require some time and complication
  // 3. The fuzzy filters may contain attributes, which may not exist or be stale
  public void invalidate(
      final String database, final String tableName, final List<PartialPath> patterns) {
    readWriteLock.writeLock().lock();
    try {
      final TableId firstKey = new TableId(database, tableName);
      if (patterns.isEmpty() || patterns.get(0).getNodeLength() == FIRST_TAG_NODE_INDEX) {
        dualKeyCache.invalidate(firstKey);
        return;
      }

      final List<Predicate<IDeviceID>> matchers = new ArrayList<>();
      for (final PartialPath pattern : patterns) {
        if (!pattern.hasWildcard()) {
          final IDeviceID deviceId =
              IDeviceID.Factory.DEFAULT_FACTORY.create(
                  Arrays.copyOfRange(pattern.getNodes(), 2, pattern.getNodeLength()));
          dualKeyCache.invalidate(firstKey, deviceId);
          continue;
        }

        final ExtendedPartialPath path = (ExtendedPartialPath) pattern;
        final int[] constrainedNodes =
            IntStream.range(FIRST_TAG_NODE_INDEX, path.getNodeLength())
                .filter(i -> !path.isUnconstrainedWildcard(i))
                .toArray();
        if (constrainedNodes.length == 0) {
          dualKeyCache.invalidate(firstKey);
          return;
        }
        matchers.add(deviceId -> matchesDeviceTags(path, constrainedNodes, deviceId));
      }

      if (!matchers.isEmpty()) {
        dualKeyCache.invalidate(
            firstKey,
            deviceId -> {
              for (final Predicate<IDeviceID> matcher : matchers) {
                if (matcher.test(deviceId)) {
                  return true;
                }
              }
              return false;
            });
      }
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  private static boolean matchesDeviceTags(
      final ExtendedPartialPath path, final int[] constrainedNodes, final IDeviceID deviceId) {
    // Device IDs start with the table and omit trailing null TAGs, which segment() returns as null.
    for (final int i : constrainedNodes) {
      final String tag = (String) deviceId.segment(i - 2);
      final String patternNode = path.getNodes()[i];
      final boolean matches =
          ONE_LEVEL_PATH_WILDCARD.equals(patternNode)
              ? path.match(i, tag)
              : Objects.equals(patternNode, tag);
      if (!matches) {
        return false;
      }
    }
    return true;
  }

  @TableModel
  public void invalidate(
      final String database,
      final String tableName,
      final String columnName,
      final TsTableColumnKind columnKind) {
    readWriteLock.writeLock().lock();
    try {
      // Table cache's invalidate must be guarded by this lock
      DataNodeTableCache.getInstance().invalid(database, tableName, columnName);
      final ToIntFunction<TableDeviceCacheEntry> updateFunction;
      if (columnKind == TsTableColumnKind.ATTRIBUTE) {
        final TsTable table = DataNodeTableCache.getInstance().getTable(database, tableName, false);
        updateFunction =
            Objects.nonNull(table) && !hasAttributeColumns(table)
                ? entry -> -entry.setNoAttributeSchemaIfAttributeSchemaExists()
                : entry -> -entry.invalidateAttributeColumn(columnName);
      } else if (columnKind == TsTableColumnKind.VARIANT) {
        // Removing a variant column shifts the indices of the following variant columns, so the
        // whole type snapshot of every device must be dropped
        updateFunction =
            entry -> {
              int delta = entry.invalidateVariantColumnCache();
              delta += entry.invalidateLastCache(columnName);
              return -delta;
            };
      } else {
        updateFunction = entry -> -entry.invalidateLastCache(columnName);
      }
      dualKeyCache.update(new TableId(database, tableName), deviceID -> true, updateFunction);
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  public void invalidateLastCache() {
    readWriteLock.writeLock().lock();
    try {
      dualKeyCache.update(tableId -> true, deviceID -> true, entry -> -entry.invalidateLastCache());
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  public void invalidateAttributeCache() {
    readWriteLock.writeLock().lock();
    try {
      dualKeyCache.update(tableId -> true, deviceID -> true, entry -> -entry.invalidateAttribute());
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  public void invalidateTreeSchema() {
    readWriteLock.writeLock().lock();
    try {
      dualKeyCache.update(
          tableId -> true, deviceID -> true, entry -> -entry.invalidateTreeSchema());
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  public void invalidateAll() {
    readWriteLock.writeLock().lock();
    try {
      dualKeyCache.invalidateAll();
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }
}
