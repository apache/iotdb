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

package org.apache.iotdb.db.queryengine.execution.fragment;

import org.apache.iotdb.calc.execution.filter.TopKRuntimeFilter;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.confignode.rpc.thrift.TTableInfo;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.protocol.client.ConfigNodeClient;
import org.apache.iotdb.db.protocol.client.ConfigNodeClientManager;
import org.apache.iotdb.db.protocol.client.ConfigNodeInfo;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.DeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableId;

import org.apache.thrift.TException;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.utils.Pair;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;

public class DataNodeQueryContext {
  // Used for TreeModel, left of Pair is DataNodeSeriesScanNum, right of Pair is the last value
  // waiting to be updated
  @GuardedBy("lock")
  private final Map<MeasurementPath, Pair<AtomicInteger, TimeValuePair>>
      uncachedPathToSeriesScanInfo;

  // Used for TableModel
  // 1. Outer Map: record the info for each Table to make sure DeviceEntry is unique in the value
  // Scope.
  // 2. Inner Map: record DeviceEntry to last cache for each measurement, left of Pair is the count
  // of device regions still to be scanned, right is the measurement values merged from the scanned
  // regions, waiting to be updated for last cache.
  // Notice: only the device spanning more than one region will be recorded, and the entry is only
  // created by the first fragment instance of this attempt whose cache lookup misses. Its sibling
  // instances skip the cache lookup and scan too, so all the regions are counted and exactly one
  // complete merge is put back (see accessDeviceLastCache and
  // mergeScannedValuesAndDecreaseScanCount).
  @GuardedBy("lock")
  private final Map<
          QualifiedObjectName, Map<DeviceEntry, Pair<Integer, Map<String, TimeValuePair>>>>
      deviceCountAndMeasurementValues;

  // Used for TableModel: devices that some fragment instance of this attempt already served from
  // the last cache. Such a device is never put into deviceCountAndMeasurementValues. If a sibling
  // instance of the same attempt misses on it (e.g. the entry got evicted after the hit), it only
  // scans its region to answer the query and never touches the cache, otherwise a placeholder or
  // a partial value could be declared or written back.
  @GuardedBy("lock")
  private final Map<QualifiedObjectName, Set<DeviceEntry>> cacheHitDevices;

  // Used for TreeModel: series that some fragment instance of this attempt already served from
  // the last cache, with the same meaning as cacheHitDevices. A sibling instance that misses on
  // such a series only scans to answer the query and declines the placeholder declaration.
  @GuardedBy("lock")
  private final Set<MeasurementPath> cacheHitPaths;

  private static final TableDeviceSchemaCache TABLE_DEVICE_SCHEMA_CACHE =
      TableDeviceSchemaCache.getInstance();

  // Devices whose last cache is declared by this query attempt, shared by its fragment instances.
  // database is null for the tree model.
  private final Map<TableId, Set<IDeviceID>> declaredDevices = new HashMap<>();
  private final Object declaredDevicesLock = new Object();
  private boolean lastCacheInvalidationStarted = false;

  // Used for TableModel information table_disk_usage scan
  @GuardedBy("lock")
  private Map<String, List<TTableInfo>> databaseTableInfoMap;

  // TODO consider more fine-grained locks, now the AtomicInteger in uncachedPathToSeriesScanInfo is
  // unnecessary
  private final ReentrantLock lock = new ReentrantLock();

  /**
   * TopK runtime filters shared across fragment instances on this DataNode for the same query.
   *
   * <p>Key: root TopK plan node id. Value: filter instance produced by the TopK operator and
   * consumed by Scan operators referencing the same id via {@code topKRuntimeFilterSourceId}.
   */
  private final Map<String, TopKRuntimeFilter> runtimeFilters = new ConcurrentHashMap<>();

  /**
   * Registers a TopK runtime filter for the given root TopK id. If multiple fragment instances bind
   * the same id, they share one filter instance.
   */
  public TopKRuntimeFilter registerTopKRuntimeFilter(String filterId, TopKRuntimeFilter filter) {
    return runtimeFilters.computeIfAbsent(filterId, id -> filter);
  }

  public TopKRuntimeFilter getTopKRuntimeFilter(String filterId) {
    return runtimeFilters.get(filterId);
  }

  public DataNodeQueryContext() {
    this.uncachedPathToSeriesScanInfo = new ConcurrentHashMap<>();
    this.deviceCountAndMeasurementValues = new HashMap<>();
    this.cacheHitDevices = new HashMap<>();
    this.cacheHitPaths = new HashSet<>();
  }

  /** Register a device whose last cache is declared by this query attempt. */
  public void registerDeviceAndDeclareLastCache(
      final @Nullable String database, final IDeviceID deviceID, final Runnable declaration) {
    final TableId tableId = new TableId(database, deviceID.getTableName());
    synchronized (declaredDevicesLock) {
      if (lastCacheInvalidationStarted) {
        return;
      }
      declaredDevices.computeIfAbsent(tableId, ignored -> new HashSet<>()).add(deviceID);
      declaration.run();
    }
  }

  public void invalidateDeclaredLastCaches() {
    synchronized (declaredDevicesLock) {
      lastCacheInvalidationStarted = true;
      if (!declaredDevices.isEmpty()) {
        TABLE_DEVICE_SCHEMA_CACHE.invalidateDeviceEntries(declaredDevices);
        declaredDevices.clear();
      }
    }
  }

  public boolean isLastCacheInvalidationStarted() {
    synchronized (declaredDevicesLock) {
      return lastCacheInvalidationStarted;
    }
  }

  public boolean unCached(MeasurementPath path) {
    return uncachedPathToSeriesScanInfo.containsKey(path);
  }

  public void addUnCachePath(MeasurementPath path, AtomicInteger dataNodeSeriesScanNum) {
    uncachedPathToSeriesScanInfo.put(path, new Pair<>(dataNodeSeriesScanNum, null));
  }

  /** Returns whether some fragment instance of this attempt served the series from the cache. */
  public boolean isCacheHitPath(MeasurementPath path) {
    return cacheHitPaths.contains(path);
  }

  /** Record that this fragment instance served the series from the cache. */
  public void addCacheHitPath(MeasurementPath path) {
    cacheHitPaths.add(path);
  }

  /**
   * Decide once per device per attempt how this fragment instance accesses the last cache of a
   * multi-region device, and keep the sibling instances of the attempt consistent with the
   * decision.
   *
   * <p>The first instance whose cache lookup misses registers the device for scanning, declares the
   * placeholders and counts the region scans, so the complete merge is put back exactly once after
   * all the regions are scanned. A later instance whose lookup misses on a device that a sibling
   * already served from the cache only scans its region to answer the query: it never declares or
   * writes back, so an evicted entry cannot be refilled with a stale value. A later instance of a
   * scanning device skips the lookup and scans too.
   *
   * @param cacheLookup reads the last cache and returns the value usable for this query, or an
   *     empty result if the device must be scanned
   * @param registerAndDeclare registers the device for the scan put-back and declares its
   *     placeholders; invoked only by the first instance that misses
   * @return the cached value usable for this query, or an empty result if the device must be
   *     scanned
   */
  public <T> Optional<T> accessDeviceLastCache(
      QualifiedObjectName tableName,
      DeviceEntry deviceEntry,
      Integer regionCount,
      Supplier<Optional<T>> cacheLookup,
      Runnable registerAndDeclare) {
    lock(true);
    try {
      Set<DeviceEntry> hitDevices = cacheHitDevices.get(tableName);
      if (hitDevices != null && hitDevices.contains(deviceEntry)) {
        // A sibling served this device from the cache. This instance may replicate the hit, but
        // once the entry is gone it only scans to answer the query.
        return cacheLookup.get();
      }
      Map<DeviceEntry, Pair<Integer, Map<String, TimeValuePair>>> scanningDevices =
          deviceCountAndMeasurementValues.get(tableName);
      if (scanningDevices != null && scanningDevices.containsKey(deviceEntry)) {
        // A sibling already missed and registered the device for scanning.
        return Optional.empty();
      }
      Optional<T> cachedValue = cacheLookup.get();
      if (cachedValue.isPresent()) {
        cacheHitDevices.computeIfAbsent(tableName, t -> new HashSet<>()).add(deviceEntry);
      } else {
        addUnCachedDeviceIfAbsent(tableName, deviceEntry, regionCount);
        registerAndDeclare.run();
      }
      return cachedValue;
    } finally {
      unLock(true);
    }
  }

  public Map<String, List<TTableInfo>> getDatabaseTableInfoMap()
      throws ClientManagerException, TException {
    if (databaseTableInfoMap != null) {
      return databaseTableInfoMap;
    }
    lock.lock();
    if (databaseTableInfoMap != null) {
      lock.unlock();
      return databaseTableInfoMap;
    }
    try (final ConfigNodeClient client =
        ConfigNodeClientManager.getInstance().borrowClient(ConfigNodeInfo.CONFIG_REGION_ID)) {
      this.databaseTableInfoMap = client.showTables4InformationSchema().getDatabaseTableInfoMap();
    } finally {
      lock.unlock();
    }
    return databaseTableInfoMap;
  }

  /**
   * Merge the last values scanned from one region of the device and decrease the count of the
   * regions still to be scanned. The last cache is updated only after all the regions of the device
   * have been scanned, so the partial scan result of a device spanning multiple regions is never
   * put back into the cache.
   *
   * <p>A device that some fragment instance of this attempt already served from the last cache is
   * never registered here: a sibling instance that misses on it scans only to answer the query, so
   * there is nothing to merge.
   */
  public void mergeScannedValuesAndDecreaseScanCount(
      QualifiedObjectName tableName,
      DeviceEntry deviceEntry,
      List<String> measurements,
      List<TimeValuePair> scannedValues) {
    lock(true);
    try {
      Map<DeviceEntry, Pair<Integer, Map<String, TimeValuePair>>> deviceMap =
          deviceCountAndMeasurementValues.get(tableName);
      Pair<Integer, Map<String, TimeValuePair>> info =
          deviceMap == null ? null : deviceMap.get(deviceEntry);
      if (info == null) {
        return;
      }

      Map<String, TimeValuePair> values = info.getRight();
      for (int i = 0; i < measurements.size(); i++) {
        String measurement = measurements.get(i);
        TimeValuePair timeValuePair = scannedValues.get(i);
        TimeValuePair oldValue = values.get(measurement);
        if (oldValue == null || timeValuePair.getTimestamp() > oldValue.getTimestamp()) {
          values.put(measurement, timeValuePair);
        }
      }

      info.left--;
      if (info.left == 0) {
        updateLastCache(tableName, deviceEntry);
      }
    } finally {
      unLock(true);
    }
  }

  void addUnCachedDeviceIfAbsent(
      QualifiedObjectName tableName, DeviceEntry deviceEntry, Integer count) {
    checkArgument(
        count != null, DataNodeQueryMessages.EXCEPTION_COUNT_SHOULDN_QUOTE_T_BE_NULL_HERE_1EBA9339);

    Map<DeviceEntry, Pair<Integer, Map<String, TimeValuePair>>> deviceInfo =
        deviceCountAndMeasurementValues.computeIfAbsent(tableName, t -> new HashMap<>());

    deviceInfo.putIfAbsent(deviceEntry, new Pair<>(count, new HashMap<>()));
  }

  Pair<Integer, Map<String, TimeValuePair>> getDeviceInfo(
      QualifiedObjectName tableName, DeviceEntry deviceEntry) {
    Map<DeviceEntry, Pair<Integer, Map<String, TimeValuePair>>> tableInfo =
        deviceCountAndMeasurementValues.get(tableName);
    return tableInfo == null ? null : tableInfo.get(deviceEntry);
  }

  /**
   * Update the last cache when the count of regions still to be scanned reaches zero, i.e. all the
   * regions of the device on this DataNode have been scanned and merged.
   */
  private void updateLastCache(QualifiedObjectName tableName, DeviceEntry deviceEntry) {
    if (isLastCacheInvalidationStarted()) {
      return;
    }
    Map<String, TimeValuePair> values =
        deviceCountAndMeasurementValues.get(tableName).get(deviceEntry).getRight();
    if (values != null) {
      TABLE_DEVICE_SCHEMA_CACHE.putBackLastCache(
          tableName.getDatabaseName(),
          deviceEntry.getDeviceID(),
          values.keySet().toArray(new String[0]),
          null,
          values.values().toArray(new TimeValuePair[0]),
          true);
    }
  }

  public Pair<AtomicInteger, TimeValuePair> getSeriesScanInfo(MeasurementPath path) {
    return uncachedPathToSeriesScanInfo.get(path);
  }

  public Map<MeasurementPath, Pair<AtomicInteger, TimeValuePair>>
      getUncachedPathToSeriesScanInfo() {
    return uncachedPathToSeriesScanInfo;
  }

  public void lock(boolean isDeviceInMultiRegion) {
    // When a device exists in only one region, there will be no intermediate state.
    if (isDeviceInMultiRegion) {
      lock.lock();
    }
  }

  public void unLock(boolean isDeviceInMultiRegion) {
    if (isDeviceInMultiRegion) {
      lock.unlock();
    }
  }
}
