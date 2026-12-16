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

package org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher;

import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.schemaengine.schemaregion.attribute.update.DeviceAttributeCacheUpdater;
import org.apache.iotdb.db.schemaengine.schemaregion.attribute.update.UpdateClearContainer;
import org.apache.iotdb.db.schemaengine.schemaregion.attribute.update.UpdateContainer;
import org.apache.iotdb.db.schemaengine.schemaregion.attribute.update.UpdateDetailContainer;
import org.apache.iotdb.mpp.rpc.thrift.TAttributeUpdateReq;
import org.apache.iotdb.mpp.rpc.thrift.TSchemaRegionAttributeInfo;

import javax.annotation.Nonnull;

import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingDeque;

import static org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.TableDeviceSchemaFetcher.convertTagValuesToDeviceID;

public class TableDeviceCacheAttributeGuard {

  // Unbounded queue
  private final LinkedBlockingDeque<Set<?>> applyQueue = new LinkedBlockingDeque<>();

  // Version fields are accessed under the guard monitor. A schema read proves that an
  // invalidation happened, but does not acknowledge unrelated updates in the same region.
  private static final class RegionVersions {
    private long accepted = Long.MIN_VALUE;
    private long invalidatedThrough = Long.MIN_VALUE;
  }

  private final Map<Integer, RegionVersions> regionVersions = new ConcurrentHashMap<>();
  private final TableDeviceSchemaCache cache = TableDeviceSchemaCache.getInstance();

  public boolean isRegionFetched(final Integer schemaRegionId) {
    return regionVersions.containsKey(schemaRegionId);
  }

  public void addFetchedRegion(final Integer schemaRegionId) {
    addFetchedRegion(schemaRegionId, Long.MIN_VALUE);
  }

  public synchronized void addFetchedRegion(
      final Integer schemaRegionId, final long invalidationVersion) {
    final RegionVersions versions =
        regionVersions.computeIfAbsent(schemaRegionId, ignored -> new RegionVersions());
    // Successful dispatch callbacks can arrive out of order.
    versions.invalidatedThrough = Math.max(versions.invalidatedThrough, invalidationVersion);
  }

  @SuppressWarnings("unchecked")
  public synchronized @Nonnull Set<Long> addFetchQueryId(final long queryId) {
    // Register the ID before tryUpdateCache can remove an empty fetch group.
    final Set<?> lastSet = applyQueue.peekLast();
    final Set<Long> longSet;
    if (Objects.isNull(lastSet) || lastSet instanceof HashSet) {
      longSet = Collections.newSetFromMap(new ConcurrentHashMap<>());
      applyQueue.add(longSet);
    } else {
      // Fetch IDs use a concurrent set. Queued cache updates use a HashSet.
      longSet = (Set<Long>) lastSet;
    }
    longSet.add(queryId);
    return longSet;
  }

  public synchronized void handleAttributeUpdate(final TAttributeUpdateReq updateReq) {
    // A batch queued behind any read can outlive a deletion and a new cache fill for the
    // same TAGs. Its values are unsafe to replay, even if its region version is new to us.
    final boolean deferred = !applyQueue.isEmpty();
    final Set<Runnable> updates = new HashSet<>();
    updateReq
        .getAttributeUpdateMap()
        .entrySet()
        .removeIf(
            entry -> {
              final RegionVersions versions = regionVersions.get(entry.getKey());
              final TSchemaRegionAttributeInfo info = entry.getValue();
              if (versions == null) {
                // The owner subscribes us before the dispatch callback records the region.
                // Revoke overlapping fills without marking a possibly failed dispatch successful.
                if (deferred) {
                  updates.add(() -> applyBatch(info.getDatabase(), info.getBody(), true));
                }
                return true;
              }
              if (info.getVersion() < versions.accepted) {
                return true;
              }
              final boolean sameVersion = info.getVersion() == versions.accepted;
              versions.accepted = info.getVersion();
              // An RPC can first arrive after a recreated device has already been fetched.
              final boolean invalidateOnly =
                  deferred || sameVersion || info.getVersion() <= versions.invalidatedThrough;
              final String database = info.getDatabase();
              final byte[] body = info.getBody();
              updates.add(() -> applyBatch(database, body, invalidateOnly));
              return sameVersion;
            });
    applyQueue.add(updates);
    tryUpdateCache();
  }

  private void applyBatch(final String database, final byte[] body, final boolean invalidateOnly) {
    final UpdateContainer container = DeviceAttributeCacheUpdater.getContainer(body);
    if (invalidateOnly && container instanceof UpdateDetailContainer detail) {
      // Several size-limited batches can share one write version. Invalidate the affected
      // devices after older fetches finish. This also makes a delayed retry safe when a newer
      // value has already been fetched.
      detail
          .getUpdateMap()
          .forEach(
              (table, devices) ->
                  devices
                      .keySet()
                      .forEach(
                          tags ->
                              cache.invalidateAttributes(
                                  database,
                                  convertTagValuesToDeviceID(table, tags.toArray(new String[0])))));
    } else {
      handleContainer(database, container);
    }
  }

  @SuppressWarnings("unchecked")
  public synchronized void tryUpdateCache() {
    while (!applyQueue.isEmpty()) {
      final Set<?> firstElement = applyQueue.peek();
      if (firstElement instanceof HashSet) {
        ((Set<Runnable>) firstElement).forEach(Runnable::run);
        applyQueue.removeFirst();
      } else if (firstElement.isEmpty()) {
        applyQueue.removeFirst();
      } else {
        break;
      }
    }
  }

  // This must be synchronized with "handleUpdate" to avoid unordered execution
  // with region migration's "handleContainer" and stale "handleUpdate" logic
  public synchronized void setVersion(final int schemaRegionId, final long newVersion) {
    final RegionVersions versions = regionVersions.get(schemaRegionId);
    if (versions != null) {
      versions.accepted = Math.max(versions.accepted, newVersion);
    }
  }

  public void handleContainer(final String database, final UpdateContainer container) {
    if (container instanceof UpdateDetailContainer) {
      ((UpdateDetailContainer) container)
          .getUpdateMap()
          .forEach(
              (table, deviceNodesMap) ->
                  deviceNodesMap.forEach(
                      (nodes, attributes) ->
                          cache.updateAttributes(
                              database,
                              convertTagValuesToDeviceID(table, nodes.toArray(new String[0])),
                              attributes)));
    } else {
      ((UpdateClearContainer) container)
          .getTableNames()
          .forEach(table -> cache.invalidateAttributes(database, table));
    }
  }
}
