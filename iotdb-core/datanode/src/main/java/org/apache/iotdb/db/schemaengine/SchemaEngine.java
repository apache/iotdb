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

package org.apache.iotdb.db.schemaengine;

import org.apache.iotdb.commons.concurrent.IoTDBThreadPoolFactory;
import org.apache.iotdb.commons.concurrent.ThreadName;
import org.apache.iotdb.commons.concurrent.threadpool.ScheduledExecutorUtil;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.consensus.SchemaRegionId;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.schema.SchemaConstant;
import org.apache.iotdb.commons.utils.FileUtils;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.consensus.SchemaRegionConsensusImpl;
import org.apache.iotdb.db.i18n.DataNodeSchemaMessages;
import org.apache.iotdb.db.schemaengine.metric.ISchemaRegionMetric;
import org.apache.iotdb.db.schemaengine.metric.SchemaMetricManager;
import org.apache.iotdb.db.schemaengine.rescon.CachedSchemaEngineStatistics;
import org.apache.iotdb.db.schemaengine.rescon.DataNodeSchemaQuotaManager;
import org.apache.iotdb.db.schemaengine.rescon.ISchemaEngineStatistics;
import org.apache.iotdb.db.schemaengine.rescon.MemSchemaEngineStatistics;
import org.apache.iotdb.db.schemaengine.rescon.SchemaResourceManager;
import org.apache.iotdb.db.schemaengine.schemaregion.ISchemaRegion;
import org.apache.iotdb.db.schemaengine.schemaregion.ISchemaRegionParams;
import org.apache.iotdb.db.schemaengine.schemaregion.SchemaRegionLoader;
import org.apache.iotdb.db.schemaengine.schemaregion.SchemaRegionParams;
import org.apache.iotdb.db.schemaengine.schemaregion.read.req.SchemaRegionReadPlanFactory;
import org.apache.iotdb.db.schemaengine.schemaregion.read.resp.info.ITimeSeriesSchemaInfo;
import org.apache.iotdb.db.schemaengine.schemaregion.read.resp.reader.ISchemaReader;
import org.apache.iotdb.db.schemaengine.template.ClusterTemplateManager;
import org.apache.iotdb.mpp.rpc.thrift.TDataNodeHeartbeatReq;
import org.apache.iotdb.mpp.rpc.thrift.TDataNodeHeartbeatResp;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

// manage all the schemaRegion in this dataNode
public class SchemaEngine {

  private static final Logger logger = LoggerFactory.getLogger(SchemaEngine.class);

  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();

  private static final PartialPath AUDIT_LOG_PATH_PATTERN =
      new PartialPath(new String[] {"root", "__system", "audit", "**"});

  private final SchemaRegionLoader schemaRegionLoader;

  @SuppressWarnings("java:S3077")
  private final Map<SchemaRegionId, ISchemaRegion> schemaRegionMap = new ConcurrentHashMap<>();

  private ScheduledExecutorService timedForceMLogThread;

  private ISchemaEngineStatistics schemaEngineStatistics;

  private SchemaMetricManager schemaMetricManager;

  private final DataNodeSchemaQuotaManager schemaQuotaManager =
      DataNodeSchemaQuotaManager.getInstance();

  private static class SchemaEngineManagerHolder {

    private static final SchemaEngine INSTANCE = new SchemaEngine();

    private SchemaEngineManagerHolder() {}
  }

  private SchemaEngine() {
    schemaRegionLoader = new SchemaRegionLoader();
  }

  public static SchemaEngine getInstance() {
    return SchemaEngineManagerHolder.INSTANCE;
  }

  public void init() {
    logger.info(
        "used schema engine mode: {}.",
        CommonDescriptor.getInstance().getConfig().getSchemaEngineMode());

    schemaRegionLoader.init(CommonDescriptor.getInstance().getConfig().getSchemaEngineMode());

    initSchemaEngineStatistics();
    SchemaResourceManager.initSchemaResource(schemaEngineStatistics);
    // CachedSchemaEngineMetric depend on CacheMemoryManager, so it should be initialized after
    // CacheMemoryManager
    schemaMetricManager = new SchemaMetricManager(schemaEngineStatistics);

    initSchemaRegion();

    if (!(config.getSchemaRegionConsensusProtocolClass().equals(ConsensusFactory.RATIS_CONSENSUS))
        && config.getSyncMlogPeriodInMs() != 0) {
      timedForceMLogThread =
          IoTDBThreadPoolFactory.newSingleThreadScheduledExecutor(
              ThreadName.SCHEMA_FORCE_MLOG.getName());
      ScheduledExecutorUtil.unsafelyScheduleAtFixedRate(
          timedForceMLogThread,
          this::forceMlog,
          config.getSyncMlogPeriodInMs(),
          config.getSyncMlogPeriodInMs(),
          TimeUnit.MILLISECONDS);
    }
  }

  public static Map<String, List<SchemaRegionId>> getLocalSchemaRegionInfo() {
    final File schemaDir = new File(config.getSchemaDir());
    final File[] databaseDirList = schemaDir.listFiles();
    final Map<String, List<SchemaRegionId>> localSchemaPartitionTable = new HashMap<>();
    if (databaseDirList == null) {
      return localSchemaPartitionTable;
    }

    // recover SchemaRegion concurrently
    ExecutorService schemaRegionRecoverPools =
        IoTDBThreadPoolFactory.newFixedThreadPool(
            Runtime.getRuntime().availableProcessors(),
            ThreadName.SCHEMA_REGION_RECOVER_TASK.getName());
    List<Future<ISchemaRegion>> futures = new ArrayList<>();

    for (File file : databaseDirList) {
      if (!file.isDirectory()) {
        continue;
      }

      final PartialPath database;
      try {
        database = new PartialPath(file.getName());
      } catch (IllegalPathException illegalPathException) {
        // not a legal sg dir
        continue;
      }

      final File databaseDir = new File(config.getSchemaDir(), database.getFullPath());

      if (!databaseDir.exists()) {
        continue;
      }

      File[] schemaRegionDirs = databaseDir.listFiles();
      if (schemaRegionDirs == null) {
        continue;
      }
      List<SchemaRegionId> schemaRegionIds = new ArrayList<>();
      for (final File schemaRegionDir : schemaRegionDirs) {
        final SchemaRegionId schemaRegionId;
        try {
          schemaRegionId = new SchemaRegionId(Integer.parseInt(schemaRegionDir.getName()));
        } catch (NumberFormatException e) {
          // the dir/file is not schemaRegionDir, ignore this.
          continue;
        }
        schemaRegionIds.add(schemaRegionId);
      }
      localSchemaPartitionTable.put(database.getFullPath(), schemaRegionIds);
    }
    return localSchemaPartitionTable;
  }

  /**
   * Scan the database and schema region directories to recover schema regions and return the
   * collected local schema partition info for localSchemaPartitionTable recovery.
   */
  @SuppressWarnings("java:S2142")
  private void initSchemaRegion() {
    // recover SchemaRegion concurrently
    final Map<String, List<SchemaRegionId>> localSchemaRegionInfo = getLocalSchemaRegionInfo();
    validateNoDuplicatedSchemaRegionId(localSchemaRegionInfo);
    final ExecutorService schemaRegionRecoverPools =
        IoTDBThreadPoolFactory.newFixedThreadPool(
            Runtime.getRuntime().availableProcessors(),
            ThreadName.SCHEMA_REGION_RECOVER_TASK.getName());
    final List<Future<ISchemaRegion>> futures = new ArrayList<>();
    localSchemaRegionInfo.forEach(
        (k, v) -> {
          for (SchemaRegionId schemaRegionId : v) {
            PartialPath database;
            try {
              database = new PartialPath(k);
            } catch (IllegalPathException e) {
              logger.warn("Illegal database path: {}", k);
              continue;
            }
            futures.add(
                schemaRegionRecoverPools.submit(recoverSchemaRegionTask(database, schemaRegionId)));
          }
        });
    for (final Future<ISchemaRegion> future : futures) {
      try {
        ISchemaRegion schemaRegion = future.get();
        schemaRegionMap.put(schemaRegion.getSchemaRegionId(), schemaRegion);
      } catch (ExecutionException | InterruptedException | RuntimeException e) {
        logger.error("Something wrong happened during SchemaRegion recovery", e);
      }
    }
    schemaRegionRecoverPools.shutdown();
  }

  static void validateNoDuplicatedSchemaRegionId(
      final Map<String, List<SchemaRegionId>> localSchemaRegionInfo) {
    final Map<SchemaRegionId, String> databaseBySchemaRegionId = new HashMap<>();
    localSchemaRegionInfo.forEach(
        (database, schemaRegionIds) -> {
          for (final SchemaRegionId schemaRegionId : schemaRegionIds) {
            final String existingDatabase =
                databaseBySchemaRegionId.putIfAbsent(schemaRegionId, database);
            if (existingDatabase != null) {
              throw new IllegalStateException(
                  String.format(
                      DataNodeSchemaMessages
                          .EXCEPTION_CANNOT_RECOVER_DUPLICATED_SCHEMAREGION_ARG_FOUND_IN_DATABASES_ARG_AND_ARG_D9F60E05,
                      schemaRegionId,
                      existingDatabase,
                      database));
            }
          }
        });
  }

  private void initSchemaEngineStatistics() {
    if (CommonDescriptor.getInstance().getConfig().getSchemaEngineMode().equals("Memory")) {
      schemaEngineStatistics = new MemSchemaEngineStatistics();
    } else {
      schemaEngineStatistics = new CachedSchemaEngineStatistics();
    }
  }

  public void forceMlog() {
    for (ISchemaRegion schemaRegion : schemaRegionMap.values()) {
      schemaRegion.forceMlog();
    }
  }

  public synchronized void clear() {
    schemaRegionLoader.clear();

    // clearSchemaResource will shut down release and flush task in PBTree mode, which must be
    // down before clear schema region
    SchemaResourceManager.clearSchemaResource();
    if (timedForceMLogThread != null) {
      timedForceMLogThread.shutdown();
      timedForceMLogThread = null;
    }

    // SchemaEngineStatistics will be clear after clear all schema region
    for (ISchemaRegion schemaRegion : schemaRegionMap.values()) {
      schemaRegion.clear();
    }
    schemaRegionMap.clear();
    logger.info("clear schema region map.");

    // SchemaMetric should be cleared lastly
    if (schemaMetricManager != null) {
      schemaMetricManager.clear();
    }
    ClusterTemplateManager.getInstance().clear();
  }

  public ISchemaRegion getSchemaRegion(SchemaRegionId regionId) {
    return schemaRegionMap.get(regionId);
  }

  public Collection<ISchemaRegion> getAllSchemaRegions() {
    return schemaRegionMap.values();
  }

  public List<SchemaRegionId> getAllSchemaRegionIds() {
    return new ArrayList<>(schemaRegionMap.keySet());
  }

  public void createSchemaRegion(PartialPath database, SchemaRegionId schemaRegionId)
      throws MetadataException {
    createSchemaRegionAndReportNew(database, schemaRegionId);
  }

  public void createSchemaRegion(String database, SchemaRegionId schemaRegionId)
      throws MetadataException {
    createSchemaRegionAndReportNew(new PartialPath(database), schemaRegionId);
  }

  public synchronized boolean createSchemaRegionAndReportNew(
      PartialPath database, SchemaRegionId schemaRegionId) throws MetadataException {
    if (this.schemaRegionMap == null) {
      throw new MetadataException("Peer is shutting down now.");
    }
    final ISchemaRegion schemaRegion = this.schemaRegionMap.get(schemaRegionId);
    if (schemaRegion != null) {
      if (schemaRegion.getDatabaseFullPath().equals(database.getFullPath())) {
        return false;
      } else {
        throw new MetadataException(
            String.format(
                DataNodeSchemaMessages.SCHEMA_REGION_DUPLICATED,
                schemaRegionId,
                schemaRegion.getDatabaseFullPath(),
                database.getFullPath()));
      }
    }
    this.schemaRegionMap.put(
        schemaRegionId, createSchemaRegionWithoutExistenceCheck(database, schemaRegionId));
    return true;
  }

  public synchronized boolean createSchemaRegionAndReportNew(
      String database, SchemaRegionId schemaRegionId) throws MetadataException {
    return createSchemaRegionAndReportNew(new PartialPath(database), schemaRegionId);
  }

  private Callable<ISchemaRegion> recoverSchemaRegionTask(
      PartialPath database, SchemaRegionId schemaRegionId) {
    // this method is called for concurrent recovery of schema regions
    return () -> {
      long timeRecord = System.currentTimeMillis();
      try {
        ISchemaRegion schemaRegion =
            createSchemaRegionWithoutExistenceCheck(database, schemaRegionId);
        timeRecord = System.currentTimeMillis() - timeRecord;
        logger.info(
            "Recover [{}] spend: {} ms",
            database.concatNode(schemaRegionId.toString()),
            timeRecord);
        return schemaRegion;
      } catch (MetadataException e) {
        throw new RuntimeException(
            String.format(
                DataNodeSchemaMessages.SCHEMA_REGION_FAILED_TO_RECOVER,
                schemaRegionId.getId(),
                database.getFullPath()),
            e);
      }
    };
  }

  private ISchemaRegion createSchemaRegionWithoutExistenceCheck(
      PartialPath database, SchemaRegionId schemaRegionId) throws MetadataException {
    ISchemaRegionParams schemaRegionParams =
        new SchemaRegionParams(database, schemaRegionId, schemaEngineStatistics);
    ISchemaRegion schemaRegion = schemaRegionLoader.createSchemaRegion(schemaRegionParams);
    try {
      schemaMetricManager.addSchemaRegionMetric(
          schemaRegionId.getId(), schemaRegion.getSchemaRegionMetric());
    } catch (RuntimeException | Error e) {
      try {
        schemaMetricManager.removeSchemaRegionMetric(schemaRegionId.getId());
      } catch (RuntimeException | Error cleanupException) {
        if (cleanupException != e) {
          e.addSuppressed(cleanupException);
        }
      }
      try {
        schemaRegion.clearAndReleaseResources();
      } catch (RuntimeException | Error cleanupException) {
        if (cleanupException != e) {
          e.addSuppressed(cleanupException);
        }
      }
      throw e;
    }
    return schemaRegion;
  }

  public synchronized boolean deleteSchemaRegion(SchemaRegionId schemaRegionId)
      throws MetadataException {
    ISchemaRegion schemaRegion = schemaRegionMap.get(schemaRegionId);
    if (schemaRegion == null) {
      logger.warn("SchemaRegion(id = {}) has been deleted, skiped", schemaRegionId);
      return false;
    }
    schemaRegion.deleteSchemaRegion();
    schemaMetricManager.removeSchemaRegionMetric(schemaRegionId.getId());
    schemaRegionMap.remove(schemaRegionId);

    // check whether the sg dir is empty
    File databaseDir = new File(config.getSchemaDir(), schemaRegion.getDatabaseFullPath());
    File[] regionDirList =
        databaseDir.listFiles(
            (dir, name) -> {
              try {
                Integer.parseInt(name);
                return true;
              } catch (NumberFormatException e) {
                return false;
              }
            });
    // remove the empty sg dir
    if (regionDirList == null || regionDirList.length == 0) {
      if (databaseDir.exists()) {
        FileUtils.deleteFileOrDirectory(databaseDir);
      }
    }
    return true;
  }

  public int getSchemaRegionNumber() {
    return schemaRegionMap.size();
  }

  public Map<Integer, Long> countDeviceNumBySchemaRegion(final List<Integer> schemaIds) {
    final Map<Integer, Long> deviceNum = new HashMap<>();
    final Collection<Integer> targetSchemaIds =
        schemaIds.size() > 1 ? new HashSet<>(schemaIds) : schemaIds;

    schemaRegionMap.entrySet().stream()
        .filter(
            entry ->
                targetSchemaIds.contains(entry.getKey().getId())
                    && SchemaRegionConsensusImpl.getInstance().isLeader(entry.getKey()))
        .forEach(
            entry ->
                deviceNum.put(
                    entry.getKey().getId(),
                    entry.getValue().getSchemaRegionStatistics().getDevicesNumber()));
    return deviceNum;
  }

  public Map<Integer, Long> countTimeSeriesNumBySchemaRegion(final List<Integer> schemaIds) {
    final Map<Integer, Long> timeSeriesNum = new HashMap<>();
    final Collection<Integer> targetSchemaIds =
        schemaIds.size() > 1 ? new HashSet<>(schemaIds) : schemaIds;
    schemaRegionMap.entrySet().stream()
        .filter(
            entry ->
                targetSchemaIds.contains(entry.getKey().getId())
                    && SchemaRegionConsensusImpl.getInstance().isLeader(entry.getKey()))
        .forEach(
            entry ->
                timeSeriesNum.put(
                    entry.getKey().getId(), getTimeSeriesNumberForQuota(entry.getValue())));
    return timeSeriesNum;
  }

  /**
   * Returns the series count used by schema quota. Audit series are stored below {@code
   * root.__system.audit} in dev/1.3, while other internal series may share the same system database
   * and must remain counted.
   */
  private long getTimeSeriesNumberForQuota(final ISchemaRegion schemaRegion) {
    final long totalSeriesNumber = schemaRegion.getSchemaRegionStatistics().getSeriesNumber(false);
    if (!SchemaConstant.SYSTEM_DATABASE.equals(schemaRegion.getDatabaseFullPath())) {
      return totalSeriesNumber;
    }

    long auditSeriesNumber = 0;
    try {
      try (ISchemaReader<ITimeSeriesSchemaInfo> reader =
          schemaRegion.getTimeSeriesReader(
              SchemaRegionReadPlanFactory.getShowTimeSeriesPlan(
                  AUDIT_LOG_PATH_PATTERN,
                  Collections.emptyMap(),
                  -1,
                  0,
                  false,
                  null,
                  false,
                  SchemaConstant.ALL_MATCH_SCOPE))) {
        while (reader.hasNext()) {
          if (!reader.next().isLogicalView()) {
            auditSeriesNumber++;
          }
        }
        if (!reader.isSuccess()) {
          logger.warn("Failed to count audit time series for schema quota", reader.getFailure());
          return totalSeriesNumber;
        }
      }
    } catch (Exception e) {
      // Keep the heartbeat available if the audit-only scan fails; the next heartbeat retries it.
      logger.warn("Failed to exclude audit time series from schema quota count", e);
      return totalSeriesNumber;
    }
    return Math.max(0, totalSeriesNumber - auditSeriesNumber);
  }

  /**
   * Update total count in schema quota manager and generate local count map response. If limit is
   * not -1 and deviceNumMap/timeSeriesNumMap is null, fill deviceNumMap/timeSeriesNumMap of the
   * SchemaRegion whose current node is the leader
   *
   * @param req heartbeat request
   * @param resp heartbeat response
   */
  public void updateAndFillSchemaCountMap(TDataNodeHeartbeatReq req, TDataNodeHeartbeatResp resp) {
    // update DataNodeSchemaQuotaManager
    schemaQuotaManager.updateRemain(
        req.getTimeSeriesQuotaRemain(),
        req.isSetDeviceQuotaRemain() ? req.getDeviceQuotaRemain() : -1);
    if (schemaQuotaManager.isDeviceLimit()) {
      if (resp.getRegionDeviceUsageMap() == null) {
        resp.setRegionDeviceUsageMap(new HashMap<>());
      }
      Map<Integer, Long> tmp = resp.getRegionDeviceUsageMap();
      SchemaRegionConsensusImpl.getInstance().getAllConsensusGroupIds().stream()
          .filter(
              consensusGroupId ->
                  SchemaRegionConsensusImpl.getInstance().isLeader(consensusGroupId))
          .forEach(
              consensusGroupId ->
                  tmp.put(
                      consensusGroupId.getId(),
                      Optional.ofNullable(schemaRegionMap.get(consensusGroupId))
                          .map(
                              schemaRegion ->
                                  schemaRegion.getSchemaRegionStatistics().getDevicesNumber())
                          .orElse(0L)));
    }
    if (schemaQuotaManager.isMeasurementLimit()) {
      if (resp.getRegionSeriesUsageMap() == null) {
        resp.setRegionSeriesUsageMap(new HashMap<>());
      }
      Map<Integer, Long> tmp = resp.getRegionSeriesUsageMap();
      SchemaRegionConsensusImpl.getInstance().getAllConsensusGroupIds().stream()
          .filter(
              consensusGroupId ->
                  SchemaRegionConsensusImpl.getInstance().isLeader(consensusGroupId))
          .forEach(
              consensusGroupId ->
                  tmp.put(
                      consensusGroupId.getId(),
                      Optional.ofNullable(schemaRegionMap.get(consensusGroupId))
                          .map(this::getTimeSeriesNumberForQuota)
                          .orElse(0L)));
    }
  }

  @TestOnly
  public ISchemaEngineStatistics getSchemaEngineStatistics() {
    return schemaEngineStatistics;
  }

  public ISchemaRegionMetric getSchemaRegionMetric(int schemaRegionId) {
    return schemaMetricManager.getSchemaRegionMetric(schemaRegionId);
  }
}
