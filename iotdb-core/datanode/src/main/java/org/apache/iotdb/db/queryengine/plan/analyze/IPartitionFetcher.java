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

package org.apache.iotdb.db.queryengine.plan.analyze;

import org.apache.iotdb.common.rpc.thrift.TTimePartitionSlot;
import org.apache.iotdb.commons.partition.DataPartition;
import org.apache.iotdb.commons.partition.DataPartitionQueryParam;
import org.apache.iotdb.commons.partition.SchemaNodeManagementPartition;
import org.apache.iotdb.commons.partition.SchemaPartition;
import org.apache.iotdb.commons.path.PathPatternTree;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryDataSet;
import org.apache.iotdb.mpp.rpc.thrift.TRegionRouteReq;

import org.apache.tsfile.annotations.TableModel;
import org.apache.tsfile.file.metadata.IDeviceID;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Map;

public interface IPartitionFetcher {

  /** Get schema partition without automatically create, used in write and query scenarios. */
  SchemaPartition getSchemaPartition(PathPatternTree patternTree);

  SchemaPartition getSchemaPartition(PathPatternTree patternTree, boolean needAuditDB);

  /** Get schema partition without automatically create, used in write and query scenarios. */
  default SchemaPartition getSchemaPartition(
      PathPatternTree patternTree, String username, boolean needAuditDB) {
    return getSchemaPartition(patternTree, needAuditDB);
  }

  /**
   * Get or create schema partition, used in insertion with enable_auto_create_schema is true. if
   * schemaPartition does not exist, then automatically create.
   */
  SchemaPartition getOrCreateSchemaPartition(PathPatternTree patternTree, String userName);

  default SchemaPartition getOrCreateSchemaPartition(
      PathPatternTree patternTree, String userName, MPPQueryContext context) {
    return getOrCreateSchemaPartition(patternTree, userName);
  }

  /**
   * Get data partition, used in query scenarios.
   *
   * @param databaseNameToQueryParamsMap database name -> the list of DataPartitionQueryParams
   */
  DataPartition getDataPartition(
      Map<String, List<DataPartitionQueryParam>> databaseNameToQueryParamsMap);

  DataPartition getDataPartition(
      String database, DeviceEntryDataSet dataSet, List<TTimePartitionSlot> timePartitionSlots);

  /**
   * Get data partition, used in query scenarios which contains time filter like: time < XX or time
   * > XX
   *
   * @return databaseNameToQueryParamsMap database name -> the list of DataPartitionQueryParams
   */
  DataPartition getDataPartitionWithUnclosedTimeRange(
      Map<String, List<DataPartitionQueryParam>> databaseNameToQueryParamsMap);

  DataPartition getDataPartitionWithUnclosedTimeRange(
      String database,
      DeviceEntryDataSet dataSet,
      List<TTimePartitionSlot> timePartitionSlots,
      boolean needLeftAll,
      boolean needRightAll);

  /**
   * Get or create data partition, used in standalone write scenarios. if enableAutoCreateSchema is
   * true and database/series/time slots not exists, then automatically create.
   *
   * @param databaseNameToQueryParamsMap database name -> the list of DataPartitionQueryParams
   */
  DataPartition getOrCreateDataPartition(
      Map<String, List<DataPartitionQueryParam>> databaseNameToQueryParamsMap);

  /**
   * Get or create data partition, used in cluster write scenarios. if enableAutoCreateSchema is
   * true and database/series/time slots not exists, then automatically create.
   *
   * @param dataPartitionQueryParams the list of DataPartitionQueryParams
   * @param userName
   */
  DataPartition getOrCreateDataPartition(
      final List<DataPartitionQueryParam> dataPartitionQueryParams, final String userName);

  /** Get or create a data partition with the query context for validation-lock coordination. */
  default DataPartition getOrCreateDataPartition(
      final List<DataPartitionQueryParam> dataPartitionQueryParams,
      final String userName,
      final MPPQueryContext context) {
    return getOrCreateDataPartition(dataPartitionQueryParams, userName);
  }

  default DataPartition getCachedDataPartition(
      final List<DataPartitionQueryParam> dataPartitionQueryParams, final String userName) {
    return null;
  }

  default long getDataPartitionCacheGeneration() {
    return -1;
  }

  default AnalyzeUtils.DataPartitionQueryFunc getOrCreateDataPartitionQueryFunc() {
    return new AnalyzeUtils.DataPartitionQueryFunc() {
      @Override
      public DataPartition queryDataPartition(
          final List<DataPartitionQueryParam> dataPartitionQueryParams, final String userName) {
        return IPartitionFetcher.this.getOrCreateDataPartition(dataPartitionQueryParams, userName);
      }

      @Override
      public DataPartition getCachedDataPartition(
          final List<DataPartitionQueryParam> dataPartitionQueryParams, final String userName) {
        return IPartitionFetcher.this.getCachedDataPartition(dataPartitionQueryParams, userName);
      }

      @Override
      public long getPartitionCacheGeneration() {
        return IPartitionFetcher.this.getDataPartitionCacheGeneration();
      }
    };
  }

  /** Get schema partition and matched nodes according to path pattern tree. */
  default SchemaNodeManagementPartition getSchemaNodeManagementPartition(
      PathPatternTree patternTree, PathPatternTree scope, boolean needAuditDB) {
    return getSchemaNodeManagementPartitionWithLevel(patternTree, scope, null, needAuditDB);
  }

  /** Get schema partition and matched nodes according to path pattern tree and node level. */
  SchemaNodeManagementPartition getSchemaNodeManagementPartitionWithLevel(
      PathPatternTree patternTree, PathPatternTree scope, Integer level, boolean needAuditDB);

  /** Update region cache in partition cache when receive request from config node */
  boolean updateRegionCache(TRegionRouteReq req);

  /** Invalid all partition cache */
  void invalidAllCache();

  // ======================== Table Model Schema Partition Interface ========================

  /**
   * Get or create schema partition, used in data insertion with enable_auto_create_schema is true.
   * if schemaPartition does not exist, then automatically create.
   *
   * <p>The database shall start with "root.". Concat this to a user-provided db name if necessary.
   *
   * <p>The device id shall be [table, seg1, ....]
   */
  SchemaPartition getOrCreateSchemaPartition(
      final String database, final List<IDeviceID> deviceIDs, final String userName);

  default SchemaPartition getOrCreateSchemaPartition(
      final String database,
      final List<IDeviceID> deviceIDs,
      final String userName,
      final MPPQueryContext context) {
    return getOrCreateSchemaPartition(database, deviceIDs, userName);
  }

  /**
   * For data query with completed id.
   *
   * <p>The database shall start with "root.". Concat this to a user-provided db name if necessary.
   *
   * <p>The device id shall be [table, seg1, ....]
   */
  @TableModel
  SchemaPartition getSchemaPartition(
      final String database, final @Nullable List<IDeviceID> deviceIDs);
}
