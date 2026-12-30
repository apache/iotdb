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

package org.apache.iotdb.db.consensus.statemachine.schemaregion;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.consensus.SchemaRegionId;
import org.apache.iotdb.commons.exception.MetadataException;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.schema.template.Template;
import org.apache.iotdb.commons.schema.view.viewExpression.ViewExpression;
import org.apache.iotdb.commons.utils.MetadataUtils;
import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.db.exception.metadata.MeasurementAlreadyExistException;
import org.apache.iotdb.db.exception.metadata.template.TemplateIsInUseException;
import org.apache.iotdb.db.i18n.DataNodeMiscMessages;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.i18n.DataNodeSchemaMessages;
import org.apache.iotdb.db.pipe.agent.PipeDataNodeAgent;
import org.apache.iotdb.db.pipe.source.schemaregion.SchemaRegionListeningQueue;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanVisitor;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.WritePlanNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.ActivateTemplateNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.AlterEncodingCompressorNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.AlterTimeSeriesNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.BatchActivateTemplateNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.ConstructSchemaBlackListNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.CreateAlignedTimeSeriesNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.CreateMultiTimeSeriesNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.CreateTimeSeriesNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.DeactivateTemplateNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.DeleteTimeSeriesNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.InternalBatchActivateTemplateNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.InternalCreateMultiTimeSeriesNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.InternalCreateTimeSeriesNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.MeasurementGroup;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.PreDeactivateTemplateNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.RollbackPreDeactivateTemplateNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.RollbackSchemaBlackListNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.view.AlterLogicalViewNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.view.ConstructLogicalViewBlackListNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.view.CreateLogicalViewNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.view.DeleteLogicalViewNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.write.view.RollbackLogicalViewBlackListNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.pipe.PipeEnrichedNonWritePlanNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.pipe.PipeEnrichedWritePlanNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.pipe.PipeOperateSchemaQueueNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.ConstructTableDevicesBlackListNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.CreateOrUpdateTableDeviceNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.CreateOrUpdateTableDeviceVariantNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.DeleteTableDeviceNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.DeleteTableDevicesInBlackListNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.RollbackTableDevicesBlackListNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableAttributeColumnDropNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableDeviceAttributeCommitUpdateNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableDeviceAttributeUpdateNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableNodeLocationAddNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableVariantColumnDropNode;
import org.apache.iotdb.db.schemaengine.schemaregion.ISchemaRegion;
import org.apache.iotdb.db.schemaengine.schemaregion.variantcolumn.VariantColumnUpdateSerde;
import org.apache.iotdb.db.schemaengine.schemaregion.write.req.ICreateAlignedTimeSeriesPlan;
import org.apache.iotdb.db.schemaengine.schemaregion.write.req.ICreateTimeSeriesPlan;
import org.apache.iotdb.db.schemaengine.schemaregion.write.req.SchemaRegionWritePlanFactory;
import org.apache.iotdb.db.schemaengine.schemaregion.write.req.impl.CreateAlignedTimeSeriesPlanImpl;
import org.apache.iotdb.db.schemaengine.schemaregion.write.req.impl.CreateTimeSeriesPlanImpl;
import org.apache.iotdb.db.schemaengine.table.TreeToTableViewCache;
import org.apache.iotdb.db.schemaengine.table.ViewColumnAutoSyncTrigger;
import org.apache.iotdb.db.schemaengine.template.ClusterTemplateManager;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/** Schema write {@link PlanNode} visitor */
public class SchemaExecutionVisitor implements PlanVisitor<TSStatus, ISchemaRegion> {
  private static Logger logger = LoggerFactory.getLogger(SchemaExecutionVisitor.class);

  @Override
  public TSStatus visitCreateTimeSeries(
      final CreateTimeSeriesNode node, final ISchemaRegion schemaRegion) {
    try {
      schemaRegion.createTimeSeries(node, -1);
    } catch (final MetadataException e) {
      logMetaDataException(
          String.format(
              DataNodeMiscMessages.EXCEPTION_ARG_METADATA_ERROR_69A34C2E,
              IoTDBConstant.GLOBAL_DB_NAME),
          e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
    final MeasurementPath path = node.getPath();
    final Map<PartialPath, List<Pair<String, TSDataType>>> createdMeasurement =
        toSingleMeasurement(path.getDevicePath(), path.getMeasurement(), node.getDataType());
    syncViewColumns(node, createdMeasurement);
    return RpcUtils.getStatus(
        TSStatusCode.SUCCESS_STATUS, DataNodeMiscMessages.EXCEPTION_EXECUTE_SUCCESSFULLY_BF983B59);
  }

  @Override
  public TSStatus visitCreateAlignedTimeSeries(
      final CreateAlignedTimeSeriesNode node, final ISchemaRegion schemaRegion) {
    try {
      if (node.isGeneratedByPipe()) {
        final ICreateAlignedTimeSeriesPlan plan =
            SchemaRegionWritePlanFactory.getCreateAlignedTimeSeriesPlan(
                node.getDevicePath(),
                node.getMeasurements(),
                node.getDataTypes(),
                node.getEncodings(),
                node.getCompressors(),
                node.getAliasList(),
                node.getTagsList(),
                node.getAttributesList());
        ((CreateAlignedTimeSeriesPlanImpl) plan).setWithMerge(true);
        schemaRegion.createAlignedTimeSeries(plan);
      } else {
        schemaRegion.createAlignedTimeSeries(node);
      }
    } catch (final MetadataException e) {
      logMetaDataException(
          String.format(
              DataNodeMiscMessages.EXCEPTION_ARG_METADATA_ERROR_69A34C2E,
              IoTDBConstant.GLOBAL_DB_NAME),
          e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }

    final Map<PartialPath, List<Pair<String, TSDataType>>> createdMeasurements =
        Collections.singletonMap(
            node.getDevicePath(), toMeasurements(node.getMeasurements(), node.getDataTypes()));
    syncViewColumns(node, createdMeasurements);
    return RpcUtils.getStatus(
        TSStatusCode.SUCCESS_STATUS, DataNodeMiscMessages.EXCEPTION_EXECUTE_SUCCESSFULLY_BF983B59);
  }

  @Override
  public TSStatus visitCreateMultiTimeSeries(
      final CreateMultiTimeSeriesNode node, final ISchemaRegion schemaRegion) {
    final Map<PartialPath, MeasurementGroup> measurementGroupMap = node.getMeasurementGroupMap();
    final Map<PartialPath, List<Pair<String, TSDataType>>> createdMeasurements = new HashMap<>();
    final List<TSStatus> failingStatus = new ArrayList<>();
    PartialPath devicePath;
    MeasurementGroup measurementGroup;
    int size;
    for (final Map.Entry<PartialPath, MeasurementGroup> entry : measurementGroupMap.entrySet()) {
      devicePath = entry.getKey();
      measurementGroup = entry.getValue();
      size = measurementGroup.getMeasurements().size();
      // todo implement batch creation of one device in SchemaRegion
      for (int i = 0; i < size; i++) {
        try {
          final ICreateTimeSeriesPlan createTimeSeriesPlan =
              transformToCreateTimeSeriesPlan(devicePath, measurementGroup, i);
          ((CreateTimeSeriesPlanImpl) createTimeSeriesPlan).setWithMerge(node.isGeneratedByPipe());
          schemaRegion.createTimeSeries(createTimeSeriesPlan, -1);
          recordCreatedMeasurement(
              createdMeasurements,
              devicePath,
              measurementGroup.getMeasurements().get(i),
              measurementGroup.getDataTypes().get(i));
        } catch (final MetadataException e) {
          logMetaDataException(
              String.format(
                  DataNodeMiscMessages.EXCEPTION_ARG_METADATA_ERROR_69A34C2E,
                  IoTDBConstant.GLOBAL_DB_NAME),
              e);
          failingStatus.add(RpcUtils.getStatus(e.getErrorCode(), e.getMessage()));
        }
      }
    }

    // The measurements which were created need their columns even when another one of the same
    // statement failed: no later write of them triggers this addition again.
    syncViewColumns(node, createdMeasurements);

    if (!failingStatus.isEmpty()) {
      return RpcUtils.getStatus(failingStatus);
    }
    return RpcUtils.getStatus(
        TSStatusCode.SUCCESS_STATUS, DataNodeMiscMessages.EXCEPTION_EXECUTE_SUCCESSFULLY_BF983B59);
  }

  private ICreateTimeSeriesPlan transformToCreateTimeSeriesPlan(
      final PartialPath devicePath, final MeasurementGroup measurementGroup, final int index) {
    return SchemaRegionWritePlanFactory.getCreateTimeSeriesPlan(
        devicePath.concatAsMeasurementPath(measurementGroup.getMeasurements().get(index)),
        measurementGroup.getDataTypes().get(index),
        measurementGroup.getEncodings().get(index),
        measurementGroup.getCompressors().get(index),
        measurementGroup.getPropsList() == null ? null : measurementGroup.getPropsList().get(index),
        measurementGroup.getTagsList() == null ? null : measurementGroup.getTagsList().get(index),
        measurementGroup.getAttributesList() == null
            ? null
            : measurementGroup.getAttributesList().get(index),
        measurementGroup.getAliasList() == null
            ? null
            : measurementGroup.getAliasList().get(index));
  }

  @Override
  public TSStatus visitInternalCreateTimeSeries(
      final InternalCreateTimeSeriesNode node, final ISchemaRegion schemaRegion) {

    final PartialPath devicePath = node.getDevicePath();
    final MeasurementGroup measurementGroup = node.getMeasurementGroup();

    final Map<PartialPath, List<Pair<String, TSDataType>>> createdMeasurements = new HashMap<>();
    final List<TSStatus> existingTimeSeriesAndAlignmentMismatch = new ArrayList<>();
    final List<TSStatus> failingStatus = new ArrayList<>();

    if (node.isAligned()) {
      executeInternalCreateAlignedTimeSeries(
          devicePath,
          measurementGroup,
          schemaRegion,
          existingTimeSeriesAndAlignmentMismatch,
          failingStatus,
          node.isGeneratedByPipe(),
          createdMeasurements);
    } else {
      executeInternalCreateTimeSeries(
          devicePath,
          measurementGroup,
          schemaRegion,
          existingTimeSeriesAndAlignmentMismatch,
          failingStatus,
          node.isGeneratedByPipe(),
          createdMeasurements);
    }

    syncViewColumns(node, createdMeasurements);

    if (!failingStatus.isEmpty()) {
      return RpcUtils.getStatus(failingStatus);
    }

    if (!existingTimeSeriesAndAlignmentMismatch.isEmpty()) {
      return RpcUtils.getStatus(existingTimeSeriesAndAlignmentMismatch);
    }

    return RpcUtils.getStatus(
        TSStatusCode.SUCCESS_STATUS, DataNodeMiscMessages.EXCEPTION_EXECUTE_SUCCESSFULLY_BF983B59);
  }

  @Override
  public TSStatus visitInternalCreateMultiTimeSeries(
      final InternalCreateMultiTimeSeriesNode node, final ISchemaRegion schemaRegion) {

    final Map<PartialPath, List<Pair<String, TSDataType>>> createdMeasurements = new HashMap<>();
    PartialPath devicePath;
    MeasurementGroup measurementGroup;

    final List<TSStatus> existingTimeSeriesAndAlignmentMismatch = new ArrayList<>();
    final List<TSStatus> failingStatus = new ArrayList<>();

    for (final Map.Entry<PartialPath, Pair<Boolean, MeasurementGroup>> deviceEntry :
        node.getDeviceMap().entrySet()) {
      devicePath = deviceEntry.getKey();
      measurementGroup = deviceEntry.getValue().right;
      if (Boolean.TRUE.equals(deviceEntry.getValue().left)) {
        executeInternalCreateAlignedTimeSeries(
            devicePath,
            measurementGroup,
            schemaRegion,
            existingTimeSeriesAndAlignmentMismatch,
            failingStatus,
            node.isGeneratedByPipe(),
            createdMeasurements);
      } else {
        executeInternalCreateTimeSeries(
            devicePath,
            measurementGroup,
            schemaRegion,
            existingTimeSeriesAndAlignmentMismatch,
            failingStatus,
            node.isGeneratedByPipe(),
            createdMeasurements);
      }
    }

    syncViewColumns(node, createdMeasurements);

    if (!failingStatus.isEmpty()) {
      return RpcUtils.getStatus(failingStatus);
    }

    if (!existingTimeSeriesAndAlignmentMismatch.isEmpty()) {
      return RpcUtils.getStatus(existingTimeSeriesAndAlignmentMismatch);
    }

    return RpcUtils.getStatus(
        TSStatusCode.SUCCESS_STATUS, DataNodeMiscMessages.EXCEPTION_EXECUTE_SUCCESSFULLY_BF983B59);
  }

  private void executeInternalCreateTimeSeries(
      final PartialPath devicePath,
      final MeasurementGroup measurementGroup,
      final ISchemaRegion schemaRegion,
      final List<TSStatus> existingTimeSeriesAndAlignmentMismatch,
      final List<TSStatus> failingStatus,
      final boolean withMerge,
      final Map<PartialPath, List<Pair<String, TSDataType>>> createdMeasurements) {
    final int size = measurementGroup.getMeasurements().size();
    // todo implement batch creation of one device in SchemaRegion
    boolean alignedIsSet = false;
    for (int i = 0; i < size; i++) {
      try {
        final ICreateTimeSeriesPlan createTimeSeriesPlan =
            transformToCreateTimeSeriesPlan(devicePath, measurementGroup, i);
        // With merge is only true for pipe to upsert the receiver alias/tags/attributes in
        // historical transfer.
        // For normal internal creation, the alias/tags/attributes are not set
        // Thus the original ones are not altered
        ((CreateTimeSeriesPlanImpl) createTimeSeriesPlan).setWithMerge(withMerge);
        schemaRegion.createTimeSeries(createTimeSeriesPlan, -1);
        // The alignment mismatch below does not undo the creation, so the measurement is created
        // either way.
        recordCreatedMeasurement(
            createdMeasurements,
            devicePath,
            measurementGroup.getMeasurements().get(i),
            measurementGroup.getDataTypes().get(i));
        if (((CreateTimeSeriesPlanImpl) createTimeSeriesPlan).getAligned().get() && !alignedIsSet) {
          existingTimeSeriesAndAlignmentMismatch.add(
              new TSStatus(TSStatusCode.ALIGNED_TIMESERIES_ERROR.getStatusCode())
                  .setMessage(PartialPath.transformDataToString(devicePath)));
          alignedIsSet = true;
        }
      } catch (final MeasurementAlreadyExistException e) {
        // There's no need to internal create time series.
        existingTimeSeriesAndAlignmentMismatch.add(
            RpcUtils.getStatus(
                e.getErrorCode(), PartialPath.transformDataToString(e.getMeasurementPath())));
      } catch (final MetadataException e) {
        logMetaDataException(
            String.format(
                DataNodeMiscMessages.EXCEPTION_ARG_METADATA_ERROR_69A34C2E, e.getMessage()),
            e);
        failingStatus.add(RpcUtils.getStatus(e.getErrorCode(), e.getMessage()));
      }
    }
  }

  private void executeInternalCreateAlignedTimeSeries(
      final PartialPath devicePath,
      final MeasurementGroup measurementGroup,
      final ISchemaRegion schemaRegion,
      final List<TSStatus> existingTimeSeriesAndAlignmentMismatch,
      final List<TSStatus> failingStatus,
      final boolean withMerge,
      final Map<PartialPath, List<Pair<String, TSDataType>>> createdMeasurements) {
    final List<String> measurementList = measurementGroup.getMeasurements();
    final List<TSDataType> dataTypeList = measurementGroup.getDataTypes();
    final List<TSEncoding> encodingList = measurementGroup.getEncodings();
    final List<CompressionType> compressionTypeList = measurementGroup.getCompressors();
    final List<String> aliasList = measurementGroup.getAliasList();
    final List<Map<String, String>> tagsList = measurementGroup.getTagsList();
    final List<Map<String, String>> attributesList = measurementGroup.getAttributesList();

    final ICreateAlignedTimeSeriesPlan createAlignedTimeSeriesPlan =
        SchemaRegionWritePlanFactory.getCreateAlignedTimeSeriesPlan(
            devicePath,
            measurementList,
            dataTypeList,
            encodingList,
            compressionTypeList,
            aliasList,
            tagsList,
            attributesList);

    // With merge is only true for pipe to upsert the receiver alias/tags/attributes in historical
    // transfer.
    // For normal internal creation, the alias/tags/attributes are not set
    // Thus the original ones are not altered
    ((CreateAlignedTimeSeriesPlanImpl) createAlignedTimeSeriesPlan).setWithMerge(withMerge);

    boolean shouldRetry = true;
    while (shouldRetry) {
      // The retry trims the plan, so the measurements of this attempt are the ones the plan holds
      // now. They are captured before the call, as the call itself trims the measurements it merges
      // instead of creating.
      final List<String> attemptedMeasurements =
          new ArrayList<>(createAlignedTimeSeriesPlan.getMeasurements());
      final List<TSDataType> attemptedDataTypes =
          new ArrayList<>(createAlignedTimeSeriesPlan.getDataTypes());
      try {
        schemaRegion.createAlignedTimeSeries(createAlignedTimeSeriesPlan);
        // An aligned batch is validated as a whole before it is created, so a call which returns
        // without an exception has created every measurement it was given.
        recordCreatedMeasurements(
            createdMeasurements, devicePath, attemptedMeasurements, attemptedDataTypes);
        shouldRetry = false;
      } catch (final MeasurementAlreadyExistException e) {
        // The existence check will be executed before truly creation
        // There's no need to internal create time series.
        final MeasurementPath measurementPath = e.getMeasurementPath();
        existingTimeSeriesAndAlignmentMismatch.add(
            RpcUtils.getStatus(
                e.getErrorCode(), PartialPath.transformDataToString(e.getMeasurementPath())));

        // remove the existing time series from plan
        final int index = measurementList.indexOf(measurementPath.getMeasurement());
        measurementList.remove(index);
        dataTypeList.remove(index);
        encodingList.remove(index);
        compressionTypeList.remove(index);

        if (Objects.nonNull(aliasList)) {
          aliasList.remove(index);
        }
        if (Objects.nonNull(tagsList)) {
          tagsList.remove(index);
        }
        if (Objects.nonNull(attributesList)) {
          attributesList.remove(index);
        }

        // If with merge is set, the lists are deep copied and need to be altered here.
        // We still remove the element from the original list to help cascading pipe transfer
        // schema.
        // If this exception is thrown, the measurements, data types, etc. must be unchanged.
        // Thus, the index for the copied lists are identical to that in the original lists.
        if (withMerge) {
          createAlignedTimeSeriesPlan.getMeasurements().remove(index);
          createAlignedTimeSeriesPlan.getDataTypes().remove(index);
          createAlignedTimeSeriesPlan.getEncodings().remove(index);
          createAlignedTimeSeriesPlan.getCompressors().remove(index);

          if (Objects.nonNull(aliasList)) {
            createAlignedTimeSeriesPlan.getAliasList().remove(index);
          }
          if (Objects.nonNull(tagsList)) {
            createAlignedTimeSeriesPlan.getTagsList().remove(index);
          }
          if (Objects.nonNull(attributesList)) {
            createAlignedTimeSeriesPlan.getAttributesList().remove(index);
          }
        }

        if (measurementList.isEmpty()) {
          shouldRetry = false;
        }

      } catch (final MetadataException e) {
        logger.warn(DataNodeMiscMessages.METADATA_ERROR, e.getMessage(), e);
        failingStatus.add(RpcUtils.getStatus(e.getErrorCode(), e.getMessage()));
        shouldRetry = false;
      }
    }
    if (!((CreateAlignedTimeSeriesPlanImpl) createAlignedTimeSeriesPlan).getAligned().get()) {
      existingTimeSeriesAndAlignmentMismatch.add(
          new TSStatus(TSStatusCode.ALIGNED_TIMESERIES_ERROR.getStatusCode())
              .setMessage(PartialPath.transformDataToString(devicePath)));
    }
  }

  /**
   * Adds to the tree-to-table views the columns the measurements a schema write has created need.
   *
   * <p>It is a best-effort side effect of the write which triggers it: every failure is logged here
   * and none of them is propagated, so that the write operation is never affected.
   *
   * <p>A plan which a pipe pushed is skipped: the cluster the measurements come from has already
   * added their columns, and those columns reach this cluster with the view schema itself, so
   * asking ConfigNode for them again can only be rejected as a duplicate.
   *
   * @param node the plan which triggers the addition
   * @param createdMeasurements the measurements this operation really created; only they get a
   *     column, so that a creation which failed leaves no column behind
   */
  private void syncViewColumns(
      final WritePlanNode node,
      final Map<PartialPath, List<Pair<String, TSDataType>>> createdMeasurements) {
    if (node.isGeneratedByPipe()) {
      return;
    }
    final String operationId = node.getPlanNodeId().getId();
    try {
      if (TreeToTableViewCache.getInstance().hasView()) {
        ViewColumnAutoSyncTrigger.sync(createdMeasurements, operationId);
      }
    } catch (final Throwable e) {
      // Logged with the logger of the feature, so that every failure of the auto column addition,
      // including the ones the trigger itself does not see, reaches its dedicated log file.
      ViewColumnAutoSyncTrigger.LOGGER.error(
          DataNodeSchemaMessages.LOG_TRIGGER_ADD_VIEW_COLUMN_FAILED_B909817F, operationId, e);
    }
  }

  private static void recordCreatedMeasurement(
      final Map<PartialPath, List<Pair<String, TSDataType>>> createdMeasurements,
      final PartialPath devicePath,
      final String measurement,
      final TSDataType dataType) {
    createdMeasurements
        .computeIfAbsent(devicePath, key -> new ArrayList<>())
        .add(new Pair<>(measurement, dataType));
  }

  private static void recordCreatedMeasurements(
      final Map<PartialPath, List<Pair<String, TSDataType>>> createdMeasurements,
      final PartialPath devicePath,
      final List<String> measurements,
      final List<TSDataType> dataTypes) {
    for (int i = 0; i < measurements.size(); i++) {
      recordCreatedMeasurement(
          createdMeasurements, devicePath, measurements.get(i), dataTypes.get(i));
    }
  }

  private static Map<PartialPath, List<Pair<String, TSDataType>>> toSingleMeasurement(
      final PartialPath devicePath, final String measurement, final TSDataType dataType) {
    return Collections.singletonMap(
        devicePath, Collections.singletonList(new Pair<>(measurement, dataType)));
  }

  private static List<Pair<String, TSDataType>> toMeasurements(final Template template) {
    return template.getSchemaMap().values().stream()
        .map(schema -> new Pair<>(schema.getMeasurementName(), schema.getType()))
        .toList();
  }

  private static List<Pair<String, TSDataType>> toMeasurements(
      final List<String> measurements, final List<TSDataType> dataTypes) {
    final List<Pair<String, TSDataType>> pairs = new ArrayList<>(measurements.size());
    for (int i = 0; i < measurements.size(); i++) {
      pairs.add(new Pair<>(measurements.get(i), dataTypes.get(i)));
    }
    return pairs;
  }

  @Override
  public TSStatus visitAlterTimeSeries(
      final AlterTimeSeriesNode node, final ISchemaRegion schemaRegion) {
    try {
      switch (node.getAlterType()) {
        case RENAME:
          String beforeName = node.getAlterMap().keySet().iterator().next();
          String currentName = node.getAlterMap().get(beforeName);
          schemaRegion.renameTagOrAttributeKey(beforeName, currentName, node.getPath());
          break;
        case SET:
          schemaRegion.setTagsOrAttributesValue(node.getAlterMap(), node.getPath());
          break;
        case DROP:
          schemaRegion.dropTagsOrAttributes(node.getAlterMap().keySet(), node.getPath());
          break;
        case ADD_TAGS:
          schemaRegion.addTags(node.getAlterMap(), node.getPath());
          break;
        case ADD_ATTRIBUTES:
          schemaRegion.addAttributes(node.getAlterMap(), node.getPath());
          break;
        case UPSERT:
          schemaRegion.upsertAliasAndTagsAndAttributes(
              node.getAlias(), node.getTagsMap(), node.getAttributesMap(), node.getPath());
          break;
        case SET_DATA_TYPE:
          MeasurementPath measurementPath = schemaRegion.fetchMeasurementPath(node.getPath());
          if (!MetadataUtils.canAlter(
              measurementPath.getMeasurementSchema().getType(), node.getDataType())) {
            throw new MetadataException(
                String.format(
                    DataNodePipeMessages
                        .PIPE_EXCEPTION_THE_TIMESERIES_S_USED_NEW_TYPE_S_IS_NOT_COMPATIBLE_WITH_455D4D4A,
                    node.getPath().getFullPath(),
                    node.getDataType(),
                    node.getPath().getMeasurementSchema().getType()));
          }
          schemaRegion.alterTimeSeriesDataType(node.getDataType(), node.getPath());
          break;
      }
    } catch (MetadataException e) {
      logMetaDataException(
          String.format(
              DataNodeMiscMessages.EXCEPTION_ARG_METADATA_ERROR_69A34C2E,
              IoTDBConstant.GLOBAL_DB_NAME),
          e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    } catch (IOException e) {
      logger.error(DataNodeMiscMessages.IO_ERROR, IoTDBConstant.GLOBAL_DB_NAME, e);
      return RpcUtils.getStatus(TSStatusCode.INTERNAL_SERVER_ERROR, e.getMessage());
    }
    return RpcUtils.getStatus(
        TSStatusCode.SUCCESS_STATUS, DataNodeMiscMessages.EXCEPTION_EXECUTE_SUCCESSFULLY_BF983B59);
  }

  @Override
  public TSStatus visitActivateTemplate(
      final ActivateTemplateNode node, final ISchemaRegion schemaRegion) {
    final Template template =
        ClusterTemplateManager.getInstance().getTemplate(node.getTemplateId());
    if (Objects.isNull(template)) {
      return getUndefinedTemplateStatus(Collections.singleton(node.getTemplateId()));
    }
    try {
      schemaRegion.activateSchemaTemplate(node, template);
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
    final PartialPath devicePath = node.getActivatePath();
    final Map<PartialPath, List<Pair<String, TSDataType>>> activatedMeasurements =
        Collections.singletonMap(devicePath, toMeasurements(template));
    syncViewColumns(node, activatedMeasurements);
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  @Override
  public TSStatus visitBatchActivateTemplate(
      final BatchActivateTemplateNode node, final ISchemaRegion schemaRegion) {
    final Map<Integer, Template> templateMap = new HashMap<>();
    final Set<Integer> missingTemplateIds = new HashSet<>();
    collectTemplates(node.getTemplateActivationMap(), templateMap, missingTemplateIds);

    final Map<PartialPath, List<Pair<String, TSDataType>>> activatedMeasurements = new HashMap<>();
    final List<TSStatus> statusList = new ArrayList<>();
    final List<PartialPath> alreadyActivatedDeviceList = new ArrayList<>();
    for (final Map.Entry<PartialPath, Pair<Integer, Integer>> entry :
        node.getTemplateActivationMap().entrySet()) {
      final Template template = templateMap.get(entry.getValue().left);
      if (Objects.isNull(template)) {
        // its id is in missingTemplateIds, which is reported at the end
        continue;
      }
      try {
        schemaRegion.activateSchemaTemplate(
            SchemaRegionWritePlanFactory.getActivateTemplateInClusterPlan(
                entry.getKey(), entry.getValue().right, entry.getValue().left),
            template);
        // A device which already carries the template is reported below and gets no column here:
        // its measurements were already covered when the template was activated on it.
        activatedMeasurements.put(entry.getKey(), toMeasurements(template));
      } catch (final MetadataException e) {
        if (e.getErrorCode() == TSStatusCode.TEMPLATE_IS_IN_USE.getStatusCode()) {
          alreadyActivatedDeviceList.add(entry.getKey());
        } else {
          logMetaDataException(e);
          statusList.add(RpcUtils.getStatus(e.getErrorCode(), e.getMessage()));
        }
      }
    }
    syncViewColumns(node, activatedMeasurements);
    if (!alreadyActivatedDeviceList.isEmpty()) {
      final TemplateIsInUseException e =
          new TemplateIsInUseException(alreadyActivatedDeviceList.toString());
      logMetaDataException(e);
      statusList.add(RpcUtils.getStatus(e.getErrorCode(), e.getMessage()));
    }
    if (!missingTemplateIds.isEmpty()) {
      statusList.add(getUndefinedTemplateStatus(missingTemplateIds));
    }
    return statusList.isEmpty() ? RpcUtils.SUCCESS_STATUS : RpcUtils.getStatus(statusList);
  }

  @Override
  public TSStatus visitInternalBatchActivateTemplate(
      final InternalBatchActivateTemplateNode node, final ISchemaRegion schemaRegion) {
    final Map<Integer, Template> templateMap = new HashMap<>();
    final Set<Integer> missingTemplateIds = new HashSet<>();
    collectTemplates(node.getTemplateActivationMap(), templateMap, missingTemplateIds);

    final Map<PartialPath, List<Pair<String, TSDataType>>> activatedMeasurements = new HashMap<>();

    for (final Map.Entry<PartialPath, Pair<Integer, Integer>> entry :
        node.getTemplateActivationMap().entrySet()) {
      final Template template = templateMap.get(entry.getValue().left);
      if (Objects.isNull(template)) {
        // its id is in missingTemplateIds, which is reported at the end
        continue;
      }
      try {
        schemaRegion.activateSchemaTemplate(
            SchemaRegionWritePlanFactory.getActivateTemplateInClusterPlan(
                entry.getKey(), entry.getValue().right, entry.getValue().left),
            template);
        activatedMeasurements.put(entry.getKey(), toMeasurements(template));
      } catch (final TemplateIsInUseException e) {
        // The measurements of a device which already carries the template were already covered when
        // the template was activated on it.
        logger.info(
            String.format(
                DataNodeSchemaMessages.DEVICE_TEMPLATE_ALREADY_ACTIVATED_ON_PATH_FMT,
                entry.getKey()));
      } catch (final MetadataException e) {
        logMetaDataException(e);
        return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
      }
    }
    syncViewColumns(node, activatedMeasurements);
    if (!missingTemplateIds.isEmpty()) {
      return getUndefinedTemplateStatus(missingTemplateIds);
    }
    return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
  }

  private static void collectTemplates(
      final Map<PartialPath, Pair<Integer, Integer>> templateActivationMap,
      final Map<Integer, Template> templateMap,
      final Set<Integer> missingTemplateIds) {
    final ClusterTemplateManager templateManager = ClusterTemplateManager.getInstance();
    for (final Pair<Integer, Integer> activation : templateActivationMap.values()) {
      final int templateId = activation.left;
      if (templateMap.containsKey(templateId) || missingTemplateIds.contains(templateId)) {
        // already resolved for another path of this plan
        continue;
      }
      final Template template = templateManager.getTemplate(templateId);
      if (Objects.isNull(template)) {
        missingTemplateIds.add(templateId);
      } else {
        templateMap.put(templateId, template);
      }
    }
  }

  private static TSStatus getUndefinedTemplateStatus(final Set<Integer> missingTemplateIds) {
    return new TSStatus(TSStatusCode.UNDEFINED_TEMPLATE.getStatusCode())
        .setMessage(
            String.format(
                DataNodeMiscMessages
                    .MESSAGE_THE_TEMPLATE_IS_NULL_WHEN_TRYING_TO_ACTIVATE_TEMPLATE_MAY_BE_THE_TEMPLATE_IS_BEING_UNSET_THE_TEMPLATE_IDS_ARE_ARG_7B5F4F72,
                missingTemplateIds.stream()
                    .map(String::valueOf)
                    .collect(Collectors.joining(", "))));
  }

  @Override
  public TSStatus visitConstructSchemaBlackList(
      final ConstructSchemaBlackListNode node, final ISchemaRegion schemaRegion) {
    try {
      final Pair<Long, Boolean> preDeletedNumAndIsAllLogicalView =
          schemaRegion.constructSchemaBlackList(node.getPatternTree());
      return RpcUtils.getStatus(
          Boolean.TRUE.equals(preDeletedNumAndIsAllLogicalView.getRight())
              ? TSStatusCode.ONLY_LOGICAL_VIEW
              : TSStatusCode.SUCCESS_STATUS,
          String.valueOf(preDeletedNumAndIsAllLogicalView.getLeft()));
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitRollbackSchemaBlackList(
      final RollbackSchemaBlackListNode node, final ISchemaRegion schemaRegion) {
    try {
      schemaRegion.rollbackSchemaBlackList(node.getPatternTree());
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitDeleteTimeseries(
      final DeleteTimeSeriesNode node, final ISchemaRegion schemaRegion) {
    try {
      schemaRegion.deleteTimeseriesInBlackList(node.getPatternTree());
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitAlterEncodingCompressor(
      final AlterEncodingCompressorNode node, final ISchemaRegion schemaRegion) {
    try {
      schemaRegion.alterEncodingCompressor(node);
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (final MetadataException e) {
      if (e.getErrorCode() != TSStatusCode.PATH_NOT_EXIST.getStatusCode()) {
        logMetaDataException(e);
      }
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitPreDeactivateTemplate(
      final PreDeactivateTemplateNode node, final ISchemaRegion schemaRegion) {
    try {
      return RpcUtils.getStatus(
          TSStatusCode.SUCCESS_STATUS,
          String.valueOf(schemaRegion.constructSchemaBlackListWithTemplate(node)));
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitRollbackPreDeactivateTemplate(
      final RollbackPreDeactivateTemplateNode node, final ISchemaRegion schemaRegion) {
    try {
      schemaRegion.rollbackSchemaBlackListWithTemplate(node);
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitDeactivateTemplate(
      final DeactivateTemplateNode node, final ISchemaRegion schemaRegion) {
    try {
      schemaRegion.deactivateTemplateInBlackList(node);
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitCreateLogicalView(
      final CreateLogicalViewNode node, final ISchemaRegion schemaRegion) {
    final Map<PartialPath, ViewExpression> viewPathToSourceMap =
        node.getViewPathToSourceExpressionMap();
    final List<TSStatus> failingStatus = new ArrayList<>();
    for (final Map.Entry<PartialPath, ViewExpression> entry : viewPathToSourceMap.entrySet()) {
      try {
        schemaRegion.createLogicalView(
            SchemaRegionWritePlanFactory.getCreateLogicalViewPlan(
                entry.getKey(), entry.getValue()));
      } catch (final MetadataException e) {
        logger.error(DataNodeMiscMessages.METADATA_ERROR, IoTDBConstant.GLOBAL_DB_NAME, e);
        failingStatus.add(RpcUtils.getStatus(e.getErrorCode(), e.getMessage()));
      }
    }
    if (!failingStatus.isEmpty()) {
      return RpcUtils.getStatus(failingStatus);
    }
    return RpcUtils.getStatus(
        TSStatusCode.SUCCESS_STATUS, DataNodeMiscMessages.EXCEPTION_EXECUTE_SUCCESSFULLY_BF983B59);
  }

  @Override
  public TSStatus visitAlterLogicalView(
      final AlterLogicalViewNode node, final ISchemaRegion schemaRegion) {
    final Map<PartialPath, ViewExpression> viewPathToSourceMap = node.getViewPathToSourceMap();
    final List<TSStatus> failingStatus = new ArrayList<>();
    for (final Map.Entry<PartialPath, ViewExpression> entry : viewPathToSourceMap.entrySet()) {
      try {
        schemaRegion.alterLogicalView(
            SchemaRegionWritePlanFactory.getAlterLogicalViewPlan(entry.getKey(), entry.getValue()));
      } catch (final MetadataException e) {
        logger.warn(DataNodeMiscMessages.METADATA_ERROR, IoTDBConstant.GLOBAL_DB_NAME, e);
        failingStatus.add(RpcUtils.getStatus(e.getErrorCode(), e.getMessage()));
      }
    }
    if (!failingStatus.isEmpty()) {
      return RpcUtils.getStatus(failingStatus);
    }
    return RpcUtils.getStatus(
        TSStatusCode.SUCCESS_STATUS, DataNodeMiscMessages.EXCEPTION_EXECUTE_SUCCESSFULLY_BF983B59);
  }

  @Override
  public TSStatus visitConstructLogicalViewBlackList(
      final ConstructLogicalViewBlackListNode node, final ISchemaRegion schemaRegion) {
    try {
      return RpcUtils.getStatus(
          TSStatusCode.SUCCESS_STATUS,
          String.valueOf(schemaRegion.constructLogicalViewBlackList(node.getPatternTree())));
    } catch (MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitRollbackLogicalViewBlackList(
      final RollbackLogicalViewBlackListNode node, final ISchemaRegion schemaRegion) {
    try {
      schemaRegion.rollbackLogicalViewBlackList(node.getPatternTree());
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitDeleteLogicalView(DeleteLogicalViewNode node, ISchemaRegion schemaRegion) {
    try {
      schemaRegion.deleteLogicalView(node.getPatternTree());
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitCreateOrUpdateTableDevice(
      final CreateOrUpdateTableDeviceNode node, final ISchemaRegion schemaRegion) {
    try {
      final ByteBuffer variantColumnUpdates =
          VariantColumnUpdateSerde.serialize(schemaRegion.createOrUpdateTableDevice(node));
      return variantColumnUpdates == null
          ? RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS)
          : RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS, null, variantColumnUpdates);
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitCreateOrUpdateTableDeviceVariant(
      final CreateOrUpdateTableDeviceVariantNode node, final ISchemaRegion schemaRegion) {
    return visitCreateOrUpdateTableDevice(node, schemaRegion);
  }

  @Override
  public TSStatus visitTableDeviceAttributeUpdate(
      final TableDeviceAttributeUpdateNode node, final ISchemaRegion schemaRegion) {
    try {
      schemaRegion.updateTableDeviceAttribute(node);
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitTableDeviceAttributeCommit(
      final TableDeviceAttributeCommitUpdateNode node, final ISchemaRegion schemaRegion) {
    try {
      schemaRegion.commitUpdateAttribute(node);
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitTableNodeLocationAdd(
      final TableNodeLocationAddNode node, final ISchemaRegion schemaRegion) {
    try {
      schemaRegion.addNodeLocation(node);
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitDeleteTableDevice(
      final DeleteTableDeviceNode node, final ISchemaRegion schemaRegion) {
    try {
      schemaRegion.deleteTableDevice(node);
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitTableAttributeColumnDrop(
      final TableAttributeColumnDropNode node, final ISchemaRegion schemaRegion) {
    try {
      schemaRegion.dropTableAttribute(node);
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitTableVariantColumnDrop(
      final TableVariantColumnDropNode node, final ISchemaRegion schemaRegion) {
    try {
      schemaRegion.dropTableVariantColumn(node);
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitConstructTableDevicesBlackList(
      final ConstructTableDevicesBlackListNode node, final ISchemaRegion schemaRegion) {
    try {
      final long preDeletedNum = schemaRegion.constructTableDevicesBlackList(node);
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS, String.valueOf(preDeletedNum));
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitRollbackTableDevicesBlackList(
      final RollbackTableDevicesBlackListNode node, final ISchemaRegion schemaRegion) {
    try {
      schemaRegion.rollbackTableDevicesBlackList(node);
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitDeleteTableDevicesInBlackList(
      final DeleteTableDevicesInBlackListNode node, final ISchemaRegion schemaRegion) {
    try {
      schemaRegion.deleteTableDevicesInBlackList(node);
      return RpcUtils.getStatus(TSStatusCode.SUCCESS_STATUS);
    } catch (final MetadataException e) {
      logMetaDataException(e);
      return RpcUtils.getStatus(e.getErrorCode(), e.getMessage());
    }
  }

  @Override
  public TSStatus visitPipeEnrichedWritePlanNode(
      final PipeEnrichedWritePlanNode node, final ISchemaRegion schemaRegion) {
    final WritePlanNode innerNode = node.getWritePlanNode();
    innerNode.markAsGeneratedByPipe();
    return innerNode.accept(this, schemaRegion);
  }

  @Override
  public TSStatus visitPipeEnrichedNonWritePlanNode(
      final PipeEnrichedNonWritePlanNode node, final ISchemaRegion schemaRegion) {
    final PlanNode innerNode = node.getNonWritePlanNode();
    innerNode.markAsGeneratedByPipe();
    return node.getNonWritePlanNode().accept(this, schemaRegion);
  }

  @Override
  public TSStatus visitPipeOperateSchemaQueueNode(
      final PipeOperateSchemaQueueNode node, final ISchemaRegion schemaRegion) {
    final SchemaRegionId id = schemaRegion.getSchemaRegionId();
    if (node.isOpen()) {
      final SchemaRegionListeningQueue queue = PipeDataNodeAgent.runtime().schemaListener(id);
      if (!queue.isOpened()) {
        logger.info(DataNodeMiscMessages.OPENED_PIPE_LISTENING_QUEUE, id);
        queue.open();
      }
    } else {
      final SchemaRegionListeningQueue queue =
          PipeDataNodeAgent.runtime().schemaListenerIfPresent(id);
      if (queue != null && queue.isOpened()) {
        logger.info(DataNodeMiscMessages.CLOSED_PIPE_LISTENING_QUEUE, id);
        queue.close();
        PipeDataNodeAgent.runtime().cleanupSchemaListenerIfUnused(id);
      }
    }
    return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  }

  @Override
  public TSStatus visitPlan(final PlanNode node, final ISchemaRegion context) {
    return null;
  }

  public static void logMetaDataException(
      final @Nonnull String message, final @Nonnull MetadataException e) {
    if (e.isUserException()) {
      logger.info(message);
    } else {
      logger.error(message, e);
    }
  }

  public static void logMetaDataException(final @Nonnull MetadataException e) {
    if (e.isUserException()) {
      logger.info(e.getMessage());
    } else {
      logger.error(e.getMessage(), e);
    }
  }

  @TestOnly
  public static void setLogger(final Logger logger) {
    SchemaExecutionVisitor.logger = logger;
  }
}
