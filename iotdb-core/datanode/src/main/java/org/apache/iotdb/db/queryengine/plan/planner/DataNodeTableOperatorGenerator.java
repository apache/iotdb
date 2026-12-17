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

package org.apache.iotdb.db.queryengine.plan.planner;

import org.apache.iotdb.calc.execution.filter.TopKRuntimeFilter;
import org.apache.iotdb.calc.execution.operator.CommonOperatorContext;
import org.apache.iotdb.calc.execution.operator.Operator;
import org.apache.iotdb.calc.execution.operator.process.FilterAndProjectOperator;
import org.apache.iotdb.calc.execution.operator.process.LimitOperator;
import org.apache.iotdb.calc.execution.operator.process.OffsetOperator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.LastDescAccumulator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.TableAggregator;
import org.apache.iotdb.calc.execution.relational.ColumnTransformerBuilder;
import org.apache.iotdb.calc.plan.planner.TableOperatorGenerator;
import org.apache.iotdb.calc.plan.planner.TableOperatorGenerator.IoTDBLocalFactory;
import org.apache.iotdb.calc.transformation.dag.column.leaf.LeafColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.column.unary.scalar.DateBinFunctionColumnTransformer;
import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.path.AlignedFullPath;
import org.apache.iotdb.commons.path.NonAlignedFullPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.parameter.InputLocation;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TopKNode;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FunctionCall;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.type.InternalTypeManager;
import org.apache.iotdb.commons.queryengine.utils.TimestampPrecisionUtils;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnSchema;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.execution.aggregation.timerangeiterator.ITableTimeRangeIterator;
import org.apache.iotdb.db.queryengine.execution.aggregation.timerangeiterator.TableDateBinTimeRangeIterator;
import org.apache.iotdb.db.queryengine.execution.aggregation.timerangeiterator.TableSingleTimeWindowIterator;
import org.apache.iotdb.db.queryengine.execution.driver.DataDriverContext;
import org.apache.iotdb.db.queryengine.execution.exchange.MPPDataExchangeManager;
import org.apache.iotdb.db.queryengine.execution.exchange.MPPDataExchangeService;
import org.apache.iotdb.db.queryengine.execution.exchange.sink.DownStreamChannelIndex;
import org.apache.iotdb.db.queryengine.execution.exchange.sink.DownStreamChannelLocation;
import org.apache.iotdb.db.queryengine.execution.exchange.sink.ISinkHandle;
import org.apache.iotdb.db.queryengine.execution.exchange.sink.ShuffleSinkHandle;
import org.apache.iotdb.db.queryengine.execution.exchange.source.ISourceHandle;
import org.apache.iotdb.db.queryengine.execution.fragment.DataNodeQueryContext;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceManager;
import org.apache.iotdb.db.queryengine.execution.operator.EmptyDataOperator;
import org.apache.iotdb.db.queryengine.execution.operator.ExplainAnalyzeOperator;
import org.apache.iotdb.db.queryengine.execution.operator.OperatorContext;
import org.apache.iotdb.db.queryengine.execution.operator.process.TableIntoOperator;
import org.apache.iotdb.db.queryengine.execution.operator.process.copyto.TableCopyToOperator;
import org.apache.iotdb.db.queryengine.execution.operator.process.join.FullOuterTimeJoinOperator;
import org.apache.iotdb.db.queryengine.execution.operator.process.join.InnerTimeJoinOperator;
import org.apache.iotdb.db.queryengine.execution.operator.process.join.TableLeftOuterTimeJoinOperator;
import org.apache.iotdb.db.queryengine.execution.operator.process.join.merge.AscTimeComparator;
import org.apache.iotdb.db.queryengine.execution.operator.process.join.merge.ColumnMerger;
import org.apache.iotdb.db.queryengine.execution.operator.process.join.merge.DescTimeComparator;
import org.apache.iotdb.db.queryengine.execution.operator.process.join.merge.SingleColumnMerger;
import org.apache.iotdb.db.queryengine.execution.operator.process.last.LastQueryUtil;
import org.apache.iotdb.db.queryengine.execution.operator.schema.CountMergeOperator;
import org.apache.iotdb.db.queryengine.execution.operator.schema.SchemaCountOperator;
import org.apache.iotdb.db.queryengine.execution.operator.schema.SchemaQueryScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.schema.source.DevicePredicateFilter;
import org.apache.iotdb.db.queryengine.execution.operator.schema.source.SchemaSourceFactory;
import org.apache.iotdb.db.queryengine.execution.operator.sink.IdentitySinkOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.AbstractDataSourceOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.AlignedSeriesScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.ExchangeOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.SeriesScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.AbstractAggTableScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.AbstractTableScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.CteScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.DefaultAggTableScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.DeviceIteratorScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.ExternalTsFileAggTableScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.ExternalTsFileTableScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.InformationSchemaTableScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.LastQueryAggTableScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.PairedSeriesScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.TableScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.TreeAlignedDeviceViewAggregationScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.TreeAlignedDeviceViewScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.TreeNonAlignedDeviceViewAggregationScanOperator;
import org.apache.iotdb.db.queryengine.execution.operator.source.relational.TreeToTableViewAdaptorOperator;
import org.apache.iotdb.db.queryengine.plan.analyze.cache.schema.DataNodeTTLCache;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanVisitor;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.metadata.read.CountSchemaMergeNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.sink.IdentitySinkNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.parameter.SeriesScanOptions;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.predicate.ConvertPredicateToTimeFilterVisitor;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.DeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.NonAlignedDeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.BatchDeviceEntrySource;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.InMemoryDeviceEntrySource;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.SegmentDeviceEntrySource;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolsExtractor;
import org.apache.iotdb.db.queryengine.plan.relational.planner.ir.IrUtils;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.AggregationTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.AggregationTreeDeviceViewScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.AlignedAggregationTreeDeviceViewScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.CopyToNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.CteScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.DeviceTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.ExchangeNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.ExplainAnalyzeNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.ExternalTsFileAggregationScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.ExternalTsFileScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.InformationSchemaTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.IntoNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.NonAlignedAggregationTreeDeviceViewScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.TreeAlignedDeviceViewScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.TreeDeviceViewScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.TreeNonAlignedDeviceViewScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableDeviceFetchNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableDeviceQueryCountNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableDeviceQueryScanNode;
import org.apache.iotdb.db.queryengine.plan.statement.component.Ordering;
import org.apache.iotdb.db.queryengine.udf.IoTDBLocalImpl;
import org.apache.iotdb.db.schemaengine.schemaregion.read.resp.info.IDeviceSchemaInfo;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.schemaengine.table.DataNodeTreeViewSchemaUtils;
import org.apache.iotdb.db.storageengine.dataregion.read.QueryDataSourceType;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableMap;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.idcolumn.FourOrHigherLevelDBExtractor;
import org.apache.tsfile.file.metadata.idcolumn.ThreeLevelDBExtractor;
import org.apache.tsfile.file.metadata.idcolumn.TwoLevelDBExtractor;
import org.apache.tsfile.read.TimeValuePair;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.common.type.BinaryType;
import org.apache.tsfile.read.common.type.BlobType;
import org.apache.tsfile.read.common.type.BooleanType;
import org.apache.tsfile.read.common.type.ObjectType;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.TypeFactory;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;

import javax.annotation.Nonnull;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Collectors;

import static java.util.Objects.requireNonNull;
import static org.apache.iotdb.calc.plan.relational.planner.ir.GlobalTimePredicateExtractVisitor.isTimeColumn;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.AVG;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.COUNT;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.EXTREME;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.FIRST_AGGREGATION;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.FIRST_BY_AGGREGATION;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.LAST_AGGREGATION;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.LAST_BY_AGGREGATION;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.MAX;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.MIN;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.SUM;
import static org.apache.iotdb.commons.queryengine.plan.relational.type.InternalTypeManager.getTSDataType;
import static org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory.FIELD;
import static org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory.TIME;
import static org.apache.iotdb.db.queryengine.common.DataNodeEndPoints.isSameNode;
import static org.apache.iotdb.db.queryengine.execution.operator.sink.IdentitySinkOperator.DELIMITER_BETWEEN_ID;
import static org.apache.iotdb.db.queryengine.execution.operator.sink.IdentitySinkOperator.DOWNSTREAM_PLAN_NODE_ID;
import static org.apache.iotdb.db.queryengine.execution.operator.source.relational.AbstractTableScanOperator.constructAlignedPath;
import static org.apache.iotdb.db.queryengine.execution.operator.source.relational.InformationSchemaContentSupplierFactory.getSupplier;
import static org.apache.iotdb.db.queryengine.plan.analyze.PredicateUtils.convertPredicateToFilter;
import static org.apache.iotdb.db.queryengine.plan.planner.OperatorTreeGenerator.isFilterGtOrGe;
import static org.apache.iotdb.db.queryengine.plan.planner.plan.parameter.SeriesScanOptions.updateFilterUsingTTL;
import static org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceLastCache.PLACEHOLDER_EMPTY_COLUMN;
import static org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceLastCache.PLACEHOLDER_STALE_VALUE;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;
import static org.apache.tsfile.read.common.type.TimestampType.TIMESTAMP;

public class DataNodeTableOperatorGenerator
    extends TableOperatorGenerator<LocalExecutionPlanContext, Metadata>
    implements PlanVisitor<Operator, LocalExecutionPlanContext> {

  private static final MPPDataExchangeManager MPP_DATA_EXCHANGE_MANAGER =
      MPPDataExchangeService.getInstance().getMPPDataExchangeManager();

  public DataNodeTableOperatorGenerator(Metadata metadata) {
    super(metadata);
  }

  /**
   * Producer side: register a shared {@link TopKRuntimeFilter} before visiting TopK children so
   * nested Scan nodes can resolve the same instance during operator generation.
   */
  private TopKRuntimeFilter registerTopKRuntimeFilterForTopK(
      TopKNode node, LocalExecutionPlanContext context) {
    if (node.getTopKRuntimeFilterSourceId() == null) {
      return null;
    }
    return context.dataNodeQueryContext.registerTopKRuntimeFilter(
        node.getTopKRuntimeFilterSourceId(),
        new TopKRuntimeFilter(node.isTopKRuntimeFilterAscending()));
  }

  /**
   * Consumer side: lookup the shared filter by root TopK plan node id ({@code
   * topKRuntimeFilterSourceId}).
   */
  private TopKRuntimeFilter resolveTopKRuntimeFilterForDeviceScan(
      DeviceTableScanNode scanNode, LocalExecutionPlanContext context) {
    if (scanNode.getTopKRuntimeFilterSourceId() == null) {
      return null;
    }
    return context.dataNodeQueryContext.getTopKRuntimeFilter(
        scanNode.getTopKRuntimeFilterSourceId());
  }

  @Override
  protected TopKRuntimeFilter registerRuntimeFilter(
      LocalExecutionPlanContext context, TopKNode node) {
    return registerTopKRuntimeFilterForTopK(node, context);
  }

  private void applyTopKRuntimeFilter(
      SeriesScanOptions.Builder builder,
      DeviceTableScanNode scanNode,
      LocalExecutionPlanContext context,
      TopKRuntimeFilter preResolvedFilter) {
    TopKRuntimeFilter filter =
        preResolvedFilter != null
            ? preResolvedFilter
            : resolveTopKRuntimeFilterForDeviceScan(scanNode, context);
    if (filter != null) {
      builder.withTopKRuntimeFilter(filter);
    }
  }

  @Override
  protected String getSortTmpDir(CommonOperatorContext operatorContext) {
    OperatorContext dataNodeOperatorContext = (OperatorContext) operatorContext;
    dataNodeOperatorContext.getDriverContext().setHaveTmpFile(true);
    dataNodeOperatorContext.getDriverContext().getFragmentInstanceContext().setMayHaveTmpFile(true);
    return IoTDBDescriptor.getInstance().getConfig().getSortTmpDir()
        + File.separator
        + dataNodeOperatorContext
            .getDriverContext()
            .getFragmentInstanceContext()
            .getId()
            .getFullId()
        + File.separator
        + dataNodeOperatorContext.getDriverContext().getPipelineId()
        + File.separator;
  }

  @Override
  protected OperatorContext addOperatorContext(
      LocalExecutionPlanContext context, PlanNodeId planNodeId, String operatorType) {
    return context
        .getDriverContext()
        .addOperatorContext(context.getNextOperatorId(), planNodeId, operatorType);
  }

  @Override
  public Operator visitCteScan(CteScanNode node, LocalExecutionPlanContext context) {
    OperatorContext operatorContext =
        addOperatorContext(context, node.getPlanNodeId(), CteScanOperator.class.getSimpleName());
    return new CteScanOperator(
        operatorContext,
        node.getPlanNodeId(),
        node.getDataStore(),
        context.getFragmentInstanceId().getQueryId());
  }

  @Override
  public Operator visitIdentitySink(IdentitySinkNode node, LocalExecutionPlanContext context) {
    context.addExchangeSumNum(1);
    OperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), IdentitySinkOperator.class.getSimpleName());
    String downStreamPlanNodeId =
        node.getDownStreamChannelLocationList().stream()
            .map(DownStreamChannelLocation::getRemotePlanNodeId)
            .collect(Collectors.joining(DELIMITER_BETWEEN_ID));
    if (!downStreamPlanNodeId.isEmpty()) {
      operatorContext.recordSpecifiedInfo(DOWNSTREAM_PLAN_NODE_ID, downStreamPlanNodeId);
    }
    checkArgument(
        MPP_DATA_EXCHANGE_MANAGER != null,
        DataNodeQueryMessages.EXCEPTION_MPP_DATA_EXCHANGE_MANAGER_SHOULD_NOT_BE_NULL_44D7141E);
    FragmentInstanceId localInstanceId = context.getInstanceContext().getId();
    DownStreamChannelIndex downStreamChannelIndex = new DownStreamChannelIndex(0);
    ISinkHandle sinkHandle =
        MPP_DATA_EXCHANGE_MANAGER.createShuffleSinkHandle(
            node.getDownStreamChannelLocationList(),
            downStreamChannelIndex,
            ShuffleSinkHandle.ShuffleStrategyEnum.PLAIN,
            localInstanceId.toThrift(),
            node.getPlanNodeId().getId(),
            context.getInstanceContext());

    if (node.getChildren().size() == 1) {
      Operator child = node.getChildren().get(0).accept(this, context);
      List<Operator> children = new ArrayList<>(1);
      children.add(child);
      context.setISink(sinkHandle);
      return new IdentitySinkOperator(
          operatorContext, children, downStreamChannelIndex, sinkHandle);
    } else {
      throw new IllegalStateException(
          DataNodeQueryMessages
              .QUERY_EXCEPTION_IDENTITYSINKNODE_SHOULD_ONLY_HAVE_ONE_CHILD_IN_TABLE_MODEL_5E995EB3);
    }
  }

  @Override
  public Operator visitTableExchange(ExchangeNode node, LocalExecutionPlanContext context) {
    OperatorContext operatorContext =
        addOperatorContext(context, node.getPlanNodeId(), ExchangeOperator.class.getSimpleName());

    FragmentInstanceId localInstanceId = context.getInstanceContext().getId();
    FragmentInstanceId remoteInstanceId = node.getUpstreamInstanceId();

    TEndPoint upstreamEndPoint = node.getUpstreamEndpoint();
    boolean isSameNode = isSameNode(upstreamEndPoint);
    ISourceHandle sourceHandle =
        isSameNode
            ? MPP_DATA_EXCHANGE_MANAGER.createLocalSourceHandleForFragment(
                localInstanceId.toThrift(),
                node.getPlanNodeId().getId(),
                node.getUpstreamPlanNodeId().getId(),
                remoteInstanceId.toThrift(),
                node.getIndexOfUpstreamSinkHandle(),
                context.getInstanceContext()::failed,
                context.getInstanceContext().isHighestPriority())
            : MPP_DATA_EXCHANGE_MANAGER.createSourceHandle(
                localInstanceId.toThrift(),
                node.getPlanNodeId().getId(),
                node.getIndexOfUpstreamSinkHandle(),
                upstreamEndPoint,
                remoteInstanceId.toThrift(),
                context.getInstanceContext()::failed,
                context.getInstanceContext().isHighestPriority());
    if (!isSameNode) {
      context.addExchangeSumNum(1);
    }
    ExchangeOperator exchangeOperator =
        new ExchangeOperator(operatorContext, sourceHandle, node.getUpstreamPlanNodeId());
    context.addExchangeOperator(exchangeOperator);
    return exchangeOperator;
  }

  public static IDeviceID.TreeDeviceIdColumnValueExtractor createTreeDeviceIdColumnValueExtractor(
      String treeDBName) {
    try {
      PartialPath db = new PartialPath(treeDBName);
      int dbLevel = db.getNodes().length;
      // For the path of 'root.**', we can only get the root level in this place
      // In this case, we still need to support deviceId such as 'root.db'
      // The relevant deviceId must be two level db, but we can't get it now
      if (dbLevel == 1 || dbLevel == 2) {
        return new TwoLevelDBExtractor(treeDBName.length());
      } else if (dbLevel == 3) {
        return new ThreeLevelDBExtractor(treeDBName.length());
      } else if (dbLevel >= 4) {
        return new FourOrHigherLevelDBExtractor(dbLevel);
      } else {
        throw new IllegalArgumentException(
            String.format(
                DataNodeQueryMessages
                    .QUERY_EXCEPTION_TREE_DB_NAME_SHOULD_AT_LEAST_BE_TWO_LEVEL_S_772B6832,
                treeDBName));
      }
    } catch (IllegalPathException e) {
      throw new IllegalArgumentException(e);
    }
  }

  @Override
  public Operator visitTreeNonAlignedDeviceViewScan(
      TreeNonAlignedDeviceViewScanNode node, LocalExecutionPlanContext context) {
    TsTable tsTable =
        DataNodeTableCache.getInstance()
            .getTable(
                node.getQualifiedObjectName().getDatabaseName(),
                node.getQualifiedObjectName().getObjectName());
    boolean containsFieldColumn = ensureFieldColumnForTreeNonAlignedDeviceViewScan(node, tsTable);
    // For non-aligned series, scan cannot be performed when no field columns
    // can be obtained, so an empty result set is returned.
    if (!containsFieldColumn || node.getDeviceEntryCount() == 0) {
      OperatorContext operatorContext =
          addOperatorContext(
              context, node.getPlanNodeId(), EmptyDataOperator.class.getSimpleName());
      return new EmptyDataOperator(operatorContext);
    }
    String treePrefixPath = DataNodeTreeViewSchemaUtils.getPrefixPath(tsTable);
    IDeviceID.TreeDeviceIdColumnValueExtractor extractor =
        createTreeDeviceIdColumnValueExtractor(treePrefixPath);
    long viewTTL = tsTable.getCachedTableTTL();

    DeviceIteratorScanOperator.TreeNonAlignedDeviceViewScanParameters parameter =
        constructTreeNonAlignedDeviceViewScanOperatorParameter(
            node,
            context,
            TreeNonAlignedDeviceViewScanNode.class.getSimpleName(),
            node.getMeasurementColumnNameMap(),
            extractor,
            viewTTL);

    DeviceIteratorScanOperator treeNonAlignedDeviceIteratorScanOperator =
        new DeviceIteratorScanOperator(parameter);
    addSource(
        treeNonAlignedDeviceIteratorScanOperator,
        context,
        node,
        parameter.measurementColumnNames,
        parameter.measurementSchemas,
        parameter.allSensors,
        TreeNonAlignedDeviceViewScanNode.class.getSimpleName());

    if (!parameter.generator.keepOffsetAndLimitOperatorAfterDeviceIterator()) {
      return treeNonAlignedDeviceIteratorScanOperator;
    }
    Operator operator = treeNonAlignedDeviceIteratorScanOperator;
    if (node.getPushDownOffset() > 0) {
      operator = new OffsetOperator(parameter.context, node.getPushDownOffset(), operator);
    }
    if (node.getPushDownLimit() > 0) {
      operator = new LimitOperator(parameter.context, node.getPushDownLimit(), operator);
    }
    return operator;
  }

  private DeviceIteratorScanOperator.TreeNonAlignedDeviceViewScanParameters
      constructTreeNonAlignedDeviceViewScanOperatorParameter(
          TreeNonAlignedDeviceViewScanNode node,
          LocalExecutionPlanContext context,
          String className,
          Map<String, String> fieldColumnsRenameMap,
          IDeviceID.TreeDeviceIdColumnValueExtractor extractor,
          long viewTTL) {
    if (node.isPushLimitToEachDevice() && node.getPushDownOffset() > 0) {
      throw new IllegalArgumentException(
          DataNodeQueryMessages
              .QUERY_EXCEPTION_PUSHDOWNOFFSET_SHOULD_NOT_BE_SET_WHEN_ISPUSHLIMITTOEACHDEVICE_9B6D5144);
    }
    CommonTableScanOperatorParameters commonParameter =
        new CommonTableScanOperatorParameters(node, fieldColumnsRenameMap, true);
    List<IMeasurementSchema> measurementSchemas = commonParameter.measurementSchemas;
    List<Symbol> measurementSchemaIndex2Symbols = commonParameter.measurementSchemaIndex2Symbol;
    List<String> measurementColumnNames = commonParameter.measurementColumnNames;
    List<ColumnSchema> fullColumnSchemas = commonParameter.columnSchemas;
    List<Symbol> symbolInputs = commonParameter.symbolInputs;
    int[] columnsIndexArray = commonParameter.columnsIndexArray;

    boolean isSingleColumn = measurementSchemas.size() == 1;

    OperatorContext operatorContext = addOperatorContext(context, node.getPlanNodeId(), className);

    Set<String> allSensors = new HashSet<>(measurementColumnNames);

    DeviceIteratorScanOperator.DeviceChildOperatorTreeGenerator deviceChildOperatorTreeGenerator =
        new DeviceIteratorScanOperator.DeviceChildOperatorTreeGenerator() {

          private Operator operator;
          private List<SeriesScanOptions> seriesScanOptionsList;
          private List<Operator> seriesScanOperators;
          private FilterAndProjectOperator filterAndProjectOperator;
          private OffsetOperator reuseOffsetOperator;
          private LimitOperator reuseLimitOperator;
          private Operator startCloseInternalOperator;

          private List<Expression> cannotPushDownConjuncts;
          private boolean removeUpperOffsetAndLimitOperator;

          private final long INSTANCE_SIZE =
              RamUsageEstimator.shallowSizeOfInstance(this.getClass());

          private final long maxReturnSize =
              TSFileDescriptor.getInstance().getConfig().getMaxTsBlockSizeInBytes();

          @Override
          public long ramBytesUsed() {
            return INSTANCE_SIZE
                + (seriesScanOptionsList == null
                    ? 0L
                    : seriesScanOptionsList.stream()
                        .mapToLong(seriesScanOption -> seriesScanOption.ramBytesUsed())
                        .sum());
          }

          @Override
          public long calculateMaxPeekMemory() {
            if (operator != null) {
              return operator.calculateMaxPeekMemory();
            }
            return maxReturnSize * (measurementSchemas.size() + 1L);
          }

          @Override
          public long calculateMaxReturnSize() {
            return operator == null ? maxReturnSize : operator.calculateMaxReturnSize();
          }

          @Override
          public long calculateRetainedSizeAfterCallingNext() {
            if (operator != null) {
              return operator.calculateRetainedSizeAfterCallingNext();
            }
            return maxReturnSize * measurementSchemas.size();
          }

          @Override
          public boolean keepOffsetAndLimitOperatorAfterDeviceIterator() {
            calculateSeriesScanOptionsList();
            return !removeUpperOffsetAndLimitOperator && !node.isPushLimitToEachDevice();
          }

          @Override
          public void generateCurrentDeviceOperatorTree(
              DeviceEntry deviceEntry, boolean needAdaptor) {
            calculateSeriesScanOptionsList();
            if (needAdaptor) {
              operator = constructTreeToTableViewAdaptorOperator(deviceEntry);
            } else {
              seriesScanOperators = new ArrayList<>(measurementSchemas.size());
              operator = constructAndJoinScanOperators(deviceEntry);
            }
            boolean needToPruneColumn =
                node.getAssignments().size() != node.getOutputSymbols().size();
            if (isSingleColumn) {
              operator = needToPruneColumn ? getFilterAndProjectOperator(operator) : operator;
              return;
            }
            if (!cannotPushDownConjuncts.isEmpty() || needToPruneColumn) {
              operator = getFilterAndProjectOperator(operator);
            }
            if (!node.isPushLimitToEachDevice() || removeUpperOffsetAndLimitOperator) {
              return;
            }
            if (node.getPushDownLimit() > 0) {
              operator = new LimitOperator(operatorContext, node.getPushDownLimit(), operator);
            }
          }

          private void calculateSeriesScanOptionsList() {
            if (seriesScanOptionsList != null) {
              return;
            }
            seriesScanOptionsList = new ArrayList<>(measurementSchemas.size());
            cannotPushDownConjuncts = new ArrayList<>();
            Map<Symbol, List<Expression>> pushDownConjunctsForEachMeasurement = new HashMap<>();
            if (node.getPushDownPredicate() != null) {
              List<Expression> conjuncts = IrUtils.extractConjuncts(node.getPushDownPredicate());
              for (Expression conjunct : conjuncts) {
                Set<Symbol> symbols = SymbolsExtractor.extractUnique(conjunct);
                boolean containsMultiDataSource = symbols.size() > 1;
                if (containsMultiDataSource) {
                  cannotPushDownConjuncts.add(conjunct);
                  continue;
                }
                Symbol symbol = symbols.iterator().next();
                pushDownConjunctsForEachMeasurement
                    .computeIfAbsent(symbol, k -> new ArrayList<>())
                    .add(conjunct);
              }
            }

            Filter timeFilter =
                node.getTimePredicate()
                    .map(predicate -> registerTimeFilter(context, predicate))
                    .orElse(null);

            boolean canPushDownLimit = cannotPushDownConjuncts.isEmpty();
            // only use full outer time join
            boolean canPushDownLimitToAllSeriesScanOptions =
                canPushDownLimit && pushDownConjunctsForEachMeasurement.isEmpty();
            // the left child of LeftOuterTimeJoinOperator is SeriesScanOperator
            boolean pushDownOffsetAndLimitToLeftChildSeriesScanOperator =
                canPushDownLimit && pushDownConjunctsForEachMeasurement.size() == 1;
            // the left child of LeftOuterTimeJoinOperator is InnerTimeJoinOperator
            boolean pushDownOffsetAndLimitAfterInnerJoinOperator =
                canPushDownLimit && pushDownConjunctsForEachMeasurement.size() > 1;
            removeUpperOffsetAndLimitOperator =
                pushDownOffsetAndLimitToLeftChildSeriesScanOperator
                    || pushDownOffsetAndLimitAfterInnerJoinOperator
                    || isSingleColumn;
            for (Symbol symbol : measurementSchemaIndex2Symbols) {
              List<Expression> pushDownPredicatesForCurrentMeasurement =
                  pushDownConjunctsForEachMeasurement.get(symbol);
              Expression pushDownPredicateForCurrentMeasurement =
                  isSingleColumn
                      ? node.getPushDownPredicate()
                      : (pushDownPredicatesForCurrentMeasurement == null
                          ? null
                          : IrUtils.combineConjuncts(pushDownPredicatesForCurrentMeasurement));
              SeriesScanOptions.Builder builder = new SeriesScanOptions.Builder();
              // time filter may be stateful, so we need to copy it
              builder.withGlobalTimeFilter(timeFilter == null ? null : timeFilter.copy());
              builder.withIsTableViewForTreeModel(true).withAllSensors(allSensors);
              if (pushDownPredicateForCurrentMeasurement != null) {
                builder.withPushDownFilter(
                    convertPredicateToFilter(
                        pushDownPredicateForCurrentMeasurement,
                        Collections.singletonMap(symbol.getName(), 0),
                        commonParameter.columnSchemaMap,
                        commonParameter.timeColumnName,
                        context.getZoneId(),
                        TimestampPrecisionUtils.currPrecision));
              }
              if (isSingleColumn
                  || (pushDownOffsetAndLimitToLeftChildSeriesScanOperator
                      && pushDownPredicateForCurrentMeasurement != null)) {
                builder.withPushDownLimit(node.getPushDownLimit());
                builder.withPushLimitToEachDevice(node.isPushLimitToEachDevice());
              }

              // OFFSET is applied after the full outer time join. With no LIMIT, each
              // series must remain unbounded.
              if (!isSingleColumn
                  && canPushDownLimitToAllSeriesScanOptions
                  && node.getPushDownLimit() > 0) {
                builder.withPushDownLimit(node.getPushDownLimit() + node.getPushDownOffset());
              }
              if (isSingleColumn
                  || (pushDownOffsetAndLimitToLeftChildSeriesScanOperator
                      && pushDownPredicateForCurrentMeasurement != null)) {
                builder.withPushDownOffset(
                    node.isPushLimitToEachDevice() ? 0 : node.getPushDownOffset());
              }
              applyTopKRuntimeFilter(builder, node, context, null);
              SeriesScanOptions options = builder.build();
              options.setTTLForTableView(viewTTL);
              seriesScanOptionsList.add(options);
            }
          }

          private Operator constructTreeToTableViewAdaptorOperator(DeviceEntry deviceEntry) {
            seriesScanOperators = new ArrayList<>(measurementSchemas.size());
            operator = constructAndJoinScanOperators(deviceEntry);
            return new TreeToTableViewAdaptorOperator(
                operatorContext,
                deviceEntry,
                columnsIndexArray,
                fullColumnSchemas,
                operator,
                extractor);
          }

          private Operator constructAndJoinScanOperators(DeviceEntry deviceEntry) {
            List<Operator> childrenWithPushDownPredicate = new ArrayList<>();
            List<TSDataType> innerJoinDataTypeList = new ArrayList<>();
            List<Operator> childrenWithoutPushDownPredicate = new ArrayList<>();
            List<TSDataType> fullOuterTimeJoinDataTypeList = new ArrayList<>();
            Map<InputLocation, Integer> leftOuterJoinColumnIndexMap = new HashMap<>();
            for (int i = 0; i < measurementSchemas.size(); i++) {
              IMeasurementSchema measurementSchema = measurementSchemas.get(i);
              NonAlignedFullPath path =
                  new NonAlignedFullPath(deviceEntry.getDeviceID(), measurementSchema);
              SeriesScanOptions seriesScanOptions = seriesScanOptionsList.get(i);
              Operator seriesScanOperator =
                  new SeriesScanOperator(
                      operatorContext,
                      node.getPlanNodeId(),
                      path,
                      node.getScanOrder(),
                      seriesScanOptions);
              seriesScanOperators.add(seriesScanOperator);
              if (seriesScanOptions.getPushDownFilter() != null) {
                childrenWithPushDownPredicate.add(seriesScanOperator);
                innerJoinDataTypeList.add(measurementSchema.getType());
                leftOuterJoinColumnIndexMap.put(
                    new InputLocation(0, childrenWithPushDownPredicate.size() - 1), i);
              } else {
                childrenWithoutPushDownPredicate.add(seriesScanOperator);
                fullOuterTimeJoinDataTypeList.add(measurementSchema.getType());
                leftOuterJoinColumnIndexMap.put(
                    new InputLocation(1, childrenWithoutPushDownPredicate.size() - 1), i);
              }
            }
            Operator leftChild =
                generateInnerTimeJoinOperator(childrenWithPushDownPredicate, innerJoinDataTypeList);
            Operator rightChild =
                generateFullOuterTimeJoinOperator(
                    operatorContext,
                    node.getScanOrder(),
                    childrenWithoutPushDownPredicate,
                    fullOuterTimeJoinDataTypeList);
            return generateLeftOuterTimeJoinOperator(
                leftChild,
                rightChild,
                childrenWithPushDownPredicate.size(),
                leftOuterJoinColumnIndexMap,
                IMeasurementSchema.getDataTypeList(measurementSchemas));
          }

          private Operator generateInnerTimeJoinOperator(
              List<Operator> operators, List<TSDataType> dataTypes) {
            if (operators.isEmpty()) {
              return null;
            }
            if (operators.size() == 1) {
              return operators.get(0);
            }
            Map<InputLocation, Integer> outputColumnMap = new HashMap<>();
            for (int i = 0; i < operators.size(); i++) {
              outputColumnMap.put(new InputLocation(i, 0), i);
            }
            Operator currentOperator =
                new InnerTimeJoinOperator(
                    operatorContext,
                    operators,
                    dataTypes,
                    node.getScanOrder() == Ordering.ASC
                        ? new AscTimeComparator()
                        : new DescTimeComparator(),
                    outputColumnMap);
            boolean addOffsetAndLimitOperatorAfterLeftChild =
                operators.size() > 1 && cannotPushDownConjuncts.isEmpty();
            if (addOffsetAndLimitOperatorAfterLeftChild) {
              if (node.getPushDownOffset() > 0) {
                currentOperator = getReuseOffsetOperator(currentOperator);
              }
              if (node.getPushDownLimit() > 0) {
                currentOperator = getReuseLimitOperator(currentOperator);
              }
            }
            return currentOperator;
          }

          private Operator generateLeftOuterTimeJoinOperator(
              Operator left,
              Operator right,
              int leftColumnCount,
              Map<InputLocation, Integer> outputColumnMap,
              List<TSDataType> dataTypes) {
            if (left == null) {
              return right;
            } else if (right == null) {
              return left;
            } else {
              return new TableLeftOuterTimeJoinOperator(
                  operatorContext,
                  left,
                  right,
                  leftColumnCount,
                  outputColumnMap,
                  dataTypes,
                  node.getScanOrder() == Ordering.ASC
                      ? new AscTimeComparator()
                      : new DescTimeComparator());
            }
          }

          private Operator getReuseOffsetOperator(Operator child) {
            this.reuseOffsetOperator =
                reuseOffsetOperator == null
                    ? new OffsetOperator(operatorContext, node.getPushDownOffset(), child)
                    : new OffsetOperator(reuseOffsetOperator, child);
            return this.reuseOffsetOperator;
          }

          private Operator getReuseLimitOperator(Operator child) {
            this.reuseLimitOperator =
                reuseLimitOperator == null
                    ? new LimitOperator(operatorContext, node.getPushDownLimit(), child)
                    : new LimitOperator(reuseLimitOperator, child);
            return this.reuseLimitOperator;
          }

          private Operator getFilterAndProjectOperator(Operator childOperator) {
            startCloseInternalOperator = childOperator;
            if (filterAndProjectOperator != null) {
              return new FilterAndProjectOperator(filterAndProjectOperator, childOperator);
            }
            List<TSDataType> inputDataTypeList = new ArrayList<>(fullColumnSchemas.size());
            Map<Symbol, List<InputLocation>> symbolInputLocationMap =
                new HashMap<>(fullColumnSchemas.size());
            for (int i = 0; i < fullColumnSchemas.size(); i++) {
              ColumnSchema columnSchema = fullColumnSchemas.get(i);
              symbolInputLocationMap
                  .computeIfAbsent(
                      new Symbol(symbolInputs.get(i).getName()), key -> new ArrayList<>())
                  .add(new InputLocation(0, i));
              inputDataTypeList.add(getTSDataType(columnSchema.getType()));
            }
            Expression combinedCannotPushDownPredicates =
                cannotPushDownConjuncts.isEmpty()
                    ? null
                    : IrUtils.combineConjuncts(cannotPushDownConjuncts);
            filterAndProjectOperator =
                (FilterAndProjectOperator)
                    DataNodeTableOperatorGenerator.this.constructFilterAndProjectOperator(
                        Optional.ofNullable(combinedCannotPushDownPredicates),
                        childOperator,
                        node.getOutputSymbols().stream()
                            .map(Symbol::toSymbolReference)
                            .toArray(Expression[]::new),
                        inputDataTypeList,
                        symbolInputLocationMap,
                        node.getPlanNodeId(),
                        context);
            return filterAndProjectOperator;
          }

          @Override
          public Operator getCurrentDeviceRootOperator() {
            return operator;
          }

          @Override
          public List<Operator> getCurrentDeviceDataSourceOperators() {
            return seriesScanOperators;
          }

          @Override
          public Operator getCurrentDeviceStartCloseOperator() {
            return startCloseInternalOperator == null ? operator : startCloseInternalOperator;
          }
        };

    return new DeviceIteratorScanOperator.TreeNonAlignedDeviceViewScanParameters(
        allSensors,
        operatorContext,
        measurementColumnNames,
        measurementSchemas,
        createDeviceEntrySource(node),
        deviceChildOperatorTreeGenerator);
  }

  private static class CommonTableScanOperatorParameters {

    List<Symbol> outputColumnNames;
    List<ColumnSchema> columnSchemas;
    List<Symbol> symbolInputs;
    int[] columnsIndexArray;
    Map<Symbol, ColumnSchema> columnSchemaMap;
    Map<Symbol, Integer> tagAndAttributeColumnsIndexMap;
    List<String> measurementColumnNames;
    Map<String, Integer> measurementColumnsIndexMap;
    String timeColumnName;
    List<IMeasurementSchema> measurementSchemas;
    List<Symbol> measurementSchemaIndex2Symbol;
    int measurementColumnCount;
    int idx;

    private CommonTableScanOperatorParameters(
        DeviceTableScanNode node,
        Map<String, String> fieldColumnsRenameMap,
        boolean keepNonOutputMeasurementColumns) {
      outputColumnNames = node.getOutputSymbols();
      int outputColumnCount =
          keepNonOutputMeasurementColumns ? node.getAssignments().size() : outputColumnNames.size();
      columnSchemas = new ArrayList<>(outputColumnCount);
      symbolInputs = new ArrayList<>(outputColumnCount);
      columnsIndexArray = new int[outputColumnCount];
      columnSchemaMap = node.getAssignments();
      this.tagAndAttributeColumnsIndexMap = node.getTagAndAttributeIndexMap();
      measurementColumnNames = new ArrayList<>();
      measurementColumnsIndexMap = new HashMap<>();
      measurementSchemas = new ArrayList<>();
      measurementSchemaIndex2Symbol = new ArrayList<>();
      measurementColumnCount = 0;
      idx = 0;

      boolean addedTimeColumn = false;
      for (Symbol columnName : outputColumnNames) {
        ColumnSchema schema =
            requireNonNull(
                columnSchemaMap.get(columnName),
                columnName + DataNodeQueryMessages.EXCEPTION_IS_NULL_97AAF381);

        symbolInputs.add(columnName);
        switch (schema.getColumnCategory()) {
          case TAG:
          case ATTRIBUTE:
            columnsIndexArray[idx++] =
                requireNonNull(
                    tagAndAttributeColumnsIndexMap.get(columnName),
                    columnName + DataNodeQueryMessages.EXCEPTION_IS_NULL_97AAF381);
            columnSchemas.add(schema);
            break;
          case FIELD:
            columnsIndexArray[idx++] = measurementColumnCount;
            measurementColumnCount++;

            String realMeasurementName =
                fieldColumnsRenameMap.getOrDefault(schema.getName(), schema.getName());

            measurementColumnNames.add(realMeasurementName);
            measurementSchemas.add(
                new MeasurementSchema(realMeasurementName, getTSDataType(schema.getType())));
            measurementSchemaIndex2Symbol.add(columnName);
            columnSchemas.add(schema);
            measurementColumnsIndexMap.put(columnName.getName(), measurementColumnCount - 1);
            break;
          case TIME:
            columnsIndexArray[idx++] = -1;
            columnSchemas.add(schema);
            timeColumnName = columnName.getName();
            addedTimeColumn = true;
            break;
          default:
            throw new IllegalArgumentException(
                String.format(
                    DataNodeQueryMessages.QUERY_EXCEPTION_UNEXPECTED_COLUMN_CATEGORY_S_6E60A44E,
                    schema.getColumnCategory()));
        }
      }
      Set<Symbol> outputSet = new HashSet<>(outputColumnNames);
      for (Map.Entry<Symbol, ColumnSchema> entry : node.getAssignments().entrySet()) {
        if (!outputSet.contains(entry.getKey()) && entry.getValue().getColumnCategory() == FIELD) {
          if (keepNonOutputMeasurementColumns) {
            columnSchemas.add(entry.getValue());
            columnsIndexArray[idx++] = measurementColumnCount;
            symbolInputs.add(entry.getKey());
          }
          measurementColumnCount++;
          String realMeasurementName =
              fieldColumnsRenameMap.getOrDefault(
                  entry.getValue().getName(), entry.getValue().getName());

          measurementColumnNames.add(realMeasurementName);
          measurementSchemas.add(
              new MeasurementSchema(
                  realMeasurementName, getTSDataType(entry.getValue().getType())));
          measurementSchemaIndex2Symbol.add(entry.getKey());
          measurementColumnsIndexMap.put(entry.getKey().getName(), measurementColumnCount - 1);
        } else if (entry.getValue().getColumnCategory() == TIME) {
          timeColumnName = entry.getKey().getName();
          // for non aligned series table view scan, here the time column will not be obtained
          // through this structure, but we need to ensure that the length of columnSchemas is
          // consistent with the length of columnsIndexArray
          if (keepNonOutputMeasurementColumns && !addedTimeColumn) {
            columnSchemas.add(entry.getValue());
            columnsIndexArray[idx++] = -1;
            symbolInputs.add(entry.getKey());
          }
        }
      }
    }
  }

  @Override
  public Operator visitTreeAlignedDeviceViewScan(
      TreeAlignedDeviceViewScanNode node, LocalExecutionPlanContext context) {
    QualifiedObjectName qualifiedObjectName = node.getQualifiedObjectName();
    TsTable tsTable =
        DataNodeTableCache.getInstance()
            .getTable(qualifiedObjectName.getDatabaseName(), qualifiedObjectName.getObjectName());
    IDeviceID.TreeDeviceIdColumnValueExtractor idColumnValueExtractor =
        createTreeDeviceIdColumnValueExtractor(DataNodeTreeViewSchemaUtils.getPrefixPath(tsTable));

    TopKRuntimeFilter topKRuntimeFilter = resolveTopKRuntimeFilterForDeviceScan(node, context);
    AbstractTableScanOperator.AbstractTableScanOperatorParameter parameter =
        constructAbstractTableScanOperatorParameter(
            node,
            context,
            TreeAlignedDeviceViewScanOperator.class.getSimpleName(),
            node.getMeasurementColumnNameMap(),
            tsTable.getCachedTableTTL(),
            topKRuntimeFilter);

    TreeAlignedDeviceViewScanOperator treeAlignedDeviceViewScanOperator =
        new TreeAlignedDeviceViewScanOperator(parameter, idColumnValueExtractor);

    addSource(
        treeAlignedDeviceViewScanOperator,
        context,
        node,
        parameter.measurementColumnNames,
        parameter.measurementSchemas,
        parameter.allSensors,
        TreeAlignedDeviceViewScanNode.class.getSimpleName());

    return treeAlignedDeviceViewScanOperator;
  }

  private void addSource(
      AbstractDataSourceOperator sourceOperator,
      LocalExecutionPlanContext context,
      DeviceTableScanNode node,
      List<String> measurementColumnNames,
      List<IMeasurementSchema> measurementSchemas,
      Set<String> allSensors,
      String planNodeName) {

    ((DataDriverContext) context.getDriverContext()).addSourceOperator(sourceOperator);

    if (sourceOperator.isBatchQueryDataSource()) {
      context.getDriverContext().setInputDriver(true);
      return;
    }

    for (int i = 0, size = node.getDeviceEntries().size(); i < size; i++) {
      DeviceEntry deviceEntry = node.getDeviceEntries().get(i);
      if (deviceEntry == null) {
        throw new IllegalStateException(
            String.format(
                DataNodeQueryMessages
                    .QUERY_EXCEPTION_DEVICE_ENTRIES_OF_INDEX_S_IN_S_IS_EMPTY_68D1DB60,
                i,
                planNodeName));
      }
      if (deviceEntry instanceof NonAlignedDeviceEntry) {
        for (IMeasurementSchema schema : measurementSchemas) {
          NonAlignedFullPath nonAlignedFullPath =
              new NonAlignedFullPath(deviceEntry.getDeviceID(), schema);
          ((DataDriverContext) context.getDriverContext()).addPath(nonAlignedFullPath);
        }
      } else {
        AlignedFullPath alignedPath =
            constructAlignedPath(
                deviceEntry, measurementColumnNames, measurementSchemas, allSensors);
        ((DataDriverContext) context.getDriverContext()).addPath(alignedPath);
      }
    }

    context.getDriverContext().setInputDriver(true);
  }

  private AbstractTableScanOperator.AbstractTableScanOperatorParameter
      constructAbstractTableScanOperatorParameter(
          DeviceTableScanNode node,
          LocalExecutionPlanContext context,
          String className,
          Map<String, String> fieldColumnsRenameMap,
          long viewTTL) {

    CommonTableScanOperatorParameters commonParameter =
        new CommonTableScanOperatorParameters(node, fieldColumnsRenameMap, false);
    List<IMeasurementSchema> measurementSchemas = commonParameter.measurementSchemas;
    List<String> measurementColumnNames = commonParameter.measurementColumnNames;
    List<ColumnSchema> columnSchemas = commonParameter.columnSchemas;
    int[] columnsIndexArray = commonParameter.columnsIndexArray;
    SeriesScanOptions seriesScanOptions =
        buildSeriesScanOptions(
            context,
            commonParameter.columnSchemaMap,
            measurementColumnNames,
            commonParameter.measurementColumnsIndexMap,
            commonParameter.timeColumnName,
            node.getTimePredicate(),
            node.getPushDownLimit(),
            node.getPushDownOffset(),
            node.isPushLimitToEachDevice(),
            node.getPushDownPredicate());
    seriesScanOptions.setTTLForTableView(viewTTL);
    seriesScanOptions.setIsTableViewForTreeModel(node instanceof TreeDeviceViewScanNode);

    OperatorContext operatorContext = addOperatorContext(context, node.getPlanNodeId(), className);

    int maxTsBlockLineNum = TSFileDescriptor.getInstance().getConfig().getMaxTsBlockLineNumber();
    if (context.getTypeProvider().getTemplatedInfo() != null) {
      maxTsBlockLineNum =
          (int)
              Math.min(
                  context.getTypeProvider().getTemplatedInfo().getLimitValue(), maxTsBlockLineNum);
    }

    Set<String> allSensors = new HashSet<>(measurementColumnNames);
    // for time column
    allSensors.add("");

    return new AbstractTableScanOperator.AbstractTableScanOperatorParameter(
        allSensors,
        operatorContext,
        node.getPlanNodeId(),
        columnSchemas,
        columnsIndexArray,
        node.getDeviceEntries(),
        node.getDeviceEntryCount(),
        createDeviceEntrySource(node),
        !(node instanceof ExternalTsFileScanNode),
        node.getScanOrder(),
        seriesScanOptions,
        measurementColumnNames,
        measurementSchemas,
        maxTsBlockLineNum);
  }

  private AbstractTableScanOperator.AbstractTableScanOperatorParameter
      constructAbstractTableScanOperatorParameter(
          DeviceTableScanNode node,
          LocalExecutionPlanContext context,
          String className,
          Map<String, String> fieldColumnsRenameMap,
          long viewTTL,
          TopKRuntimeFilter topKRuntimeFilter) {

    CommonTableScanOperatorParameters commonParameter =
        new CommonTableScanOperatorParameters(node, fieldColumnsRenameMap, false);
    List<IMeasurementSchema> measurementSchemas = commonParameter.measurementSchemas;
    List<String> measurementColumnNames = commonParameter.measurementColumnNames;
    List<ColumnSchema> columnSchemas = commonParameter.columnSchemas;
    int[] columnsIndexArray = commonParameter.columnsIndexArray;
    SeriesScanOptions seriesScanOptions =
        buildSeriesScanOptions(
            context,
            commonParameter.columnSchemaMap,
            measurementColumnNames,
            commonParameter.measurementColumnsIndexMap,
            commonParameter.timeColumnName,
            node.getTimePredicate(),
            node.getPushDownLimit(),
            node.getPushDownOffset(),
            node.isPushLimitToEachDevice(),
            node.getPushDownPredicate(),
            node,
            topKRuntimeFilter);
    seriesScanOptions.setTTLForTableView(viewTTL);
    seriesScanOptions.setIsTableViewForTreeModel(node instanceof TreeDeviceViewScanNode);

    OperatorContext operatorContext = addOperatorContext(context, node.getPlanNodeId(), className);

    int maxTsBlockLineNum = TSFileDescriptor.getInstance().getConfig().getMaxTsBlockLineNumber();
    if (context.getTypeProvider().getTemplatedInfo() != null) {
      maxTsBlockLineNum =
          (int)
              Math.min(
                  context.getTypeProvider().getTemplatedInfo().getLimitValue(), maxTsBlockLineNum);
    }

    Set<String> allSensors = new HashSet<>(measurementColumnNames);
    allSensors.add("");

    return new AbstractTableScanOperator.AbstractTableScanOperatorParameter(
        allSensors,
        operatorContext,
        node.getPlanNodeId(),
        columnSchemas,
        columnsIndexArray,
        node.getDeviceEntries(),
        node.getDeviceEntryCount(),
        createDeviceEntrySource(node),
        !(node instanceof ExternalTsFileScanNode),
        node.getScanOrder(),
        seriesScanOptions,
        measurementColumnNames,
        measurementSchemas,
        maxTsBlockLineNum);
  }

  private BatchDeviceEntrySource createDeviceEntrySource(DeviceTableScanNode node) {
    return node.getDeviceEntryDataSetHandle()
        .<BatchDeviceEntrySource>map(SegmentDeviceEntrySource::create)
        .orElseGet(() -> new InMemoryDeviceEntrySource(node.getDeviceEntries()));
  }

  private BatchDeviceEntrySource createAggregationDeviceEntrySource(AggregationTableScanNode node) {
    if (node.getDeviceEntryCount() == 0 && node.getGroupingKeys().isEmpty()) {
      return new InMemoryDeviceEntrySource(Collections.singletonList(null));
    }
    return createDeviceEntrySource(node);
  }

  // used for TableScanOperator
  private AbstractTableScanOperator.AbstractTableScanOperatorParameter
      constructAbstractTableScanOperatorParameter(
          DeviceTableScanNode node,
          LocalExecutionPlanContext context,
          TopKRuntimeFilter topKRuntimeFilter) {
    return constructAbstractTableScanOperatorParameter(
        node,
        context,
        TableScanOperator.class.getSimpleName(),
        Collections.emptyMap(),
        Long.MAX_VALUE,
        topKRuntimeFilter);
  }

  @Override
  public Operator visitTreeDeviceViewScan(
      TreeDeviceViewScanNode node, LocalExecutionPlanContext context) {
    if (node.getDeviceEntries().isEmpty() || node.getTreeDBName() == null) {
      OperatorContext operatorContext =
          addOperatorContext(
              context, node.getPlanNodeId(), EmptyDataOperator.class.getSimpleName());
      return new EmptyDataOperator(operatorContext);
    }
    throw new IllegalArgumentException(
        DataNodeQueryMessages.VALID_TREEDEVICEVIEWSCANNODE_IS_NOT_EXPECTED_HERE);
  }

  @Override
  public Operator visitDeviceTableScan(
      DeviceTableScanNode node, LocalExecutionPlanContext context) {
    TopKRuntimeFilter topKRuntimeFilter = resolveTopKRuntimeFilterForDeviceScan(node, context);

    AbstractTableScanOperator.AbstractTableScanOperatorParameter parameter =
        constructAbstractTableScanOperatorParameter(node, context, topKRuntimeFilter);

    TableScanOperator tableScanOperator = new TableScanOperator(parameter);

    context.getInstanceContext().collectTable(node.getQualifiedObjectName().getObjectName());
    addSource(
        tableScanOperator,
        context,
        node,
        parameter.measurementColumnNames,
        parameter.measurementSchemas,
        parameter.allSensors,
        DeviceTableScanNode.class.getSimpleName());

    return tableScanOperator;
  }

  @Override
  public Operator visitExternalTsFileScan(
      ExternalTsFileScanNode node, LocalExecutionPlanContext context) {
    if (node.getDeviceEntries().isEmpty()) {
      OperatorContext operatorContext =
          addOperatorContext(
              context, node.getPlanNodeId(), EmptyDataOperator.class.getSimpleName());
      return new EmptyDataOperator(operatorContext);
    }

    context.getInstanceContext().collectTable(node.getQualifiedObjectName().getObjectName());
    DataDriverContext dataDriverContext = (DataDriverContext) context.getDriverContext();
    dataDriverContext.setQueryDataSourceType(QueryDataSourceType.EXTERNAL_TSFILE_SCAN);
    dataDriverContext.setInputDriver(true);
    context
        .getInstanceContext()
        .addExternalTsFileQueryResource(node.getExternalTsFileQueryResource());

    if (node.isTreeDeviceScan()) {
      return createExternalTreeScan(node, context, dataDriverContext);
    }

    TopKRuntimeFilter topKRuntimeFilter = resolveTopKRuntimeFilterForDeviceScan(node, context);
    AbstractTableScanOperator.AbstractTableScanOperatorParameter parameter =
        constructAbstractTableScanOperatorParameter(
            node,
            context,
            ExternalTsFileTableScanOperator.class.getSimpleName(),
            Collections.emptyMap(),
            Long.MAX_VALUE,
            topKRuntimeFilter);

    AbstractTableScanOperator externalTsFileTableScanOperator =
        new ExternalTsFileTableScanOperator(parameter, node.getDeviceTaskPartitionIndex());

    dataDriverContext.addSourceOperator(externalTsFileTableScanOperator);
    return externalTsFileTableScanOperator;
  }

  private Operator createExternalTreeScan(
      ExternalTsFileScanNode node, LocalExecutionPlanContext context, DataDriverContext driver) {
    // A fragment for an external scan owns exactly one file resource. Tree readers must
    // apply tree modifications and omit timestamps with no selected values.
    context.getInstanceContext().setIgnoreAllNullRows(true);
    DeviceEntry device = node.getDeviceEntries().get(0);
    OperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), ExternalTsFileScanNode.class.getSimpleName());
    Map<String, String> measurementNames =
        node.getExternalTsFileQueryResource().getTreeMeasurementNames();
    if (node.getExternalTsFileQueryResource().isPairedTreeScan()) {
      return applyExternalTreeOffsetAndLimit(
          node,
          operatorContext,
          createPairedTreeScan(node, driver, device, operatorContext, measurementNames));
    }
    CommonTableScanOperatorParameters columns =
        new CommonTableScanOperatorParameters(node, measurementNames, false);
    Set<String> sensors = new HashSet<>(columns.measurementColumnNames);
    Filter timeFilter =
        node.getTimePredicate()
            .map(predicate -> registerTimeFilter(context, predicate))
            .orElse(null);
    List<TSDataType> types = IMeasurementSchema.getDataTypeList(columns.measurementSchemas);
    Operator result;
    if (device instanceof NonAlignedDeviceEntry) {
      List<Operator> scans = new ArrayList<>();
      for (IMeasurementSchema schema : columns.measurementSchemas) {
        SeriesScanOperator scan =
            new SeriesScanOperator(
                operatorContext,
                node.getPlanNodeId(),
                new NonAlignedFullPath(device.getDeviceID(), schema),
                node.getScanOrder(),
                treeFileScanOptions(timeFilter, sensors));
        driver.addSourceOperator(scan);
        scans.add(scan);
      }
      result =
          generateFullOuterTimeJoinOperator(operatorContext, node.getScanOrder(), scans, types);
    } else {
      sensors.add("");
      AlignedFullPath path =
          new AlignedFullPath(
              device.getDeviceID(),
              columns.measurementColumnNames,
              columns.measurementSchemas,
              sensors);
      AlignedSeriesScanOperator scan =
          new AlignedSeriesScanOperator(
              operatorContext,
              node.getPlanNodeId(),
              path,
              node.getScanOrder(),
              treeFileScanOptions(timeFilter, sensors),
              false,
              types,
              TSFileDescriptor.getInstance().getConfig().getMaxTsBlockLineNumber());
      driver.addSourceOperator(scan);
      result = scan;
    }
    return new TreeToTableViewAdaptorOperator(
        operatorContext,
        device,
        columns.columnsIndexArray,
        columns.columnSchemas,
        applyExternalTreeOffsetAndLimit(node, operatorContext, result),
        null);
  }

  private static Operator createPairedTreeScan(
      ExternalTsFileScanNode node,
      DataDriverContext driver,
      DeviceEntry device,
      OperatorContext context,
      Map<String, String> measurementNames) {
    List<Operator> scans = new ArrayList<>();
    List<TSDataType> types = new ArrayList<>();
    Set<String> sensors = new HashSet<>(measurementNames.values());
    if (!(device instanceof NonAlignedDeviceEntry)) {
      sensors.add("");
    }
    // Only value columns map to physical measurements. Keep the declared order, independent
    // of the projection above this scan. Each child reads exactly one series in ascending order.
    for (Symbol symbol : node.getOutputSymbols()) {
      ColumnSchema column = node.getAssignments().get(symbol);
      String name = measurementNames.get(column.getName());
      if (name == null) {
        continue;
      }
      TSDataType type = getTSDataType(column.getType());
      types.add(type);
      MeasurementSchema schema = new MeasurementSchema(name, type);
      AbstractDataSourceOperator scan;
      if (device instanceof NonAlignedDeviceEntry) {
        scan =
            new SeriesScanOperator(
                context,
                node.getPlanNodeId(),
                new NonAlignedFullPath(device.getDeviceID(), schema),
                Ordering.ASC,
                treeFileScanOptions(null, sensors));
      } else {
        scan =
            new AlignedSeriesScanOperator(
                context,
                node.getPlanNodeId(),
                new AlignedFullPath(device.getDeviceID(), List.of(name), List.of(schema), sensors),
                Ordering.ASC,
                treeFileScanOptions(null, sensors),
                false,
                List.of(type),
                TSFileDescriptor.getInstance().getConfig().getMaxTsBlockLineNumber());
      }
      driver.addSourceOperator(scan);
      scans.add(scan);
    }
    return new PairedSeriesScanOperator(context, scans, types);
  }

  private static Operator applyExternalTreeOffsetAndLimit(
      ExternalTsFileScanNode node, OperatorContext operatorContext, Operator result) {
    if (node.getPushDownOffset() > 0) {
      result = new OffsetOperator(operatorContext, node.getPushDownOffset(), result);
    }
    if (node.getPushDownLimit() > 0) {
      result = new LimitOperator(operatorContext, node.getPushDownLimit(), result);
    }
    return result;
  }

  private static SeriesScanOptions treeFileScanOptions(Filter timeFilter, Set<String> sensors) {
    SeriesScanOptions.Builder builder = new SeriesScanOptions.Builder();
    if (timeFilter != null) {
      builder.withGlobalTimeFilter(timeFilter.copy());
    }
    builder.withAllSensors(sensors);
    return builder.build();
  }

  private static Operator generateFullOuterTimeJoinOperator(
      OperatorContext operatorContext,
      Ordering order,
      List<Operator> operators,
      List<TSDataType> dataTypes) {
    if (operators.isEmpty()) {
      return null;
    }
    if (operators.size() == 1) {
      return operators.get(0);
    }
    List<ColumnMerger> columnMergers = new ArrayList<>(operators.size());
    for (int i = 0; i < operators.size(); i++) {
      columnMergers.add(
          new SingleColumnMerger(
              new InputLocation(i, 0),
              order == Ordering.ASC ? new AscTimeComparator() : new DescTimeComparator()));
    }
    return new FullOuterTimeJoinOperator(
        operatorContext,
        operators,
        order,
        dataTypes,
        columnMergers,
        order == Ordering.ASC ? new AscTimeComparator() : new DescTimeComparator());
  }

  private SeriesScanOptions.Builder getSeriesScanOptionsBuilder(
      LocalExecutionPlanContext context, @Nonnull Expression timePredicate) {
    return new SeriesScanOptions.Builder()
        .withGlobalTimeFilter(registerTimeFilter(context, timePredicate).copy());
  }

  private Filter registerTimeFilter(LocalExecutionPlanContext context, Expression timePredicate) {
    Filter timeFilter =
        timePredicate.accept(
            new ConvertPredicateToTimeFilterVisitor(
                context.getZoneId(), TimestampPrecisionUtils.currPrecision),
            null);
    context.getDriverContext().getFragmentInstanceContext().setTimeFilterForTableModel(timeFilter);
    // Register once per scan and give each series its own copy of the stateful filter.
    return timeFilter;
  }

  @Override
  public Operator visitInformationSchemaTableScan(
      final InformationSchemaTableScanNode node, final LocalExecutionPlanContext context) {
    final OperatorContext operatorContext =
        addOperatorContext(
            context,
            node.getPlanNodeId(),
            InformationSchemaTableScanOperator.class.getSimpleName());

    final List<TSDataType> dataTypes =
        node.getOutputSymbols().stream()
            .map(symbol -> getTSDataType(context.getTypeProvider().getTableModelType(symbol)))
            .collect(Collectors.toList());

    return new InformationSchemaTableScanOperator(
        operatorContext,
        node.getPlanNodeId(),
        getSupplier(operatorContext, dataTypes, getSessionInfo(context).getUserEntity(), node));
  }

  @Override
  public Operator visitCountMerge(
      final CountSchemaMergeNode node, final LocalExecutionPlanContext context) {
    final OperatorContext operatorContext =
        addOperatorContext(context, node.getPlanNodeId(), CountMergeOperator.class.getSimpleName());
    final List<Operator> children = new ArrayList<>(node.getChildren().size());
    for (final PlanNode child : node.getChildren()) {
      children.add(this.process(child, context));
    }
    return new CountMergeOperator(operatorContext, children);
  }

  @Override
  public Operator visitTableDeviceFetch(
      final TableDeviceFetchNode node, final LocalExecutionPlanContext context) {
    final OperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), SchemaQueryScanOperator.class.getSimpleName());
    return new SchemaQueryScanOperator<>(
        node.getPlanNodeId(),
        operatorContext,
        SchemaSourceFactory.getTableDeviceFetchSource(
            node.getDatabase(),
            node.getTableName(),
            node.getDeviceIdList(),
            node.getColumnHeaderList()));
  }

  @Override
  public Operator visitTableDeviceQueryScan(
      final TableDeviceQueryScanNode node, final LocalExecutionPlanContext context) {
    // Query scan use filterNode directly
    final TsTable table =
        DataNodeTableCache.getInstance().getTable(node.getDatabase(), node.getTableName());
    final SchemaQueryScanOperator<IDeviceSchemaInfo> operator =
        new SchemaQueryScanOperator<>(
            node.getPlanNodeId(),
            addOperatorContext(
                context, node.getPlanNodeId(), SchemaQueryScanOperator.class.getSimpleName()),
            SchemaSourceFactory.getTableDeviceQuerySource(
                node.getDatabase(),
                table,
                node.getTagDeterminedFilterList(),
                node.getColumnHeaderList(),
                node.getColumnHeaderList().stream()
                    .map(columnHeader -> table.getColumnSchema(columnHeader.getColumnName()))
                    .collect(Collectors.toList()),
                null,
                node.isNeedAligned()));
    operator.setLimit(node.getLimit());
    return operator;
  }

  @Override
  public Operator visitTableDeviceQueryCount(
      final TableDeviceQueryCountNode node, final LocalExecutionPlanContext context) {
    final String database = node.getDatabase();
    final TsTable table = DataNodeTableCache.getInstance().getTable(database, node.getTableName());
    final List<TsTableColumnSchema> columnSchemaList =
        node.getColumnHeaderList().stream()
            .map(columnHeader -> table.getColumnSchema(columnHeader.getColumnName()))
            .collect(Collectors.toList());

    // In "count" we have to reuse filter operator per "next"
    final List<LeafColumnTransformer> filterLeafColumnTransformerList = new ArrayList<>();
    return new SchemaCountOperator<>(
        node.getPlanNodeId(),
        addOperatorContext(
            context, node.getPlanNodeId(), SchemaCountOperator.class.getSimpleName()),
        SchemaSourceFactory.getTableDeviceQuerySource(
            database,
            table,
            node.getTagDeterminedFilterList(),
            node.getColumnHeaderList(),
            columnSchemaList,
            Objects.nonNull(node.getTagFuzzyPredicate())
                ? new DevicePredicateFilter(
                    filterLeafColumnTransformerList,
                    new ColumnTransformerBuilder()
                        .process(
                            node.getTagFuzzyPredicate(),
                            new ColumnTransformerBuilder.Context(
                                getSessionInfo(context),
                                filterLeafColumnTransformerList,
                                makeLayout(Collections.singletonList(node)),
                                new HashMap<>(),
                                ImmutableMap.of(),
                                ImmutableList.of(),
                                ImmutableList.of(),
                                0,
                                context.getTypeProvider(),
                                metadata,
                                context.getMemoryReservationManager(),
                                getFragmentInstanceId(context),
                                getQueryId(context),
                                getOuterQueryDeadlineMs(context),
                                getIoTDBLocalFactory(context))),
                    columnSchemaList,
                    database,
                    table)
                : null,
            false));
  }

  @Override
  public Operator visitAggregationTreeDeviceViewScan(
      AggregationTreeDeviceViewScanNode node, LocalExecutionPlanContext context) {
    throw new UnsupportedOperationException(
        DataNodeQueryMessages
            .QUERY_EXCEPTION_THE_AGGREGATIONTREEDEVICEVIEWSCANNODE_SHOULD_HAS_BEEN_TRANSFERRED_76A35037);
  }

  @Override
  public Operator visitAlignedAggregationTreeDeviceViewScan(
      AlignedAggregationTreeDeviceViewScanNode node, LocalExecutionPlanContext context) {
    QualifiedObjectName qualifiedObjectName = node.getQualifiedObjectName();
    TsTable tsTable =
        DataNodeTableCache.getInstance()
            .getTable(qualifiedObjectName.getDatabaseName(), qualifiedObjectName.getObjectName());
    IDeviceID.TreeDeviceIdColumnValueExtractor idColumnValueExtractor =
        createTreeDeviceIdColumnValueExtractor(DataNodeTreeViewSchemaUtils.getPrefixPath(tsTable));

    AbstractAggTableScanOperator.AbstractAggTableScanOperatorParameter parameter =
        constructAbstractAggTableScanOperatorParameter(
            node,
            context,
            TreeAlignedDeviceViewAggregationScanOperator.class.getSimpleName(),
            node.getMeasurementColumnNameMap(),
            tsTable.getCachedTableTTL());

    TreeAlignedDeviceViewAggregationScanOperator treeAlignedDeviceViewAggregationScanOperator =
        new TreeAlignedDeviceViewAggregationScanOperator(parameter, idColumnValueExtractor);

    addSource(
        treeAlignedDeviceViewAggregationScanOperator,
        context,
        node,
        parameter.getMeasurementColumnNames(),
        parameter.getMeasurementSchemas(),
        parameter.getAllSensors(),
        AlignedAggregationTreeDeviceViewScanNode.class.getSimpleName());
    return treeAlignedDeviceViewAggregationScanOperator;
  }

  @Override
  public Operator visitNonAlignedAggregationTreeDeviceViewScan(
      NonAlignedAggregationTreeDeviceViewScanNode node, LocalExecutionPlanContext context) {
    QualifiedObjectName qualifiedObjectName = node.getQualifiedObjectName();
    TsTable tsTable =
        DataNodeTableCache.getInstance()
            .getTable(qualifiedObjectName.getDatabaseName(), qualifiedObjectName.getObjectName());
    ensureFieldColumnForTreeNonAlignedDeviceViewScan(node, tsTable);
    IDeviceID.TreeDeviceIdColumnValueExtractor idColumnValueExtractor =
        createTreeDeviceIdColumnValueExtractor(DataNodeTreeViewSchemaUtils.getPrefixPath(tsTable));

    AbstractAggTableScanOperator.AbstractAggTableScanOperatorParameter parameter =
        constructAbstractAggTableScanOperatorParameter(
            node,
            context,
            TreeNonAlignedDeviceViewAggregationScanOperator.class.getSimpleName(),
            node.getMeasurementColumnNameMap(),
            tsTable.getCachedTableTTL());

    // construct source operator (generator)
    TreeNonAlignedDeviceViewScanNode scanNode =
        new TreeNonAlignedDeviceViewScanNode(
            node.getPlanNodeId(),
            node.getQualifiedObjectName(),
            // the outputSymbols of TreeNonAlignedDeviceViewAggregationScanOperator is not equals
            // with TreeNonAlignedDeviceViewScanNode
            parameter.getOutputSymbols(),
            node.getAssignments(),
            node.getDeviceEntries(),
            node.getTagAndAttributeIndexMap(),
            node.getScanOrder(),
            node.getTimePredicate().orElse(null),
            node.getPushDownPredicate(),
            node.getPushDownLimit(),
            node.getPushDownOffset(),
            node.isPushLimitToEachDevice(),
            true,
            node.getTreeDBName(),
            node.getMeasurementColumnNameMap());
    node.copyDeviceEntryDataSetTo(scanNode);

    if (!ensureFieldColumnForTreeNonAlignedDeviceViewScan(scanNode, tsTable)
        || node.getDeviceEntryCount() == 0) {
      return new EmptyDataOperator(
          addOperatorContext(
              context, node.getPlanNodeId(), EmptyDataOperator.class.getSimpleName()));
    }

    DeviceIteratorScanOperator.TreeNonAlignedDeviceViewScanParameters scanParameter =
        constructTreeNonAlignedDeviceViewScanOperatorParameter(
            scanNode,
            context,
            TreeNonAlignedDeviceViewScanNode.class.getSimpleName(),
            scanNode.getMeasurementColumnNameMap(),
            idColumnValueExtractor,
            tsTable.getCachedTableTTL());
    TreeNonAlignedDeviceViewAggregationScanOperator aggTableScanOperator =
        new TreeNonAlignedDeviceViewAggregationScanOperator(
            parameter, idColumnValueExtractor, scanParameter.generator);

    addSource(
        aggTableScanOperator,
        context,
        node,
        parameter.getMeasurementColumnNames(),
        parameter.getMeasurementSchemas(),
        parameter.getAllSensors(),
        NonAlignedAggregationTreeDeviceViewScanNode.class.getSimpleName());
    return aggTableScanOperator;
  }

  private boolean ensureFieldColumnForTreeNonAlignedDeviceViewScan(
      DeviceTableScanNode node, TsTable tsTable) {
    for (ColumnSchema columnSchema : node.getAssignments().values()) {
      if (columnSchema.getColumnCategory() == FIELD) {
        return true;
      }
    }

    Map<Symbol, ColumnSchema> newAssignments = new LinkedHashMap<>(node.getAssignments());
    boolean containsFieldColumn = false;
    for (TsTableColumnSchema columnSchema : tsTable.getColumnList()) {
      if (columnSchema.getColumnCategory() == FIELD) {
        newAssignments.put(
            new Symbol(columnSchema.getColumnName()),
            new ColumnSchema(
                columnSchema.getColumnName(),
                TypeFactory.getType(columnSchema.getDataType()),
                false,
                columnSchema.getColumnCategory()));
        containsFieldColumn = true;
      }
    }
    node.setAssignments(newAssignments);
    return containsFieldColumn;
  }

  private AbstractAggTableScanOperator.AbstractAggTableScanOperatorParameter
      constructAbstractAggTableScanOperatorParameter(
          AggregationTableScanNode node,
          LocalExecutionPlanContext context,
          String className,
          Map<String, String> fieldColumnsRenameMap,
          long tableViewTTL) {

    List<String> measurementColumnNames = new ArrayList<>();
    List<IMeasurementSchema> measurementSchemas = new ArrayList<>();
    Map<String, Integer> measurementColumnsIndexMap = new HashMap<>();

    List<TableAggregator> aggregators = new ArrayList<>(node.getAggregations().size());
    List<Integer> aggregatorInputChannels =
        new ArrayList<>(
            (int)
                node.getAggregations().values().stream()
                    .mapToLong(aggregation -> aggregation.getArguments().size())
                    .sum());
    int aggDistinctArgumentCount =
        (int)
            node.getAggregations().values().stream()
                .flatMap(aggregation -> aggregation.getArguments().stream())
                .map(Symbol::from)
                .distinct()
                .count();
    List<ColumnSchema> aggColumnSchemas = new ArrayList<>(aggDistinctArgumentCount);
    Map<Symbol, Integer> aggColumnLayout = new HashMap<>(aggDistinctArgumentCount);
    int[] aggColumnsIndexArray = new int[aggDistinctArgumentCount];

    List<Symbol> outputSymbols = new ArrayList<>();

    String timeColumnName = null;
    int channel = 0;
    int measurementColumnCount = 0;
    for (Map.Entry<Symbol, AggregationNode.Aggregation> entry : node.getAggregations().entrySet()) {
      for (Expression argument : entry.getValue().getArguments()) {
        Symbol symbol = Symbol.from(argument);
        ColumnSchema schema =
            requireNonNull(
                node.getAssignments().get(symbol),
                symbol + DataNodeQueryMessages.EXCEPTION_IS_NULL_97AAF381);
        if (!aggColumnLayout.containsKey(symbol)) {
          switch (schema.getColumnCategory()) {
            case TAG:
            case ATTRIBUTE:
              aggColumnsIndexArray[channel] =
                  requireNonNull(
                      node.getTagAndAttributeIndexMap().get(symbol),
                      symbol + DataNodeQueryMessages.EXCEPTION_IS_NULL_97AAF381);
              break;
            case FIELD:
              aggColumnsIndexArray[channel] = measurementColumnCount;
              measurementColumnCount++;
              String realMeasurementName =
                  fieldColumnsRenameMap.getOrDefault(schema.getName(), schema.getName());
              measurementColumnNames.add(realMeasurementName);
              measurementSchemas.add(
                  new MeasurementSchema(realMeasurementName, getTSDataType(schema.getType())));
              measurementColumnsIndexMap.put(symbol.getName(), measurementColumnCount - 1);
              outputSymbols.add(symbol);
              break;
            case TIME:
              aggColumnsIndexArray[channel] = -1;
              timeColumnName = symbol.getName();
              break;
            default:
              throw new IllegalArgumentException(
                  String.format(
                      DataNodeQueryMessages.QUERY_EXCEPTION_UNEXPECTED_COLUMN_CATEGORY_S_6E60A44E,
                      schema.getColumnCategory()));
          }

          aggColumnSchemas.add(schema);
          aggregatorInputChannels.add(channel);
          aggColumnLayout.put(symbol, channel++);
        } else {
          aggregatorInputChannels.add(aggColumnLayout.get(symbol));
        }
      }
    }

    for (Map.Entry<Symbol, ColumnSchema> entry : node.getAssignments().entrySet()) {
      if (!aggColumnLayout.containsKey(entry.getKey())
          && entry.getValue().getColumnCategory() == FIELD) {
        measurementColumnCount++;
        String realMeasurementName =
            fieldColumnsRenameMap.getOrDefault(
                entry.getValue().getName(), entry.getValue().getName());
        measurementColumnNames.add(realMeasurementName);
        measurementSchemas.add(
            new MeasurementSchema(realMeasurementName, getTSDataType(entry.getValue().getType())));
        measurementColumnsIndexMap.put(entry.getKey().getName(), measurementColumnCount - 1);
      } else if (entry.getValue().getColumnCategory() == TIME) {
        timeColumnName = entry.getKey().getName();
      }
    }

    boolean[] ret = checkStatisticAndScanOrder(node, timeColumnName);
    boolean canUseStatistic = ret[0];
    boolean scanAscending = ret[1];

    for (Map.Entry<Symbol, AggregationNode.Aggregation> entry : node.getAggregations().entrySet()) {
      aggregators.add(
          buildAggregator(
              aggColumnLayout,
              entry.getKey(),
              entry.getValue(),
              node.getStep(),
              context.getTypeProvider(),
              scanAscending,
              true,
              timeColumnName,
              measurementColumnsIndexMap.keySet(),
              context.getMemoryReservationManager(),
              context));
    }

    ITableTimeRangeIterator timeRangeIterator = null;
    List<ColumnSchema> groupingKeySchemas = null;
    int[] groupingKeyIndex = null;
    if (!node.getGroupingKeys().isEmpty()) {
      groupingKeySchemas = new ArrayList<>(node.getGroupingKeys().size());
      groupingKeyIndex = new int[node.getGroupingKeys().size()];
      for (int i = 0; i < node.getGroupingKeys().size(); i++) {
        Symbol groupingKey = node.getGroupingKeys().get(i);

        if (node.getTagAndAttributeIndexMap().containsKey(groupingKey)) {
          groupingKeySchemas.add(node.getAssignments().get(groupingKey));
          groupingKeyIndex[i] = node.getTagAndAttributeIndexMap().get(groupingKey);
        } else {
          if (node.getProjection() != null
              && !node.getProjection().getMap().isEmpty()
              && node.getProjection().contains(groupingKey)) {
            FunctionCall dateBinFunc = (FunctionCall) node.getProjection().get(groupingKey);
            List<Expression> arguments = dateBinFunc.getArguments();
            DateBinFunctionColumnTransformer dateBinTransformer =
                new DateBinFunctionColumnTransformer(
                    TIMESTAMP,
                    ((LongLiteral) arguments.get(0)).getParsedValue(),
                    ((LongLiteral) arguments.get(1)).getParsedValue(),
                    null,
                    ((LongLiteral) arguments.get(3)).getParsedValue(),
                    dateBinFunc.getTimeZone().orElseGet(context::getZoneId),
                    dateBinFunc.getTimeZone().isPresent());
            timeRangeIterator = new TableDateBinTimeRangeIterator(dateBinTransformer);
          } else {
            throw new IllegalStateException(
                DataNodeQueryMessages
                    .QUERY_EXCEPTION_GROUPING_KEY_MUST_BE_ID_OR_ATTRIBUTE_IN_AGGREGATIONTABLESCAN_7B592AE6);
          }
        }
      }
    }
    if (timeRangeIterator == null) {
      if (node.getGroupingKeys().isEmpty()) {
        // global aggregation, has no group by, output init value if no data
        timeRangeIterator =
            new TableSingleTimeWindowIterator(new TimeRange(Long.MIN_VALUE, Long.MAX_VALUE));
      } else {
        // aggregation with group by, only has data the result will not be empty
        timeRangeIterator = new TableSingleTimeWindowIterator();
      }
    }

    final OperatorContext operatorContext =
        addOperatorContext(context, node.getPlanNodeId(), className);
    SeriesScanOptions seriesScanOptions =
        buildSeriesScanOptions(
            context,
            node.getAssignments(),
            measurementColumnNames,
            measurementColumnsIndexMap,
            timeColumnName,
            node.getTimePredicate(),
            node.getPushDownLimit(),
            node.getPushDownOffset(),
            node.isPushLimitToEachDevice(),
            node.getPushDownPredicate());
    seriesScanOptions.setTTLForTableView(tableViewTTL);
    seriesScanOptions.setIsTableViewForTreeModel(node instanceof AggregationTreeDeviceViewScanNode);

    Set<String> allSensors = new HashSet<>(measurementColumnNames);
    allSensors.add(""); // for time column
    context.getDriverContext().setInputDriver(true);

    return new AbstractAggTableScanOperator.AbstractAggTableScanOperatorParameter(
        node.getPlanNodeId(),
        operatorContext,
        aggColumnSchemas,
        aggColumnsIndexArray,
        node.getDeviceEntries(),
        node.getDeviceEntryCount(),
        createAggregationDeviceEntrySource(node),
        !(node instanceof ExternalTsFileAggregationScanNode),
        seriesScanOptions,
        measurementColumnNames,
        allSensors,
        measurementSchemas,
        aggregators,
        groupingKeySchemas,
        groupingKeyIndex,
        timeRangeIterator,
        scanAscending,
        canUseStatistic,
        aggregatorInputChannels,
        timeColumnName,
        outputSymbols);
  }

  // used for AggregationTableScanNode
  private AbstractAggTableScanOperator.AbstractAggTableScanOperatorParameter
      constructAbstractAggTableScanOperatorParameter(
          AggregationTableScanNode node, LocalExecutionPlanContext context) {
    return constructAbstractAggTableScanOperatorParameter(
        node,
        context,
        AbstractAggTableScanOperator.class.getSimpleName(),
        Collections.emptyMap(),
        Long.MAX_VALUE);
  }

  @Override
  public Operator visitAggregationTableScan(
      AggregationTableScanNode node, LocalExecutionPlanContext context) {

    AbstractAggTableScanOperator.AbstractAggTableScanOperatorParameter parameter =
        constructAbstractAggTableScanOperatorParameter(node, context);

    // When the device set resolves to zero devices AND there are no grouping
    // keys (e.g. a global last/last_by over a device that was never written),
    // fall back to the default aggregation operator, which already emits the
    // single all-NULL row required for a global aggregation over empty input.
    // The last-cache optimization has no device to read and would otherwise
    // emit zero rows. A GROUP BY over an empty device set is intentionally left
    // on the last-cache path, which already (correctly) returns zero rows.
    OptimizeType optimizeType =
        node.getDeviceEntryCount() == 0 && node.getGroupingKeys().isEmpty()
            ? OptimizeType.NOOP
            : canUseLastCacheOptimize(
                parameter.getTableAggregators(), node, parameter.getTimeColumnName());
    if (optimizeType != OptimizeType.NOOP) {
      return constructLastQueryAggTableScanOperator(
          node, parameter, optimizeType == OptimizeType.LAST_ROW, context);
    } else {
      DefaultAggTableScanOperator aggTableScanOperator = new DefaultAggTableScanOperator(parameter);

      context.getInstanceContext().collectTable(node.getQualifiedObjectName().getObjectName());
      addSource(
          aggTableScanOperator,
          context,
          node,
          parameter.getMeasurementColumnNames(),
          parameter.getMeasurementSchemas(),
          parameter.getAllSensors(),
          AggregationTableScanNode.class.getSimpleName());
      return aggTableScanOperator;
    }
  }

  @Override
  public Operator visitExternalTsFileAggregationScan(
      ExternalTsFileAggregationScanNode node, LocalExecutionPlanContext context) {
    AbstractAggTableScanOperator.AbstractAggTableScanOperatorParameter parameter =
        constructAbstractAggTableScanOperatorParameter(node, context);

    ExternalTsFileAggTableScanOperator aggTableScanOperator =
        new ExternalTsFileAggTableScanOperator(parameter, node.getDeviceTaskPartitionIndex());

    context.getInstanceContext().collectTable(node.getQualifiedObjectName().getObjectName());
    addSource(
        aggTableScanOperator,
        context,
        node,
        parameter.getMeasurementColumnNames(),
        parameter.getMeasurementSchemas(),
        parameter.getAllSensors(),
        ExternalTsFileAggregationScanNode.class.getSimpleName());

    DataDriverContext dataDriverContext = (DataDriverContext) context.getDriverContext();
    dataDriverContext.setQueryDataSourceType(QueryDataSourceType.EXTERNAL_TSFILE_SCAN);
    context
        .getInstanceContext()
        .addExternalTsFileQueryResource(node.getExternalTsFileQueryResource());

    return aggTableScanOperator;
  }

  private LastQueryAggTableScanOperator constructLastQueryAggTableScanOperator(
      AggregationTableScanNode node,
      AbstractAggTableScanOperator.AbstractAggTableScanOperatorParameter parameter,
      boolean isLastRowOptimize,
      LocalExecutionPlanContext context) {
    // Last Query intentionally materializes every segment while building the operator tree. The
    // resulting cached and uncached device lists are retained in memory, and the uncached devices
    // are scanned through the shared query data source below.
    List<Integer> hitCachesIndexes = new ArrayList<>();
    List<Pair<OptionalLong, TsPrimitiveType[]>> lastRowCacheResults = null;
    List<TimeValuePair[]> lastValuesCacheResults = null;
    List<DeviceEntry> cachedDeviceEntries = new ArrayList<>();
    List<DeviceEntry> unCachedDeviceEntries = new ArrayList<>();
    long tableTTL =
        DataNodeTTLCache.getInstance()
            .getTTLForTable(
                node.getQualifiedObjectName().getDatabaseName(),
                node.getQualifiedObjectName().getObjectName());
    Filter updateTimeFilter =
        updateFilterUsingTTL(parameter.getSeriesScanOptions().getGlobalTimeFilter(), tableTTL);
    if (isLastRowOptimize) {
      lastRowCacheResults = new ArrayList<>();
      final QualifiedObjectName tableName = node.getQualifiedObjectName();
      final String databaseName = tableName.getDatabaseName();
      final Map<DeviceEntry, Integer> deviceCountMap = node.getDeviceCountMap();
      final DataNodeQueryContext queryContext = context.dataNodeQueryContext;
      // The coordination below only matters for a query that may put the last cache back.
      // Otherwise the scan never touches the cache, so there is nothing to coordinate.
      final boolean needUpdateCache =
          LastQueryUtil.needUpdateCache(parameter.getSeriesScanOptions().getGlobalTimeFilter());
      final boolean lastCacheEnabled =
          TableDeviceSchemaCache.getInstance()
              .isLastCacheEnabled(databaseName, tableName.getObjectName());
      // last cache updateColumns need to put "" as time column
      String[] updateColumns = new String[parameter.getMeasurementColumnNames().size() + 1];
      updateColumns[0] = "";
      for (int j = 1; j < updateColumns.length; j++) {
        updateColumns[j] = parameter.getMeasurementColumnNames().get(j - 1);
      }

      int deviceIndex = 0;
      try (BatchDeviceEntrySource deviceEntrySource = createDeviceEntrySource(node)) {
        while (deviceEntrySource.hasNextBatch()) {
          for (DeviceEntry deviceEntry : deviceEntrySource.nextBatch()) {
            int i = deviceIndex++;
            final boolean deviceInMultiRegion =
                deviceCountMap != null && deviceCountMap.containsKey(deviceEntry);
            final Optional<Pair<OptionalLong, TsPrimitiveType[]>> lastByResult;
            if (needUpdateCache && deviceInMultiRegion && queryContext != null) {
              // See accessDeviceLastCache: the first fragment instance to reach the device
              // decides whether this attempt serves it from the cache or scans all its regions.
              lastByResult =
                  queryContext.accessDeviceLastCache(
                      tableName,
                      deviceEntry,
                      deviceCountMap.get(deviceEntry),
                      () ->
                          getLastRowCacheResult(
                              databaseName,
                              deviceEntry,
                              parameter.getMeasurementColumnNames(),
                              updateTimeFilter),
                      lastCacheEnabled
                          ? () ->
                              declareLastCacheForScan(
                                  tableName, queryContext, deviceEntry, updateColumns)
                          : () -> {});
            } else {
              lastByResult =
                  getLastRowCacheResult(
                      databaseName,
                      deviceEntry,
                      parameter.getMeasurementColumnNames(),
                      updateTimeFilter);
            }

            if (lastByResult.isPresent()) {
              hitCachesIndexes.add(i);
              lastRowCacheResults.add(lastByResult.get());
              cachedDeviceEntries.add(deviceEntry);
              continue;
            }

            AlignedFullPath alignedPath =
                constructAlignedPath(
                    deviceEntry,
                    parameter.getMeasurementColumnNames(),
                    parameter.getMeasurementSchemas(),
                    parameter.getAllSensors());
            ((DataDriverContext) context.getDriverContext()).addPath(alignedPath);
            unCachedDeviceEntries.add(deviceEntry);
            // A single-region device is written back directly by its scan operator, which needs
            // the declaration to create the entry. Multi-region devices are declared inside
            // accessDeviceLastCache, and a device already served from the cache by a sibling
            // instance is never declared again.
            if (needUpdateCache && !deviceInMultiRegion && lastCacheEnabled) {
              declareLastCacheForScan(tableName, queryContext, deviceEntry, updateColumns);
            }
          }
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    } else {
      // LAST_VALUES optimize
      lastValuesCacheResults = new ArrayList<>();
      final QualifiedObjectName tableName = node.getQualifiedObjectName();
      final String databaseName = tableName.getDatabaseName();
      final Map<DeviceEntry, Integer> deviceCountMap = node.getDeviceCountMap();
      final DataNodeQueryContext queryContext = context.dataNodeQueryContext;
      final boolean needUpdateCache =
          LastQueryUtil.needUpdateCache(parameter.getSeriesScanOptions().getGlobalTimeFilter());
      final boolean lastCacheEnabled =
          TableDeviceSchemaCache.getInstance()
              .isLastCacheEnabled(databaseName, tableName.getObjectName());
      int measurementSize = parameter.getMeasurementColumnNames().size();
      // We don't init time if the last cache will not be updated in process of operator
      boolean needInitTime =
          parameter.getTableAggregators().stream()
              .anyMatch(
                  aggregator ->
                      aggregator.getAccumulator() instanceof LastDescAccumulator
                          && !((LastDescAccumulator) aggregator.getAccumulator())
                              .isMeasurementColumn());
      // When we need last cache of Time column if:
      // 1. query is group by (we need last cache of Time to help judge if there is no data in
      // device)
      // 2. last(time), last(device) or last(attribute) occurs
      boolean needTime = !node.getGroupingKeys().isEmpty() || needInitTime;
      String[] targetColumns;

      if (needTime) {
        targetColumns = new String[measurementSize + 1];
        // put time column in the last for convenience of later processing
        targetColumns[targetColumns.length - 1] = "";
      } else {
        targetColumns = new String[measurementSize];
      }

      for (int j = 0; j < measurementSize; j++) {
        targetColumns[j] = parameter.getMeasurementColumnNames().get(j);
      }
      final String[] declaredColumns =
          needInitTime || node.getGroupingKeys().isEmpty()
              ? targetColumns
              : Arrays.copyOfRange(targetColumns, 0, targetColumns.length - 1);

      int deviceIndex = 0;
      try (BatchDeviceEntrySource deviceEntrySource = createDeviceEntrySource(node)) {
        while (deviceEntrySource.hasNextBatch()) {
          for (DeviceEntry deviceEntry : deviceEntrySource.nextBatch()) {
            int i = deviceIndex++;
            final boolean deviceInMultiRegion =
                deviceCountMap != null && deviceCountMap.containsKey(deviceEntry);
            final Optional<TimeValuePair[]> lastResult;
            if (needUpdateCache && deviceInMultiRegion && queryContext != null) {
              // See the LAST_ROW branch above for the hit/miss decision.
              lastResult =
                  queryContext.accessDeviceLastCache(
                      tableName,
                      deviceEntry,
                      deviceCountMap.get(deviceEntry),
                      () ->
                          getLastValuesCacheResult(
                              databaseName, deviceEntry, targetColumns, updateTimeFilter),
                      lastCacheEnabled
                          ? () ->
                              declareLastCacheForScan(
                                  tableName, queryContext, deviceEntry, declaredColumns)
                          : () -> {});
            } else {
              lastResult =
                  getLastValuesCacheResult(
                      databaseName, deviceEntry, targetColumns, updateTimeFilter);
            }

            if (lastResult.isPresent()) {
              hitCachesIndexes.add(i);
              lastValuesCacheResults.add(lastResult.get());
              cachedDeviceEntries.add(deviceEntry);
              continue;
            }

            AlignedFullPath alignedPath =
                constructAlignedPath(
                    deviceEntry,
                    parameter.getMeasurementColumnNames(),
                    parameter.getMeasurementSchemas(),
                    parameter.getAllSensors());
            ((DataDriverContext) context.getDriverContext()).addPath(alignedPath);
            unCachedDeviceEntries.add(deviceEntry);
            // See the LAST_ROW branch above: a single-region device is written back directly by
            // its scan operator, which needs the declaration to create the entry.
            if (needUpdateCache && !deviceInMultiRegion && lastCacheEnabled) {
              declareLastCacheForScan(tableName, queryContext, deviceEntry, declaredColumns);
            }
          }
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    parameter.setDeviceEntries(unCachedDeviceEntries);
    parameter.useSharedQueryDataSource();

    // context add TableLastQueryOperator
    LastQueryAggTableScanOperator lastQueryOperator =
        new LastQueryAggTableScanOperator(
            parameter,
            cachedDeviceEntries,
            node.getQualifiedObjectName(),
            hitCachesIndexes,
            lastRowCacheResults,
            lastValuesCacheResults,
            node.getDeviceCountMap(),
            context.getInstanceContext().getDataNodeQueryContext());

    ((DataDriverContext) context.getDriverContext()).addSourceOperator(lastQueryOperator);
    parameter
        .getOperatorContext()
        .setOperatorType(LastQueryAggTableScanOperator.class.getSimpleName());
    return lastQueryOperator;
  }

  /**
   * Read the LAST_ROW last cache of the device and return the cached result when the whole query
   * can be answered from it, or empty when the device must be scanned.
   */
  private static Optional<Pair<OptionalLong, TsPrimitiveType[]>> getLastRowCacheResult(
      String databaseName,
      DeviceEntry deviceEntry,
      List<String> measurementColumnNames,
      Filter updateTimeFilter) {
    Optional<Pair<OptionalLong, TsPrimitiveType[]>> lastByResult =
        TableDeviceSchemaCache.getInstance()
            .getLastRow(databaseName, deviceEntry.getDeviceID(), "", measurementColumnNames);
    // Check the aligned row's time even when the query has no FIELD columns.
    if (lastByResult.isEmpty()
        || lastByResult.get().getLeft().isEmpty()
        || (updateTimeFilter != null
            && !updateTimeFilter.satisfy(lastByResult.get().getLeft().getAsLong(), null))) {
      return Optional.empty();
    }
    for (TsPrimitiveType tsPrimitiveType : lastByResult.get().getRight()) {
      if (tsPrimitiveType == null
          // Known-null at the aligned row time can still hit cache. Only miss or stale target
          // values need to fall back to scan for correctness.
          || tsPrimitiveType == PLACEHOLDER_STALE_VALUE) {
        return Optional.empty();
      }
    }
    return lastByResult;
  }

  /**
   * Read the LAST_VALUES last cache of the device and return the cached result when the whole query
   * can be answered from it, or empty when the device must be scanned.
   */
  private static Optional<TimeValuePair[]> getLastValuesCacheResult(
      String databaseName,
      DeviceEntry deviceEntry,
      String[] targetColumns,
      Filter updateTimeFilter) {
    TimeValuePair[] lastResult =
        TableDeviceSchemaCache.getInstance()
            .getLastEntries(databaseName, deviceEntry.getDeviceID(), targetColumns);
    if (lastResult == null) {
      return Optional.empty();
    }
    for (int k = 0; k < lastResult.length; k++) {
      TimeValuePair timeValuePair = lastResult[k];
      if (timeValuePair == null || timeValuePair.getValue() == null) {
        return Optional.empty();
      }
      if (updateTimeFilter != null
          && !LastQueryUtil.satisfyFilter(updateTimeFilter, timeValuePair)) {
        if (isFilterGtOrGe(updateTimeFilter)) {
          // No row satisfies this query. Keep the shared cached pair unchanged.
          lastResult[k] = PLACEHOLDER_EMPTY_COLUMN;
        } else {
          return Optional.empty();
        }
      }
    }
    return Optional.of(lastResult);
  }

  /**
   * Declare the placeholders of a scanned device and register it for the failure-path invalidation.
   * The declaration creates the cache entry that the put-back or the concurrent writing updates. A
   * multi-region device is declared only by the first fragment instance that misses it (see {@link
   * DataNodeQueryContext#accessDeviceLastCache}).
   */
  private static void declareLastCacheForScan(
      QualifiedObjectName tableName,
      DataNodeQueryContext queryContext,
      DeviceEntry deviceEntry,
      String[] columns) {
    final String databaseName = tableName.getDatabaseName();
    final Runnable declaration =
        () ->
            TableDeviceSchemaCache.getInstance()
                .declareLastCache(databaseName, deviceEntry.getDeviceID(), columns, true);
    if (queryContext == null) {
      declaration.run();
    } else {
      queryContext.registerDeviceAndDeclareLastCache(
          databaseName, deviceEntry.getDeviceID(), declaration);
    }
  }

  private SeriesScanOptions buildSeriesScanOptions(
      LocalExecutionPlanContext context,
      Map<Symbol, ColumnSchema> columnSchemaMap,
      List<String> measurementColumnNames,
      Map<String, Integer> measurementColumnsIndexMap,
      String timeColumnName,
      Optional<Expression> timePredicate,
      long pushDownLimit,
      long pushDownOffset,
      boolean pushLimitToEachDevice,
      Expression pushDownPredicate) {
    return buildSeriesScanOptions(
        context,
        columnSchemaMap,
        measurementColumnNames,
        measurementColumnsIndexMap,
        timeColumnName,
        timePredicate,
        pushDownLimit,
        pushDownOffset,
        pushLimitToEachDevice,
        pushDownPredicate,
        null,
        null);
  }

  private SeriesScanOptions buildSeriesScanOptions(
      LocalExecutionPlanContext context,
      Map<Symbol, ColumnSchema> columnSchemaMap,
      List<String> measurementColumnNames,
      Map<String, Integer> measurementColumnsIndexMap,
      String timeColumnName,
      Optional<Expression> timePredicate,
      long pushDownLimit,
      long pushDownOffset,
      boolean pushLimitToEachDevice,
      Expression pushDownPredicate,
      DeviceTableScanNode scanNode,
      TopKRuntimeFilter topKRuntimeFilter) {
    SeriesScanOptions.Builder scanOptionsBuilder =
        timePredicate
            .map(expression -> getSeriesScanOptionsBuilder(context, expression))
            .orElseGet(SeriesScanOptions.Builder::new);
    scanOptionsBuilder.withPushDownLimit(pushDownLimit);
    scanOptionsBuilder.withPushDownOffset(pushDownOffset);
    scanOptionsBuilder.withPushLimitToEachDevice(pushLimitToEachDevice);
    scanOptionsBuilder.withAllSensors(new HashSet<>(measurementColumnNames));
    if (pushDownPredicate != null) {
      scanOptionsBuilder.withPushDownFilter(
          convertPredicateToFilter(
              pushDownPredicate,
              measurementColumnsIndexMap,
              columnSchemaMap,
              timeColumnName,
              context.getZoneId(),
              TimestampPrecisionUtils.currPrecision));
    }
    if (scanNode != null) {
      applyTopKRuntimeFilter(scanOptionsBuilder, scanNode, context, topKRuntimeFilter);
    }
    return scanOptionsBuilder.build();
  }

  @Override
  public Operator visitExplainAnalyze(ExplainAnalyzeNode node, LocalExecutionPlanContext context) {
    Operator operator = node.getChild().accept(this, context);
    OperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), ExplainAnalyzeOperator.class.getSimpleName());
    return new ExplainAnalyzeOperator(
        operatorContext,
        operator,
        node.getQueryId(),
        node.isVerbose(),
        node.getTimeout(),
        node.getOutputFormat());
  }

  @Override
  public Operator visitCopyTo(CopyToNode node, LocalExecutionPlanContext context) {
    PlanNode childNode = node.getChild();

    List<Symbol> innerQueryOutputSymbols = node.getInnerQueryOutputSymbols();
    List<Symbol> childOutputSymbols = childNode.getOutputSymbols();
    Map<Symbol, Integer> childOutputSymbolsIndexMap = new HashMap<>(childOutputSymbols.size());
    for (int i = 0; i < childOutputSymbols.size(); i++) {
      childOutputSymbolsIndexMap.put(childOutputSymbols.get(i), i);
    }
    int[] columnIndex2TsBlockColumnIndexList = new int[innerQueryOutputSymbols.size()];
    for (int i = 0; i < innerQueryOutputSymbols.size(); i++) {
      int index = childOutputSymbolsIndexMap.get(innerQueryOutputSymbols.get(i));
      columnIndex2TsBlockColumnIndexList[i] = index;
    }

    Operator operator = childNode.accept(this, context);

    OperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), TableCopyToOperator.class.getSimpleName());
    return new TableCopyToOperator(
        operatorContext,
        operator,
        node.getTargetFilePath(),
        node.getCopyToOptions(),
        node.getInnerQueryDatasetHeader().getColumnHeaders(),
        columnIndex2TsBlockColumnIndexList);
  }

  @Override
  public Operator visitInto(IntoNode node, LocalExecutionPlanContext context) {
    Operator child = node.getChild().accept(this, context);
    OperatorContext operatorContext =
        addOperatorContext(context, node.getPlanNodeId(), TableIntoOperator.class.getSimpleName());

    PartialPath targetTable = new PartialPath(node.getTable(), false);

    Map<String, TSDataType> tsDataTypeMap = new LinkedHashMap<>();
    Map<String, InputLocation> inputLocationMap = new LinkedHashMap<>();
    List<TSDataType> sourceColumnTypes = new ArrayList<>();
    List<TSDataType> targetColumnTypes = new ArrayList<>();
    List<TsTableColumnCategory> inputColumnCategories = new ArrayList<>();

    List<ColumnSchema> originColumns = node.getColumns();
    List<Symbol> originInputColumnNames = node.getNeededInputColumnNames();
    List<Symbol> childOutputSymbols = node.getChild().getOutputSymbols();
    Map<Symbol, Integer> childOutputSymbolIndexMap = new HashMap<>(childOutputSymbols.size());
    for (int i = 0; i < childOutputSymbols.size(); i++) {
      childOutputSymbolIndexMap.putIfAbsent(childOutputSymbols.get(i), i);
    }

    ColumnSchema timeColumnOfTargetTable = null;
    TSDataType timeSourceDataType = null;
    for (int i = 0; i < originColumns.size(); i++) {
      ColumnSchema targetColumn = originColumns.get(i);
      Symbol inputSymbol = originInputColumnNames.get(i);
      int childOutputIndex = childOutputSymbolIndexMap.get(inputSymbol);

      String columnName = targetColumn.getName();
      inputLocationMap.put(columnName, new InputLocation(0, childOutputIndex));

      TsTableColumnCategory columnCategory = targetColumn.getColumnCategory();
      if (columnCategory == TIME) {
        if (timeColumnOfTargetTable == null) {
          timeColumnOfTargetTable = targetColumn;
          timeSourceDataType =
              InternalTypeManager.getTSDataType(
                  context.getTypeProvider().getTableModelType(inputSymbol));
        } else {
          throw new SemanticException(
              DataNodeQueryMessages.MULTIPLE_COLUMNS_WITH_TIME_CATEGORY_FOUND);
        }
        continue;
      }

      TSDataType targetColumnType = InternalTypeManager.getTSDataType(targetColumn.getType());
      TSDataType sourceColumnType =
          InternalTypeManager.getTSDataType(
              context.getTypeProvider().getTableModelType(inputSymbol));
      tsDataTypeMap.put(columnName, targetColumnType);
      targetColumnTypes.add(targetColumnType);
      sourceColumnTypes.add(sourceColumnType);
      inputColumnCategories.add(columnCategory);
    }
    if (timeColumnOfTargetTable == null) {
      throw new SemanticException(DataNodeQueryMessages.MISSING_TIME_CATEGORY_COLUMN);
    }

    long statementSizePerLine =
        OperatorGeneratorUtil.calculateStatementSizePerLine(targetColumnTypes);

    return new TableIntoOperator(
        operatorContext,
        child,
        node.getDatabase(),
        targetTable,
        sourceColumnTypes,
        inputColumnCategories,
        inputLocationMap,
        tsDataTypeMap,
        true,
        FragmentInstanceManager.getInstance().getIntoOperationExecutor(),
        statementSizePerLine,
        timeColumnOfTargetTable,
        timeSourceDataType);
  }

  private boolean[] checkStatisticAndScanOrder(
      AggregationTableScanNode node, String timeColumnName) {
    boolean canUseStatistic = true;
    int ascendingCount = 0, descendingCount = 0;

    for (Map.Entry<Symbol, AggregationNode.Aggregation> entry : node.getAggregations().entrySet()) {
      AggregationNode.Aggregation aggregation = entry.getValue();
      String funcName = aggregation.getResolvedFunction().getSignature().getName();
      Symbol argument = Symbol.from(aggregation.getArguments().get(0));
      Type argumentType = node.getAssignments().get(argument).getType();

      switch (funcName) {
        case COUNT:
        case AVG:
        case SUM:
        case EXTREME:
          break;
        case MAX:
        case MIN:
          if (BlobType.BLOB.equals(argumentType)
              || ObjectType.OBJECT.equals(argumentType)
              || BinaryType.TEXT.equals(argumentType)
              || BooleanType.BOOLEAN.equals(argumentType)) {
            canUseStatistic = false;
          }
          break;
        case FIRST_AGGREGATION:
        case LAST_AGGREGATION:
        case LAST_BY_AGGREGATION:
        case FIRST_BY_AGGREGATION:
          if (FIRST_AGGREGATION.equals(funcName) || FIRST_BY_AGGREGATION.equals(funcName)) {
            ascendingCount++;
          } else {
            descendingCount++;
          }

          // first/last/first_by/last_by aggregation with BLOB or OBJECT type can not use statistics
          if (BlobType.BLOB.equals(argumentType) || ObjectType.OBJECT.equals(argumentType)) {
            canUseStatistic = false;
            break;
          }

          // first and last, the second argument has to be the time column
          if (FIRST_AGGREGATION.equals(funcName) || LAST_AGGREGATION.equals(funcName)) {
            if (!isTimeColumn(aggregation.getArguments().get(1), timeColumnName)) {
              canUseStatistic = false;
              break;
            }
          }

          // first_by and last_by, the second argument has to be the time column
          if (FIRST_BY_AGGREGATION.equals(funcName) || LAST_BY_AGGREGATION.equals(funcName)) {
            if (!isTimeColumn(aggregation.getArguments().get(2), timeColumnName)) {
              canUseStatistic = false;
              break;
            }
          }

          // only last_by(time, x) or last_by(x,time) can use statistic
          if ((LAST_BY_AGGREGATION.equals(funcName) || FIRST_BY_AGGREGATION.equals(funcName))
              && !isTimeColumn(aggregation.getArguments().get(0), timeColumnName)
              && !isTimeColumn(aggregation.getArguments().get(1), timeColumnName)) {
            canUseStatistic = false;
          }
          break;
        default:
          canUseStatistic = false;
      }
    }

    boolean isAscending = node.getScanOrder().isAscending();
    boolean groupByDateBin = node.getProjection() != null && !node.getProjection().isEmpty();
    // only in non-groupByDateBin situation can change the scan order
    if (!groupByDateBin) {
      if (ascendingCount >= descendingCount) {
        node.setScanOrder(Ordering.ASC);
        isAscending = true;
      } else {
        node.setScanOrder(Ordering.DESC);
        isAscending = false;
      }
    }
    return new boolean[] {canUseStatistic, isAscending};
  }

  private OptimizeType canUseLastCacheOptimize(
      List<TableAggregator> aggregators, AggregationTableScanNode node, String timeColumnName) {
    if (!CommonDescriptor.getInstance().getConfig().isLastCacheEnable() || aggregators.isEmpty()) {
      return OptimizeType.NOOP;
    }

    // has value filter, can not optimize
    if (node.getPushDownPredicate() != null) {
      return OptimizeType.NOOP;
    }

    // has date_bin, can not optimize
    if (!node.getGroupingKeys().isEmpty()
        && node.getProjection() != null
        && !node.getProjection().getMap().isEmpty()) {
      return OptimizeType.NOOP;
    }

    // if the timeColumnName is null, the param of function is just a timestamp column other than
    // the time column
    if (timeColumnName == null || !checkOrderColumnIsTime(node.getAggregations(), timeColumnName)) {
      return OptimizeType.NOOP;
    }

    if (canUseLastRowOptimize(aggregators)) {
      return OptimizeType.LAST_ROW;
    }

    if (canUseLastValuesOptimize(aggregators)) {
      return OptimizeType.LAST_VALUES;
    }

    return OptimizeType.NOOP;
  }

  @Override
  protected SessionInfo getSessionInfo(LocalExecutionPlanContext context) {
    return context.getDriverContext().getFragmentInstanceContext().getSessionInfo();
  }

  @Override
  protected String getFragmentInstanceId(LocalExecutionPlanContext context) {
    return context.getFragmentInstanceId().getFullId();
  }

  @Override
  protected String getQueryId(LocalExecutionPlanContext context) {
    return context.getFragmentInstanceId().getQueryId().getId();
  }

  @Override
  protected long getOuterQueryDeadlineMs(LocalExecutionPlanContext context) {
    return context.getOuterQueryDeadlineMs();
  }

  @Override
  protected IoTDBLocalFactory getIoTDBLocalFactory(LocalExecutionPlanContext context) {
    return IoTDBLocalImpl.FACTORY;
  }
}
