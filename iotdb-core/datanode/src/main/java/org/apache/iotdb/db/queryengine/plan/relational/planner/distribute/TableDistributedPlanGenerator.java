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

package org.apache.iotdb.db.queryengine.plan.relational.planner.distribute;

import org.apache.iotdb.calc.execution.operator.process.fill.identity.IdentityFill;
import org.apache.iotdb.calc.utils.TypeServices;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSeriesPartitionSlot;
import org.apache.iotdb.common.rpc.thrift.TTimePartitionSlot;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.partition.DataPartition;
import org.apache.iotdb.commons.partition.SchemaPartition;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.process.SingleChildProcessNode;
import org.apache.iotdb.commons.queryengine.plan.relational.function.BoundSignature;
import org.apache.iotdb.commons.queryengine.plan.relational.function.FunctionId;
import org.apache.iotdb.commons.queryengine.plan.relational.function.TableBuiltinTableFunction;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ResolvedFunction;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Assignments;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.OrderingScheme;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.SortOrder;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AssignUniqueId;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.CollectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.EnforceSingleRowNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.FillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.FilterNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.GapFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.GroupNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.JoinNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.LimitNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.LinearFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.MarkDistinctNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.MergeSortNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.NextFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.OffsetNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.OutputNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.PatternRecognitionNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.PreviousFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ProjectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.RowNumberNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.SemiJoinNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.SortNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.StreamSortNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TableFunctionProcessorNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TopKNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TopKRankingNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.UnionNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ValueFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ValuesNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.WindowNode;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.CoalesceExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FunctionCall;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LogicalExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.commons.schema.table.InformationSchema;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.commons.utils.TimePartitionUtils;
import org.apache.iotdb.confignode.rpc.thrift.TRegionInfo;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.DataNodeEndPoints;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.plan.ClusterTopology;
import org.apache.iotdb.db.queryengine.plan.planner.DataNodeTableOperatorGenerator;
import org.apache.iotdb.db.queryengine.plan.planner.distribution.NodeDistribution;
import org.apache.iotdb.db.queryengine.plan.planner.exceptions.RootFIPlacementException;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanVisitor;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.WritePlanNode;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.Analysis;
import org.apache.iotdb.db.queryengine.plan.relational.function.tvf.read_tsfile.ExternalTsFileQueryResource.DeviceTaskPartition;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.AlignedDeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.DeviceEntry;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.AbstractDeviceEntryMaterializer;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryDataSet;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryDataSetHandle;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryMaterializationMemoryController;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryMaterializer;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntryReader;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.DeviceEntrySortedMaterializer;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.spill.SpilledDeviceEntryDataSet;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolAllocator;
import org.apache.iotdb.db.queryengine.plan.relational.planner.TagColumnUtils;
import org.apache.iotdb.db.queryengine.plan.relational.planner.ir.IrUtils;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.AggregationTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.AggregationTreeDeviceViewScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.AlignedAggregationTreeDeviceViewScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.CopyToNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.DeviceTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.ExplainAnalyzeNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.ExternalTsFileAggregationScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.ExternalTsFileScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.InformationSchemaTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.IntoNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.NonAlignedAggregationTreeDeviceViewScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.TableDiskUsageInformationSchemaTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.TreeAlignedDeviceViewScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.TreeDeviceViewScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.TreeNonAlignedDeviceViewScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.AbstractTableDeviceQueryNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableDeviceFetchNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableDeviceQueryCountNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableDeviceQueryScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.optimizations.DataNodeLocationSupplierFactory;
import org.apache.iotdb.db.queryengine.plan.relational.planner.optimizations.TableFunctionOrdering;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.Insert;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.ShowDevice;
import org.apache.iotdb.db.queryengine.plan.statement.component.Ordering;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.db.schemaengine.table.DataNodeTreeViewSchemaUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableListMultimap;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableSet;
import org.apache.ratis.thirdparty.com.google.common.collect.ListMultimap;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.read.common.type.LongType;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.utils.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.iotdb.calc.utils.constant.SqlConstant.COUNT;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.DELTA;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.INCREASE;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.INTEGRAL;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.IRATE;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.RATE;
import static org.apache.iotdb.commons.partition.DataPartition.NOT_ASSIGNED;
import static org.apache.iotdb.commons.queryengine.plan.relational.function.FunctionKind.AGGREGATE;
import static org.apache.iotdb.commons.queryengine.plan.relational.metadata.FunctionNullability.getAggregationFunctionNullability;
import static org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode.Step.FINAL;
import static org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode.Step.SINGLE;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.optimizations.PushPredicateIntoTableScan.containsDiffFunction;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.optimizations.TransformSortToStreamSort.isOrderByAllIdsAndTime;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.optimizations.Util.split;
import static org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList.toImmutableList;
import static org.apache.tsfile.utils.Preconditions.checkArgument;

/** This class is used to generate distributed plan for table model. */
public class TableDistributedPlanGenerator
    implements PlanVisitor<List<PlanNode>, TableDistributedPlanGenerator.PlanContext> {
  private static final Logger LOGGER = LoggerFactory.getLogger(TableDistributedPlanGenerator.class);

  private final MPPQueryContext queryContext;
  private final QueryId queryId;
  private final Analysis analysis;
  private final SymbolAllocator symbolAllocator;
  private final Map<PlanNodeId, OrderingScheme> nodeOrderingMap = new HashMap<>();
  private final Map<PlanNodeId, Set<Symbol>> nonNullSymbols = new HashMap<>();
  private final DataNodeLocationSupplierFactory.DataNodeLocationSupplier dataNodeLocationSupplier;
  private final ClusterTopology topology = ClusterTopology.getInstance();

  public TableDistributedPlanGenerator(
      final MPPQueryContext queryContext,
      final Analysis analysis,
      final SymbolAllocator symbolAllocator,
      final DataNodeLocationSupplierFactory.DataNodeLocationSupplier dataNodeLocationSupplier) {
    this.queryContext = queryContext;
    this.queryId = queryContext.getQueryId();
    this.analysis = analysis;
    this.symbolAllocator = symbolAllocator;
    this.dataNodeLocationSupplier = dataNodeLocationSupplier;
  }

  public List<PlanNode> genResult(final PlanNode node, final PlanContext context) {
    final List<PlanNode> res = node.accept(this, context);
    if (res.size() == 1) {
      return res;
    } else if (res.size() > 1) {
      final CollectNode collectNode =
          new CollectNode(queryId.genPlanNodeId(), res.get(0).getOutputSymbols());
      res.forEach(collectNode::addChild);
      return Collections.singletonList(collectNode);
    } else {
      throw new IllegalStateException(DataNodeQueryMessages.LIST_PLANNODE_SIZE_SHOULD_1_BUT_NOW_IS);
    }
  }

  @Override
  public List<PlanNode> visitPlan(
      final PlanNode node, final TableDistributedPlanGenerator.PlanContext context) {
    if (node instanceof WritePlanNode) {
      return Collections.singletonList(node);
    }

    final List<List<PlanNode>> children =
        node.getChildren().stream()
            .map(child -> child.accept(this, context))
            .collect(toImmutableList());

    final PlanNode newNode = node.clone();
    for (final List<PlanNode> planNodes : children) {
      planNodes.forEach(newNode::addChild);
    }
    return Collections.singletonList(newNode);
  }

  @Override
  public List<PlanNode> visitExplainAnalyze(
      final ExplainAnalyzeNode node, final PlanContext context) {
    final List<PlanNode> children = genResult(node.getChild(), context);
    node.setChild(children.get(0));
    return Collections.singletonList(node);
  }

  @Override
  public List<PlanNode> visitCopyTo(CopyToNode node, PlanContext context) {
    final List<PlanNode> children = genResult(node.getChild(), context);
    node.setChild(children.get(0));
    return Collections.singletonList(node);
  }

  @Override
  public List<PlanNode> visitOutput(final OutputNode node, final PlanContext context) {
    final List<PlanNode> childrenNodes = node.getChild().accept(this, context);
    final OrderingScheme childOrdering = nodeOrderingMap.get(childrenNodes.get(0).getPlanNodeId());
    if (childOrdering != null) {
      nodeOrderingMap.put(node.getPlanNodeId(), childOrdering);
    }

    node.setChild(mergeChildrenViaCollectOrMergeSort(childOrdering, childrenNodes));
    return Collections.singletonList(node);
  }

  @Override
  public List<PlanNode> visitInto(final IntoNode node, final PlanContext context) {
    final List<PlanNode> childrenNodes = node.getChild().accept(this, context);
    if (childrenNodes.size() == 1) {
      node.setChild(childrenNodes.get(0));
      return Collections.singletonList(node);
    }

    List<PlanNode> resultNodeList = new ArrayList<>();
    for (PlanNode child : childrenNodes) {
      IntoNode subIntoNode =
          new IntoNode(
              queryId.genPlanNodeId(),
              child,
              node.getDatabase(),
              node.getTable(),
              node.getColumns(),
              node.getNeededInputColumnNames(),
              node.getRowCountSymbol());
      resultNodeList.add(subIntoNode);
    }
    PlanNode collectNode = mergeChildrenViaCollectOrMergeSort(null, resultNodeList);

    // prepare aggregation map
    Map<Symbol, AggregationNode.Aggregation> aggregations = new LinkedHashMap<>();
    ResolvedFunction countFunction =
        new ResolvedFunction(
            new BoundSignature(COUNT, LongType.INT64, Collections.singletonList(LongType.INT64)),
            FunctionId.NOOP_FUNCTION_ID,
            AGGREGATE,
            true,
            getAggregationFunctionNullability(1));
    AggregationNode.Aggregation countAggregation =
        new AggregationNode.Aggregation(
            countFunction,
            ImmutableList.of(new SymbolReference(Insert.ROWS)),
            false,
            Optional.empty(),
            Optional.empty(),
            Optional.empty());
    aggregations.put(node.getRowCountSymbol(), countAggregation);

    // final count aggregation actually does sum calculation
    PlanNode aggregationNode =
        new AggregationNode(
            queryId.genPlanNodeId(),
            collectNode,
            aggregations,
            AggregationNode.singleGroupingSet(ImmutableList.of()),
            ImmutableList.of(),
            FINAL,
            Optional.empty(),
            Optional.empty());

    return Collections.singletonList(aggregationNode);
  }

  @Override
  public List<PlanNode> visitFill(FillNode node, PlanContext context) {
    if (!(node instanceof ValueFillNode)) {
      List<Symbol> groupingKeys = getFillGroupingKeys(node);
      // Fill preserves row order and resets at group boundaries. Group keys cannot change: a
      // NULL key has no non-null value in its group to copy. Other non-null columns also survive.
      Set<Symbol> unchanged = new HashSet<>(groupingKeys);
      if (context.hasSortProperty) {
        // Inspect metadata before distribution consumes spilled device entries.
        unchanged.addAll(getNonNullSymbols(node.getChild()));
      }
      context.clearExpectedOrderingScheme();
      List<PlanNode> result = dealWithPlainSingleChildNode(node, context);
      OrderingScheme ordering =
          getStatefulFillOrdering(
              node, nodeOrderingMap.get(node.getPlanNodeId()), groupingKeys, unchanged);
      if (ordering == null) {
        nodeOrderingMap.remove(node.getPlanNodeId());
      } else {
        nodeOrderingMap.put(node.getPlanNodeId(), ordering);
      }
      return result;
    }
    // Inspect metadata before distribution consumes a spilled device data set. No data rows need
    // to be read: native time and non-null device columns retain their scan ordering through FILL.
    Set<Symbol> unchanged =
        context.hasSortProperty ? getNonNullSymbols(node.getChild()) : ImmutableSet.of();
    List<PlanNode> children = node.getChild().accept(this, context);
    Set<Symbol> preserved = new HashSet<>(unchanged);
    OrderingScheme childOrdering = commonOrdering(children);
    if (childOrdering != null) {
      for (Symbol symbol : childOrdering.getOrderBy()) {
        if (!preserved.contains(symbol)
            && TypeServices.VALUE_FILL_SERVICE
                    .call(symbolAllocator.getTypes().getTableModelType(symbol))
                    .create(((ValueFillNode) node).getFilledValue(), queryContext.getZoneId())
                instanceof IdentityFill) {
          preserved.add(symbol);
        }
      }
    }
    OrderingScheme ordering = TableFunctionOrdering.retainOrderingPrefix(childOrdering, preserved);
    node.setChild(mergeChildrenViaCollectOrMergeSort(ordering, children));
    if (ordering != null) {
      nodeOrderingMap.put(node.getPlanNodeId(), ordering);
    }
    return Collections.singletonList(node);
  }

  private static List<Symbol> getFillGroupingKeys(FillNode node) {
    if (node instanceof PreviousFillNode) {
      return ((PreviousFillNode) node).getGroupingKeys().orElse(ImmutableList.of());
    } else if (node instanceof NextFillNode) {
      return ((NextFillNode) node).getGroupingKeys().orElse(ImmutableList.of());
    } else if (node instanceof LinearFillNode) {
      return ((LinearFillNode) node).getGroupingKeys().orElse(ImmutableList.of());
    }
    return ImmutableList.of();
  }

  private static Optional<Symbol> getFillHelperColumn(FillNode node) {
    if (node instanceof PreviousFillNode) {
      return ((PreviousFillNode) node).getHelperColumn();
    } else if (node instanceof NextFillNode) {
      return ((NextFillNode) node).getHelperColumn();
    } else if (node instanceof LinearFillNode) {
      return Optional.of(((LinearFillNode) node).getHelperColumn());
    }
    return Optional.empty();
  }

  private static OrderingScheme getStatefulFillOrdering(
      FillNode node,
      OrderingScheme inputOrdering,
      List<Symbol> groupingKeys,
      Set<Symbol> unchanged) {
    OrderingScheme preserved = TableFunctionOrdering.retainOrderingPrefix(inputOrdering, unchanged);
    Symbol helperColumn = getFillHelperColumn(node).orElse(null);
    int groupKeyCount = groupingKeys.size();
    if (inputOrdering == null
        || helperColumn == null
        || unchanged.contains(helperColumn)
        || inputOrdering.getOrderBy().size() <= groupKeyCount
        || !helperColumn.equals(inputOrdering.getOrderBy().get(groupKeyCount))
        || inputOrdering.getOrdering(helperColumn) != SortOrder.ASC_NULLS_LAST
        || !ImmutableSet.copyOf(inputOrdering.getOrderBy().subList(0, groupKeyCount))
            .equals(ImmutableSet.copyOf(groupingKeys))) {
      return preserved;
    }
    // The helper can be nullable (for example an aggregate's time bucket). With all group keys
    // followed by helper ASC NULLS LAST, each group's NULLs form a suffix. Unbounded PREVIOUS
    // copies the last timestamp into that suffix; bounded PREVIOUS, NEXT and LINEAR leave it NULL.
    // Both results stay ordered. Stop at the helper: filling may merge previously distinct peers,
    // so a secondary ordering among those peers is no longer guaranteed.
    return TableFunctionOrdering.retainOrderingPrefix(
        inputOrdering,
        ImmutableSet.copyOf(inputOrdering.getOrderBy().subList(0, groupKeyCount + 1)));
  }

  private Set<Symbol> getNonNullSymbols(PlanNode node) {
    Set<Symbol> cached = nonNullSymbols.get(node.getPlanNodeId());
    if (cached != null) {
      return cached;
    }
    Set<Symbol> result = new HashSet<>();
    if (node instanceof DeviceTableScanNode && !(node instanceof AggregationTableScanNode)) {
      DeviceTableScanNode scan = (DeviceTableScanNode) node;
      scan.getTimeColumn().ifPresent(result::add);
      Set<Symbol> deviceColumns = new HashSet<>(scan.getTagAndAttributeIndexMap().keySet());
      deviceColumns.retainAll(scan.getAssignments().keySet());
      Optional<IDeviceID.TreeDeviceIdColumnValueExtractor> extractor =
          createTreeDeviceIdColumnValueExtractor(scan);
      if (!deviceColumns.isEmpty() && scan.getCoordinatorDeviceEntryDataSet() != null) {
        try (DeviceEntryReader reader = scan.getCoordinatorDeviceEntryDataSet().openReader()) {
          while (!deviceColumns.isEmpty() && reader.hasNext()) {
            removeNullDeviceColumns(scan, reader.next(), deviceColumns, extractor);
          }
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      } else if (scan.getDeviceEntryDataSetHandle().isPresent()) {
        deviceColumns.clear();
      } else {
        for (DeviceEntry entry : scan.getDeviceEntries()) {
          removeNullDeviceColumns(scan, entry, deviceColumns, extractor);
          if (deviceColumns.isEmpty()) {
            break;
          }
        }
      }
      result.addAll(deviceColumns);
    } else if (node instanceof ProjectNode) {
      Set<Symbol> source = getNonNullSymbols(((ProjectNode) node).getChild());
      ((ProjectNode) node)
          .getAssignments()
          .getMap()
          .forEach(
              (symbol, expression) -> {
                if (expression instanceof SymbolReference
                    && source.contains(Symbol.from(expression))) {
                  result.add(symbol);
                }
              });
    } else if (node instanceof SortNode
        || node instanceof GroupNode
        || node instanceof FilterNode
        || node instanceof LimitNode
        || node instanceof OffsetNode
        || node instanceof WindowNode
        || node instanceof RowNumberNode
        || node instanceof TopKRankingNode
        || node instanceof ValueFillNode
        || node instanceof TableFunctionProcessorNode
            && TableFunctionOrdering.preservesInputOrder((TableFunctionProcessorNode) node)) {
      result.addAll(getNonNullSymbols(node.getChildren().get(0)));
      result.retainAll(node.getOutputSymbols());
    }
    nonNullSymbols.put(node.getPlanNodeId(), result);
    return result;
  }

  private void removeNullDeviceColumns(
      DeviceTableScanNode scan,
      DeviceEntry entry,
      Set<Symbol> columns,
      Optional<IDeviceID.TreeDeviceIdColumnValueExtractor> extractor) {
    columns.removeIf(
        symbol -> {
          int index = scan.getTagAndAttributeIndexMap().get(symbol);
          if (scan.getAssignments().get(symbol).getColumnCategory() == TsTableColumnCategory.TAG) {
            return extractor.isPresent()
                ? extractor.get().extract(entry.getDeviceID(), index) == null
                : entry.getNthSegment(index + 1) == null;
          }
          return entry.getAttributeColumnValues()[index] == null;
        });
  }

  @Override
  public List<PlanNode> visitGapFill(GapFillNode node, PlanContext context) {
    context.clearExpectedOrderingScheme();
    return dealWithPlainSingleChildNode(node, context);
  }

  @Override
  public List<PlanNode> visitLimit(LimitNode node, PlanContext context) {
    // push down LimitNode in distributed plan optimize rule
    return dealWithPlainSingleChildNode(node, context);
  }

  @Override
  public List<PlanNode> visitOffset(OffsetNode node, PlanContext context) {
    return dealWithPlainSingleChildNode(node, context);
  }

  @Override
  public List<PlanNode> visitProject(ProjectNode node, PlanContext context) {
    boolean containsDiff =
        node.getAssignments().getMap().values().stream()
            .anyMatch(expression -> containsDiffFunction(expression));
    OrderingScheme originalExpectedOrdering = context.expectedOrderingScheme;
    boolean originalHasSortProperty = context.hasSortProperty;
    if (containsDiff) {
      context.clearExpectedOrderingScheme();
    }
    List<PlanNode> childrenNodes = node.getChild().accept(this, context);
    if (containsDiff) {
      if (originalHasSortProperty) {
        context.setExpectedOrderingScheme(originalExpectedOrdering);
      } else {
        context.clearExpectedOrderingScheme();
      }
    }
    OrderingScheme childOrdering = commonOrdering(childrenNodes);
    boolean containAllSortItem = false;
    if (childOrdering != null) {
      // the column used for order by has been pruned, we can't copy this node to sub nodeTrees.
      containAllSortItem =
          ImmutableSet.copyOf(node.getOutputSymbols()).containsAll(childOrdering.getOrderBy());
    }
    if (childrenNodes.size() == 1) {
      PlanNode child = childrenNodes.get(0);
      if (containAllSortItem) {
        nodeOrderingMap.put(node.getPlanNodeId(), childOrdering);
      }

      // Now the join implement but CROSS is MergeSortJoin, so it can keep order
      if (child instanceof JoinNode) {
        JoinNode joinNode = (JoinNode) child;

        // We only process FULL Join here, other type will be processed in visitJoinNode()
        if (joinNode.getJoinType() == JoinNode.JoinType.FULL
            && !joinNode.getAsofCriteria().isPresent()) {
          Map<Symbol, Expression> assignmentsMap = node.getAssignments().getMap();
          // If these Coalesces are all appear in ProjectNode, the ProjectNode is ordered
          int coalescesSize = joinNode.getCriteria().size();

          // We use map to memorize Symbol of according Coalesce, use linked to avoid twice query of
          // this Map when constructOrderingSchema
          Map<Expression, Symbol> orderedCoalesces = new LinkedHashMap<>(coalescesSize);
          for (JoinNode.EquiJoinClause clause : joinNode.getCriteria()) {
            orderedCoalesces.put(
                new CoalesceExpression(
                    ImmutableList.of(
                        clause.getLeft().toSymbolReference(),
                        clause.getRight().toSymbolReference())),
                null);
          }

          for (Map.Entry<Symbol, Expression> assignment : assignmentsMap.entrySet()) {
            if (orderedCoalesces.containsKey(assignment.getValue())) {
              coalescesSize--;
              orderedCoalesces.put(assignment.getValue(), assignment.getKey());
            }
          }

          // All Coalesces appear in ProjectNode
          if (coalescesSize == 0) {
            nodeOrderingMap.put(
                node.getPlanNodeId(),
                constructOrderingSchema(new ArrayList<>(orderedCoalesces.values())));
          }
        }
      }

      node.setChild(child);
      return Collections.singletonList(node);
    }

    if (containsDiff) {
      if (containAllSortItem) {
        nodeOrderingMap.put(node.getPlanNodeId(), childOrdering);
      }
      node.setChild(mergeChildrenViaCollectOrMergeSort(childOrdering, childrenNodes));
      return Collections.singletonList(node);
    }

    List<PlanNode> resultNodeList = new ArrayList<>(childrenNodes.size());
    for (PlanNode child : childrenNodes) {
      ProjectNode subProjectNode =
          new ProjectNode(queryId.genPlanNodeId(), child, node.getAssignments());
      resultNodeList.add(subProjectNode);
      OrderingScheme ordering =
          TableFunctionOrdering.retainOrderingPrefix(
              nodeOrderingMap.get(child.getPlanNodeId()),
              ImmutableSet.copyOf(node.getOutputSymbols()));
      if (ordering != null) {
        nodeOrderingMap.put(subProjectNode.getPlanNodeId(), ordering);
      }
    }
    return resultNodeList;
  }

  @Override
  public List<PlanNode> visitTopK(TopKNode node, PlanContext context) {
    context.setExpectedOrderingScheme(node.getOrderingScheme());
    nodeOrderingMap.put(node.getPlanNodeId(), node.getOrderingScheme());

    checkArgument(
        node.getChildren().size() == 1,
        DataNodeQueryMessages
            .EXCEPTION_SIZE_OF_TOPKNODE_CAN_ONLY_BE_1_IN_LOGICAL_PLAN_DOT_DB32E3C5);
    List<PlanNode> childrenNodes = node.getChildren().get(0).accept(this, context);
    if (childrenNodes.size() == 1) {
      if (canTopKEliminated(node.getOrderingScheme(), node.getCount(), childrenNodes.get(0))) {
        return childrenNodes;
      }
      node.setChildren(Collections.singletonList(childrenNodes.get(0)));
      return Collections.singletonList(node);
    }

    TopKNode newTopKNode = (TopKNode) node.clone();
    // root TopK is not a runtime filter producer.
    newTopKNode.setTopKRuntimeFilterSourceId(null);
    for (PlanNode child : childrenNodes) {
      PlanNode newChild;
      if (canTopKEliminated(node.getOrderingScheme(), node.getCount(), child)) {
        newChild = child;
      } else {
        TopKNode regionTopK =
            new TopKNode(
                queryId.genPlanNodeId(),
                Collections.singletonList(child),
                node.getOrderingScheme(),
                node.getCount(),
                node.getOutputSymbols(),
                node.isChildrenDataInOrder());
        regionTopK.setTopKRuntimeFilterSourceId(node.getTopKRuntimeFilterSourceId());
        newChild = regionTopK;
      }
      newTopKNode.addChild(newChild);
    }
    nodeOrderingMap.put(newTopKNode.getPlanNodeId(), newTopKNode.getOrderingScheme());

    return Collections.singletonList(newTopKNode);
  }

  // if DeviceTableScanNode has limit <= K and with same order, we can eliminate TopK
  private boolean canTopKEliminated(OrderingScheme orderingScheme, long k, PlanNode child) {
    // if DeviceTableScanNode has limit <= K and with same order, we can directly return
    // DeviceTableScanNode
    if (child instanceof DeviceTableScanNode && !(child instanceof AggregationTableScanNode)) {
      DeviceTableScanNode tableScanNode = (DeviceTableScanNode) child;
      if (canSortEliminated(orderingScheme, nodeOrderingMap.get(child.getPlanNodeId()))) {
        if (tableScanNode.getPushDownLimit() <= 0) {
          tableScanNode.setPushDownLimit(k);
        } else {
          tableScanNode.setPushDownLimit(Math.min(k, tableScanNode.getPushDownLimit()));
        }
        return true;
      }
    }
    return false;
  }

  @Override
  public List<PlanNode> visitGroup(GroupNode node, PlanContext context) {
    context.setExpectedOrderingScheme(node.getOrderingScheme());
    nodeOrderingMap.put(node.getPlanNodeId(), node.getOrderingScheme());
    context.setPushDownGrouping(true);
    List<PlanNode> result = new ArrayList<>();
    context.setExpectedOrderingScheme(node.getOrderingScheme());
    List<PlanNode> childrenNodes = node.getChild().accept(this, context);
    for (PlanNode child : childrenNodes) {
      if (canSortEliminated(node.getOrderingScheme(), nodeOrderingMap.get(child.getPlanNodeId()))) {
        result.add(child);
      } else if (groupingInvalidatedByCollect(
          child, node.getOrderingScheme().getOrderBy().subList(0, node.getPartitionKeyCount()))) {
        SortNode sort =
            new SortNode(queryId.genPlanNodeId(), child, node.getOrderingScheme(), false, false);
        nodeOrderingMap.put(sort.getPlanNodeId(), sort.getOrderingScheme());
        result.add(sort);
      } else {
        GroupNode subGroupNode =
            new GroupNode(
                queryId.genPlanNodeId(),
                child,
                node.getOrderingScheme(),
                node.getPartitionKeyCount());
        result.add(subGroupNode);
        // Group sorts within already clustered partitions. It is globally ordered only when the
        // input really has the partition-key prefix; clustering alone is insufficient.
        OrderingScheme childOrdering = nodeOrderingMap.get(child.getPlanNodeId());
        if (node.getPartitionKeyCount() == 0
            || hasOrderingPrefix(
                node.getOrderingScheme(), childOrdering, node.getPartitionKeyCount())) {
          nodeOrderingMap.put(subGroupNode.getPlanNodeId(), node.getOrderingScheme());
        }
      }
    }
    return result;
  }

  @Override
  public List<PlanNode> visitSort(SortNode node, PlanContext context) {
    context.setExpectedOrderingScheme(node.getOrderingScheme());
    nodeOrderingMap.put(node.getPlanNodeId(), node.getOrderingScheme());

    List<PlanNode> childrenNodes = node.getChild().accept(this, context);
    if (childrenNodes.size() == 1) {
      if (canSortEliminated(
          node.getOrderingScheme(), nodeOrderingMap.get(childrenNodes.get(0).getPlanNodeId()))) {
        return childrenNodes;
      } else {
        node.setChild(childrenNodes.get(0));
        return Collections.singletonList(node);
      }
    }

    // may have ProjectNode above SortNode later, so use MergeSortNode but not return SortNode list
    MergeSortNode mergeSortNode =
        new MergeSortNode(
            queryId.genPlanNodeId(), node.getOrderingScheme(), node.getOutputSymbols());
    for (PlanNode child : childrenNodes) {
      if (canSortEliminated(node.getOrderingScheme(), nodeOrderingMap.get(child.getPlanNodeId()))) {
        mergeSortNode.addChild(child);
      } else {
        SortNode subSortNode =
            new SortNode(queryId.genPlanNodeId(), child, node.getOrderingScheme(), false, false);
        mergeSortNode.addChild(subSortNode);
      }
    }
    nodeOrderingMap.put(mergeSortNode.getPlanNodeId(), mergeSortNode.getOrderingScheme());

    return Collections.singletonList(mergeSortNode);
  }

  // if current SortNode is prefix of child, this SortNode doesn't need to exist, return true
  private boolean canSortEliminated(
      @Nonnull OrderingScheme sortOrderingSchema, OrderingScheme childOrderingSchema) {
    return hasOrderingPrefix(
        sortOrderingSchema, childOrderingSchema, sortOrderingSchema.getOrderBy().size());
  }

  private boolean hasOrderingPrefix(
      OrderingScheme sortOrderingSchema, OrderingScheme childOrderingSchema, int prefixSize) {
    if (childOrderingSchema == null) {
      return false;
    } else {
      List<Symbol> symbolsOfSort = sortOrderingSchema.getOrderBy();
      List<Symbol> symbolsOfChild = childOrderingSchema.getOrderBy();
      if (prefixSize > symbolsOfChild.size()) {
        return false;
      } else {
        for (int i = 0; i < prefixSize; i++) {
          Symbol symbolOfSort = symbolsOfSort.get(i);
          SortOrder sortOrderOfSortNode = sortOrderingSchema.getOrdering(symbolOfSort);
          Symbol symbolOfChild = symbolsOfChild.get(i);
          SortOrder sortOrderOfChild = childOrderingSchema.getOrdering(symbolOfChild);
          if (!symbolOfSort.equals(symbolOfChild) || sortOrderOfSortNode != sortOrderOfChild) {
            return false;
          }
        }
        return true;
      }
    }
  }

  @Override
  public List<PlanNode> visitStreamSort(StreamSortNode node, PlanContext context) {
    context.setExpectedOrderingScheme(node.getOrderingScheme());
    nodeOrderingMap.put(node.getPlanNodeId(), node.getOrderingScheme());

    List<PlanNode> childrenNodes = node.getChild().accept(this, context);
    if (childrenNodes.size() == 1) {
      if (canSortEliminated(
          node.getOrderingScheme(), nodeOrderingMap.get(childrenNodes.get(0).getPlanNodeId()))) {
        return childrenNodes;
      } else if (hasOrderingPrefix(
          node.getOrderingScheme(),
          nodeOrderingMap.get(childrenNodes.get(0).getPlanNodeId()),
          node.getStreamCompareKeyEndIndex() + 1)) {
        node.setChild(childrenNodes.get(0));
        return Collections.singletonList(node);
      }
      // A TVF or another operator may have prevented the requested prefix from reaching the scan.
      // StreamSort can only emit groups early when its input really has that ordered prefix.
      return Collections.singletonList(
          new SortNode(
              node.getPlanNodeId(),
              childrenNodes.get(0),
              node.getOrderingScheme(),
              node.isPartial(),
              false));
    }

    // may have ProjectNode above SortNode later, so use MergeSortNode but not return SortNode list
    MergeSortNode mergeSortNode =
        new MergeSortNode(
            queryId.genPlanNodeId(), node.getOrderingScheme(), node.getOutputSymbols());
    for (PlanNode child : childrenNodes) {
      if (canSortEliminated(node.getOrderingScheme(), nodeOrderingMap.get(child.getPlanNodeId()))) {
        mergeSortNode.addChild(child);
      } else if (hasOrderingPrefix(
          node.getOrderingScheme(),
          nodeOrderingMap.get(child.getPlanNodeId()),
          node.getStreamCompareKeyEndIndex() + 1)) {
        StreamSortNode subSortNode =
            new StreamSortNode(
                queryId.genPlanNodeId(),
                child,
                node.getOrderingScheme(),
                false,
                node.isOrderByAllIdsAndTime(),
                node.getStreamCompareKeyEndIndex());
        mergeSortNode.addChild(subSortNode);
      } else {
        mergeSortNode.addChild(
            new SortNode(queryId.genPlanNodeId(), child, node.getOrderingScheme(), false, false));
      }
    }
    nodeOrderingMap.put(mergeSortNode.getPlanNodeId(), mergeSortNode.getOrderingScheme());

    return Collections.singletonList(mergeSortNode);
  }

  @Override
  public List<PlanNode> visitFilter(FilterNode node, PlanContext context) {
    boolean containsDiff = containsDiffFunction(node.getPredicate());
    OrderingScheme originalExpectedOrdering = context.expectedOrderingScheme;
    boolean originalHasSortProperty = context.hasSortProperty;
    if (containsDiff) {
      context.clearExpectedOrderingScheme();
    }
    List<PlanNode> childrenNodes = node.getChild().accept(this, context);
    if (containsDiff) {
      if (originalHasSortProperty) {
        context.setExpectedOrderingScheme(originalExpectedOrdering);
      } else {
        context.clearExpectedOrderingScheme();
      }
    }
    OrderingScheme childOrdering = commonOrdering(childrenNodes);
    if (childOrdering != null) {
      nodeOrderingMap.put(node.getPlanNodeId(), childOrdering);
    }

    if (childrenNodes.size() == 1) {
      node.setChild(childrenNodes.get(0));
      return Collections.singletonList(node);
    }

    if (containsDiff) {
      node.setChild(mergeChildrenViaCollectOrMergeSort(childOrdering, childrenNodes));
      return Collections.singletonList(node);
    }

    // An internal device scan has one validated OR arm per missing key. Ship each arm
    // only to the SchemaRegion that owns its key, retaining the common prefix on the scan.
    if (node.getChild() instanceof TableDeviceQueryScanNode
        && analysis.getStatement() instanceof ShowDevice show
        && show.isExactDeviceLookup()
        && node.getPredicate() == show.getTagFuzzyPredicate()
        && node.getPredicate() instanceof LogicalExpression disjunction) {
      return distributeExactDeviceFilter(show, disjunction, childrenNodes);
    }

    List<PlanNode> resultNodeList = new ArrayList<>();
    for (PlanNode child : childrenNodes) {
      FilterNode subFilterNode =
          new FilterNode(queryId.genPlanNodeId(), child, node.getPredicate());
      resultNodeList.add(subFilterNode);
      OrderingScheme ordering = nodeOrderingMap.get(child.getPlanNodeId());
      if (ordering != null) {
        nodeOrderingMap.put(subFilterNode.getPlanNodeId(), ordering);
      }
    }
    return resultNodeList;
  }

  private List<PlanNode> distributeExactDeviceFilter(
      ShowDevice show, LogicalExpression disjunction, List<PlanNode> childrenNodes) {
    Map<TRegionReplicaSet, List<Expression>> byRegion = new HashMap<>();
    List<IDeviceID> keys = show.getPartitionKeyList();
    for (int i = 0; i < keys.size(); i++) {
      TRegionReplicaSet region =
          analysis
              .getSchemaPartitionInfo()
              .getSchemaRegionReplicaSet(show.getDatabase(), keys.get(i));
      if (region != null) {
        byRegion
            .computeIfAbsent(region, ignored -> new ArrayList<>())
            .add(disjunction.getTerms().get(i));
      }
    }
    List<PlanNode> result = new ArrayList<>();
    for (PlanNode child : childrenNodes) {
      List<Expression> arms =
          byRegion.get(((TableDeviceQueryScanNode) child).getRegionReplicaSet());
      if (arms != null) {
        result.add(new FilterNode(queryId.genPlanNodeId(), child, IrUtils.or(arms)));
      }
    }
    return result;
  }

  @Override
  public List<PlanNode> visitJoin(JoinNode node, PlanContext context) {

    List<PlanNode> leftChildrenNodes = node.getLeftChild().accept(this, context);
    List<PlanNode> rightChildrenNodes = node.getRightChild().accept(this, context);
    if (!node.isCrossJoin()) {
      // child of JoinNode(excluding CrossJoin) must be SortNode, so after rewritten, the child must
      // be MergeSortNode or
      // SortNode
      checkArgument(
          leftChildrenNodes.size() == 1,
          DataNodeQueryMessages
              .EXCEPTION_THE_SIZE_OF_LEFT_CHILDREN_NODE_OF_JOINNODE_SHOULD_BE_1_F3437368);
      checkArgument(
          rightChildrenNodes.size() == 1,
          DataNodeQueryMessages
              .EXCEPTION_THE_SIZE_OF_RIGHT_CHILDREN_NODE_OF_JOINNODE_SHOULD_BE_1_6BA167CF);
    }

    OrderingScheme leftChildOrdering = nodeOrderingMap.get(node.getLeftChild().getPlanNodeId());
    OrderingScheme rightChildOrdering = nodeOrderingMap.get(node.getRightChild().getPlanNodeId());

    // For CrossJoinNode, we need to merge children nodes(It's safe for other JoinNodes here since
    // the size of their children is always 1.)
    node.setLeftChild(mergeChildrenViaCollectOrMergeSort(leftChildOrdering, leftChildrenNodes));
    node.setRightChild(mergeChildrenViaCollectOrMergeSort(rightChildOrdering, rightChildrenNodes));

    // Now the join implement but CROSS is MergeSortJoin, so it can keep order
    if (!node.isCrossJoin() && !node.getAsofCriteria().isPresent()) {
      switch (node.getJoinType()) {
        case FULL:
          // If join type is FULL Join, we will process SortProperties in ProjectNode above this
          // node.
          break;
        case INNER:
        case LEFT:
          if (ImmutableSet.copyOf(node.getLeftOutputSymbols())
              .containsAll(leftChildOrdering.getOrderBy())) {
            nodeOrderingMap.put(node.getPlanNodeId(), leftChildOrdering);
          }
          break;
        case RIGHT:
          throw new IllegalStateException(
              DataNodeQueryMessages
                  .QUERY_EXCEPTION_RIGHT_JOIN_SHOULD_BE_TRANSFORMED_TO_LEFT_JOIN_IN_PREVIOUS_D6B56B1F);
        default:
          throw new UnsupportedOperationException(
              DataNodeQueryMessages.UNSUPPORTED_JOIN_TYPE + node.getJoinType());
      }
    }
    return Collections.singletonList(node);
  }

  @Override
  public List<PlanNode> visitPatternRecognition(PatternRecognitionNode node, PlanContext context) {
    boolean hasExpectedOutputOrdering = context.hasSortProperty;
    node.setChild(
        withPartitionOrdering(
            node.getChild(), node.getPartitionBy(), context.expectedOrderingScheme));
    context.clearExpectedOrderingScheme();
    boolean canSplitPushDown = (node.getChild() instanceof GroupNode);
    List<PlanNode> childrenNodes = node.getChild().accept(this, context);
    List<PlanNode> result;
    if (childrenNodes.size() == 1) {
      node.setChild(childrenNodes.get(0));
      result = Collections.singletonList(node);
    } else if (!canSplitPushDown) {
      CollectNode collectNode =
          new CollectNode(queryId.genPlanNodeId(), node.getChildren().get(0).getOutputSymbols());
      childrenNodes.forEach(collectNode::addChild);
      node.setChild(collectNode);
      result = Collections.singletonList(node);
    } else {
      result = splitForEachChild(node, childrenNodes);
    }
    if (hasExpectedOutputOrdering) {
      // Matches may overlap or expand rows, but complete partitions are emitted in input order.
      propagateOrdering(result, ImmutableSet.copyOf(node.getPartitionBy()));
    }
    return result;
  }

  @Override
  public List<PlanNode> visitSemiJoin(SemiJoinNode node, PlanContext context) {
    List<PlanNode> leftChildrenNodes = node.getLeftChild().accept(this, context);
    List<PlanNode> rightChildrenNodes = node.getRightChild().accept(this, context);
    checkArgument(
        leftChildrenNodes.size() == 1,
        DataNodeQueryMessages
            .EXCEPTION_THE_SIZE_OF_LEFT_CHILDREN_NODE_OF_SEMIJOINNODE_SHOULD_BE_1_FFEE3F41);
    checkArgument(
        rightChildrenNodes.size() == 1,
        DataNodeQueryMessages
            .EXCEPTION_THE_SIZE_OF_RIGHT_CHILDREN_NODE_OF_SEMIJOINNODE_SHOULD_BE_1_AE90C4B8);
    node.setLeftChild(leftChildrenNodes.get(0));
    node.setRightChild(rightChildrenNodes.get(0));
    return Collections.singletonList(node);
  }

  @Override
  public List<PlanNode> visitDeviceTableScan(
      final DeviceTableScanNode node, final PlanContext context) {
    if (context.isPushDownGrouping()) {
      return constructDeviceTableScanByTags(node, context);
    } else {
      return constructDeviceTableScanByRegionReplicaSet(node, context);
    }
  }

  @Override
  public List<PlanNode> visitExternalTsFileScan(
      final ExternalTsFileScanNode node, final PlanContext context) {
    TRegionReplicaSet localRegionReplicaSet =
        new TRegionReplicaSet(null, ImmutableList.of(DataNodeEndPoints.getLocalDataNodeLocation()));
    node.setRegionReplicaSet(localRegionReplicaSet);
    context.mostUsedRegion = node.getRegionReplicaSet();
    Optional<SortPropertyContext> sortPropertyContext =
        context.hasSortProperty ? analyzeSortProperty(node, context) : Optional.empty();
    int partitionCount = IoTDBDescriptor.getInstance().getConfig().getDegreeOfParallelism();
    node.getExternalTsFileQueryResource()
        .collectDeviceEntries(
            node.getSchemaFilter(),
            sortPropertyContext.map(propertyContext -> propertyContext.comparator).orElse(null),
            partitionCount);

    List<DeviceTaskPartition> partitions =
        node.getExternalTsFileQueryResource().getDeviceTaskPartitions();
    if (partitions.isEmpty()) {
      return Collections.singletonList(node);
    }
    List<PlanNode> result = new ArrayList<>(partitions.size());
    for (DeviceTaskPartition partition : partitions) {
      ExternalTsFileScanNode splitNode =
          new ExternalTsFileScanNode(
              partition.getPlanNodeId(),
              node.getQualifiedObjectName(),
              node.getOutputSymbols(),
              node.getAssignments(),
              node.getPushDownPredicate(),
              node.getPushDownLimit(),
              node.getPushDownOffset(),
              node.getTimePredicate().orElse(null),
              node.getScanOrder(),
              node.isPushLimitToEachDevice(),
              node.getTagAndAttributeIndexMap(),
              node.getExternalTsFileQueryResource(),
              partition.getDeviceEntryIndexes(),
              partition.getPartitionIndex(),
              node.getSchemaFilter());
      splitNode.setRegionReplicaSet(localRegionReplicaSet);
      splitNode.setTopKRuntimeFilterSourceId(node.getTopKRuntimeFilterSourceId());
      result.add(splitNode);
    }
    sortPropertyContext.ifPresent(
        propertyContext -> applySortProperty(node, result, propertyContext, false));
    return result;
  }

  @Override
  public List<PlanNode> visitExternalTsFileAggregationScan(
      ExternalTsFileAggregationScanNode node, PlanContext context) {
    TRegionReplicaSet localRegionReplicaSet =
        new TRegionReplicaSet(null, ImmutableList.of(DataNodeEndPoints.getLocalDataNodeLocation()));
    node.setRegionReplicaSet(localRegionReplicaSet);
    context.mostUsedRegion = node.getRegionReplicaSet();
    Optional<SortPropertyContext> sortPropertyContext =
        context.hasSortProperty ? analyzeSortProperty(node, context) : Optional.empty();
    int partitionCount = IoTDBDescriptor.getInstance().getConfig().getDegreeOfParallelism();
    node.getExternalTsFileQueryResource()
        .collectDeviceEntries(
            node.getSchemaFilter(),
            sortPropertyContext.map(propertyContext -> propertyContext.comparator).orElse(null),
            partitionCount);

    List<DeviceTaskPartition> partitions =
        node.getExternalTsFileQueryResource().getDeviceTaskPartitions();
    if (partitions.isEmpty()) {
      return Collections.singletonList(node);
    }
    boolean needFinalAggregation =
        node.getStep() == SINGLE && node.getGroupingKeys().isEmpty() && partitions.size() > 1;
    AggregationNode finalAggregation = null;
    AggregationTableScanNode partialTemplateNode = node;
    if (needFinalAggregation) {
      Pair<AggregationNode, AggregationTableScanNode> splitResult =
          split(node, symbolAllocator, queryId);
      finalAggregation = splitResult.left;
      partialTemplateNode = splitResult.right;
    }
    List<PlanNode> result = new ArrayList<>(partitions.size());
    for (DeviceTaskPartition partition : partitions) {
      ExternalTsFileAggregationScanNode splitNode =
          new ExternalTsFileAggregationScanNode(
              partition.getPlanNodeId(),
              node.getQualifiedObjectName(),
              partialTemplateNode.getOutputSymbols(),
              node.getAssignments(),
              node.getTagAndAttributeIndexMap(),
              node.getScanOrder(),
              node.getTimePredicate().orElse(null),
              node.getPushDownPredicate(),
              node.getPushDownLimit(),
              node.getPushDownOffset(),
              node.isPushLimitToEachDevice(),
              node.containsNonAlignedDevice(),
              node.getProjection(),
              partialTemplateNode.getAggregations(),
              partialTemplateNode.getGroupingSets(),
              partialTemplateNode.getPreGroupedSymbols(),
              partialTemplateNode.getStep(),
              partialTemplateNode.getGroupIdSymbol(),
              node.getExternalTsFileQueryResource(),
              partition.getDeviceEntryIndexes(),
              partition.getPartitionIndex(),
              node.getSchemaFilter());
      splitNode.setRegionReplicaSet(localRegionReplicaSet);
      result.add(splitNode);
    }
    sortPropertyContext.ifPresent(
        propertyContext -> applySortProperty(node, result, propertyContext, false));
    if (needFinalAggregation) {
      OrderingScheme childOrdering = nodeOrderingMap.get(result.get(0).getPlanNodeId());
      finalAggregation.setChild(mergeChildrenViaCollectOrMergeSort(childOrdering, result));
      return Collections.singletonList(validateAggregationGrouping(finalAggregation));
    }
    return result;
  }

  private List<PlanNode> constructDeviceTableScanByTags(
      final DeviceTableScanNode node, final PlanContext context) {
    DataPartition dataPartition = analysis.getDataPartitionInfo();
    if (dataPartition == null) {
      node.setRegionReplicaSet(NOT_ASSIGNED);
      return Collections.singletonList(node);
    }

    String dbName = node.getQualifiedObjectName().getDatabaseName();
    Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>> seriesSlotMap =
        dataPartition.getDataPartitionMap().get(dbName);
    if (seriesSlotMap == null) {
      throw new SemanticException(
          String.format(DataNodeQueryMessages.GIVEN_QUERIED_DATABASE_S_IS_NOT_EXIST, dbName));
    }
    if (node.getCoordinatorDeviceEntryDataSet() != null
        && node.getCoordinatorDeviceEntryDataSet().isSpilled()) {
      return constructSpilledDeviceTableScanByTags(node, context, dataPartition, seriesSlotMap);
    }
    Map<Integer, List<TRegionReplicaSet>> cachedSeriesSlotWithRegions = new HashMap<>();

    List<DeviceEntry> crossRegionDevices = new ArrayList<>();

    final Map<TRegionReplicaSet, DeviceTableScanNode> tableScanNodeMap = new HashMap<>();
    final Map<TRegionReplicaSet, Integer> regionDeviceCount = new HashMap<>();
    for (final DeviceEntry deviceEntry : node.getDeviceEntries()) {
      final List<TRegionReplicaSet> regionReplicaSets =
          getDeviceReplicaSets(
              dataPartition,
              seriesSlotMap,
              deviceEntry.getDeviceID(),
              node.getTimeFilter(),
              cachedSeriesSlotWithRegions);
      regionReplicaSets.forEach(
          regionReplicaSet ->
              regionDeviceCount.put(
                  regionReplicaSet, regionDeviceCount.getOrDefault(regionReplicaSet, 0) + 1));
      if (regionReplicaSets.size() != 1) {
        crossRegionDevices.add(deviceEntry);
        context.deviceCrossRegion = true;
        continue;
      }
      final DeviceTableScanNode deviceTableScanNode =
          tableScanNodeMap.computeIfAbsent(
              regionReplicaSets.get(0),
              k -> {
                final DeviceTableScanNode scanNode =
                    new DeviceTableScanNode(
                        queryId.genPlanNodeId(),
                        node.getQualifiedObjectName(),
                        node.getOutputSymbols(),
                        node.getAssignments(),
                        new ArrayList<>(),
                        node.getTagAndAttributeIndexMap(),
                        node.getScanOrder(),
                        node.getTimePredicate().orElse(null),
                        node.getPushDownPredicate(),
                        node.getPushDownLimit(),
                        node.getPushDownOffset(),
                        node.isPushLimitToEachDevice(),
                        node.containsNonAlignedDevice());
                scanNode.setRegionReplicaSet(regionReplicaSets.get(0));
                scanNode.setTopKRuntimeFilterSourceId(node.getTopKRuntimeFilterSourceId());
                return scanNode;
              });
      deviceTableScanNode.appendDeviceEntry(deviceEntry);
    }
    List<PlanNode> result = new ArrayList<>(tableScanNodeMap.values());
    if (context.hasSortProperty) {
      processSortProperty(node, result, context);
    }
    context.mostUsedRegion =
        regionDeviceCount.entrySet().stream()
            .max(Comparator.comparingInt(Map.Entry::getValue))
            .map(Map.Entry::getKey)
            .orElse(null);
    if (!crossRegionDevices.isEmpty()) {
      node.setDeviceEntries(crossRegionDevices);
      MergeSortNode mergeSortNode =
          new MergeSortNode(
              queryId.genPlanNodeId(), context.expectedOrderingScheme, node.getOutputSymbols());
      for (PlanNode node1 : constructDeviceTableScanByRegionReplicaSet(node, context)) {
        if (canSortEliminated(
            mergeSortNode.getOrderingScheme(), nodeOrderingMap.get(node1.getPlanNodeId()))) {
          mergeSortNode.addChild(node1);
        } else {
          SortNode subSortNode =
              new SortNode(
                  queryId.genPlanNodeId(), node1, mergeSortNode.getOrderingScheme(), false, false);
          mergeSortNode.addChild(subSortNode);
        }
      }
      nodeOrderingMap.put(mergeSortNode.getPlanNodeId(), mergeSortNode.getOrderingScheme());
      result.add(mergeSortNode);
    }
    return result;
  }

  private List<PlanNode> constructSpilledDeviceTableScanByTags(
      DeviceTableScanNode node,
      PlanContext context,
      DataPartition dataPartition,
      Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>> seriesSlotMap) {
    Optional<SortPropertyContext> sortPropertyContext =
        context.hasSortProperty ? analyzeSortProperty(node, context) : Optional.empty();
    Comparator<DeviceEntry> comparator =
        sortPropertyContext.map(property -> property.comparator).orElse(null);
    long batchSize =
        IoTDBDescriptor.getInstance().getMemoryConfig().getTableQueryDeviceEntryBatchSizeInBytes();
    Map<TRegionReplicaSet, DeviceTableScanNode> scanNodes = new HashMap<>();
    Map<TRegionReplicaSet, AbstractDeviceEntryMaterializer> materializers = new HashMap<>();
    Map<TRegionReplicaSet, Integer> regionEntryCounts = new HashMap<>();
    Map<Integer, List<TRegionReplicaSet>> cachedSeriesSlotWithRegions = new HashMap<>();
    DeviceTableScanNode crossRegionNode = null;
    AbstractDeviceEntryMaterializer crossRegionMaterializer = null;
    DeviceEntryMaterializationMemoryController memoryController =
        new DeviceEntryMaterializationMemoryController(batchSize);

    try (DeviceEntryReader reader = node.getCoordinatorDeviceEntryDataSet().openConsumingReader()) {
      while (reader.hasNext()) {
        DeviceEntry deviceEntry = reader.next();
        List<TRegionReplicaSet> regions =
            getDeviceReplicaSets(
                dataPartition,
                seriesSlotMap,
                deviceEntry.getDeviceID(),
                node.getTimeFilter(),
                cachedSeriesSlotWithRegions);
        if (regions.size() != 1) {
          context.deviceCrossRegion = true;
          if (crossRegionNode == null) {
            crossRegionNode = createRegionDeviceTableScanNode(node, NOT_ASSIGNED);
            crossRegionMaterializer =
                new org.apache.iotdb.db.queryengine.plan.relational.metadata.spill
                    .DeviceEntryMaterializer(
                    queryId.getId(),
                    crossRegionNode.getPlanNodeId(),
                    batchSize,
                    false,
                    queryContext);
          }
          memoryController.append(crossRegionMaterializer, deviceEntry);
          continue;
        }

        TRegionReplicaSet region = regions.get(0);
        DeviceTableScanNode scanNode =
            scanNodes.computeIfAbsent(
                region, ignored -> createRegionDeviceTableScanNode(node, region));
        AbstractDeviceEntryMaterializer materializer =
            materializers.computeIfAbsent(
                region,
                ignored ->
                    comparator == null
                        ? new org.apache.iotdb.db.queryengine.plan.relational.metadata.spill
                            .DeviceEntryMaterializer(
                            queryId.getId(),
                            scanNode.getPlanNodeId(),
                            batchSize,
                            false,
                            queryContext)
                        : new DeviceEntrySortedMaterializer(
                            queryId.getId(),
                            scanNode.getPlanNodeId(),
                            batchSize,
                            comparator,
                            queryContext));
        memoryController.append(materializer, deviceEntry);
        regionEntryCounts.merge(region, 1, Integer::sum);
      }

      for (Map.Entry<TRegionReplicaSet, DeviceTableScanNode> entry : scanNodes.entrySet()) {
        installDataSet(
            entry.getValue(), materializers.get(entry.getKey()).finish(), comparator != null);
      }
      if (crossRegionNode != null) {
        crossRegionNode.setCoordinatorDeviceEntryDataSet(crossRegionMaterializer.finish());
      }
    } catch (IOException e) {
      closeSpillWriters(materializers.values());
      if (crossRegionMaterializer != null) {
        closeSpillWriters(Collections.singleton(crossRegionMaterializer));
      }
      throw new UncheckedIOException(e);
    } catch (RuntimeException e) {
      closeSpillWriters(materializers.values());
      if (crossRegionMaterializer != null) {
        closeSpillWriters(Collections.singleton(crossRegionMaterializer));
      }
      throw e;
    }

    List<PlanNode> result = new ArrayList<>(scanNodes.values());
    sortPropertyContext.ifPresent(property -> applySortProperty(node, result, property, false));
    context.mostUsedRegion =
        regionEntryCounts.entrySet().stream()
            .max(Comparator.comparingInt(Map.Entry::getValue))
            .map(Map.Entry::getKey)
            .orElse(null);
    if (crossRegionNode != null) {
      List<PlanNode> crossRegionNodes =
          constructDeviceTableScanByRegionReplicaSet(crossRegionNode, context);
      MergeSortNode mergeSortNode =
          new MergeSortNode(
              queryId.genPlanNodeId(), context.expectedOrderingScheme, node.getOutputSymbols());
      for (PlanNode crossRegionChild : crossRegionNodes) {
        if (canSortEliminated(
            mergeSortNode.getOrderingScheme(),
            nodeOrderingMap.get(crossRegionChild.getPlanNodeId()))) {
          mergeSortNode.addChild(crossRegionChild);
        } else {
          mergeSortNode.addChild(
              new SortNode(
                  queryId.genPlanNodeId(),
                  crossRegionChild,
                  mergeSortNode.getOrderingScheme(),
                  false,
                  false));
        }
      }
      nodeOrderingMap.put(mergeSortNode.getPlanNodeId(), mergeSortNode.getOrderingScheme());
      result.add(mergeSortNode);
    }
    return result;
  }

  private List<PlanNode> constructDeviceTableScanByRegionReplicaSet(
      final DeviceTableScanNode node, final PlanContext context) {
    DataPartition dataPartition = analysis.getDataPartitionInfo();
    if (dataPartition == null) {
      node.setRegionReplicaSet(NOT_ASSIGNED);
      return Collections.singletonList(node);
    }

    String dbName = node.getQualifiedObjectName().getDatabaseName();
    Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>> seriesSlotMap =
        dataPartition.getDataPartitionMap().get(dbName);
    if (seriesSlotMap == null) {
      throw new SemanticException(
          String.format(DataNodeQueryMessages.GIVEN_QUERIED_DATABASE_S_IS_NOT_EXIST, dbName));
    }

    if (node.getCoordinatorDeviceEntryDataSet() != null
        && node.getCoordinatorDeviceEntryDataSet().isSpilled()) {
      return constructSpilledDeviceTableScanByRegionReplicaSet(
          node, context, dataPartition, seriesSlotMap);
    }

    final Map<TRegionReplicaSet, DeviceTableScanNode> tableScanNodeMap = new HashMap<>();
    Map<Integer, List<TRegionReplicaSet>> cachedSeriesSlotWithRegions = new HashMap<>();

    for (final DeviceEntry deviceEntry : node.getDeviceEntries()) {
      List<TRegionReplicaSet> regionReplicaSets =
          getDeviceReplicaSets(
              dataPartition,
              seriesSlotMap,
              deviceEntry.getDeviceID(),
              node.getTimeFilter(),
              cachedSeriesSlotWithRegions);
      if (regionReplicaSets.size() > 1) {
        context.deviceCrossRegion = true;
      }
      for (final TRegionReplicaSet regionReplicaSet : regionReplicaSets) {
        final DeviceTableScanNode deviceTableScanNode =
            tableScanNodeMap.computeIfAbsent(
                regionReplicaSet,
                k -> {
                  final DeviceTableScanNode scanNode =
                      new DeviceTableScanNode(
                          queryId.genPlanNodeId(),
                          node.getQualifiedObjectName(),
                          node.getOutputSymbols(),
                          node.getAssignments(),
                          new ArrayList<>(),
                          node.getTagAndAttributeIndexMap(),
                          node.getScanOrder(),
                          node.getTimePredicate().orElse(null),
                          node.getPushDownPredicate(),
                          node.getPushDownLimit(),
                          node.getPushDownOffset(),
                          node.isPushLimitToEachDevice(),
                          node.containsNonAlignedDevice());
                  scanNode.setRegionReplicaSet(regionReplicaSet);
                  scanNode.setTopKRuntimeFilterSourceId(node.getTopKRuntimeFilterSourceId());
                  return scanNode;
                });
        deviceTableScanNode.appendDeviceEntry(deviceEntry);
      }
    }
    if (tableScanNodeMap.isEmpty()) {
      node.setRegionReplicaSet(NOT_ASSIGNED);
      return Collections.singletonList(node);
    }

    final List<PlanNode> resultTableScanNodeList = new ArrayList<>();
    TRegionReplicaSet mostUsedDataRegion = null;
    int maxDeviceEntrySizeOfTableScan = 0;
    for (final Map.Entry<TRegionReplicaSet, DeviceTableScanNode> entry :
        topology.filterReachableCandidates(tableScanNodeMap.entrySet())) {
      final DeviceTableScanNode subDeviceTableScanNode = entry.getValue();
      resultTableScanNodeList.add(subDeviceTableScanNode);

      if (mostUsedDataRegion == null
          || subDeviceTableScanNode.getDeviceEntries().size() > maxDeviceEntrySizeOfTableScan) {
        mostUsedDataRegion = entry.getKey();
        maxDeviceEntrySizeOfTableScan = subDeviceTableScanNode.getDeviceEntries().size();
      }
    }
    if (mostUsedDataRegion == null) {
      throw new RootFIPlacementException(tableScanNodeMap.keySet());
    }
    context.mostUsedRegion = mostUsedDataRegion;

    if (!context.hasSortProperty) {
      return resultTableScanNodeList;
    }

    processSortProperty(node, resultTableScanNodeList, context);
    return resultTableScanNodeList;
  }

  private List<PlanNode> constructSpilledDeviceTableScanByRegionReplicaSet(
      DeviceTableScanNode node,
      PlanContext context,
      DataPartition dataPartition,
      Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>> seriesSlotMap) {
    Optional<SortPropertyContext> sortPropertyContext =
        context.hasSortProperty ? analyzeSortProperty(node, context) : Optional.empty();
    Comparator<DeviceEntry> comparator =
        sortPropertyContext.map(property -> property.comparator).orElse(null);
    long batchSize =
        IoTDBDescriptor.getInstance().getMemoryConfig().getTableQueryDeviceEntryBatchSizeInBytes();
    Map<TRegionReplicaSet, DeviceTableScanNode> scanNodes = new HashMap<>();
    Map<TRegionReplicaSet, AbstractDeviceEntryMaterializer> materializers = new HashMap<>();
    Map<TRegionReplicaSet, Integer> regionEntryCounts = new HashMap<>();
    Map<Integer, List<TRegionReplicaSet>> cachedSeriesSlotWithRegions = new HashMap<>();
    DeviceEntryMaterializationMemoryController memoryController =
        new DeviceEntryMaterializationMemoryController(batchSize);

    try (DeviceEntryReader reader = node.getCoordinatorDeviceEntryDataSet().openConsumingReader()) {
      while (reader.hasNext()) {
        DeviceEntry deviceEntry = reader.next();
        List<TRegionReplicaSet> regionReplicaSets =
            getDeviceReplicaSets(
                dataPartition,
                seriesSlotMap,
                deviceEntry.getDeviceID(),
                node.getTimeFilter(),
                cachedSeriesSlotWithRegions);
        if (regionReplicaSets.size() > 1) {
          context.deviceCrossRegion = true;
        }
        for (TRegionReplicaSet regionReplicaSet : regionReplicaSets) {
          DeviceTableScanNode scanNode =
              scanNodes.computeIfAbsent(
                  regionReplicaSet,
                  ignored -> createRegionDeviceTableScanNode(node, regionReplicaSet));
          PlanNodeId ownerId = scanNode.getPlanNodeId();
          AbstractDeviceEntryMaterializer materializer =
              materializers.computeIfAbsent(
                  regionReplicaSet,
                  ignored ->
                      comparator == null
                          ? new org.apache.iotdb.db.queryengine.plan.relational.metadata.spill
                              .DeviceEntryMaterializer(
                              queryId.getId(), ownerId, batchSize, false, queryContext)
                          : new DeviceEntrySortedMaterializer(
                              queryId.getId(), ownerId, batchSize, comparator, queryContext));
          memoryController.append(materializer, deviceEntry);
          regionEntryCounts.merge(regionReplicaSet, 1, Integer::sum);
        }
      }

      for (Map.Entry<TRegionReplicaSet, DeviceTableScanNode> entry : scanNodes.entrySet()) {
        DeviceEntryDataSet dataSet = materializers.get(entry.getKey()).finish();
        installDataSet(entry.getValue(), dataSet, comparator != null);
      }
    } catch (IOException e) {
      closeSpillWriters(materializers.values());
      throw new UncheckedIOException(e);
    } catch (RuntimeException e) {
      closeSpillWriters(materializers.values());
      throw e;
    }

    if (scanNodes.isEmpty()) {
      node.setRegionReplicaSet(NOT_ASSIGNED);
      return Collections.singletonList(node);
    }

    List<PlanNode> result = new ArrayList<>();
    TRegionReplicaSet mostUsedRegion = null;
    int maxEntryCount = -1;
    for (Map.Entry<TRegionReplicaSet, DeviceTableScanNode> entry :
        topology.filterReachableCandidates(scanNodes.entrySet())) {
      result.add(entry.getValue());
      int entryCount = regionEntryCounts.getOrDefault(entry.getKey(), 0);
      if (entryCount > maxEntryCount) {
        mostUsedRegion = entry.getKey();
        maxEntryCount = entryCount;
      }
    }
    if (mostUsedRegion == null) {
      throw new RootFIPlacementException(scanNodes.keySet());
    }
    context.mostUsedRegion = mostUsedRegion;
    sortPropertyContext.ifPresent(property -> applySortProperty(node, result, property, false));
    return result;
  }

  private DeviceTableScanNode createRegionDeviceTableScanNode(
      DeviceTableScanNode node, TRegionReplicaSet regionReplicaSet) {
    DeviceTableScanNode scanNode =
        new DeviceTableScanNode(
            queryId.genPlanNodeId(),
            node.getQualifiedObjectName(),
            node.getOutputSymbols(),
            node.getAssignments(),
            new ArrayList<>(),
            node.getTagAndAttributeIndexMap(),
            node.getScanOrder(),
            node.getTimePredicate().orElse(null),
            node.getPushDownPredicate(),
            node.getPushDownLimit(),
            node.getPushDownOffset(),
            node.isPushLimitToEachDevice(),
            node.containsNonAlignedDevice());
    scanNode.setRegionReplicaSet(regionReplicaSet);
    scanNode.setTopKRuntimeFilterSourceId(node.getTopKRuntimeFilterSourceId());
    return scanNode;
  }

  private void installDataSet(
      DeviceTableScanNode scanNode, DeviceEntryDataSet dataSet, boolean ordered) {
    scanNode.setCoordinatorDeviceEntryDataSet(dataSet);
    if (!dataSet.isSpilled()) {
      return;
    }
    SpilledDeviceEntryDataSet spilled = (SpilledDeviceEntryDataSet) dataSet;
    scanNode.setDeviceEntryDataSetHandle(
        new DeviceEntryDataSetHandle(
            queryId.getId(),
            scanNode.getPlanNodeId(),
            queryContext.getLocalDataBlockEndpoint(),
            spilled.getSegments().size(),
            spilled.getEntryCount(),
            ordered));
  }

  private void closeSpillWriters(Collection<AbstractDeviceEntryMaterializer> materializers) {
    for (AbstractDeviceEntryMaterializer writer : materializers) {
      try {
        writer.close();
      } catch (Exception e) {
        // The original planning exception is more useful than a cleanup failure.
        LOGGER.warn(
            String.format(
                DataNodeQueryMessages
                    .LOG_FAILED_TO_CLOSE_DEVICEENTRY_SPILL_WRITER_DURING_CLEANUP_ARG_EA7F7941,
                e.getMessage()));
      }
    }
  }

  private DeviceEntryDataSet finishRegionStagingDataSet(
      DeviceEntryDataSet stagingDataSet,
      PlanNodeId ownerId,
      long batchSize,
      Comparator<DeviceEntry> comparator)
      throws IOException {
    if (comparator == null) {
      return stagingDataSet;
    }

    try (DeviceEntrySortedMaterializer sortedMaterializer =
            new DeviceEntrySortedMaterializer(
                queryId.getId(), ownerId, batchSize, comparator, queryContext);
        DeviceEntryReader reader =
            stagingDataSet.isSpilled()
                ? stagingDataSet.openConsumingReader()
                : stagingDataSet.openReader()) {
      DeviceEntryMaterializationMemoryController memoryController =
          new DeviceEntryMaterializationMemoryController(batchSize);
      while (reader.hasNext()) {
        memoryController.append(sortedMaterializer, reader.next());
      }
      return sortedMaterializer.finish();
    }
  }

  private void closeDeviceEntryDataSets(Collection<DeviceEntryDataSet> dataSets) {
    for (DeviceEntryDataSet dataSet : dataSets) {
      try {
        dataSet.close();
      } catch (Exception ignored) {
        // The original planning exception is more useful than a cleanup failure.
      }
    }
  }

  @Override
  public List<PlanNode> visitTreeDeviceViewScan(TreeDeviceViewScanNode node, PlanContext context) {
    DataPartition dataPartition = analysis.getDataPartitionInfo();
    if (dataPartition == null || node.getTreeDBName() == null) {
      node.setRegionReplicaSet(NOT_ASSIGNED);
      node.setDeviceEntries(Collections.emptyList());
      node.setTreeDBName(null);
      return Collections.singletonList(node);
    }

    String dbName = node.getTreeDBName();
    Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>> seriesSlotMap =
        dataPartition.getDataPartitionMap().get(dbName);
    if (seriesSlotMap == null) {
      throw new SemanticException(
          String.format(DataNodeQueryMessages.GIVEN_QUERIED_DATABASE_S_IS_NOT_EXIST, dbName));
    }

    if (node.getCoordinatorDeviceEntryDataSet() != null
        && node.getCoordinatorDeviceEntryDataSet().isSpilled()) {
      return constructSpilledTreeDeviceViewScanByRegionReplicaSet(
          node, context, dataPartition, seriesSlotMap);
    }

    Map<TRegionReplicaSet, Pair<TreeAlignedDeviceViewScanNode, TreeNonAlignedDeviceViewScanNode>>
        tableScanNodeMap = new HashMap<>();
    Map<Integer, List<TRegionReplicaSet>> cachedSeriesSlotWithRegions = new HashMap<>();
    for (DeviceEntry deviceEntry : node.getDeviceEntries()) {
      List<TRegionReplicaSet> regionReplicaSets =
          getDeviceReplicaSets(
              dataPartition,
              seriesSlotMap,
              deviceEntry.getDeviceID(),
              node.getTimeFilter(),
              cachedSeriesSlotWithRegions);

      if (regionReplicaSets.size() > 1) {
        context.deviceCrossRegion = true;
      }
      for (TRegionReplicaSet regionReplicaSet : regionReplicaSets) {
        boolean aligned = deviceEntry instanceof AlignedDeviceEntry;
        Pair<TreeAlignedDeviceViewScanNode, TreeNonAlignedDeviceViewScanNode> pair =
            tableScanNodeMap.computeIfAbsent(regionReplicaSet, k -> new Pair<>(null, null));

        if (pair.left == null && aligned) {
          TreeAlignedDeviceViewScanNode scanNode =
              new TreeAlignedDeviceViewScanNode(
                  queryId.genPlanNodeId(),
                  node.getQualifiedObjectName(),
                  node.getOutputSymbols(),
                  node.getAssignments(),
                  new ArrayList<>(),
                  node.getTagAndAttributeIndexMap(),
                  node.getScanOrder(),
                  node.getTimePredicate().orElse(null),
                  node.getPushDownPredicate(),
                  node.getPushDownLimit(),
                  node.getPushDownOffset(),
                  node.isPushLimitToEachDevice(),
                  node.containsNonAlignedDevice(),
                  node.getTreeDBName(),
                  node.getMeasurementColumnNameMap());
          scanNode.setRegionReplicaSet(regionReplicaSet);
          scanNode.setTopKRuntimeFilterSourceId(node.getTopKRuntimeFilterSourceId());
          pair.left = scanNode;
        }

        if (pair.right == null && !aligned) {
          TreeNonAlignedDeviceViewScanNode scanNode =
              new TreeNonAlignedDeviceViewScanNode(
                  queryId.genPlanNodeId(),
                  node.getQualifiedObjectName(),
                  node.getOutputSymbols(),
                  node.getAssignments(),
                  new ArrayList<>(),
                  node.getTagAndAttributeIndexMap(),
                  node.getScanOrder(),
                  node.getTimePredicate().orElse(null),
                  node.getPushDownPredicate(),
                  node.getPushDownLimit(),
                  node.getPushDownOffset(),
                  node.isPushLimitToEachDevice(),
                  node.containsNonAlignedDevice(),
                  node.getTreeDBName(),
                  node.getMeasurementColumnNameMap());
          scanNode.setRegionReplicaSet(regionReplicaSet);
          scanNode.setTopKRuntimeFilterSourceId(node.getTopKRuntimeFilterSourceId());
          pair.right = scanNode;
        }

        if (aligned) {
          pair.left.appendDeviceEntry(deviceEntry);
        } else {
          pair.right.appendDeviceEntry(deviceEntry);
        }
      }
    }

    if (tableScanNodeMap.isEmpty()) {
      node.setRegionReplicaSet(NOT_ASSIGNED);
      node.setDeviceEntries(Collections.emptyList());
      node.setTreeDBName(null);
      return Collections.singletonList(node);
    }

    List<PlanNode> resultTableScanNodeList = new ArrayList<>();
    TRegionReplicaSet mostUsedDataRegion = null;
    int maxDeviceEntrySizeOfTableScan = 0;
    for (Map.Entry<
            TRegionReplicaSet,
            Pair<TreeAlignedDeviceViewScanNode, TreeNonAlignedDeviceViewScanNode>>
        entry : topology.filterReachableCandidates(tableScanNodeMap.entrySet())) {
      TRegionReplicaSet regionReplicaSet = entry.getKey();
      Pair<TreeAlignedDeviceViewScanNode, TreeNonAlignedDeviceViewScanNode> pair = entry.getValue();
      int currentDeviceEntrySize = 0;

      if (pair.left != null) {
        currentDeviceEntrySize += pair.left.getDeviceEntries().size();
        resultTableScanNodeList.add(pair.left);
      }

      if (pair.right != null) {
        currentDeviceEntrySize += pair.right.getDeviceEntries().size();
        resultTableScanNodeList.add(pair.right);
      }

      if (mostUsedDataRegion == null || currentDeviceEntrySize > maxDeviceEntrySizeOfTableScan) {
        mostUsedDataRegion = regionReplicaSet;
        maxDeviceEntrySizeOfTableScan = currentDeviceEntrySize;
      }
    }
    if (mostUsedDataRegion == null) {
      throw new RootFIPlacementException(tableScanNodeMap.keySet());
    }
    context.mostUsedRegion = mostUsedDataRegion;

    if (!context.hasSortProperty) {
      return resultTableScanNodeList;
    }

    processSortProperty(node, resultTableScanNodeList, context);
    return resultTableScanNodeList;
  }

  private List<PlanNode> constructSpilledTreeDeviceViewScanByRegionReplicaSet(
      TreeDeviceViewScanNode node,
      PlanContext context,
      DataPartition dataPartition,
      Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>> seriesSlotMap) {
    Optional<SortPropertyContext> sortPropertyContext =
        context.hasSortProperty ? analyzeSortProperty(node, context) : Optional.empty();
    Comparator<DeviceEntry> comparator =
        sortPropertyContext.map(property -> property.comparator).orElse(null);
    long batchSize =
        IoTDBDescriptor.getInstance().getMemoryConfig().getTableQueryDeviceEntryBatchSizeInBytes();
    Map<TRegionReplicaSet, Pair<TreeAlignedDeviceViewScanNode, TreeNonAlignedDeviceViewScanNode>>
        scanNodes = new HashMap<>();
    Map<DeviceTableScanNode, AbstractDeviceEntryMaterializer> materializers = new HashMap<>();
    Map<TRegionReplicaSet, Integer> regionEntryCounts = new HashMap<>();
    Map<Integer, List<TRegionReplicaSet>> cachedSeriesSlotWithRegions = new HashMap<>();
    DeviceEntryMaterializationMemoryController memoryController =
        new DeviceEntryMaterializationMemoryController(batchSize);

    try (DeviceEntryReader reader = node.getCoordinatorDeviceEntryDataSet().openConsumingReader()) {
      while (reader.hasNext()) {
        DeviceEntry deviceEntry = reader.next();
        List<TRegionReplicaSet> regionReplicaSets =
            getDeviceReplicaSets(
                dataPartition,
                seriesSlotMap,
                deviceEntry.getDeviceID(),
                node.getTimeFilter(),
                cachedSeriesSlotWithRegions);
        if (regionReplicaSets.size() > 1) {
          context.deviceCrossRegion = true;
        }
        boolean aligned = deviceEntry instanceof AlignedDeviceEntry;
        for (TRegionReplicaSet regionReplicaSet : regionReplicaSets) {
          Pair<TreeAlignedDeviceViewScanNode, TreeNonAlignedDeviceViewScanNode> pair =
              scanNodes.computeIfAbsent(regionReplicaSet, ignored -> new Pair<>(null, null));
          DeviceTableScanNode scanNode;
          if (aligned) {
            if (pair.left == null) {
              pair.left = createTreeAlignedScanNode(node, regionReplicaSet);
            }
            scanNode = pair.left;
          } else {
            if (pair.right == null) {
              pair.right = createTreeNonAlignedScanNode(node, regionReplicaSet);
            }
            scanNode = pair.right;
          }
          appendToRegionDataSet(
              scanNode, deviceEntry, comparator, batchSize, materializers, memoryController);
          regionEntryCounts.merge(regionReplicaSet, 1, Integer::sum);
        }
      }

      for (Pair<TreeAlignedDeviceViewScanNode, TreeNonAlignedDeviceViewScanNode> pair :
          scanNodes.values()) {
        if (pair.left != null) {
          finishAndInstallDataSet(pair.left, comparator, materializers);
        }
        if (pair.right != null) {
          finishAndInstallDataSet(pair.right, comparator, materializers);
        }
      }
    } catch (IOException e) {
      closeSpillWriters(materializers.values());
      throw new UncheckedIOException(e);
    } catch (RuntimeException e) {
      closeSpillWriters(materializers.values());
      throw e;
    }

    if (scanNodes.isEmpty()) {
      node.setRegionReplicaSet(NOT_ASSIGNED);
      node.setTreeDBName(null);
      return Collections.singletonList(node);
    }

    List<PlanNode> result = new ArrayList<>();
    TRegionReplicaSet mostUsedRegion = null;
    int maxEntryCount = -1;
    for (Map.Entry<
            TRegionReplicaSet,
            Pair<TreeAlignedDeviceViewScanNode, TreeNonAlignedDeviceViewScanNode>>
        entry : topology.filterReachableCandidates(scanNodes.entrySet())) {
      if (entry.getValue().left != null) {
        result.add(entry.getValue().left);
      }
      if (entry.getValue().right != null) {
        result.add(entry.getValue().right);
      }
      int entryCount = regionEntryCounts.getOrDefault(entry.getKey(), 0);
      if (entryCount > maxEntryCount) {
        mostUsedRegion = entry.getKey();
        maxEntryCount = entryCount;
      }
    }
    if (mostUsedRegion == null) {
      throw new RootFIPlacementException(scanNodes.keySet());
    }
    context.mostUsedRegion = mostUsedRegion;
    sortPropertyContext.ifPresent(property -> applySortProperty(node, result, property, false));
    return result;
  }

  private TreeAlignedDeviceViewScanNode createTreeAlignedScanNode(
      TreeDeviceViewScanNode node, TRegionReplicaSet regionReplicaSet) {
    TreeAlignedDeviceViewScanNode scanNode =
        new TreeAlignedDeviceViewScanNode(
            queryId.genPlanNodeId(),
            node.getQualifiedObjectName(),
            node.getOutputSymbols(),
            node.getAssignments(),
            new ArrayList<>(),
            node.getTagAndAttributeIndexMap(),
            node.getScanOrder(),
            node.getTimePredicate().orElse(null),
            node.getPushDownPredicate(),
            node.getPushDownLimit(),
            node.getPushDownOffset(),
            node.isPushLimitToEachDevice(),
            node.containsNonAlignedDevice(),
            node.getTreeDBName(),
            node.getMeasurementColumnNameMap());
    scanNode.setRegionReplicaSet(regionReplicaSet);
    scanNode.setTopKRuntimeFilterSourceId(node.getTopKRuntimeFilterSourceId());
    return scanNode;
  }

  private TreeNonAlignedDeviceViewScanNode createTreeNonAlignedScanNode(
      TreeDeviceViewScanNode node, TRegionReplicaSet regionReplicaSet) {
    TreeNonAlignedDeviceViewScanNode scanNode =
        new TreeNonAlignedDeviceViewScanNode(
            queryId.genPlanNodeId(),
            node.getQualifiedObjectName(),
            node.getOutputSymbols(),
            node.getAssignments(),
            new ArrayList<>(),
            node.getTagAndAttributeIndexMap(),
            node.getScanOrder(),
            node.getTimePredicate().orElse(null),
            node.getPushDownPredicate(),
            node.getPushDownLimit(),
            node.getPushDownOffset(),
            node.isPushLimitToEachDevice(),
            node.containsNonAlignedDevice(),
            node.getTreeDBName(),
            node.getMeasurementColumnNameMap());
    scanNode.setRegionReplicaSet(regionReplicaSet);
    scanNode.setTopKRuntimeFilterSourceId(node.getTopKRuntimeFilterSourceId());
    return scanNode;
  }

  private void appendToRegionDataSet(
      DeviceTableScanNode scanNode,
      DeviceEntry deviceEntry,
      Comparator<DeviceEntry> comparator,
      long batchSize,
      Map<DeviceTableScanNode, AbstractDeviceEntryMaterializer> materializers,
      DeviceEntryMaterializationMemoryController memoryController)
      throws IOException {
    AbstractDeviceEntryMaterializer materializer =
        materializers.computeIfAbsent(
            scanNode,
            ignored ->
                comparator == null
                    ? new org.apache.iotdb.db.queryengine.plan.relational.metadata.spill
                        .DeviceEntryMaterializer(
                        queryId.getId(), scanNode.getPlanNodeId(), batchSize, false, queryContext)
                    : new DeviceEntrySortedMaterializer(
                        queryId.getId(),
                        scanNode.getPlanNodeId(),
                        batchSize,
                        comparator,
                        queryContext));
    memoryController.append(materializer, deviceEntry);
  }

  private void finishAndInstallDataSet(
      DeviceTableScanNode scanNode,
      Comparator<DeviceEntry> comparator,
      Map<DeviceTableScanNode, AbstractDeviceEntryMaterializer> materializers)
      throws IOException {
    DeviceEntryDataSet dataSet = materializers.get(scanNode).finish();
    installDataSet(scanNode, dataSet, comparator != null);
  }

  @Override
  public List<PlanNode> visitInformationSchemaTableScan(
      InformationSchemaTableScanNode node, PlanContext context) {
    final String tableName = node.getQualifiedObjectName().getObjectName();
    List<TDataNodeLocation> dataNodeLocations =
        dataNodeLocationSupplier.getDataNodeLocations(tableName);
    if (dataNodeLocations.isEmpty()) {
      throw new IoTDBRuntimeException(
          DataNodeQueryMessages
              .QUERY_EXCEPTION_NO_AVAILABLE_DATANODES_MAY_BE_THE_CLUSTER_IS_CLOSING_E13B8C50,
          TSStatusCode.NO_AVAILABLE_REPLICA.getStatusCode());
    }

    if (InformationSchema.TABLE_DISK_USAGE.equals(tableName)) {
      return buildTableDiskUsageScanNodes(node, dataNodeLocations);
    }
    return buildNormalInformationSchemaScanNodes(node, dataNodeLocations);
  }

  private List<PlanNode> buildNormalInformationSchemaScanNodes(
      InformationSchemaTableScanNode node, List<TDataNodeLocation> dataNodeLocations) {
    List<PlanNode> resultTableScanNodeList = new ArrayList<>();
    dataNodeLocations.forEach(
        dataNodeLocation ->
            resultTableScanNodeList.add(
                new InformationSchemaTableScanNode(
                    queryId.genPlanNodeId(),
                    node.getQualifiedObjectName(),
                    node.getOutputSymbols(),
                    node.getAssignments(),
                    node.getPushDownPredicate(),
                    node.getPushDownLimit(),
                    node.getPushDownOffset(),
                    new TRegionReplicaSet(null, ImmutableList.of(dataNodeLocation)))));
    return resultTableScanNodeList;
  }

  private List<PlanNode> buildTableDiskUsageScanNodes(
      InformationSchemaTableScanNode node, List<TDataNodeLocation> dataNodeLocations) {
    final int maxSubTaskNum =
        Math.max(
            1, IoTDBDescriptor.getInstance().getConfig().getMaxSubTaskNumForInformationTableScan());
    final Map<Integer, List<TRegionInfo>> regionsByDataNode =
        DataNodeLocationSupplierFactory.getReadableRegionsForTableDiskUsageInformationSchemaTable();
    final List<PlanNode> result = new ArrayList<>(dataNodeLocations.size() * maxSubTaskNum);
    for (TDataNodeLocation dataNodeLocation : dataNodeLocations) {
      final List<TRegionInfo> regionInfos = regionsByDataNode.get(dataNodeLocation.getDataNodeId());
      if (regionInfos == null || regionInfos.isEmpty()) {
        continue;
      }
      List<List<Integer>> subTaskRegions = splitRegionsBySubTask(regionInfos, maxSubTaskNum);
      for (List<Integer> regionIds : subTaskRegions) {
        result.add(
            new TableDiskUsageInformationSchemaTableScanNode(
                queryId.genPlanNodeId(),
                node.getQualifiedObjectName(),
                node.getOutputSymbols(),
                node.getAssignments(),
                node.getPushDownPredicate(),
                node.getPushDownLimit(),
                node.getPushDownOffset(),
                new TRegionReplicaSet(null, ImmutableList.of(dataNodeLocation)),
                regionIds));
      }
    }
    if (result.isEmpty()) {
      result.add(
          new TableDiskUsageInformationSchemaTableScanNode(
              queryId.genPlanNodeId(),
              node.getQualifiedObjectName(),
              node.getOutputSymbols(),
              node.getAssignments(),
              node.getPushDownPredicate(),
              node.getPushDownLimit(),
              node.getPushDownOffset(),
              new TRegionReplicaSet(
                  null, ImmutableList.of(DataNodeEndPoints.getLocalDataNodeLocation())),
              Collections.emptyList()));
    }
    return result;
  }

  private List<List<Integer>> splitRegionsBySubTask(
      List<TRegionInfo> regionInfos, int maxSubTaskNum) {
    int subTaskNum = Math.min(maxSubTaskNum, regionInfos.size());
    final List<List<Integer>> result = new ArrayList<>(subTaskNum);
    for (int i = 0; i < subTaskNum; i++) {
      result.add(new ArrayList<>());
    }
    for (int i = 0; i < regionInfos.size(); i++) {
      int groupIndex = i % subTaskNum;
      result.get(groupIndex).add(regionInfos.get(i).getConsensusGroupId().getId());
    }

    return result;
  }

  @Override
  public List<PlanNode> visitAggregation(AggregationNode node, PlanContext context) {
    List<Symbol> preGroupedSymbols = node.getPreGroupedSymbols();
    OrderingScheme expectedOrderingSchema;
    if (node.isStreamable()) {
      expectedOrderingSchema = constructOrderingSchema(preGroupedSymbols);
      context.setExpectedOrderingScheme(expectedOrderingSchema);
    } else {
      expectedOrderingSchema = null;
      context.clearExpectedOrderingScheme();
    }

    List<PlanNode> childrenNodes = node.getChild().accept(this, context);
    OrderingScheme childOrdering = nodeOrderingMap.get(childrenNodes.get(0).getPlanNodeId());
    if (node.isStreamable()) {
      // Child has Ordering, we need to check if it is the Ordering we expected
      if (childOrdering != null) {
        if (prefixMatched(childOrdering, node.getPreGroupedSymbols())) {
          nodeOrderingMap.put(node.getPlanNodeId(), expectedOrderingSchema);
        } else {
          // A required input organization (for example a TVF partition order) may override the
          // grouping order requested by the aggregation. Hash the groups instead of streaming
          // non-contiguous groups or treating this legal query as a planner error.
          node.setPreGroupedSymbols(ImmutableList.of());
        }
      } else if (context.deviceCrossRegion) {
        // Child has no Ordering and the device cross region, the grouped property of child is not
        // ensured, so we need to clear the attribute of AggNode
        node.setPreGroupedSymbols(ImmutableList.of());
        context.deviceCrossRegion = false;
      }
      // Child has no Ordering and the device doesn't cross region, do nothing here because the
      // logical optimizer 'TransformAggregationToStreamable' will ensure the grouped property of
      // child
    }

    //  push down aggregation if the child of aggregation node only has the union Node
    if (childrenNodes.size() == 1) {
      node.setChild(childrenNodes.get(0));
      AggregationNode physicalAggregation =
          withRateFunctionInputOrdering(
              node, childOrdering, findTimeOrderedDeviceScan(node, childrenNodes.get(0)));

      if (childrenNodes.get(0) instanceof UnionNode
          && physicalAggregation.getAggregations().values().stream()
              .noneMatch(aggregation -> aggregation.isDistinct() || aggregation.hasMask())) {
        UnionNode unionNode = (UnionNode) childrenNodes.get(0);
        List<PlanNode> children = unionNode.getChildren();

        //  1. add the project Node above the children of the union node
        List<PlanNode> newProjectNodes = new ArrayList<>();

        Map<Symbol, Collection<Symbol>> symbolMapping = unionNode.getSymbolMapping().asMap();
        for (int i = 0; i < children.size(); i++) {
          Assignments.Builder assignmentsBuilder = Assignments.builder();
          for (Map.Entry<Symbol, Collection<Symbol>> symbolEntry : symbolMapping.entrySet()) {
            List<Symbol> symbolList = (ImmutableList<Symbol>) symbolEntry.getValue();
            assignmentsBuilder.put(symbolEntry.getKey(), symbolList.get(i).toSymbolReference());
          }
          newProjectNodes.add(
              new ProjectNode(
                  queryId.genPlanNodeId(), children.get(i), assignmentsBuilder.build()));
        }

        // 2. split the aggregation into partial and final
        Pair<AggregationNode, AggregationNode> splitResult =
            split(physicalAggregation, symbolAllocator, queryId);
        AggregationNode intermediate = splitResult.right;

        // 3. add the aggregation node above the project node
        List<PlanNode> aggregationNodes =
            newProjectNodes.stream()
                .map(
                    child -> {
                      PlanNodeId planNodeId = queryId.genPlanNodeId();
                      AggregationNode aggregationNode =
                          new AggregationNode(
                              planNodeId,
                              child,
                              intermediate.getAggregations(),
                              intermediate.getGroupingSets(),
                              intermediate.getPreGroupedSymbols(),
                              intermediate.getStep(),
                              intermediate.getHashSymbol(),
                              intermediate.getGroupIdSymbol());
                      if (physicalAggregation.isStreamable() && childOrdering != null) {
                        nodeOrderingMap.put(planNodeId, expectedOrderingSchema);
                      }
                      return validateAggregationGrouping(aggregationNode);
                    })
                .collect(Collectors.toList());

        // 4. Add a Collect Node under the final Aggregation Node, and add the partial Aggregation
        // nodes as its children
        CollectNode collectNode =
            new CollectNode(queryId.genPlanNodeId(), aggregationNodes.get(0).getOutputSymbols());
        collectNode.setChildren(aggregationNodes);
        splitResult.left.setChild(collectNode);
        return Collections.singletonList(validateAggregationGrouping(splitResult.left));
      }

      return Collections.singletonList(validateAggregationGrouping(physicalAggregation));
    }

    // We cannot do multi-stage Aggregate if any aggregation-function is distinct.
    // For Aggregation with mask, there is no need to do multi-stage Aggregate because the
    // MarkDistinctNode will merge all data from different child.
    if (node.getAggregations().values().stream()
        .anyMatch(aggregation -> aggregation.isDistinct() || aggregation.hasMask())) {
      PlanNode physicalChild =
          mergeChildrenViaCollectOrMergeSort(
              nodeOrderingMap.get(childrenNodes.get(0).getPlanNodeId()), childrenNodes);
      node.setChild(physicalChild);
      return Collections.singletonList(
          validateAggregationGrouping(
              withRateFunctionInputOrdering(
                  node, nodeOrderingMap.get(physicalChild.getPlanNodeId()))));
    }
    Pair<AggregationNode, AggregationNode> splitResult = split(node, symbolAllocator, queryId);
    AggregationNode intermediate = splitResult.right;

    childrenNodes =
        childrenNodes.stream()
            .map(
                child -> {
                  PlanNodeId planNodeId = queryId.genPlanNodeId();
                  AggregationNode aggregationNode =
                      new AggregationNode(
                          planNodeId,
                          child,
                          intermediate.getAggregations(),
                          intermediate.getGroupingSets(),
                          intermediate.getPreGroupedSymbols(),
                          intermediate.getStep(),
                          intermediate.getHashSymbol(),
                          intermediate.getGroupIdSymbol());
                  if (node.isStreamable() && childOrdering != null) {
                    nodeOrderingMap.put(planNodeId, expectedOrderingSchema);
                  }
                  return validateAggregationGrouping(aggregationNode);
                })
            .collect(Collectors.toList());
    splitResult.left.setChild(
        mergeChildrenViaCollectOrMergeSort(
            nodeOrderingMap.get(childrenNodes.get(0).getPlanNodeId()), childrenNodes));
    return Collections.singletonList(validateAggregationGrouping(splitResult.left));
  }

  private AggregationNode validateAggregationGrouping(AggregationNode node) {
    if (!node.getPreGroupedSymbols().isEmpty()
        && groupingInvalidatedByCollect(node.getChild(), node.getPreGroupedSymbols())) {
      node.setPreGroupedSymbols(ImmutableList.of());
      nodeOrderingMap.remove(node.getPlanNodeId());
    }
    return node;
  }

  /** Whether an unordered fan-in invalidates a previously established grouping property. */
  private boolean groupingInvalidatedByCollect(PlanNode node, List<Symbol> grouping) {
    if (grouping.isEmpty()) {
      return false;
    }
    if ((node instanceof CollectNode || node instanceof UnionNode)
        && node.getChildren().size() > 1) {
      return true;
    }
    OrderingScheme ordering = nodeOrderingMap.get(node.getPlanNodeId());
    if (ordering != null && prefixMatched(ordering, grouping)) {
      return false;
    }
    // A completed aggregation emits each full grouping key once, even when it hashes its input.
    if (node instanceof AggregationNode) {
      AggregationNode aggregation = (AggregationNode) node;
      if (!aggregation.getStep().isOutputPartial()
          && aggregation.getGroupingSetCount() == 1
          && grouping.containsAll(aggregation.getGroupingKeys())) {
        return false;
      }
    }
    if (node instanceof ProjectNode) {
      ProjectNode project = (ProjectNode) node;
      List<Symbol> inputs = new ArrayList<>();
      for (Symbol symbol : grouping) {
        Expression expression = project.getAssignments().get(symbol);
        if (!(expression instanceof SymbolReference)) {
          // A computed key cannot inherit a branch-local continuity proof.
          return containsUnorderedCollect(project.getChild());
        }
        inputs.add(Symbol.from(expression));
      }
      return groupingInvalidatedByCollect(project.getChild(), inputs);
    }
    for (PlanNode child : node.getChildren()) {
      if (groupingInvalidatedByCollect(child, grouping)) {
        return true;
      }
    }
    return false;
  }

  private boolean containsUnorderedCollect(PlanNode node) {
    if ((node instanceof CollectNode || node instanceof UnionNode)
        && node.getChildren().size() > 1) {
      return true;
    }
    return node.getChildren().stream().anyMatch(this::containsUnorderedCollect);
  }

  private static AggregationNode withRateFunctionInputOrdering(
      AggregationNode node, OrderingScheme childOrdering) {
    return withRateFunctionInputOrdering(node, childOrdering, null);
  }

  /**
   * @param timeOrderedScan the child's scan when the scan input is already time ordered per group,
   *     or {@code null} when no such guarantee was established
   */
  private static AggregationNode withRateFunctionInputOrdering(
      AggregationNode node, OrderingScheme childOrdering, DeviceTableScanNode timeOrderedScan) {
    PlanNode child = node.getChild();
    Map<Symbol, AggregationNode.Aggregation> aggregations = new LinkedHashMap<>();
    node.getAggregations()
        .forEach(
            (symbol, aggregation) ->
                aggregations.put(
                    symbol,
                    new AggregationNode.Aggregation(
                        aggregation.getResolvedFunction(),
                        aggregation.getArguments(),
                        aggregation.isDistinct(),
                        aggregation.getFilter(),
                        aggregation.getOrderingScheme(),
                        aggregation.getMask(),
                        (timeOrderedScan != null
                                && isTimeArgumentNativeTime(aggregation, child, timeOrderedScan))
                            || isInputOrderedByTimeAscending(
                                aggregation,
                                node.getStep(),
                                node.getGroupingKeys(),
                                childOrdering))));
    return AggregationNode.builderFrom(node).setAggregations(aggregations).build();
  }

  static boolean isInputOrderedByTimeAscending(
      AggregationNode.Aggregation aggregation,
      AggregationNode.Step step,
      List<Symbol> groupingKeys,
      OrderingScheme childOrdering) {
    if (step != SINGLE || childOrdering == null) {
      return false;
    }
    int timeArgumentIndex =
        getOrderedInputTimeArgumentIndex(
            aggregation.getResolvedFunction().getSignature().getName());
    if (timeArgumentIndex < 0 || aggregation.getArguments().size() <= timeArgumentIndex) {
      return false;
    }

    Symbol timeSymbol = Symbol.from(aggregation.getArguments().get(timeArgumentIndex));
    List<Symbol> orderBy = childOrdering.getOrderBy();
    int timeIndex = orderBy.indexOf(timeSymbol);
    if (timeIndex < 0 || !childOrdering.getOrdering(timeSymbol).isAscending()) {
      return false;
    }

    Set<Symbol> groupingKeySet = new HashSet<>(groupingKeys);
    for (int i = 0; i < timeIndex; i++) {
      if (!groupingKeySet.contains(orderBy.get(i))) {
        return false;
      }
    }
    return true;
  }

  /**
   * Returns the child's scan when its input is time ordered per output group, or {@code null}. Only
   * ordered-input families benefit from the guarantee, so the table schema is not loaded for plain
   * aggregations such as {@code count} or {@code sum}.
   */
  private DeviceTableScanNode findTimeOrderedDeviceScan(AggregationNode node, PlanNode child) {
    if (node.getAggregations().values().stream()
        .noneMatch(
            aggregation ->
                isOrderedInputFunction(
                    aggregation.getResolvedFunction().getSignature().getName()))) {
      return null;
    }
    DeviceTableScanNode scan = findOrderedDeviceScan(child);
    if (scan == null) {
      return null;
    }
    return isDeviceScanTimeOrderedPerGroup(
            node.getStep(),
            node.getGroupingKeys(),
            child,
            scan,
            analysis.getTableColumnSchema(scan.getQualifiedObjectName()))
        ? scan
        : null;
  }

  static boolean isDeviceScanTimeOrderedPerGroup(
      AggregationNode.Step step,
      List<Symbol> groupingKeys,
      PlanNode child,
      DeviceTableScanNode scan,
      Map<Symbol, ColumnSchema> tableColumnSchema) {
    if (step != AggregationNode.Step.SINGLE || scan.getScanOrder() != Ordering.ASC) {
      return false;
    }
    int deviceEntryCount = scan.getDeviceEntryCount();
    if (deviceEntryCount <= 0) {
      return false;
    }
    if (deviceEntryCount == 1) {
      return true;
    }
    if (tableColumnSchema == null) {
      return false;
    }
    Set<String> groupedColumnNames =
        TagColumnUtils.tagColumnNames(
            resolveSymbolsToScanLevel(child, groupingKeys), scan.getAssignments());
    return TagColumnUtils.coversAllTagColumns(tableColumnSchema, groupedColumnNames);
  }

  static boolean isTimeArgumentNativeTime(
      AggregationNode.Aggregation aggregation, PlanNode child, DeviceTableScanNode scan) {
    int timeArgumentIndex =
        getOrderedInputTimeArgumentIndex(
            aggregation.getResolvedFunction().getSignature().getName());
    if (timeArgumentIndex < 0 || aggregation.getArguments().size() <= timeArgumentIndex) {
      return false;
    }
    Expression timeArgument = aggregation.getArguments().get(timeArgumentIndex);
    if (!(timeArgument instanceof SymbolReference)) {
      return false;
    }
    for (Symbol symbol :
        resolveSymbolsToScanLevel(child, Collections.singletonList(Symbol.from(timeArgument)))) {
      if (scan.isTimeColumn(symbol)) {
        return true;
      }
    }
    return false;
  }

  static DeviceTableScanNode findOrderedDeviceScan(PlanNode node) {
    PlanNode cursor = node;
    while (cursor instanceof ProjectNode || cursor instanceof FilterNode) {
      if (cursor.getChildren().size() != 1) {
        return null;
      }
      cursor = cursor.getChildren().get(0);
    }
    if (cursor instanceof AggregationTableScanNode
        || cursor instanceof TreeDeviceViewScanNode
        || cursor instanceof ExternalTsFileScanNode) {
      return null;
    }
    return cursor instanceof DeviceTableScanNode ? (DeviceTableScanNode) cursor : null;
  }

  private static Set<Symbol> resolveSymbolsToScanLevel(PlanNode node, Collection<Symbol> symbols) {
    Set<Symbol> current = new HashSet<>(symbols);
    PlanNode cursor = node;
    while (true) {
      if (cursor instanceof ProjectNode) {
        Map<Symbol, Expression> assignments = ((ProjectNode) cursor).getAssignments().getMap();
        Set<Symbol> mapped = new HashSet<>();
        for (Symbol symbol : current) {
          Expression expression = assignments.get(symbol);
          if (expression instanceof SymbolReference) {
            mapped.add(Symbol.from(expression));
          }
        }
        current = mapped;
        cursor = cursor.getChildren().get(0);
      } else if (cursor instanceof FilterNode) {
        cursor = cursor.getChildren().get(0);
      } else {
        return current;
      }
    }
  }

  /**
   * Returns the position of the time argument in an aggregation's argument list, or {@code -1} when
   * the function's accumulators do not require time-ordered input. Both ordering checks must use
   * this helper: a new family (for example the integral family, whose time argument is {@code
   * integral(value, time_unit, time)}) only needs to be registered here, and its time argument
   * index then applies to the ordering-based and the scan-based check alike.
   */
  private static int getOrderedInputTimeArgumentIndex(String functionName) {
    // RATE, INCREASE, IRATE and DELTA take (value, time, ...).
    if (RATE.equalsIgnoreCase(functionName)
        || INCREASE.equalsIgnoreCase(functionName)
        || IRATE.equalsIgnoreCase(functionName)
        || DELTA.equalsIgnoreCase(functionName)) {
      return 1;
    }
    if (INTEGRAL.equalsIgnoreCase(functionName)) {
      return 2;
    }
    return -1;
  }

  private static boolean isOrderedInputFunction(String functionName) {
    return getOrderedInputTimeArgumentIndex(functionName) >= 0;
  }

  private boolean prefixMatched(OrderingScheme childOrdering, List<Symbol> preGroupedSymbols) {
    List<Symbol> orderKeys = childOrdering.getOrderBy();
    if (orderKeys.size() < preGroupedSymbols.size()) {
      return false;
    }

    for (int i = 0; i < preGroupedSymbols.size(); i++) {
      if (!orderKeys.get(i).equals(preGroupedSymbols.get(i))) {
        return false;
      }
    }
    return true;
  }

  @Override
  public List<PlanNode> visitAggregationTableScan(
      AggregationTableScanNode node, PlanContext context) {
    String dbName = node.getQualifiedObjectName().getDatabaseName();
    DataPartition dataPartition = analysis.getDataPartitionInfo();
    if (dbName == null || dataPartition == null) {
      node.setRegionReplicaSet(NOT_ASSIGNED);
      return Collections.singletonList(node);
    }

    if (node.getCoordinatorDeviceEntryDataSet() != null
        && node.getCoordinatorDeviceEntryDataSet().isSpilled()) {
      return constructSpilledAggregationTableScanByRegionReplicaSet(
          node, context, dataPartition, dbName);
    }

    AggregationDistributionInfo distributionInfo =
        prepareAggregationDistribution(node, dbName, dataPartition, context);

    Map<TRegionReplicaSet, AggregationTableScanNode> regionNodeMap = new HashMap<>();
    buildRegionNodeMap(
        node, distributionInfo.regionReplicaSetsList, regionNodeMap, distributionInfo.templateNode);

    List<PlanNode> resultTableScanNodeList = new ArrayList<>();
    TRegionReplicaSet mostUsedDataRegion = null;
    int maxDeviceEntrySizeOfTableScan = 0;
    for (Map.Entry<TRegionReplicaSet, AggregationTableScanNode> entry :
        topology.filterReachableCandidates(regionNodeMap.entrySet())) {
      DeviceTableScanNode subDeviceTableScanNode = entry.getValue();
      resultTableScanNodeList.add(subDeviceTableScanNode);

      if (mostUsedDataRegion == null
          || subDeviceTableScanNode.getDeviceEntries().size() > maxDeviceEntrySizeOfTableScan) {
        mostUsedDataRegion = entry.getKey();
        maxDeviceEntrySizeOfTableScan = subDeviceTableScanNode.getDeviceEntries().size();
      }
    }
    if (mostUsedDataRegion == null) {
      throw new RootFIPlacementException(regionNodeMap.keySet());
    }
    context.mostUsedRegion = mostUsedDataRegion;

    if (context.hasSortProperty) {
      processSortProperty(node, resultTableScanNodeList, context);
    }

    if (distributionInfo.needSplit) {
      AggregationNode finalAggregation = distributionInfo.finalAggregation;
      if (resultTableScanNodeList.size() == 1) {
        finalAggregation.setChild(resultTableScanNodeList.get(0));
      } else if (resultTableScanNodeList.size() > 1) {
        OrderingScheme childOrdering =
            nodeOrderingMap.get(resultTableScanNodeList.get(0).getPlanNodeId());
        finalAggregation.setChild(
            mergeChildrenViaCollectOrMergeSort(childOrdering, resultTableScanNodeList));
      } else {
        throw new IllegalStateException(
            DataNodeQueryMessages.LIST_PLANNODE_SIZE_SHOULD_1_BUT_NOW_IS);
      }
      resultTableScanNodeList =
          Collections.singletonList(validateAggregationGrouping(finalAggregation));
    }

    return resultTableScanNodeList;
  }

  private List<PlanNode> constructSpilledAggregationTableScanByRegionReplicaSet(
      AggregationTableScanNode node,
      PlanContext context,
      DataPartition dataPartition,
      String dbName) {
    Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>> seriesSlotMap =
        dataPartition.getDataPartitionMap().get(dbName);
    if (seriesSlotMap == null) {
      throw new SemanticException(
          String.format(DataNodeQueryMessages.GIVEN_QUERIED_DATABASE_S_IS_NOT_EXIST, dbName));
    }

    long batchSize =
        IoTDBDescriptor.getInstance().getMemoryConfig().getTableQueryDeviceEntryBatchSizeInBytes();
    Map<Integer, List<TRegionReplicaSet>> cachedSeriesSlotWithRegions = new HashMap<>();
    Map<TRegionReplicaSet, PlanNodeId> regionPlanNodeIds = new HashMap<>();
    Map<TRegionReplicaSet, AbstractDeviceEntryMaterializer> stagingMaterializers = new HashMap<>();
    Map<TRegionReplicaSet, DeviceEntryDataSet> stagingDataSets = new HashMap<>();
    Map<TRegionReplicaSet, Map<DeviceEntry, Integer>> crossRegionDevicesByRegion = new HashMap<>();
    Map<TRegionReplicaSet, Integer> regionEntryCounts = new HashMap<>();
    DeviceEntryMaterializationMemoryController memoryController =
        new DeviceEntryMaterializationMemoryController(batchSize);
    boolean mayUseLastCache = node.mayUseLastCache();
    boolean hasCrossRegionDevice = false;
    try (DeviceEntryReader reader = node.getCoordinatorDeviceEntryDataSet().openConsumingReader()) {
      while (reader.hasNext()) {
        DeviceEntry deviceEntry = reader.next();
        List<TRegionReplicaSet> regions =
            getDeviceReplicaSets(
                dataPartition,
                seriesSlotMap,
                deviceEntry.getDeviceID(),
                node.getTimeFilter(),
                cachedSeriesSlotWithRegions);
        if (regions.size() > 1) {
          hasCrossRegionDevice = true;
          context.deviceCrossRegion = true;
          if (mayUseLastCache) {
            queryContext.setNeedUpdateScanNumForLastQuery(true);
            regions.forEach(
                region ->
                    crossRegionDevicesByRegion
                        .computeIfAbsent(region, ignored -> new HashMap<>())
                        .put(deviceEntry, 1));
          }
        }
        for (TRegionReplicaSet region : regions) {
          PlanNodeId regionPlanNodeId =
              regionPlanNodeIds.computeIfAbsent(region, ignored -> queryId.genPlanNodeId());
          stagingMaterializers.computeIfAbsent(
              region,
              ignored ->
                  new DeviceEntryMaterializer(
                      queryId.getId(), regionPlanNodeId, batchSize, false, queryContext));
          memoryController.append(stagingMaterializers.get(region), deviceEntry);
          regionEntryCounts.merge(region, 1, Integer::sum);
        }
      }
      for (Map.Entry<TRegionReplicaSet, AbstractDeviceEntryMaterializer> entry :
          stagingMaterializers.entrySet()) {
        stagingDataSets.put(entry.getKey(), entry.getValue().finish());
      }
    } catch (IOException e) {
      closeSpillWriters(stagingMaterializers.values());
      throw new UncheckedIOException(e);
    } catch (RuntimeException e) {
      closeSpillWriters(stagingMaterializers.values());
      throw e;
    }

    boolean needSplit = hasCrossRegionDevice && node.getStep() == SINGLE;
    AggregationTableScanNode templateNode = node;
    AggregationNode finalAggregation = null;
    try {
      if (needSplit) {
        Pair<AggregationNode, AggregationTableScanNode> splitResult =
            split(node, symbolAllocator, queryId);
        finalAggregation = splitResult.left;
        templateNode = splitResult.right;
        if (!context.hasSortProperty && finalAggregation.isStreamable()) {
          context.setExpectedOrderingScheme(constructOrderingSchema(node.getPreGroupedSymbols()));
        }
      }
    } catch (RuntimeException e) {
      closeDeviceEntryDataSets(stagingDataSets.values());
      throw e;
    }

    Optional<SortPropertyContext> sortPropertyContext;
    try {
      sortPropertyContext =
          context.hasSortProperty ? analyzeSortProperty(node, context) : Optional.empty();
    } catch (RuntimeException e) {
      closeDeviceEntryDataSets(stagingDataSets.values());
      throw e;
    }
    Comparator<DeviceEntry> comparator =
        sortPropertyContext.map(property -> property.comparator).orElse(null);
    Map<TRegionReplicaSet, AggregationTableScanNode> scanNodes = new HashMap<>();
    try {
      for (Map.Entry<TRegionReplicaSet, DeviceEntryDataSet> entry : stagingDataSets.entrySet()) {
        TRegionReplicaSet region = entry.getKey();
        PlanNodeId regionPlanNodeId = regionPlanNodeIds.get(region);
        AggregationTableScanNode scanNode =
            createAggregationScanNode(templateNode, regionPlanNodeId, region);
        DeviceEntryDataSet dataSet =
            finishRegionStagingDataSet(entry.getValue(), regionPlanNodeId, batchSize, comparator);
        installDataSet(scanNode, dataSet, comparator != null);
        if (!crossRegionDevicesByRegion.isEmpty()) {
          scanNode.setDeviceCountMap(
              crossRegionDevicesByRegion.getOrDefault(region, Collections.emptyMap()));
        }
        scanNodes.put(region, scanNode);
      }
    } catch (IOException e) {
      closeDeviceEntryDataSets(stagingDataSets.values());
      throw new UncheckedIOException(e);
    } catch (RuntimeException e) {
      closeDeviceEntryDataSets(stagingDataSets.values());
      throw e;
    }

    if (scanNodes.isEmpty()) {
      node.setRegionReplicaSet(NOT_ASSIGNED);
      return Collections.singletonList(node);
    }

    List<PlanNode> result = new ArrayList<>();
    TRegionReplicaSet mostUsedRegion = null;
    int maxEntryCount = -1;
    for (Map.Entry<TRegionReplicaSet, AggregationTableScanNode> entry :
        topology.filterReachableCandidates(scanNodes.entrySet())) {
      result.add(entry.getValue());
      int entryCount = regionEntryCounts.getOrDefault(entry.getKey(), 0);
      if (entryCount > maxEntryCount) {
        mostUsedRegion = entry.getKey();
        maxEntryCount = entryCount;
      }
    }
    if (mostUsedRegion == null) {
      throw new RootFIPlacementException(scanNodes.keySet());
    }
    context.mostUsedRegion = mostUsedRegion;
    sortPropertyContext.ifPresent(property -> applySortProperty(node, result, property, false));

    if (needSplit) {
      if (result.size() == 1) {
        finalAggregation.setChild(result.get(0));
      } else {
        finalAggregation.setChild(
            mergeChildrenViaCollectOrMergeSort(
                nodeOrderingMap.get(result.get(0).getPlanNodeId()), result));
      }
      return Collections.singletonList(validateAggregationGrouping(finalAggregation));
    }
    return result;
  }

  private AggregationTableScanNode createAggregationScanNode(
      AggregationTableScanNode template,
      PlanNodeId planNodeId,
      TRegionReplicaSet regionReplicaSet) {
    AggregationTableScanNode scanNode =
        new AggregationTableScanNode(
            planNodeId,
            template.getQualifiedObjectName(),
            template.getOutputSymbols(),
            template.getAssignments(),
            new ArrayList<>(),
            template.getTagAndAttributeIndexMap(),
            template.getScanOrder(),
            template.getTimePredicate().orElse(null),
            template.getPushDownPredicate(),
            template.getPushDownLimit(),
            template.getPushDownOffset(),
            template.isPushLimitToEachDevice(),
            template.containsNonAlignedDevice(),
            template.getProjection(),
            template.getAggregations(),
            template.getGroupingSets(),
            template.getPreGroupedSymbols(),
            template.getStep(),
            template.getGroupIdSymbol());
    scanNode.setRegionReplicaSet(regionReplicaSet);
    return scanNode;
  }

  @Override
  public List<PlanNode> visitAggregationTreeDeviceViewScan(
      AggregationTreeDeviceViewScanNode node, PlanContext context) {
    String dbName = node.getTreeDBName();
    DataPartition dataPartition = analysis.getDataPartitionInfo();
    if (dbName == null || dataPartition == null) {
      node.setRegionReplicaSet(NOT_ASSIGNED);
      return Collections.singletonList(
          new AlignedAggregationTreeDeviceViewScanNode(
              node.getPlanNodeId(),
              node.getQualifiedObjectName(),
              node.getOutputSymbols(),
              node.getAssignments(),
              node.getDeviceEntries(),
              node.getTagAndAttributeIndexMap(),
              node.getScanOrder(),
              node.getTimePredicate().orElse(null),
              node.getPushDownPredicate(),
              node.getPushDownLimit(),
              node.getPushDownOffset(),
              node.isPushLimitToEachDevice(),
              node.containsNonAlignedDevice(),
              node.getProjection(),
              node.getAggregations(),
              node.getGroupingSets(),
              node.getPreGroupedSymbols(),
              node.getStep(),
              node.getGroupIdSymbol(),
              node.getTreeDBName(),
              node.getMeasurementColumnNameMap()));
    }

    if (node.getCoordinatorDeviceEntryDataSet() != null
        && node.getCoordinatorDeviceEntryDataSet().isSpilled()) {
      return constructSpilledAggregationTreeDeviceViewScanByRegionReplicaSet(
          node, context, dataPartition, dbName);
    }

    AggregationDistributionInfo distributionInfo =
        prepareAggregationDistribution(node, dbName, dataPartition, context);

    List<List<TRegionReplicaSet>> regionReplicaSetsList = distributionInfo.regionReplicaSetsList;
    AggregationTableScanNode templateNode = distributionInfo.templateNode;
    AggregationNode finalAggregation = distributionInfo.finalAggregation;
    boolean needSplit = distributionInfo.needSplit;

    Map<
            TRegionReplicaSet,
            Pair<
                AlignedAggregationTreeDeviceViewScanNode,
                NonAlignedAggregationTreeDeviceViewScanNode>>
        tableScanNodeMap = new HashMap<>();

    // construct AlignedAggregationTreeDeviceViewScanNode and
    // NonAlignedAggregationTreeDeviceViewScanNode for each region
    for (int i = 0; i < regionReplicaSetsList.size(); i++) {
      DeviceEntry deviceEntry = node.getDeviceEntries().get(i);
      List<TRegionReplicaSet> regionReplicaSets = regionReplicaSetsList.get(i);

      for (TRegionReplicaSet regionReplicaSet : regionReplicaSets) {
        boolean aligned = deviceEntry instanceof AlignedDeviceEntry;
        Pair<AlignedAggregationTreeDeviceViewScanNode, NonAlignedAggregationTreeDeviceViewScanNode>
            pair = tableScanNodeMap.computeIfAbsent(regionReplicaSet, k -> new Pair<>(null, null));

        if (aligned && pair.left == null) {
          AlignedAggregationTreeDeviceViewScanNode scanNode =
              new AlignedAggregationTreeDeviceViewScanNode(
                  queryId.genPlanNodeId(),
                  templateNode.getQualifiedObjectName(),
                  templateNode.getOutputSymbols(),
                  templateNode.getAssignments(),
                  new ArrayList<>(),
                  templateNode.getTagAndAttributeIndexMap(),
                  templateNode.getScanOrder(),
                  templateNode.getTimePredicate().orElse(null),
                  templateNode.getPushDownPredicate(),
                  templateNode.getPushDownLimit(),
                  templateNode.getPushDownOffset(),
                  templateNode.isPushLimitToEachDevice(),
                  templateNode.containsNonAlignedDevice(),
                  templateNode.getProjection(),
                  templateNode.getAggregations(),
                  templateNode.getGroupingSets(),
                  templateNode.getPreGroupedSymbols(),
                  templateNode.getStep(),
                  templateNode.getGroupIdSymbol(),
                  node.getTreeDBName(),
                  node.getMeasurementColumnNameMap());
          scanNode.setRegionReplicaSet(regionReplicaSet);
          pair.left = scanNode;
        }

        if (!aligned && pair.right == null) {
          NonAlignedAggregationTreeDeviceViewScanNode scanNode =
              new NonAlignedAggregationTreeDeviceViewScanNode(
                  queryId.genPlanNodeId(),
                  templateNode.getQualifiedObjectName(),
                  templateNode.getOutputSymbols(),
                  templateNode.getAssignments(),
                  new ArrayList<>(),
                  templateNode.getTagAndAttributeIndexMap(),
                  templateNode.getScanOrder(),
                  templateNode.getTimePredicate().orElse(null),
                  templateNode.getPushDownPredicate(),
                  templateNode.getPushDownLimit(),
                  templateNode.getPushDownOffset(),
                  templateNode.isPushLimitToEachDevice(),
                  templateNode.containsNonAlignedDevice(),
                  templateNode.getProjection(),
                  templateNode.getAggregations(),
                  templateNode.getGroupingSets(),
                  templateNode.getPreGroupedSymbols(),
                  templateNode.getStep(),
                  templateNode.getGroupIdSymbol(),
                  node.getTreeDBName(),
                  node.getMeasurementColumnNameMap());
          scanNode.setRegionReplicaSet(regionReplicaSet);
          pair.right = scanNode;
        }

        if (aligned) {
          pair.left.appendDeviceEntry(deviceEntry);
        } else {
          pair.right.appendDeviceEntry(deviceEntry);
        }
      }
    }

    if (tableScanNodeMap.isEmpty()) {
      node.setRegionReplicaSet(NOT_ASSIGNED);
      return Collections.singletonList(node);
    }

    List<PlanNode> resultTableScanNodeList = new ArrayList<>();
    TRegionReplicaSet mostUsedDataRegion = null;
    int maxDeviceEntrySizeOfTableScan = 0;
    for (Map.Entry<
            TRegionReplicaSet,
            Pair<
                AlignedAggregationTreeDeviceViewScanNode,
                NonAlignedAggregationTreeDeviceViewScanNode>>
        entry : topology.filterReachableCandidates(tableScanNodeMap.entrySet())) {
      TRegionReplicaSet regionReplicaSet = entry.getKey();
      Pair<AlignedAggregationTreeDeviceViewScanNode, NonAlignedAggregationTreeDeviceViewScanNode>
          pair = entry.getValue();
      int currentDeviceEntrySize = 0;

      if (pair.left != null) {
        currentDeviceEntrySize += pair.left.getDeviceEntries().size();
        resultTableScanNodeList.add(pair.left);
      }

      if (pair.right != null) {
        currentDeviceEntrySize += pair.right.getDeviceEntries().size();
        resultTableScanNodeList.add(pair.right);
      }

      if (mostUsedDataRegion == null || currentDeviceEntrySize > maxDeviceEntrySizeOfTableScan) {
        mostUsedDataRegion = regionReplicaSet;
        maxDeviceEntrySizeOfTableScan = currentDeviceEntrySize;
      }
    }
    if (mostUsedDataRegion == null) {
      throw new RootFIPlacementException(tableScanNodeMap.keySet());
    }
    context.mostUsedRegion = mostUsedDataRegion;

    if (context.hasSortProperty) {
      processSortProperty(node, resultTableScanNodeList, context);
    }

    if (needSplit) {
      if (resultTableScanNodeList.size() == 1) {
        finalAggregation.setChild(resultTableScanNodeList.get(0));
      } else if (resultTableScanNodeList.size() > 1) {
        OrderingScheme childOrdering =
            nodeOrderingMap.get(resultTableScanNodeList.get(0).getPlanNodeId());
        finalAggregation.setChild(
            mergeChildrenViaCollectOrMergeSort(childOrdering, resultTableScanNodeList));
      } else {
        throw new IllegalStateException(
            DataNodeQueryMessages.LIST_PLANNODE_SIZE_SHOULD_1_BUT_NOW_IS);
      }
      resultTableScanNodeList =
          Collections.singletonList(validateAggregationGrouping(finalAggregation));
    }

    return resultTableScanNodeList;
  }

  private List<PlanNode> constructSpilledAggregationTreeDeviceViewScanByRegionReplicaSet(
      AggregationTreeDeviceViewScanNode node,
      PlanContext context,
      DataPartition dataPartition,
      String dbName) {
    Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>> seriesSlotMap =
        dataPartition.getDataPartitionMap().get(dbName);
    if (seriesSlotMap == null) {
      throw new SemanticException(
          String.format(DataNodeQueryMessages.GIVEN_QUERIED_DATABASE_S_IS_NOT_EXIST, dbName));
    }

    long batchSize =
        IoTDBDescriptor.getInstance().getMemoryConfig().getTableQueryDeviceEntryBatchSizeInBytes();
    boolean hasCrossRegionDevice = false;
    Map<Integer, List<TRegionReplicaSet>> cachedSeriesSlotWithRegions = new HashMap<>();
    Map<TRegionReplicaSet, Pair<PlanNodeId, PlanNodeId>> regionPlanNodeIds = new HashMap<>();
    Map<PlanNodeId, AbstractDeviceEntryMaterializer> stagingMaterializers = new HashMap<>();
    Map<PlanNodeId, DeviceEntryDataSet> stagingDataSets = new HashMap<>();
    Map<TRegionReplicaSet, Integer> regionEntryCounts = new HashMap<>();
    DeviceEntryMaterializationMemoryController memoryController =
        new DeviceEntryMaterializationMemoryController(batchSize);
    try (DeviceEntryReader reader = node.getCoordinatorDeviceEntryDataSet().openConsumingReader()) {
      while (reader.hasNext()) {
        DeviceEntry deviceEntry = reader.next();
        List<TRegionReplicaSet> regions =
            getDeviceReplicaSets(
                dataPartition,
                seriesSlotMap,
                deviceEntry.getDeviceID(),
                node.getTimeFilter(),
                cachedSeriesSlotWithRegions);
        if (regions.size() > 1) {
          hasCrossRegionDevice = true;
          context.deviceCrossRegion = true;
        }
        boolean aligned = deviceEntry instanceof AlignedDeviceEntry;
        for (TRegionReplicaSet region : regions) {
          Pair<PlanNodeId, PlanNodeId> planNodeIds =
              regionPlanNodeIds.computeIfAbsent(region, ignored -> new Pair<>(null, null));
          PlanNodeId planNodeId;
          if (aligned) {
            if (planNodeIds.left == null) {
              planNodeIds.left = queryId.genPlanNodeId();
            }
            planNodeId = planNodeIds.left;
          } else {
            if (planNodeIds.right == null) {
              planNodeIds.right = queryId.genPlanNodeId();
            }
            planNodeId = planNodeIds.right;
          }
          stagingMaterializers.computeIfAbsent(
              planNodeId,
              ignored ->
                  new DeviceEntryMaterializer(
                      queryId.getId(), planNodeId, batchSize, false, queryContext));
          memoryController.append(stagingMaterializers.get(planNodeId), deviceEntry);
          regionEntryCounts.merge(region, 1, Integer::sum);
        }
      }
      for (Map.Entry<PlanNodeId, AbstractDeviceEntryMaterializer> entry :
          stagingMaterializers.entrySet()) {
        stagingDataSets.put(entry.getKey(), entry.getValue().finish());
      }
    } catch (IOException e) {
      closeSpillWriters(stagingMaterializers.values());
      throw new UncheckedIOException(e);
    } catch (RuntimeException e) {
      closeSpillWriters(stagingMaterializers.values());
      throw e;
    }

    boolean needSplit = hasCrossRegionDevice && node.getStep() == SINGLE;
    AggregationTableScanNode templateNode = node;
    AggregationNode finalAggregation = null;
    try {
      if (needSplit) {
        Pair<AggregationNode, AggregationTableScanNode> splitResult =
            split(node, symbolAllocator, queryId);
        finalAggregation = splitResult.left;
        templateNode = splitResult.right;
        if (!context.hasSortProperty && finalAggregation.isStreamable()) {
          context.setExpectedOrderingScheme(constructOrderingSchema(node.getPreGroupedSymbols()));
        }
      }
    } catch (RuntimeException e) {
      closeDeviceEntryDataSets(stagingDataSets.values());
      throw e;
    }

    Optional<SortPropertyContext> sortPropertyContext;
    try {
      sortPropertyContext =
          context.hasSortProperty ? analyzeSortProperty(node, context) : Optional.empty();
    } catch (RuntimeException e) {
      closeDeviceEntryDataSets(stagingDataSets.values());
      throw e;
    }
    Comparator<DeviceEntry> comparator =
        sortPropertyContext.map(property -> property.comparator).orElse(null);
    Map<
            TRegionReplicaSet,
            Pair<
                AlignedAggregationTreeDeviceViewScanNode,
                NonAlignedAggregationTreeDeviceViewScanNode>>
        scanNodes = new HashMap<>();
    try {
      for (Map.Entry<TRegionReplicaSet, Pair<PlanNodeId, PlanNodeId>> entry :
          regionPlanNodeIds.entrySet()) {
        TRegionReplicaSet region = entry.getKey();
        Pair<AlignedAggregationTreeDeviceViewScanNode, NonAlignedAggregationTreeDeviceViewScanNode>
            scanNodePair = new Pair<>(null, null);
        if (entry.getValue().left != null) {
          PlanNodeId planNodeId = entry.getValue().left;
          scanNodePair.left =
              createAlignedAggregationTreeScanNode(node, templateNode, planNodeId, region);
          DeviceEntryDataSet dataSet =
              finishRegionStagingDataSet(
                  stagingDataSets.get(planNodeId), planNodeId, batchSize, comparator);
          installDataSet(scanNodePair.left, dataSet, comparator != null);
        }
        if (entry.getValue().right != null) {
          PlanNodeId planNodeId = entry.getValue().right;
          scanNodePair.right =
              createNonAlignedAggregationTreeScanNode(node, templateNode, planNodeId, region);
          DeviceEntryDataSet dataSet =
              finishRegionStagingDataSet(
                  stagingDataSets.get(planNodeId), planNodeId, batchSize, comparator);
          installDataSet(scanNodePair.right, dataSet, comparator != null);
        }
        scanNodes.put(region, scanNodePair);
      }
    } catch (IOException e) {
      closeDeviceEntryDataSets(stagingDataSets.values());
      throw new UncheckedIOException(e);
    } catch (RuntimeException e) {
      closeDeviceEntryDataSets(stagingDataSets.values());
      throw e;
    }

    if (scanNodes.isEmpty()) {
      node.setRegionReplicaSet(NOT_ASSIGNED);
      return Collections.singletonList(node);
    }

    List<PlanNode> result = new ArrayList<>();
    TRegionReplicaSet mostUsedRegion = null;
    int maxEntryCount = -1;
    for (Map.Entry<
            TRegionReplicaSet,
            Pair<
                AlignedAggregationTreeDeviceViewScanNode,
                NonAlignedAggregationTreeDeviceViewScanNode>>
        entry : topology.filterReachableCandidates(scanNodes.entrySet())) {
      if (entry.getValue().left != null) {
        result.add(entry.getValue().left);
      }
      if (entry.getValue().right != null) {
        result.add(entry.getValue().right);
      }
      int entryCount = regionEntryCounts.getOrDefault(entry.getKey(), 0);
      if (entryCount > maxEntryCount) {
        mostUsedRegion = entry.getKey();
        maxEntryCount = entryCount;
      }
    }
    if (mostUsedRegion == null) {
      throw new RootFIPlacementException(scanNodes.keySet());
    }
    context.mostUsedRegion = mostUsedRegion;
    sortPropertyContext.ifPresent(property -> applySortProperty(node, result, property, false));
    if (needSplit) {
      if (result.size() == 1) {
        finalAggregation.setChild(result.get(0));
      } else {
        finalAggregation.setChild(
            mergeChildrenViaCollectOrMergeSort(
                nodeOrderingMap.get(result.get(0).getPlanNodeId()), result));
      }
      return Collections.singletonList(validateAggregationGrouping(finalAggregation));
    }
    return result;
  }

  private AlignedAggregationTreeDeviceViewScanNode createAlignedAggregationTreeScanNode(
      AggregationTreeDeviceViewScanNode source,
      AggregationTableScanNode template,
      PlanNodeId planNodeId,
      TRegionReplicaSet region) {
    AlignedAggregationTreeDeviceViewScanNode scanNode =
        new AlignedAggregationTreeDeviceViewScanNode(
            planNodeId,
            template.getQualifiedObjectName(),
            template.getOutputSymbols(),
            template.getAssignments(),
            new ArrayList<>(),
            template.getTagAndAttributeIndexMap(),
            template.getScanOrder(),
            template.getTimePredicate().orElse(null),
            template.getPushDownPredicate(),
            template.getPushDownLimit(),
            template.getPushDownOffset(),
            template.isPushLimitToEachDevice(),
            template.containsNonAlignedDevice(),
            template.getProjection(),
            template.getAggregations(),
            template.getGroupingSets(),
            template.getPreGroupedSymbols(),
            template.getStep(),
            template.getGroupIdSymbol(),
            source.getTreeDBName(),
            source.getMeasurementColumnNameMap());
    scanNode.setRegionReplicaSet(region);
    return scanNode;
  }

  private NonAlignedAggregationTreeDeviceViewScanNode createNonAlignedAggregationTreeScanNode(
      AggregationTreeDeviceViewScanNode source,
      AggregationTableScanNode template,
      PlanNodeId planNodeId,
      TRegionReplicaSet region) {
    NonAlignedAggregationTreeDeviceViewScanNode scanNode =
        new NonAlignedAggregationTreeDeviceViewScanNode(
            planNodeId,
            template.getQualifiedObjectName(),
            template.getOutputSymbols(),
            template.getAssignments(),
            new ArrayList<>(),
            template.getTagAndAttributeIndexMap(),
            template.getScanOrder(),
            template.getTimePredicate().orElse(null),
            template.getPushDownPredicate(),
            template.getPushDownLimit(),
            template.getPushDownOffset(),
            template.isPushLimitToEachDevice(),
            template.containsNonAlignedDevice(),
            template.getProjection(),
            template.getAggregations(),
            template.getGroupingSets(),
            template.getPreGroupedSymbols(),
            template.getStep(),
            template.getGroupIdSymbol(),
            source.getTreeDBName(),
            source.getMeasurementColumnNameMap());
    scanNode.setRegionReplicaSet(region);
    return scanNode;
  }

  private static class AggregationDistributionInfo {
    private final List<List<TRegionReplicaSet>> regionReplicaSetsList;
    private final AggregationTableScanNode templateNode;
    private final AggregationNode finalAggregation;
    private final boolean needSplit;

    AggregationDistributionInfo(
        List<List<TRegionReplicaSet>> regionReplicaSetsList,
        AggregationTableScanNode templateNode,
        AggregationNode finalAggregation,
        boolean needSplit) {
      this.regionReplicaSetsList = regionReplicaSetsList;
      this.templateNode = templateNode;
      this.finalAggregation = finalAggregation;
      this.needSplit = needSplit;
    }
  }

  private AggregationDistributionInfo prepareAggregationDistribution(
      AggregationTableScanNode node,
      String dbName,
      DataPartition dataPartition,
      PlanContext context) {
    boolean needSplit = false;
    List<List<TRegionReplicaSet>> regionReplicaSetsList = new ArrayList<>();

    Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>> seriesSlotMap =
        dataPartition.getDataPartitionMap().get(dbName);
    if (seriesSlotMap == null) {
      throw new SemanticException(
          String.format(DataNodeQueryMessages.GIVEN_QUERIED_DATABASE_S_IS_NOT_EXIST, dbName));
    }

    Map<Integer, List<TRegionReplicaSet>> cachedSeriesSlotWithRegions = new HashMap<>();
    for (DeviceEntry deviceEntry : node.getDeviceEntries()) {
      List<TRegionReplicaSet> regionReplicaSets =
          getDeviceReplicaSets(
              dataPartition,
              seriesSlotMap,
              deviceEntry.getDeviceID(),
              node.getTimeFilter(),
              cachedSeriesSlotWithRegions);
      if (regionReplicaSets.size() > 1) {
        needSplit = true;
        context.deviceCrossRegion = true;
        queryContext.setNeedUpdateScanNumForLastQuery(node.mayUseLastCache());
      }
      regionReplicaSetsList.add(regionReplicaSets);
    }

    if (regionReplicaSetsList.isEmpty()) {
      regionReplicaSetsList = Collections.singletonList(Collections.singletonList(NOT_ASSIGNED));
    }

    AggregationTableScanNode templateNode = node;
    AggregationNode finalAggregation = null;
    // Step is SINGLE and device data in more than one region, we need to final aggregate the result
    // from different region here, so split this node into two-stage
    needSplit = needSplit && node.getStep() == SINGLE;
    if (needSplit) {
      Pair<AggregationNode, AggregationTableScanNode> splitResult =
          split(node, symbolAllocator, queryId);
      finalAggregation = splitResult.left;
      templateNode = splitResult.right;

      // cover case: complete push-down + group by + streamable
      if (!context.hasSortProperty && finalAggregation.isStreamable()) {
        OrderingScheme expectedOrderingSchema =
            constructOrderingSchema(node.getPreGroupedSymbols());
        context.setExpectedOrderingScheme(expectedOrderingSchema);
      }
    }

    return new AggregationDistributionInfo(
        regionReplicaSetsList, templateNode, finalAggregation, needSplit);
  }

  private List<TRegionReplicaSet> getDeviceReplicaSets(
      DataPartition dataPartition,
      Map<TSeriesPartitionSlot, Map<TTimePartitionSlot, List<TRegionReplicaSet>>> seriesSlotMap,
      IDeviceID deviceId,
      Filter timeFilter,
      Map<Integer, List<TRegionReplicaSet>> cachedSeriesSlotWithRegions) {

    // given seriesPartitionSlot has already been calculated
    final TSeriesPartitionSlot seriesPartitionSlot = dataPartition.calculateDeviceGroupId(deviceId);
    List<TRegionReplicaSet> regionReplicaSets =
        cachedSeriesSlotWithRegions.get(seriesPartitionSlot.getSlotId());
    if (regionReplicaSets != null) {
      return regionReplicaSets;
    }

    // given seriesPartitionSlot has not been calculated
    Map<TTimePartitionSlot, List<TRegionReplicaSet>> timeSlotMap =
        seriesSlotMap.get(seriesPartitionSlot);
    if (timeSlotMap == null) {
      List<TRegionReplicaSet> cachedReplicaSets = Collections.singletonList(NOT_ASSIGNED);
      cachedSeriesSlotWithRegions.put(seriesPartitionSlot.getSlotId(), cachedReplicaSets);
      return cachedReplicaSets;
    }
    if (timeSlotMap.size() == 1) {
      TTimePartitionSlot timePartitionSlot = timeSlotMap.keySet().iterator().next();
      if (TimePartitionUtils.satisfyPartitionStartTime(timeFilter, timePartitionSlot.startTime)) {
        cachedSeriesSlotWithRegions.put(
            seriesPartitionSlot.getSlotId(), timeSlotMap.values().iterator().next());
        return timeSlotMap.values().iterator().next();
      } else {
        cachedSeriesSlotWithRegions.put(seriesPartitionSlot.getSlotId(), Collections.emptyList());
        return Collections.emptyList();
      }
    }

    Set<TRegionReplicaSet> resultSet = new HashSet<>();
    for (Map.Entry<TTimePartitionSlot, List<TRegionReplicaSet>> entry : timeSlotMap.entrySet()) {
      TTimePartitionSlot timePartitionSlot = entry.getKey();
      if (TimePartitionUtils.satisfyPartitionStartTime(timeFilter, timePartitionSlot.startTime)) {
        resultSet.addAll(entry.getValue());
      }
    }
    List<TRegionReplicaSet> resultList = new ArrayList<>(resultSet);
    cachedSeriesSlotWithRegions.put(seriesPartitionSlot.getSlotId(), resultList);
    return resultList;
  }

  @Override
  public List<PlanNode> visitEnforceSingleRow(EnforceSingleRowNode node, PlanContext context) {
    return dealWithPlainSingleChildNode(node, context);
  }

  @Override
  public List<PlanNode> visitAssignUniqueId(AssignUniqueId node, PlanContext context) {
    return dealWithPlainSingleChildNode(node, context);
  }

  @Override
  public List<PlanNode> visitMarkDistinct(MarkDistinctNode node, PlanContext context) {
    return dealWithPlainSingleChildNode(node, context);
  }

  private List<PlanNode> dealWithPlainSingleChildNode(
      SingleChildProcessNode node, PlanContext context) {
    List<PlanNode> childrenNodes = node.getChild().accept(this, context);
    OrderingScheme childOrdering = commonOrdering(childrenNodes);
    if (childOrdering != null) {
      nodeOrderingMap.put(node.getPlanNodeId(), childOrdering);
    }

    node.setChild(mergeChildrenViaCollectOrMergeSort(childOrdering, childrenNodes));
    return Collections.singletonList(node);
  }

  private OrderingScheme commonOrdering(List<PlanNode> children) {
    OrderingScheme ordering = nodeOrderingMap.get(children.get(0).getPlanNodeId());
    for (int childIndex = 1; ordering != null && childIndex < children.size(); childIndex++) {
      OrderingScheme actual = nodeOrderingMap.get(children.get(childIndex).getPlanNodeId());
      Set<Symbol> prefix = new HashSet<>();
      for (int i = 0; actual != null && i < ordering.getOrderBy().size(); i++) {
        Symbol key = ordering.getOrderBy().get(i);
        if (i >= actual.getOrderBy().size()
            || !key.equals(actual.getOrderBy().get(i))
            || ordering.getOrdering(key) != actual.getOrdering(key)) {
          break;
        }
        prefix.add(key);
      }
      ordering = TableFunctionOrdering.retainOrderingPrefix(ordering, prefix);
    }
    return ordering;
  }

  private List<PlanNode> splitForEachChild(PlanNode node, List<PlanNode> childrenNodes) {
    ImmutableList.Builder<PlanNode> result = ImmutableList.builder();
    for (PlanNode child : childrenNodes) {
      PlanNode subNode = node.clone();
      subNode.addChild(child);
      subNode.setPlanNodeId(queryId.genPlanNodeId());
      result.add(subNode);
    }
    return result.build();
  }

  private void propagateOrdering(List<PlanNode> nodes, Set<Symbol> preservedSymbols) {
    for (PlanNode node : nodes) {
      Set<Symbol> available = new HashSet<>(node.getOutputSymbols());
      if (preservedSymbols != null) {
        available.retainAll(preservedSymbols);
      }
      OrderingScheme ordering =
          TableFunctionOrdering.retainOrderingPrefix(
              nodeOrderingMap.get(node.getChildren().get(0).getPlanNodeId()), available);
      if (ordering != null) {
        nodeOrderingMap.put(node.getPlanNodeId(), ordering);
      }
    }
  }

  @Override
  public List<PlanNode> visitTableFunctionProcessor(
      TableFunctionProcessorNode node, PlanContext context) {
    if (node.getChildren().isEmpty()) {
      context.clearExpectedOrderingScheme();
      return Collections.singletonList(node);
    }
    boolean hasExpectedOutputOrdering = context.hasSortProperty;
    Set<Symbol> orderPreservingSymbols = TableFunctionOrdering.getOrderPreservingSymbols(node);
    if (!node.isRowSemantic() && node.getDataOrganizationSpecification().isPresent()) {
      node.setChild(
          withPartitionOrdering(
              node.getChild(),
              node.getDataOrganizationSpecification().get().getPartitionBy(),
              context.expectedOrderingScheme));
    }
    OrderingScheme inputOrdering =
        node.isRowSemantic()
            ? TableFunctionOrdering.retainOrderingPrefix(
                context.expectedOrderingScheme, orderPreservingSymbols)
            : null;
    if (inputOrdering == null) {
      context.clearExpectedOrderingScheme();
    } else {
      context.setExpectedOrderingScheme(inputOrdering);
    }
    boolean canSplitPushDown = canSplitTableFunctionProcessor(node);
    List<PlanNode> childrenNodes = node.getChild().accept(this, context);
    List<PlanNode> result;
    if (childrenNodes.size() == 1) {
      node.setChild(childrenNodes.get(0));
      result = Collections.singletonList(node);
    } else if (!canSplitPushDown) {
      OrderingScheme childOrdering = commonOrdering(childrenNodes);
      node.setChild(mergeChildrenViaCollectOrMergeSort(childOrdering, childrenNodes));
      result = Collections.singletonList(node);
    } else {
      result = splitForEachChild(node, childrenNodes);
    }
    // Do not turn an unordered collection into a MergeSort merely because the function needs its
    // own input sorted. Publish the preserved ordering only when an ancestor requests ordering.
    if (hasExpectedOutputOrdering) {
      propagateOrdering(result, orderPreservingSymbols);
    }
    return result;
  }

  static boolean canSplitTableFunctionProcessor(TableFunctionProcessorNode node) {
    if (node.isRowSemantic()) {
      return true;
    }
    if (!isPartitionedGroup(node.getChild())) {
      return false;
    }
    // A partitioned GroupNode only guarantees that its children are partitioned, not that one
    // logical partition lives in one child. SAMPLE has to draw N rows for the whole partition and
    // DERIVATIVE needs the adjacent pairs crossing fragment boundaries, so neither may run once
    // per child.
    String functionName = node.getName();
    return !TableBuiltinTableFunction.FFT.getFunctionName().equalsIgnoreCase(functionName)
        && !TableBuiltinTableFunction.SAMPLE.getFunctionName().equalsIgnoreCase(functionName)
        && !TableBuiltinTableFunction.DERIVATIVE.getFunctionName().equalsIgnoreCase(functionName);
  }

  private static boolean isPartitionedGroup(PlanNode node) {
    return node instanceof GroupNode && ((GroupNode) node).getPartitionKeyCount() > 0;
  }

  private void buildRegionNodeMap(
      AggregationTableScanNode originalAggTableScanNode,
      List<List<TRegionReplicaSet>> regionReplicaSetsList,
      Map<TRegionReplicaSet, AggregationTableScanNode> regionNodeMap,
      AggregationTableScanNode partialAggTableScanNode) {
    for (int i = 0; i < regionReplicaSetsList.size(); i++) {
      for (TRegionReplicaSet regionReplicaSet : regionReplicaSetsList.get(i)) {
        AggregationTableScanNode aggregationTableScanNode =
            regionNodeMap.computeIfAbsent(
                regionReplicaSet,
                k -> {
                  AggregationTableScanNode scanNode =
                      new AggregationTableScanNode(
                          queryId.genPlanNodeId(),
                          partialAggTableScanNode.getQualifiedObjectName(),
                          partialAggTableScanNode.getOutputSymbols(),
                          partialAggTableScanNode.getAssignments(),
                          new ArrayList<>(),
                          partialAggTableScanNode.getTagAndAttributeIndexMap(),
                          partialAggTableScanNode.getScanOrder(),
                          partialAggTableScanNode.getTimePredicate().orElse(null),
                          partialAggTableScanNode.getPushDownPredicate(),
                          partialAggTableScanNode.getPushDownLimit(),
                          partialAggTableScanNode.getPushDownOffset(),
                          partialAggTableScanNode.isPushLimitToEachDevice(),
                          partialAggTableScanNode.containsNonAlignedDevice(),
                          partialAggTableScanNode.getProjection(),
                          partialAggTableScanNode.getAggregations(),
                          partialAggTableScanNode.getGroupingSets(),
                          partialAggTableScanNode.getPreGroupedSymbols(),
                          partialAggTableScanNode.getStep(),
                          partialAggTableScanNode.getGroupIdSymbol());
                  scanNode.setRegionReplicaSet(regionReplicaSet);
                  return scanNode;
                });
        if (originalAggTableScanNode.getDeviceEntries().size() > i
            && originalAggTableScanNode.getDeviceEntries().get(i) != null) {
          aggregationTableScanNode.appendDeviceEntry(
              originalAggTableScanNode.getDeviceEntries().get(i));
        }
      }
    }
  }

  private static OrderingScheme constructOrderingSchema(List<Symbol> symbols) {
    Map<Symbol, SortOrder> orderings = new HashMap<>();
    symbols.forEach(symbol -> orderings.put(symbol, SortOrder.ASC_NULLS_LAST));
    return new OrderingScheme(symbols, orderings);
  }

  private PlanNode mergeChildrenViaCollectOrMergeSort(
      final OrderingScheme childOrdering, final List<PlanNode> childrenNodes) {
    checkArgument(
        childrenNodes != null,
        DataNodeQueryMessages.EXCEPTION_CHILDRENNODES_SHOULD_NOT_BE_NULL_DOT_0C93B063);
    checkArgument(
        !childrenNodes.isEmpty(),
        DataNodeQueryMessages.EXCEPTION_CHILDRENNODES_SHOULD_NOT_BE_EMPTY_DOT_E5555FD9);

    if (childrenNodes.size() == 1) {
      return childrenNodes.get(0);
    }

    final PlanNode firstChild = childrenNodes.get(0);

    // children has sort property, use MergeSort to merge children
    if (childOrdering != null) {
      final MergeSortNode mergeSortNode =
          new MergeSortNode(queryId.genPlanNodeId(), childOrdering, firstChild.getOutputSymbols());
      childrenNodes.forEach(mergeSortNode::addChild);
      nodeOrderingMap.put(mergeSortNode.getPlanNodeId(), childOrdering);
      return mergeSortNode;
    }

    // children has no sort property, use CollectNode to merge children
    final CollectNode collectNode =
        new CollectNode(queryId.genPlanNodeId(), firstChild.getOutputSymbols());
    childrenNodes.forEach(collectNode::addChild);
    return collectNode;
  }

  private void processSortProperty(
      final DeviceTableScanNode deviceTableScanNode,
      final List<PlanNode> resultTableScanNodeList,
      final PlanContext context) {
    Optional<SortPropertyContext> sortPropertyContext =
        analyzeSortProperty(deviceTableScanNode, context);
    if (!sortPropertyContext.isPresent()) {
      return;
    }
    applySortProperty(
        deviceTableScanNode, resultTableScanNodeList, sortPropertyContext.get(), true);
  }

  private Optional<SortPropertyContext> analyzeSortProperty(
      DeviceTableScanNode deviceTableScanNode, PlanContext context) {
    final List<Symbol> newOrderingSymbols = new ArrayList<>();
    final List<SortOrder> newSortOrders = new ArrayList<>();
    final OrderingScheme expectedOrderingScheme = context.expectedOrderingScheme;

    boolean lastIsTimeRelated = false;
    boolean scanOrderDesc = false;
    for (final Symbol symbol : expectedOrderingScheme.getOrderBy()) {
      if (timeRelatedSymbol(symbol, deviceTableScanNode)) {
        scanOrderDesc = !expectedOrderingScheme.getOrderings().get(symbol).isAscending();
        newOrderingSymbols.add(symbol);
        newSortOrders.add(expectedOrderingScheme.getOrdering(symbol));
        lastIsTimeRelated = true;
        break;
      } else if (!deviceTableScanNode.getTagAndAttributeIndexMap().containsKey(symbol)) {
        break;
      }

      newOrderingSymbols.add(symbol);
      newSortOrders.add(expectedOrderingScheme.getOrdering(symbol));
    }

    // no sort property can be pushed down into DeviceTableScanNode
    if (newOrderingSymbols.isEmpty()) {
      return Optional.empty();
    }

    return Optional.of(
        new SortPropertyContext(
            newOrderingSymbols,
            newSortOrders,
            createDeviceEntryComparator(deviceTableScanNode, newOrderingSymbols, newSortOrders),
            lastIsTimeRelated,
            scanOrderDesc));
  }

  private Comparator<DeviceEntry> createDeviceEntryComparator(
      DeviceTableScanNode deviceTableScanNode,
      List<Symbol> newOrderingSymbols,
      List<SortOrder> newSortOrders) {
    Optional<IDeviceID.TreeDeviceIdColumnValueExtractor> extractor =
        createTreeDeviceIdColumnValueExtractor(deviceTableScanNode);
    final List<Function<DeviceEntry, String>> orderingRules = new ArrayList<>();
    for (final Symbol symbol : newOrderingSymbols) {
      final Integer idx = deviceTableScanNode.getTagAndAttributeIndexMap().get(symbol);
      if (idx == null) {
        // time column or date_bin column
        break;
      }
      if (deviceTableScanNode.getAssignments().get(symbol).getColumnCategory()
          == TsTableColumnCategory.TAG) {

        // segments[0] is always tableName for table model
        Function<DeviceEntry, String> iDColumnFunction =
            extractor
                .<Function<DeviceEntry, String>>map(
                    treeDeviceIdColumnValueExtractor ->
                        deviceEntry ->
                            (String)
                                treeDeviceIdColumnValueExtractor.extract(
                                    deviceEntry.getDeviceID(), idx))
                .orElseGet(() -> deviceEntry -> (String) deviceEntry.getNthSegment(idx + 1));
        orderingRules.add(iDColumnFunction);
      } else {
        orderingRules.add(
            deviceEntry ->
                deviceEntry.getAttributeColumnValues()[idx] == null
                    ? null
                    : deviceEntry.getAttributeColumnValues()[idx].getStringValue(
                        TSFileConfig.STRING_CHARSET));
      }
    }
    Comparator<DeviceEntry> comparator = null;

    if (!orderingRules.isEmpty()) {
      if (newSortOrders.get(0).isNullsFirst()) {
        comparator =
            newSortOrders.get(0).isAscending()
                ? Comparator.comparing(
                    orderingRules.get(0), Comparator.nullsFirst(Comparator.naturalOrder()))
                : Comparator.comparing(
                    orderingRules.get(0), Comparator.nullsFirst(Comparator.reverseOrder()));
      } else {
        comparator =
            newSortOrders.get(0).isAscending()
                ? Comparator.comparing(
                    orderingRules.get(0), Comparator.nullsLast(Comparator.naturalOrder()))
                : Comparator.comparing(
                    orderingRules.get(0), Comparator.nullsLast(Comparator.reverseOrder()));
      }
      for (int i = 1; i < orderingRules.size(); i++) {
        final Comparator<DeviceEntry> thenComparator;
        if (newSortOrders.get(i).isNullsFirst()) {
          thenComparator =
              newSortOrders.get(i).isAscending()
                  ? Comparator.comparing(
                      orderingRules.get(i), Comparator.nullsFirst(Comparator.naturalOrder()))
                  : Comparator.comparing(
                      orderingRules.get(i), Comparator.nullsFirst(Comparator.reverseOrder()));
        } else {
          thenComparator =
              newSortOrders.get(i).isAscending()
                  ? Comparator.comparing(
                      orderingRules.get(i), Comparator.nullsLast(Comparator.naturalOrder()))
                  : Comparator.comparing(
                      orderingRules.get(i), Comparator.nullsLast(Comparator.reverseOrder()));
        }
        comparator = comparator.thenComparing(thenComparator);
      }
    }
    return comparator;
  }

  private void applySortProperty(
      final DeviceTableScanNode deviceTableScanNode,
      final List<PlanNode> resultTableScanNodeList,
      final SortPropertyContext sortPropertyContext,
      final boolean sortDeviceEntries) {
    final Map<Symbol, ColumnSchema> tableColumnSchema;
    if (deviceTableScanNode instanceof ExternalTsFileScanNode) {
      tableColumnSchema =
          ((ExternalTsFileScanNode) deviceTableScanNode)
              .getExternalTsFileQueryResource()
              .getTableColumnSchema();
    } else if (deviceTableScanNode instanceof ExternalTsFileAggregationScanNode) {
      tableColumnSchema =
          ((ExternalTsFileAggregationScanNode) deviceTableScanNode)
              .getExternalTsFileQueryResource()
              .getTableColumnSchema();
    } else {
      tableColumnSchema =
          analysis.getTableColumnSchema(deviceTableScanNode.getQualifiedObjectName());
    }
    final Optional<OrderingScheme> newOrderingScheme =
        tableScanOrderingSchema(
            tableColumnSchema,
            deviceTableScanNode.getAssignments(),
            sortPropertyContext.orderingSymbols,
            sortPropertyContext.sortOrders,
            sortPropertyContext.lastIsTimeRelated,
            resultTableScanNodeList.size() == 1
                && ((DeviceTableScanNode) resultTableScanNodeList.get(0)).getDeviceEntryCount()
                    == 1);
    for (final PlanNode planNode : resultTableScanNodeList) {
      final DeviceTableScanNode scanNode = (DeviceTableScanNode) planNode;
      if (sortPropertyContext.scanOrderDesc) {
        scanNode.setScanOrder(Ordering.DESC);
      }
      newOrderingScheme.ifPresent(
          orderingScheme -> nodeOrderingMap.put(scanNode.getPlanNodeId(), orderingScheme));
      if (sortDeviceEntries && sortPropertyContext.comparator != null) {
        scanNode.getDeviceEntries().sort(sortPropertyContext.comparator);
      }
    }
  }

  private Optional<IDeviceID.TreeDeviceIdColumnValueExtractor>
      createTreeDeviceIdColumnValueExtractor(DeviceTableScanNode node) {
    if (node instanceof TreeDeviceViewScanNode
        || node instanceof AggregationTreeDeviceViewScanNode) {
      QualifiedObjectName qualifiedObjectName = node.getQualifiedObjectName();
      TsTable table =
          DataNodeTableCache.getInstance()
              .getTable(qualifiedObjectName.getDatabaseName(), qualifiedObjectName.getObjectName());
      return Optional.of(
          DataNodeTableOperatorGenerator.createTreeDeviceIdColumnValueExtractor(
              DataNodeTreeViewSchemaUtils.getPrefixPath(table)));
    } else {
      return Optional.empty();
    }
  }

  private Optional<OrderingScheme> tableScanOrderingSchema(
      Map<Symbol, ColumnSchema> tableColumnSchema,
      Map<Symbol, ColumnSchema> nodeColumnSchema,
      List<Symbol> newOrderingSymbols,
      List<SortOrder> newSortOrders,
      boolean lastIsTimeRelated,
      boolean isSingleDevice) {

    if (isSingleDevice || !lastIsTimeRelated) {
      return Optional.of(
          new OrderingScheme(
              newOrderingSymbols,
              IntStream.range(0, newOrderingSymbols.size())
                  .boxed()
                  .collect(Collectors.toMap(newOrderingSymbols::get, newSortOrders::get))));
    } else { // table scan node has more than one device and last order item is time related
      int size = newOrderingSymbols.size();
      if (size == 1) {
        return Optional.empty();
      }
      OrderingScheme orderingScheme =
          new OrderingScheme(
              newOrderingSymbols.subList(0, size - 1),
              IntStream.range(0, size - 1)
                  .boxed()
                  .collect(Collectors.toMap(newOrderingSymbols::get, newSortOrders::get)));
      if (isOrderByAllIdsAndTime(
          tableColumnSchema,
          nodeColumnSchema,
          orderingScheme,
          size - 2)) { // all id columns included
        return Optional.of(
            new OrderingScheme(
                newOrderingSymbols,
                IntStream.range(0, newOrderingSymbols.size())
                    .boxed()
                    .collect(Collectors.toMap(newOrderingSymbols::get, newSortOrders::get))));
      } else { // remove the last time column related
        return Optional.of(orderingScheme);
      }
    }
  }

  // time column or push down date_bin function call in agg which should only have one such column
  private boolean timeRelatedSymbol(Symbol symbol, DeviceTableScanNode deviceTableScanNode) {
    if (deviceTableScanNode.isTimeColumn(symbol)) {
      return true;
    }

    if (deviceTableScanNode instanceof AggregationTableScanNode) {
      AggregationTableScanNode aggregationTableScanNode =
          (AggregationTableScanNode) deviceTableScanNode;
      if (aggregationTableScanNode.getProjection() != null
          && !aggregationTableScanNode.getProjection().getMap().isEmpty()) {
        Expression expression = aggregationTableScanNode.getProjection().get(symbol);
        // For now, if there is FunctionCall in AggregationTableScanNode, it must be date_bin
        // function of time. See PushAggregationIntoTableScan#isDateBinFunctionOfTime
        return expression instanceof FunctionCall;
      }
    }

    return false;
  }

  // ------------------- schema related interface ---------------------------------------------
  @Override
  public List<PlanNode> visitTableDeviceQueryScan(
      final TableDeviceQueryScanNode node, final PlanContext context) {
    return visitAbstractTableDeviceQuery(node, context);
  }

  @Override
  public List<PlanNode> visitTableDeviceQueryCount(
      final TableDeviceQueryCountNode node, final PlanContext context) {
    return visitAbstractTableDeviceQuery(node, context);
  }

  private List<PlanNode> visitAbstractTableDeviceQuery(
      final AbstractTableDeviceQueryNode node, final PlanContext context) {
    final Set<TRegionReplicaSet> schemaRegionSet = new HashSet<>();
    analysis
        .getSchemaPartitionInfo()
        .getSchemaPartitionMap()
        .values()
        .forEach(
            replicaSetMap ->
                replicaSetMap.forEach(
                    (deviceGroupId, schemaRegionReplicaSet) ->
                        schemaRegionSet.add(schemaRegionReplicaSet)));

    context.mostUsedRegion = schemaRegionSet.iterator().next();
    if (schemaRegionSet.size() == 1) {
      node.setRegionReplicaSet(schemaRegionSet.iterator().next());
      return Collections.singletonList(node);
    } else {
      final List<PlanNode> res = new ArrayList<>(schemaRegionSet.size());
      for (final TRegionReplicaSet schemaRegion : schemaRegionSet) {
        final AbstractTableDeviceQueryNode clonedChild =
            (AbstractTableDeviceQueryNode) node.clone();
        clonedChild.setPlanNodeId(queryId.genPlanNodeId());
        clonedChild.setRegionReplicaSet(schemaRegion);
        res.add(clonedChild);
      }
      return res;
    }
  }

  @Override
  public List<PlanNode> visitTableDeviceFetch(
      final TableDeviceFetchNode node, final PlanContext context) {
    final String database = node.getDatabase();
    final Set<TRegionReplicaSet> schemaRegionSet = new HashSet<>();
    final SchemaPartition schemaPartition = analysis.getSchemaPartitionInfo();
    final Map<TSeriesPartitionSlot, TRegionReplicaSet> databaseMap =
        schemaPartition.getSchemaPartitionMap().get(database);

    databaseMap.forEach(
        (deviceGroupId, schemaRegionReplicaSet) -> schemaRegionSet.add(schemaRegionReplicaSet));

    if (schemaRegionSet.size() == 1) {
      context.mostUsedRegion = schemaRegionSet.iterator().next();
      node.setRegionReplicaSet(context.mostUsedRegion);
      return Collections.singletonList(node);
    } else {
      final Map<TRegionReplicaSet, TableDeviceFetchNode> tableDeviceFetchMap = new HashMap<>();

      final List<IDeviceID> partitionKeyList = node.getPartitionKeyList();
      final List<Object[]> deviceIDArray = node.getDeviceIdList();
      for (int i = 0; i < node.getPartitionKeyList().size(); ++i) {
        final TRegionReplicaSet regionReplicaSet =
            databaseMap.get(schemaPartition.calculateDeviceGroupId(partitionKeyList.get(i)));
        if (Objects.nonNull(regionReplicaSet)) {
          tableDeviceFetchMap
              .computeIfAbsent(
                  regionReplicaSet,
                  k -> {
                    final TableDeviceFetchNode clonedNode =
                        (TableDeviceFetchNode) node.cloneForDistribution();
                    clonedNode.setPlanNodeId(queryId.genPlanNodeId());
                    clonedNode.setRegionReplicaSet(regionReplicaSet);
                    return clonedNode;
                  })
              .addDeviceId(deviceIDArray.get(i));
        }
      }

      final List<PlanNode> res = new ArrayList<>();
      TRegionReplicaSet mostUsedSchemaRegion = null;
      int maxDeviceEntrySizeOfTableScan = 0;
      for (final Map.Entry<TRegionReplicaSet, TableDeviceFetchNode> entry :
          tableDeviceFetchMap.entrySet()) {
        final TRegionReplicaSet regionReplicaSet = entry.getKey();
        final TableDeviceFetchNode subTableDeviceFetchNode = entry.getValue();
        res.add(subTableDeviceFetchNode);

        if (subTableDeviceFetchNode.getDeviceIdList().size() > maxDeviceEntrySizeOfTableScan) {
          mostUsedSchemaRegion = regionReplicaSet;
          maxDeviceEntrySizeOfTableScan = subTableDeviceFetchNode.getDeviceIdList().size();
        }
      }
      if (mostUsedSchemaRegion == null) {
        throw new RootFIPlacementException(tableDeviceFetchMap.keySet());
      }
      context.mostUsedRegion = mostUsedSchemaRegion;
      return res;
    }
  }

  @Override
  public List<PlanNode> visitWindowFunction(WindowNode node, PlanContext context) {
    boolean hasExpectedOutputOrdering = context.hasSortProperty;
    if (!node.getChildren().isEmpty()) {
      node.setChild(
          withPartitionOrdering(
              node.getChild(),
              node.getSpecification().getPartitionBy(),
              context.expectedOrderingScheme));
    }
    context.clearExpectedOrderingScheme();

    if (node.getChildren().isEmpty()) {
      return Collections.singletonList(node);
    }

    boolean canSplitPushDown = node.getChild() instanceof GroupNode;
    List<PlanNode> childrenNodes = node.getChild().accept(this, context);
    List<PlanNode> result;
    if (childrenNodes.size() == 1) {
      node.setChild(childrenNodes.get(0));
      result = Collections.singletonList(node);
    } else if (!canSplitPushDown) {
      CollectNode collectNode =
          new CollectNode(queryId.genPlanNodeId(), node.getChildren().get(0).getOutputSymbols());
      childrenNodes.forEach(collectNode::addChild);
      node.setChild(collectNode);
      result = Collections.singletonList(node);
    } else {
      result = splitForEachChild(node, childrenNodes);
    }
    if (hasExpectedOutputOrdering) {
      // Window appends computed columns while visiting every input row in its original order.
      propagateOrdering(result, null);
    }
    return result;
  }

  @Override
  public List<PlanNode> visitValuesNode(ValuesNode node, PlanContext context) {
    return Collections.singletonList(node);
  }

  @Override
  public List<PlanNode> visitRowNumber(RowNumberNode node, PlanContext context) {
    boolean hasExpectedOutputOrdering = context.hasSortProperty;
    if (node.getChildren().isEmpty()) {
      return Collections.singletonList(node);
    }

    node.setChild(
        withPartitionOrdering(
            node.getChild(), node.getPartitionBy(), context.expectedOrderingScheme));
    if (node.getChild() instanceof GroupNode) {
      // ROW_NUMBER without ORDER BY accepts any order within a partition. If a native time scan
      // can also satisfy the caller, request that order before merging a device's regions.
      node.setChild(
          withNativeTimeOrdering((GroupNode) node.getChild(), context.expectedOrderingScheme));
    }

    boolean canSplitPushDown = node.getChild() instanceof GroupNode;
    if (!canSplitPushDown && node.getChild() instanceof SortNode) {
      node.setChild(((SortNode) node.getChild()).getChild());
    }
    List<PlanNode> childrenNodes = node.getChild().accept(this, context);
    List<PlanNode> result;
    if (childrenNodes.size() == 1) {
      node.setChild(childrenNodes.get(0));
      result = Collections.singletonList(node);
    } else if (!canSplitPushDown) {
      CollectNode collectNode =
          new CollectNode(queryId.genPlanNodeId(), node.getChildren().get(0).getOutputSymbols());
      childrenNodes.forEach(collectNode::addChild);
      node.setChild(collectNode);
      result = Collections.singletonList(node);
    } else {
      result = splitForEachChild(node, childrenNodes);
    }
    if (hasExpectedOutputOrdering) {
      // RowNumber filters at most a suffix of each partition and does not reorder retained rows.
      propagateOrdering(result, null);
    }
    return result;
  }

  @Override
  public List<PlanNode> visitTopKRanking(TopKRankingNode node, PlanContext context) {
    boolean hasExpectedOutputOrdering = context.hasSortProperty;
    Set<Symbol> partitionKeys = ImmutableSet.copyOf(node.getSpecification().getPartitionBy());
    Optional<OrderingScheme> orderingScheme = node.getSpecification().getOrderingScheme();
    OrderingScheme requestedPartitionOrder =
        TableFunctionOrdering.retainOrderingPrefix(context.expectedOrderingScheme, partitionKeys);
    OrderingScheme inputOrdering =
        appendOrdering(requestedPartitionOrder, orderingScheme.orElse(null));
    if (inputOrdering != null) {
      context.setExpectedOrderingScheme(inputOrdering);
    } else {
      context.clearExpectedOrderingScheme();
    }

    // TODO: per partition topk eliminate
    checkArgument(
        node.getChildren().size() == 1,
        DataNodeQueryMessages
            .EXCEPTION_SIZE_OF_TOPKRANKINGNODE_CAN_ONLY_BE_1_IN_LOGICAL_PLAN_DOT_20D6A513);
    boolean canSplitPushDown = node.getChild() instanceof GroupNode;
    if (canSplitPushDown) {
      GroupNode group = (GroupNode) node.getChild();
      OrderingScheme partitionOrdering =
          TableFunctionOrdering.retainOrderingPrefix(group.getOrderingScheme(), partitionKeys);
      // Ranking owns the within-partition heap order. Sorting all input rows by a field before
      // ranking is unnecessary; retain only the grouping needed for distribution.
      GroupNode groupedInput =
          new GroupNode(
              group.getPlanNodeId(),
              group.getChild(),
              partitionOrdering,
              group.getPartitionKeyCount());
      groupedInput =
          (GroupNode)
              withPartitionOrdering(
                  groupedInput, node.getSpecification().getPartitionBy(), requestedPartitionOrder);
      node.setChild(
          withNativeTimeOrdering(
              groupedInput,
              appendOrdering(groupedInput.getOrderingScheme(), orderingScheme.orElse(null))));
    }
    if (!canSplitPushDown && node.getChild() instanceof SortNode) {
      node.setChild(((SortNode) node.getChild()).getChild());
    }
    List<PlanNode> childrenNodes = node.getChildren().get(0).accept(this, context);
    if (canSplitPushDown) {
      childrenNodes =
          childrenNodes.stream()
              // Group may already have been eliminated in favor of a Scan or MergeSort. Only
              // remove an actual Group; never drop a MergeSort branch or unwrap a leaf scan.
              .map(child -> child instanceof GroupNode ? ((GroupNode) child).getChild() : child)
              .collect(Collectors.toList());
    }

    List<PlanNode> result;
    if (childrenNodes.size() == 1) {
      node.setChild(childrenNodes.get(0));
      result = Collections.singletonList(node);
    } else if (!canSplitPushDown) {
      CollectNode collectNode =
          new CollectNode(queryId.genPlanNodeId(), node.getChildren().get(0).getOutputSymbols());
      childrenNodes.forEach(collectNode::addChild);
      node.setChild(collectNode);
      result = Collections.singletonList(node);
    } else {
      result = splitForEachChild(node, childrenNodes);
    }
    if (hasExpectedOutputOrdering) {
      for (PlanNode resultNode : result) {
        PlanNode child = resultNode.getChildren().get(0);
        OrderingScheme partitionOrdering =
            TableFunctionOrdering.retainOrderingPrefix(
                nodeOrderingMap.get(child.getPlanNodeId()), partitionKeys);
        OrderingScheme outputOrdering = partitionOrdering;
        if (!node.isPartial()) {
          if (partitionKeys.isEmpty()
              || requestedPartitionOrder == null
                  && singleDevicePartition(child, partitionKeys) != null) {
            outputOrdering = orderingScheme.orElse(null);
          } else if (partitionOrdering != null
              && partitionOrdering.getOrderBy().containsAll(partitionKeys)) {
            // Group ids are allocated on first encounter and drained in id order. With a proven
            // complete partition order, the ranking order is a suffix, not a global order itself.
            outputOrdering = appendOrdering(partitionOrdering, orderingScheme.orElse(null));
          }
        }
        outputOrdering =
            TableFunctionOrdering.retainOrderingPrefix(
                outputOrdering, ImmutableSet.copyOf(resultNode.getOutputSymbols()));
        if (outputOrdering != null) {
          nodeOrderingMap.put(resultNode.getPlanNodeId(), outputOrdering);
        }
      }
    }
    return result;
  }

  private OrderingScheme appendOrdering(OrderingScheme prefix, OrderingScheme suffix) {
    if (prefix == null) {
      return suffix;
    }
    if (suffix == null) {
      return prefix;
    }
    Map<Symbol, SortOrder> orderings = new LinkedHashMap<>();
    prefix.getOrderBy().forEach(symbol -> orderings.put(symbol, prefix.getOrdering(symbol)));
    suffix
        .getOrderBy()
        .forEach(symbol -> orderings.putIfAbsent(symbol, suffix.getOrdering(symbol)));
    return new OrderingScheme(new ArrayList<>(orderings.keySet()), orderings);
  }

  private PlanNode withPartitionOrdering(
      PlanNode input, List<Symbol> partitionBy, OrderingScheme requestedOrdering) {
    if (partitionBy.isEmpty() || requestedOrdering == null) {
      return input;
    }
    Set<Symbol> partitionKeys = ImmutableSet.copyOf(partitionBy);
    OrderingScheme prefix =
        TableFunctionOrdering.retainOrderingPrefix(requestedOrdering, partitionKeys);
    OrderingScheme inputOrdering;
    if (input instanceof GroupNode) {
      inputOrdering = ((GroupNode) input).getOrderingScheme();
    } else if (input instanceof SortNode) {
      inputOrdering = ((SortNode) input).getOrderingScheme();
    } else {
      return input;
    }
    if (prefix == null
        || inputOrdering.getOrderBy().size() < partitionBy.size()
        || !ImmutableSet.copyOf(inputOrdering.getOrderBy().subList(0, partitionBy.size()))
            .equals(partitionKeys)) {
      return input;
    }
    // SQL specifies the order within each partition, not the order between partitions. Reusing
    // the caller's partition order changes only the metadata/device comparator, not row sorting.
    OrderingScheme ordering = appendOrdering(prefix, inputOrdering);
    if (input instanceof GroupNode) {
      GroupNode group = (GroupNode) input;
      return new GroupNode(
          group.getPlanNodeId(), group.getChild(), ordering, group.getPartitionKeyCount());
    }
    SortNode sort = (SortNode) input;
    return new SortNode(sort.getPlanNodeId(), sort.getChild(), ordering, sort.isPartial(), false);
  }

  private GroupNode withNativeTimeOrdering(GroupNode group, OrderingScheme requestedOrdering) {
    if (requestedOrdering == null
        || !(group.getChild() instanceof DeviceTableScanNode)
        || group.getChild() instanceof AggregationTableScanNode
        || group.getOrderingScheme().getOrderBy().size() != group.getPartitionKeyCount()
        || requestedOrdering.getOrderBy().size() != group.getPartitionKeyCount() + 1
        || !hasOrderingPrefix(
            group.getOrderingScheme(), requestedOrdering, group.getPartitionKeyCount())) {
      return group;
    }
    DeviceTableScanNode scan = (DeviceTableScanNode) group.getChild();
    if (!scan.isTimeColumn(requestedOrdering.getOrderBy().get(group.getPartitionKeyCount()))) {
      return group;
    }
    Set<Symbol> partitionKeys = ImmutableSet.copyOf(group.getOrderingScheme().getOrderBy());
    Map<Symbol, ColumnSchema> schema =
        scan instanceof ExternalTsFileScanNode
            ? ((ExternalTsFileScanNode) scan)
                .getExternalTsFileQueryResource()
                .getTableColumnSchema()
            : analysis.getTableColumnSchema(scan.getQualifiedObjectName());
    if (schema == null) {
      return group;
    }
    boolean containsAllTags =
        schema.entrySet().stream()
            .filter(entry -> entry.getValue().getColumnCategory() == TsTableColumnCategory.TAG)
            .allMatch(entry -> partitionKeys.contains(entry.getKey()));
    return containsAllTags
        ? new GroupNode(
            group.getPlanNodeId(), scan, requestedOrdering, group.getPartitionKeyCount())
        : group;
  }

  private IDeviceID singleDevicePartition(PlanNode node, Set<Symbol> partitionKeys) {
    if (node instanceof MergeSortNode) {
      IDeviceID device = null;
      for (PlanNode child : node.getChildren()) {
        IDeviceID childDevice = singleDevicePartition(child, partitionKeys);
        if (childDevice == null || device != null && !device.equals(childDevice)) {
          return null;
        }
        device = childDevice;
      }
      return device;
    }
    if (!(node instanceof DeviceTableScanNode) || node instanceof AggregationTableScanNode) {
      return null;
    }
    DeviceTableScanNode scan = (DeviceTableScanNode) node;
    if (scan.getDeviceEntryCount() != 1
        || !partitionKeys.stream()
            .allMatch(
                symbol -> {
                  ColumnSchema column = scan.getAssignments().get(symbol);
                  return column != null
                      && (column.getColumnCategory() == TsTableColumnCategory.TAG
                          || column.getColumnCategory() == TsTableColumnCategory.ATTRIBUTE);
                })) {
      return null;
    }
    if (!scan.getDeviceEntries().isEmpty()) {
      return scan.getDeviceEntries().get(0).getDeviceID();
    }
    if (scan.getCoordinatorDeviceEntryDataSet() != null) {
      try (DeviceEntryReader reader = scan.getCoordinatorDeviceEntryDataSet().openReader()) {
        return reader.hasNext() ? reader.next().getDeviceID() : null;
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
    return null;
  }

  @Override
  public List<PlanNode> visitUnion(UnionNode node, PlanContext context) {
    context.clearExpectedOrderingScheme();

    List<List<PlanNode>> children =
        node.getChildren().stream()
            .map(child -> child.accept(this, context))
            .collect(toImmutableList());

    List<PlanNode> newUnionChildren =
        children.stream().flatMap(Collection::stream).collect(toImmutableList());

    // after rewrite, we need to reconstruct SymbolMapping
    ListMultimap<Symbol, Symbol> oldSymbolMapping = node.getSymbolMapping();
    ImmutableListMultimap.Builder<Symbol, Symbol> newSymbolMapping =
        ImmutableListMultimap.builder();
    for (Symbol symbol : oldSymbolMapping.keySet()) {
      List<Symbol> oldSymbols = oldSymbolMapping.get(symbol);
      for (int i = 0; i < oldSymbols.size(); i++) {
        Symbol target = oldSymbols.get(i);
        int duplicateSize = children.get(i).size();
        // add the same Symbol for all children spilt from one original node
        while (duplicateSize > 0) {
          newSymbolMapping.put(symbol, target);
          duplicateSize--;
        }
      }
    }
    return Collections.singletonList(
        new UnionNode(
            node.getPlanNodeId(),
            newUnionChildren,
            newSymbolMapping.build(),
            node.getOutputSymbols()));
  }

  private static class SortPropertyContext {
    final List<Symbol> orderingSymbols;
    final List<SortOrder> sortOrders;
    final Comparator<DeviceEntry> comparator;
    final boolean lastIsTimeRelated;
    final boolean scanOrderDesc;

    private SortPropertyContext(
        List<Symbol> orderingSymbols,
        List<SortOrder> sortOrders,
        Comparator<DeviceEntry> comparator,
        boolean lastIsTimeRelated,
        boolean scanOrderDesc) {
      this.orderingSymbols = orderingSymbols;
      this.sortOrders = sortOrders;
      this.comparator = comparator;
      this.lastIsTimeRelated = lastIsTimeRelated;
      this.scanOrderDesc = scanOrderDesc;
    }
  }

  public static class PlanContext {
    final Map<PlanNodeId, NodeDistribution> nodeDistributionMap;
    boolean hasExchangeNode = false;
    boolean hasSortProperty = false;
    boolean pushDownGrouping = false;
    OrderingScheme expectedOrderingScheme;
    TRegionReplicaSet mostUsedRegion;
    boolean deviceCrossRegion;

    public PlanContext() {
      this.nodeDistributionMap = new HashMap<>();
    }

    public NodeDistribution getNodeDistribution(PlanNodeId nodeId) {
      return this.nodeDistributionMap.get(nodeId);
    }

    public void clearExpectedOrderingScheme() {
      expectedOrderingScheme = null;
      hasSortProperty = false;
      // Grouping pushdown depends on this ordering. A boundary such as a global window
      // must not pass an outer Group's partitioning request to its scans.
      pushDownGrouping = false;
    }

    public void setExpectedOrderingScheme(OrderingScheme expectedOrderingScheme) {
      this.expectedOrderingScheme = expectedOrderingScheme;
      hasSortProperty = true;
    }

    public void setPushDownGrouping(boolean pushDownGrouping) {
      this.pushDownGrouping = pushDownGrouping;
    }

    public boolean isPushDownGrouping() {
      return pushDownGrouping;
    }
  }
}
