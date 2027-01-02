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

package org.apache.iotdb.db.queryengine.plan.relational.planner.optimizations;

import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Assignments;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.DataOrganizationSpecification;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.OrderingScheme;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ApplyNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AssignUniqueId;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.CorrelatedJoinNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.EnforceSingleRowNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ExceptNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.FilterNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.GapFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.GroupNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.IntersectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.JoinNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.LimitNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.LinearFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.MarkDistinctNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.NextFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.OffsetNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.OutputNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.PatternRecognitionNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.PreviousFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ProjectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.RowNumberNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.SemiJoinNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.SortNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TableFunctionNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TableFunctionProcessorNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TopKNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TopKRankingNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.UnionNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.UnpivotNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ValueFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ValuesNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.WindowNode;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NullLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanVisitor;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.queryengine.plan.relational.planner.NodeAndMappings;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolAllocator;
import org.apache.iotdb.db.queryengine.plan.relational.planner.ir.DeterminismEvaluator;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.CopyToNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.CteScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.DeviceTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.ExplainAnalyzeNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.ExternalTsFileScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.InformationSchemaTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.IntoNode;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.TreeDeviceViewScanNode;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableListMultimap;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableMap;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableSet;
import org.apache.ratis.thirdparty.com.google.common.collect.ListMultimap;
import org.apache.ratis.thirdparty.com.google.common.collect.Sets;

import java.util.AbstractMap.SimpleEntry;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static java.util.Objects.requireNonNull;
import static org.apache.iotdb.commons.queryengine.plan.relational.planner.node.JoinNode.JoinType.INNER;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.optimizations.SymbolMapper.symbolMapper;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.optimizations.SymbolMapper.symbolReallocator;
import static org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList.toImmutableList;
import static org.apache.ratis.thirdparty.com.google.common.collect.ImmutableMap.toImmutableMap;

/**
 * Re-maps symbol references that are just aliases of each other (e.g., due to projections like
 * {@code $0 := $1})
 *
 * <p>E.g.,
 *
 * <p>{@code Output[$0, $1] -> Project[$0 := $2, $1 := $3 * 100] -> Aggregate[$2, $3 := sum($4)] ->
 * ...}
 *
 * <p>gets rewritten as
 *
 * <p>{@code Output[$2, $1] -> Project[$2, $1 := $3 * 100] -> Aggregate[$2, $3 := sum($4)] -> ...}
 */
public class UnaliasSymbolReferences implements PlanOptimizer {
  private final Metadata metadata;

  public UnaliasSymbolReferences(Metadata metadata) {
    this.metadata =
        requireNonNull(metadata, DataNodeQueryMessages.EXCEPTION_METADATA_IS_NULL_6F8F9BA0);
  }

  @Override
  public PlanNode optimize(PlanNode plan, Context context) {
    requireNonNull(plan, DataNodeQueryMessages.EXCEPTION_PLAN_IS_NULL_717C9DF7);

    Visitor visitor = new Visitor(metadata, SymbolMapper::symbolMapper);
    PlanAndMappings result = plan.accept(visitor, UnaliasContext.empty());
    return result.getRoot();
  }

  /**
   * Rewrites the plan replacing the output symbols of the given aggregation nodes (and all
   * references to them above the node) with the mapped symbols.
   */
  PlanNode replaceSymbols(PlanNode plan, Map<PlanNodeId, Map<Symbol, Symbol>> replacementsByNode) {
    Visitor visitor = new Visitor(metadata, SymbolMapper::symbolMapper, replacementsByNode);
    PlanAndMappings result = plan.accept(visitor, UnaliasContext.empty());
    return result.getRoot();
  }

  /**
   * Replace all symbols in the plan with new symbols. The returned plan has different output than
   * the original plan. Also, the order of symbols might change during symbol replacement. Symbols
   * in the list `fields` are replaced maintaining the order so they might be used to match original
   * symbols with their replacements. Replacing symbols helps avoid collisions when symbols or parts
   * of the plan are reused.
   */
  public NodeAndMappings reallocateSymbols(
      PlanNode plan, List<Symbol> fields, SymbolAllocator symbolAllocator) {
    requireNonNull(plan, DataNodeQueryMessages.EXCEPTION_PLAN_IS_NULL_717C9DF7);
    requireNonNull(fields, DataNodeQueryMessages.EXCEPTION_FIELDS_IS_NULL_DE209DBF);
    requireNonNull(
        symbolAllocator, DataNodeQueryMessages.EXCEPTION_SYMBOLALLOCATOR_IS_NULL_E2BE1908);

    Visitor visitor = new Visitor(metadata, mapping -> symbolReallocator(mapping, symbolAllocator));
    PlanAndMappings result = plan.accept(visitor, UnaliasContext.empty());
    return new NodeAndMappings(result.getRoot(), symbolMapper(result.getMappings()).map(fields));
  }

  private static class Visitor implements PlanVisitor<PlanAndMappings, UnaliasContext> {
    private final Metadata metadata;
    private final Function<Map<Symbol, Symbol>, SymbolMapper> mapperProvider;
    private final Map<PlanNodeId, Map<Symbol, Symbol>> replacementsByNode;

    public Visitor(Metadata metadata, Function<Map<Symbol, Symbol>, SymbolMapper> mapperProvider) {
      this(metadata, mapperProvider, Collections.emptyMap());
    }

    public Visitor(
        Metadata metadata,
        Function<Map<Symbol, Symbol>, SymbolMapper> mapperProvider,
        Map<PlanNodeId, Map<Symbol, Symbol>> replacementsByNode) {
      this.metadata =
          requireNonNull(metadata, DataNodeQueryMessages.EXCEPTION_METADATA_IS_NULL_6F8F9BA0);
      this.mapperProvider =
          requireNonNull(
              mapperProvider, DataNodeQueryMessages.EXCEPTION_MAPPERPROVIDER_IS_NULL_472725D5);
      this.replacementsByNode =
          requireNonNull(
              replacementsByNode,
              DataNodeQueryMessages.EXCEPTION_CORRELATIONMAPPING_IS_NULL_9D595C82);
    }

    private SymbolMapper symbolMapper(Map<Symbol, Symbol> mappings) {
      return mapperProvider.apply(mappings);
    }

    @Override
    public PlanAndMappings visitPlan(PlanNode node, UnaliasContext context) {
      throw new UnsupportedOperationException(
          String.format(
              DataNodeQueryMessages.QUERY_EXCEPTION_UNSUPPORTED_PLAN_NODE_S_72DD2270,
              node.getClass().getSimpleName()));
    }

    @Override
    public PlanAndMappings visitAggregation(AggregationNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);
      Map<Symbol, Symbol> replacements = replacementsByNode.get(node.getPlanNodeId());
      if (replacements == null || replacements.isEmpty()) {
        AggregationNode rewrittenAggregation = mapper.map(node, rewrittenSource.getRoot());
        return new PlanAndMappings(rewrittenAggregation, mapping);
      }

      Map<Symbol, AggregationNode.Aggregation> aggregations = new LinkedHashMap<>();
      node.getAggregations()
          .forEach(
              (symbol, aggregation) ->
                  aggregations.put(mapper.map(symbol), mapper.map(aggregation)));
      List<Symbol> groupingKeys = mapper.mapAndDistinct(node.getGroupingKeys());
      Map<Symbol, Symbol> groupingKeysMapping = new LinkedHashMap<>();
      for (Symbol key : node.getGroupingKeys()) {
        Symbol mappedKey = mapper.map(key);
        Symbol existingOutputKey = node.getGroupingKeysMapping().get(key);
        Symbol mappedOutputKey = mapper.map(existingOutputKey == null ? key : existingOutputKey);
        Symbol outputKey =
            replacements.getOrDefault(key, replacements.getOrDefault(mappedKey, mappedOutputKey));
        if (!outputKey.equals(mappedKey)) {
          groupingKeysMapping.put(mappedKey, outputKey);
        }
      }
      AggregationNode rewrittenAggregation =
          new AggregationNode(
              node.getPlanNodeId(),
              rewrittenSource.getRoot(),
              aggregations,
              AggregationNode.groupingSets(
                  groupingKeys, node.getGroupingSetCount(), node.getGlobalGroupingSets()),
              mapper.map(node.getPreGroupedSymbols()),
              node.getStep(),
              node.getHashSymbol().map(mapper::map),
              node.getGroupIdSymbol().map(mapper::map),
              groupingKeysMapping);
      replacements.forEach(mapping::put);
      return new PlanAndMappings(rewrittenAggregation, mapping);
    }

    @Override
    public PlanAndMappings visitTreeDeviceViewScan(
        TreeDeviceViewScanNode node, UnaliasContext context) {
      Map<Symbol, Symbol> mapping = new HashMap<>(context.getCorrelationMapping());
      SymbolMapper mapper = symbolMapper(mapping);

      List<Symbol> newOutputs = mapper.map(node.getOutputSymbols());

      Map<Symbol, ColumnSchema> newAssignments = new HashMap<>();
      node.getAssignments()
          .forEach(
              (symbol, handle) -> {
                Symbol newSymbol = mapper.map(symbol);
                newAssignments.put(newSymbol, handle);
              });

      TreeDeviceViewScanNode rewrittenNode =
          new TreeDeviceViewScanNode(
              node.getPlanNodeId(),
              node.getQualifiedObjectName(),
              newOutputs,
              newAssignments,
              node.getDeviceEntries(),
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
      return new PlanAndMappings(node.copyDeviceEntryDataSetTo(rewrittenNode), mapping);
    }

    @Override
    public PlanAndMappings visitDeviceTableScan(DeviceTableScanNode node, UnaliasContext context) {
      Map<Symbol, Symbol> mapping = new HashMap<>(context.getCorrelationMapping());
      SymbolMapper mapper = symbolMapper(mapping);

      List<Symbol> newOutputs = mapper.map(node.getOutputSymbols());

      Map<Symbol, ColumnSchema> newAssignments = new HashMap<>();
      node.getAssignments()
          .forEach(
              (symbol, handle) -> {
                Symbol newSymbol = mapper.map(symbol);
                newAssignments.put(newSymbol, handle);
              });

      DeviceTableScanNode rewrittenNode =
          new DeviceTableScanNode(
              node.getPlanNodeId(),
              node.getQualifiedObjectName(),
              newOutputs,
              newAssignments,
              node.getDeviceEntries(),
              node.getTagAndAttributeIndexMap(),
              node.getVariantColumnsIndexMap(),
              node.getScanOrder(),
              node.getTimePredicate().orElse(null),
              node.getPushDownPredicate(),
              node.getPushDownLimit(),
              node.getPushDownOffset(),
              node.isPushLimitToEachDevice(),
              node.containsNonAlignedDevice());
      return new PlanAndMappings(node.copyDeviceEntryDataSetTo(rewrittenNode), mapping);
    }

    @Override
    public PlanAndMappings visitInformationSchemaTableScan(
        InformationSchemaTableScanNode node, UnaliasContext context) {
      Map<Symbol, Symbol> mapping = new HashMap<>(context.getCorrelationMapping());
      SymbolMapper mapper = symbolMapper(mapping);

      List<Symbol> newOutputs = mapper.map(node.getOutputSymbols());

      Map<Symbol, ColumnSchema> newAssignments = new HashMap<>();
      node.getAssignments()
          .forEach(
              (symbol, handle) -> {
                Symbol newSymbol = mapper.map(symbol);
                newAssignments.put(newSymbol, handle);
              });

      return new PlanAndMappings(
          new InformationSchemaTableScanNode(
              node.getPlanNodeId(),
              node.getQualifiedObjectName(),
              newOutputs,
              newAssignments,
              node.getPushDownPredicate(),
              node.getPushDownLimit(),
              node.getPushDownOffset()),
          mapping);
    }

    @Override
    public PlanAndMappings visitExternalTsFileScan(
        ExternalTsFileScanNode node, UnaliasContext context) {
      Map<Symbol, Symbol> mapping = new HashMap<>(context.getCorrelationMapping());
      SymbolMapper mapper = symbolMapper(mapping);

      List<Symbol> newOutputs = mapper.map(node.getOutputSymbols());

      Map<Symbol, ColumnSchema> newAssignments = new HashMap<>();
      node.getAssignments()
          .forEach(
              (symbol, handle) -> {
                Symbol newSymbol = mapper.map(symbol);
                newAssignments.put(newSymbol, handle);
              });

      ExternalTsFileScanNode rewrittenNode =
          new ExternalTsFileScanNode(
              node.getPlanNodeId(),
              node.getQualifiedObjectName(),
              newOutputs,
              newAssignments,
              node.getPushDownPredicate() == null ? null : mapper.map(node.getPushDownPredicate()),
              node.getPushDownLimit(),
              node.getPushDownOffset(),
              node.getTimePredicate().map(mapper::map).orElse(null),
              node.getScanOrder(),
              node.isPushLimitToEachDevice(),
              node.getTagAndAttributeIndexMap(),
              node.getExternalTsFileQueryResource(),
              node.getDeviceEntryIndexes(),
              node.getDeviceTaskPartitionIndex(),
              node.getSchemaFilter());
      rewrittenNode.setRegionReplicaSet(node.getRegionReplicaSet());
      return new PlanAndMappings(rewrittenNode, mapping);
    }

    @Override
    public PlanAndMappings visitCteScan(CteScanNode node, UnaliasContext context) {
      Map<Symbol, Symbol> mapping = new HashMap<>(context.getCorrelationMapping());
      return new PlanAndMappings(node, mapping);
    }

    @Override
    public PlanAndMappings visitGapFill(GapFillNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      List<Symbol> groupingKeys = Collections.emptyList();
      if (!node.getGapFillGroupingKeys().isEmpty()) {
        groupingKeys = mapper.mapAndDistinct(node.getGapFillGroupingKeys());
      }

      return new PlanAndMappings(
          new GapFillNode(
              node.getPlanNodeId(),
              rewrittenSource.getRoot(),
              node.getStartTime(),
              node.getEndTime(),
              node.getMonthDuration(),
              node.getNonMonthDuration(),
              node.getOrigin(),
              mapper.map(node.getGapFillColumn()),
              groupingKeys,
              node.getTimeZone()),
          mapping);
    }

    @Override
    public PlanAndMappings visitPreviousFill(PreviousFillNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);

      if (node.getHelperColumn().isPresent() || node.getGroupingKeys().isPresent()) {
        Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
        SymbolMapper mapper = symbolMapper(mapping);

        Symbol helperColumn = null;
        if (node.getHelperColumn().isPresent()) {
          helperColumn = mapper.map(node.getHelperColumn().get());
        }
        List<Symbol> groupingKeys = null;
        if (node.getGroupingKeys().isPresent()) {
          groupingKeys = mapper.mapAndDistinct(node.getGroupingKeys().get());
        }
        return new PlanAndMappings(
            new PreviousFillNode(
                node.getPlanNodeId(),
                rewrittenSource.getRoot(),
                node.getTimeBound().orElse(null),
                helperColumn,
                groupingKeys),
            mapping);
      } else {
        return new PlanAndMappings(
            node.replaceChildren(ImmutableList.of(rewrittenSource.getRoot())),
            rewrittenSource.getMappings());
      }
    }

    @Override
    public PlanAndMappings visitNextFill(NextFillNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);

      if (node.getHelperColumn().isPresent() || node.getGroupingKeys().isPresent()) {
        Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
        SymbolMapper mapper = symbolMapper(mapping);

        Symbol helperColumn = null;
        if (node.getHelperColumn().isPresent()) {
          helperColumn = mapper.map(node.getHelperColumn().get());
        }
        List<Symbol> groupingKeys = null;
        if (node.getGroupingKeys().isPresent()) {
          groupingKeys = mapper.mapAndDistinct(node.getGroupingKeys().get());
        }
        return new PlanAndMappings(
            new NextFillNode(
                node.getPlanNodeId(),
                rewrittenSource.getRoot(),
                node.getTimeBound().orElse(null),
                helperColumn,
                groupingKeys),
            mapping);
      } else {
        return new PlanAndMappings(
            node.replaceChildren(ImmutableList.of(rewrittenSource.getRoot())),
            rewrittenSource.getMappings());
      }
    }

    @Override
    public PlanAndMappings visitLinearFill(LinearFillNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      List<Symbol> groupingKeys = null;
      if (node.getGroupingKeys().isPresent()) {
        groupingKeys = mapper.mapAndDistinct(node.getGroupingKeys().get());
      }

      return new PlanAndMappings(
          new LinearFillNode(
              node.getPlanNodeId(),
              rewrittenSource.getRoot(),
              mapper.map(node.getHelperColumn()),
              groupingKeys),
          mapping);
    }

    @Override
    public PlanAndMappings visitValueFill(ValueFillNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);

      return new PlanAndMappings(
          node.replaceChildren(ImmutableList.of(rewrittenSource.getRoot())),
          rewrittenSource.getMappings());
    }

    @Override
    public PlanAndMappings visitUnpivot(UnpivotNode node, UnaliasContext context) {
      PlanAndMappings rewritten = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewritten.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);
      List<List<Symbol>> sources =
          node.getSources().stream().map(mapper::map).collect(ImmutableList.toImmutableList());
      return new PlanAndMappings(
          new UnpivotNode(
              node.getPlanNodeId(),
              rewritten.getRoot(),
              mapper.mapAndDistinct(node.getRetained()),
              sources,
              node.getNames(),
              mapper.mapAndDistinct(node.getOutputSymbols()),
              node.isIncludeNulls()),
          mapping);
    }

    @Override
    public PlanAndMappings visitOffset(OffsetNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);

      return new PlanAndMappings(
          node.replaceChildren(ImmutableList.of(rewrittenSource.getRoot())),
          rewrittenSource.getMappings());
    }

    @Override
    public PlanAndMappings visitExplainAnalyze(ExplainAnalyzeNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      List<Symbol> newChildPermittedOutputs = mapper.map(node.getChildPermittedOutputs());

      return new PlanAndMappings(
          new ExplainAnalyzeNode(
              node.getPlanNodeId(),
              rewrittenSource.getRoot(),
              node.isVerbose(),
              node.getQueryId(),
              node.getTimeout(),
              node.getOutputSymbols().get(0),
              newChildPermittedOutputs,
              node.getOutputFormat()),
          mapping);
    }

    @Override
    public PlanAndMappings visitCopyTo(CopyToNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);
      List<Symbol> newChildPermittedOutputs = mapper.map(node.getChildPermittedOutputs());
      List<Symbol> newInnerQueryOutputSymbols = mapper.map(node.getInnerQueryOutputSymbols());
      return new PlanAndMappings(
          new CopyToNode(
              node.getPlanNodeId(),
              rewrittenSource.getRoot(),
              node.getTargetFilePath(),
              node.getCopyToOptions(),
              newChildPermittedOutputs,
              node.getInnerQueryDatasetHeader(),
              newInnerQueryOutputSymbols,
              node.getOutputSymbols()),
          mapping);
    }

    @Override
    public PlanAndMappings visitMarkDistinct(MarkDistinctNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      Symbol newMarkerSymbol = mapper.map(node.getMarkerSymbol());
      List<Symbol> newDistinctSymbols = mapper.mapAndDistinct(node.getDistinctSymbols());
      Optional<Symbol> newHashSymbol = node.getHashSymbol().map(mapper::map);

      return new PlanAndMappings(
          new MarkDistinctNode(
              node.getPlanNodeId(),
              rewrittenSource.getRoot(),
              newMarkerSymbol,
              newDistinctSymbols,
              newHashSymbol),
          mapping);
    }

    @Override
    public PlanAndMappings visitLimit(LimitNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      LimitNode rewrittenLimit = mapper.map(node, rewrittenSource.getRoot());

      return new PlanAndMappings(rewrittenLimit, mapping);
    }

    @Override
    public PlanAndMappings visitInto(IntoNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      return new PlanAndMappings(
          new IntoNode(
              node.getPlanNodeId(),
              rewrittenSource.root,
              node.getDatabase(),
              node.getTable(),
              node.getColumns(),
              mapper.map(node.getNeededInputColumnNames()),
              node.getRowCountSymbol()),
          rewrittenSource.getMappings());
    }

    @Override
    public PlanAndMappings visitTopK(TopKNode node, UnaliasContext context) {
      List<PlanAndMappings> rewrittenSources =
          node.getChildren().stream()
              .map(child -> child.accept(this, context))
              .collect(Collectors.toList());
      Map<Symbol, Symbol> mapping = new HashMap<>();
      rewrittenSources.forEach(map -> map.getMappings().forEach(mapping::putIfAbsent));
      SymbolMapper mapper = symbolMapper(mapping);

      TopKNode rewrittenTopN =
          mapper.map(
              node,
              rewrittenSources.stream().map(PlanAndMappings::getRoot).collect(Collectors.toList()));

      return new PlanAndMappings(rewrittenTopN, mapping);
    }

    @Override
    public PlanAndMappings visitSort(SortNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      OrderingScheme newOrderingScheme = mapper.map(node.getOrderingScheme());

      return new PlanAndMappings(
          new SortNode(
              node.getPlanNodeId(),
              rewrittenSource.getRoot(),
              newOrderingScheme,
              node.isPartial(),
              node.isOrderByAllIdsAndTime()),
          mapping);
    }

    @Override
    public PlanAndMappings visitGroup(GroupNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      OrderingScheme newOrderingScheme = mapper.map(node.getOrderingScheme());

      return new PlanAndMappings(
          new GroupNode(
              node.getPlanNodeId(),
              rewrittenSource.getRoot(),
              newOrderingScheme,
              node.getPartitionKeyCount()),
          mapping);
    }

    @Override
    public PlanAndMappings visitValuesNode(ValuesNode node, UnaliasContext context) {
      Map<Symbol, Symbol> mapping = new HashMap<>(context.getCorrelationMapping());
      SymbolMapper mapper = symbolMapper(mapping);

      List<Symbol> newOutputs = mapper.map(node.getOutputSymbols());
      Optional<List<Expression>> newRows =
          node.getRows().map(rows -> rows.stream().map(mapper::map).collect(toImmutableList()));

      return new PlanAndMappings(
          new ValuesNode(node.getPlanNodeId(), newOutputs, node.getRowCount(), newRows), mapping);
    }

    @Override
    public PlanAndMappings visitFilter(FilterNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      Expression newPredicate = mapper.map(node.getPredicate());

      return new PlanAndMappings(
          new FilterNode(node.getPlanNodeId(), rewrittenSource.getRoot(), newPredicate), mapping);
    }

    @Override
    public PlanAndMappings visitProject(ProjectNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);

      // Assignment of a form `s -> x` establishes new semantics for symbol s.
      // It is possible though that symbol `s` is present in the source plan, and represents the
      // same or different semantics.
      // As a consequence, any symbol mapping derived from the source plan involving symbol `s`
      // becomes potentially invalid,
      // e.g. `s -> y` or `y -> s` refer to the old semantics of symbol `s`.
      // In such case, the underlying mappings are only used to map projection assignments' values
      // to ensure consistency with the source plan.
      // They aren't used to map projection outputs to avoid:
      // - errors from duplicate assignments
      // - incorrect results from mixed semantics of symbols
      // Also, the underlying mappings aren't passed up the plan, and new mappings aren't derived
      // from projection assignments
      // (with the exception for "deduplicating" mappings for repeated assignments).
      // This can be thought of as a "cut-off" at the point of potentially changed semantics.
      // Note: the issue of ambiguous symbols does not apply to symbols involved in context
      // (correlation) mapping.
      // Those symbols are supposed to represent constant semantics throughout the plan.

      Assignments assignments = node.getAssignments();
      Set<Symbol> newlyAssignedSymbols =
          assignments.filter(output -> !assignments.isIdentity(output)).getSymbols();
      Set<Symbol> symbolsInSourceMapping =
          ImmutableSet.<Symbol>builder()
              .addAll(rewrittenSource.getMappings().keySet())
              .addAll(rewrittenSource.getMappings().values())
              .build();
      Set<Symbol> symbolsInCorrelationMapping =
          ImmutableSet.<Symbol>builder()
              .addAll(context.getCorrelationMapping().keySet())
              .addAll(context.getCorrelationMapping().values())
              .build();
      boolean ambiguousSymbolsPresent =
          !Sets.intersection(
                  newlyAssignedSymbols,
                  Sets.difference(symbolsInSourceMapping, symbolsInCorrelationMapping))
              .isEmpty();

      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      // canonicalize ProjectNode assignments
      ImmutableList.Builder<Map.Entry<Symbol, Expression>> rewrittenAssignments =
          ImmutableList.builder();
      for (Map.Entry<Symbol, Expression> assignment : node.getAssignments().entrySet()) {
        rewrittenAssignments.add(
            new SimpleEntry<>(
                ambiguousSymbolsPresent ? assignment.getKey() : mapper.map(assignment.getKey()),
                mapper.map(assignment.getValue())));
      }

      // deduplicate assignments
      Map<Symbol, Expression> deduplicateAssignments =
          rewrittenAssignments.build().stream()
              .distinct()
              .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue));

      // derive new mappings for ProjectNode output symbols
      Map<Symbol, Symbol> newMapping =
          mappingFromAssignments(deduplicateAssignments, ambiguousSymbolsPresent);

      Map<Symbol, Symbol> outputMapping = new HashMap<>();
      outputMapping.putAll(ambiguousSymbolsPresent ? context.getCorrelationMapping() : mapping);
      outputMapping.putAll(newMapping);

      mapper = symbolMapper(outputMapping);

      // build new Assignments with canonical outputs
      // duplicate entries will be removed by the Builder
      Assignments.Builder newAssignments = Assignments.builder();
      for (Map.Entry<Symbol, Expression> assignment : deduplicateAssignments.entrySet()) {
        newAssignments.put(mapper.map(assignment.getKey()), assignment.getValue());
      }

      return new PlanAndMappings(
          new ProjectNode(node.getPlanNodeId(), rewrittenSource.getRoot(), newAssignments.build()),
          outputMapping);
    }

    private Map<Symbol, Symbol> mappingFromAssignments(
        Map<Symbol, Expression> assignments, boolean ambiguousSymbolsPresent) {
      Map<Symbol, Symbol> newMapping = new HashMap<>();
      Map<Expression, Symbol> inputsToOutputs = new HashMap<>();
      for (Map.Entry<Symbol, Expression> assignment : assignments.entrySet()) {
        Expression expression = assignment.getValue();
        // 1. for trivial symbol projection, map output symbol to input symbol
        // If the assignment potentially introduces a reused (ambiguous) symbol, do not map output
        // to input
        // to avoid mixing semantics. Input symbols represent semantics as in the source plan,
        // while output symbols represent newly established semantics.
        if (expression instanceof SymbolReference && !ambiguousSymbolsPresent) {
          Symbol value = Symbol.from(expression);
          if (!assignment.getKey().equals(value)) {
            newMapping.put(assignment.getKey(), value);
          }
        }
        // 2. map same deterministic expressions within a projection into the same symbol
        // omit NullLiterals since those have ambiguous types
        else if (DeterminismEvaluator.isDeterministic(expression)
            && !(expression instanceof NullLiteral)) {
          Symbol previous = inputsToOutputs.get(expression);
          if (previous == null) {
            inputsToOutputs.put(expression, assignment.getKey());
          } else {
            newMapping.put(assignment.getKey(), previous);
          }
        }
      }
      return newMapping;
    }

    @Override
    public PlanAndMappings visitWindowFunction(WindowNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      WindowNode rewrittenWindow = mapper.map(node, rewrittenSource.getRoot());

      return new PlanAndMappings(rewrittenWindow, mapping);
    }

    @Override
    public PlanAndMappings visitRowNumber(RowNumberNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      RowNumberNode rewrittenRowNumber = mapper.map(node, rewrittenSource.getRoot());

      return new PlanAndMappings(rewrittenRowNumber, mapping);
    }

    @Override
    public PlanAndMappings visitTopKRanking(TopKRankingNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      TopKRankingNode rewrittenTopKRanking = mapper.map(node, rewrittenSource.getRoot());

      return new PlanAndMappings(rewrittenTopKRanking, mapping);
    }

    @Override
    public PlanAndMappings visitOutput(OutputNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      List<Symbol> newOutputs = mapper.map(node.getOutputSymbols());

      return new PlanAndMappings(
          new OutputNode(
              node.getPlanNodeId(), rewrittenSource.getRoot(), node.getColumnNames(), newOutputs),
          mapping);
    }

    @Override
    public PlanAndMappings visitEnforceSingleRow(
        EnforceSingleRowNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getSource().accept(this, context);

      return new PlanAndMappings(
          node.replaceChildren(ImmutableList.of(rewrittenSource.getRoot())),
          rewrittenSource.getMappings());
    }

    @Override
    public PlanAndMappings visitApply(ApplyNode node, UnaliasContext context) {
      // it is assumed that apart from correlation (and possibly outer correlation), symbols are
      // distinct between Input and Subquery
      // rewrite Input
      PlanAndMappings rewrittenInput = node.getInput().accept(this, context);
      Map<Symbol, Symbol> inputMapping = new HashMap<>(rewrittenInput.getMappings());
      SymbolMapper mapper = symbolMapper(inputMapping);

      // rewrite correlation with mapping from Input
      List<Symbol> rewrittenCorrelation = mapper.mapAndDistinct(node.getCorrelation());

      // extract new mappings for correlation symbols to apply in Subquery
      Set<Symbol> correlationSymbols = ImmutableSet.copyOf(node.getCorrelation());
      Map<Symbol, Symbol> correlationMapping = new HashMap<>();
      for (Map.Entry<Symbol, Symbol> entry : inputMapping.entrySet()) {
        if (correlationSymbols.contains(entry.getKey())) {
          correlationMapping.put(entry.getKey(), mapper.map(entry.getKey()));
        }
      }

      Map<Symbol, Symbol> mappingForSubquery = new HashMap<>();
      mappingForSubquery.putAll(context.getCorrelationMapping());
      mappingForSubquery.putAll(correlationMapping);

      // rewrite Subquery
      PlanAndMappings rewrittenSubquery =
          node.getSubquery().accept(this, new UnaliasContext(mappingForSubquery));

      // unify mappings from Input and Subquery to rewrite Subquery assignments
      Map<Symbol, Symbol> resultMapping = new HashMap<>();
      resultMapping.putAll(rewrittenInput.getMappings());
      resultMapping.putAll(rewrittenSubquery.getMappings());
      mapper = symbolMapper(resultMapping);

      ImmutableList.Builder<Map.Entry<Symbol, ApplyNode.SetExpression>> rewrittenAssignments =
          ImmutableList.builder();
      for (Map.Entry<Symbol, ApplyNode.SetExpression> assignment :
          node.getSubqueryAssignments().entrySet()) {
        rewrittenAssignments.add(
            new SimpleEntry<>(mapper.map(assignment.getKey()), mapper.map(assignment.getValue())));
      }

      // deduplicate assignments
      Map<Symbol, ApplyNode.SetExpression> deduplicateAssignments =
          rewrittenAssignments.build().stream()
              .distinct()
              .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue));

      mapper = symbolMapper(resultMapping);

      // build new Assignments with canonical outputs
      // duplicate entries will be removed by the Builder
      ImmutableMap.Builder<Symbol, ApplyNode.SetExpression> newAssignments = ImmutableMap.builder();
      for (Map.Entry<Symbol, ApplyNode.SetExpression> assignment :
          deduplicateAssignments.entrySet()) {
        newAssignments.put(mapper.map(assignment.getKey()), assignment.getValue());
      }

      return new PlanAndMappings(
          new ApplyNode(
              node.getPlanNodeId(),
              rewrittenInput.getRoot(),
              rewrittenSubquery.getRoot(),
              newAssignments.buildOrThrow(),
              rewrittenCorrelation,
              node.getOriginSubquery()),
          resultMapping);
    }

    @Override
    public PlanAndMappings visitCorrelatedJoin(CorrelatedJoinNode node, UnaliasContext context) {
      // it is assumed that apart from correlation (and possibly outer correlation), symbols are
      // distinct between left and right CorrelatedJoin source
      // rewrite Input
      PlanAndMappings rewrittenInput = node.getInput().accept(this, context);
      Map<Symbol, Symbol> inputMapping = new HashMap<>(rewrittenInput.getMappings());
      SymbolMapper mapper = symbolMapper(inputMapping);

      // rewrite correlation with mapping from Input
      List<Symbol> rewrittenCorrelation = mapper.mapAndDistinct(node.getCorrelation());

      // extract new mappings for correlation symbols to apply in Subquery
      Set<Symbol> correlationSymbols = ImmutableSet.copyOf(node.getCorrelation());
      Map<Symbol, Symbol> correlationMapping = new HashMap<>();
      for (Map.Entry<Symbol, Symbol> entry : inputMapping.entrySet()) {
        if (correlationSymbols.contains(entry.getKey())) {
          correlationMapping.put(entry.getKey(), mapper.map(entry.getKey()));
        }
      }

      Map<Symbol, Symbol> mappingForSubquery = new HashMap<>();
      mappingForSubquery.putAll(context.getCorrelationMapping());
      mappingForSubquery.putAll(correlationMapping);

      // rewrite Subquery
      PlanAndMappings rewrittenSubquery =
          node.getSubquery().accept(this, new UnaliasContext(mappingForSubquery));

      // unify mappings from Input and Subquery
      Map<Symbol, Symbol> resultMapping = new HashMap<>();
      resultMapping.putAll(rewrittenInput.getMappings());
      resultMapping.putAll(rewrittenSubquery.getMappings());

      // rewrite filter with unified mapping
      mapper = symbolMapper(resultMapping);
      Expression newFilter = mapper.map(node.getFilter());

      return new PlanAndMappings(
          new CorrelatedJoinNode(
              node.getPlanNodeId(),
              rewrittenInput.getRoot(),
              rewrittenSubquery.getRoot(),
              rewrittenCorrelation,
              node.getJoinType(),
              newFilter,
              node.getOriginSubquery()),
          resultMapping);
    }

    @Override
    public PlanAndMappings visitJoin(JoinNode node, UnaliasContext context) {
      // it is assumed that symbols are distinct between left and right join source. Only symbols
      // from outer correlation might be the exception
      PlanAndMappings rewrittenLeft = node.getLeftChild().accept(this, context);
      PlanAndMappings rewrittenRight = node.getRightChild().accept(this, context);

      // unify mappings from left and right join source
      Map<Symbol, Symbol> unifiedMapping = new HashMap<>();
      unifiedMapping.putAll(rewrittenLeft.getMappings());
      unifiedMapping.putAll(rewrittenRight.getMappings());

      SymbolMapper mapper = symbolMapper(unifiedMapping);

      ImmutableList.Builder<JoinNode.EquiJoinClause> builder = ImmutableList.builder();
      for (JoinNode.EquiJoinClause clause : node.getCriteria()) {
        builder.add(
            new JoinNode.EquiJoinClause(
                mapper.map(clause.getLeft()), mapper.map(clause.getRight())));
      }
      List<JoinNode.EquiJoinClause> newCriteria = builder.build();

      Optional<Expression> newFilter = node.getFilter().map(mapper::map);

      // derive new mappings from inner join equi criteria
      Map<Symbol, Symbol> newMapping = new HashMap<>();
      if (node.getJoinType() == INNER) {
        newCriteria
            // Map right equi-condition symbol to left symbol. This helps to
            // reuse join node partitioning better as partitioning properties are
            // only derived from probe side symbols
            .forEach(clause -> newMapping.put(clause.getRight(), clause.getLeft()));
      }

      Map<Symbol, Symbol> outputMapping = new HashMap<>();
      outputMapping.putAll(unifiedMapping);
      outputMapping.putAll(newMapping);

      mapper = symbolMapper(outputMapping);
      List<Symbol> canonicalOutputs = mapper.mapAndDistinct(node.getOutputSymbols());
      List<Symbol> newLeftOutputSymbols =
          canonicalOutputs.stream()
              .filter(rewrittenLeft.getRoot().getOutputSymbols()::contains)
              .collect(toImmutableList());
      List<Symbol> newRightOutputSymbols =
          canonicalOutputs.stream()
              .filter(rewrittenRight.getRoot().getOutputSymbols()::contains)
              .collect(toImmutableList());

      return new PlanAndMappings(
          new JoinNode(
              node.getPlanNodeId(),
              node.getJoinType(),
              rewrittenLeft.getRoot(),
              rewrittenRight.getRoot(),
              newCriteria,
              node.getAsofCriteria(),
              newLeftOutputSymbols,
              newRightOutputSymbols,
              newFilter,
              node.isSpillable()),
          outputMapping);
    }

    @Override
    public PlanAndMappings visitSemiJoin(SemiJoinNode node, UnaliasContext context) {
      // it is assumed that symbols are distinct between SemiJoin source and filtering source. Only
      // symbols from outer correlation might be the exception
      PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
      PlanAndMappings rewrittenFilteringSource = node.getFilteringSource().accept(this, context);

      Map<Symbol, Symbol> outputMapping = new HashMap<>();
      outputMapping.putAll(rewrittenSource.getMappings());
      outputMapping.putAll(rewrittenFilteringSource.getMappings());

      SymbolMapper mapper = symbolMapper(outputMapping);

      Symbol newSourceJoinSymbol = mapper.map(node.getSourceJoinSymbol());
      Symbol newFilteringSourceJoinSymbol = mapper.map(node.getFilteringSourceJoinSymbol());
      Symbol newSemiJoinOutput = mapper.map(node.getSemiJoinOutput());

      return new PlanAndMappings(
          new SemiJoinNode(
              node.getPlanNodeId(),
              rewrittenSource.getRoot(),
              rewrittenFilteringSource.getRoot(),
              newSourceJoinSymbol,
              newFilteringSourceJoinSymbol,
              newSemiJoinOutput),
          outputMapping);
    }

    @Override
    public PlanAndMappings visitAssignUniqueId(AssignUniqueId node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      Symbol newUnique = mapper.map(node.getIdColumn());

      return new PlanAndMappings(
          new AssignUniqueId(node.getPlanNodeId(), rewrittenSource.getRoot(), newUnique), mapping);
    }

    @Override
    public PlanAndMappings visitTableFunction(TableFunctionNode node, UnaliasContext context) {
      Map<Symbol, Symbol> mapping = new HashMap<>(context.getCorrelationMapping());
      SymbolMapper mapper = symbolMapper(mapping);

      List<Symbol> newProperOutputs = mapper.map(node.getProperOutputs());

      ImmutableList.Builder<PlanNode> newSources = ImmutableList.builder();
      ImmutableList.Builder<TableFunctionNode.TableArgumentProperties> newTableArgumentProperties =
          ImmutableList.builder();

      for (int i = 0; i < node.getChildren().size(); i++) {
        PlanAndMappings newSource = node.getChildren().get(i).accept(this, context);
        newSources.add(newSource.getRoot());

        SymbolMapper inputMapper = symbolMapper(new HashMap<>(newSource.getMappings()));
        TableFunctionNode.TableArgumentProperties properties =
            node.getTableArgumentProperties().get(i);
        Optional<DataOrganizationSpecification> newSpecification =
            properties.getDataOrganizationSpecification().map(inputMapper::mapAndDistinct);
        TableFunctionNode.PassThroughSpecification newPassThroughSpecification =
            new TableFunctionNode.PassThroughSpecification(
                properties.getPassThroughSpecification().isDeclaredAsPassThrough(),
                properties.getPassThroughSpecification().getColumns().stream()
                    .map(
                        column ->
                            new TableFunctionNode.PassThroughColumn(
                                inputMapper.map(column.getSymbol()), column.isPartitioningColumn()))
                    .collect(toImmutableList()));
        newTableArgumentProperties.add(
            new TableFunctionNode.TableArgumentProperties(
                properties.getArgumentName(),
                properties.isRowSemantics(),
                newPassThroughSpecification,
                inputMapper.map(properties.getRequiredColumns()),
                newSpecification,
                properties.isRequireRecordSnapshot()));
      }

      return new PlanAndMappings(
          new TableFunctionNode(
              node.getPlanNodeId(),
              node.getName(),
              node.getTableFunctionHandle(),
              newProperOutputs,
              newSources.build(),
              newTableArgumentProperties.build()),
          mapping);
    }

    @Override
    public PlanAndMappings visitTableFunctionProcessor(
        TableFunctionProcessorNode node, UnaliasContext context) {
      if (node.getChildren().isEmpty()) {
        Map<Symbol, Symbol> mapping = new HashMap<>(context.getCorrelationMapping());
        SymbolMapper mapper = symbolMapper(mapping);
        return new PlanAndMappings(
            new TableFunctionProcessorNode(
                node.getPlanNodeId(),
                node.getName(),
                mapper.map(node.getProperOutputs()),
                Optional.empty(),
                Optional.empty(),
                ImmutableList.of(),
                Optional.empty(),
                node.isRowSemantic(),
                node.getTableFunctionHandle(),
                node.isRequireRecordSnapshot()),
            mapping);
      }

      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      Optional<TableFunctionNode.PassThroughSpecification> newPassThroughSpecification =
          node.getPassThroughSpecification()
              .map(
                  passThroughSpecification ->
                      new TableFunctionNode.PassThroughSpecification(
                          passThroughSpecification.isDeclaredAsPassThrough(),
                          passThroughSpecification.getColumns().stream()
                              .map(
                                  column ->
                                      new TableFunctionNode.PassThroughColumn(
                                          mapper.map(column.getSymbol()),
                                          column.isPartitioningColumn()))
                              .collect(toImmutableList())));
      List<Symbol> newRequiredSymbols = mapper.map(node.getRequiredSymbols());

      Optional<DataOrganizationSpecification> newSpecification =
          node.getDataOrganizationSpecification().map(mapper::mapAndDistinct);

      TableFunctionProcessorNode rewrittenTableFunctionProcessor =
          new TableFunctionProcessorNode(
              node.getPlanNodeId(),
              node.getName(),
              mapper.map(node.getProperOutputs()),
              Optional.of(rewrittenSource.getRoot()),
              newPassThroughSpecification,
              newRequiredSymbols,
              newSpecification,
              node.isRowSemantic(),
              node.getTableFunctionHandle(),
              node.isRequireRecordSnapshot());

      return new PlanAndMappings(rewrittenTableFunctionProcessor, mapping);
    }

    @Override
    public PlanAndMappings visitPatternRecognition(
        PatternRecognitionNode node, UnaliasContext context) {
      PlanAndMappings rewrittenSource = node.getChild().accept(this, context);
      Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.getMappings());
      SymbolMapper mapper = symbolMapper(mapping);

      PatternRecognitionNode rewrittenPatternRecognition =
          mapper.map(node, rewrittenSource.getRoot());

      return new PlanAndMappings(rewrittenPatternRecognition, mapping);
    }

    @Override
    public PlanAndMappings visitUnion(UnionNode node, UnaliasContext context) {
      List<PlanAndMappings> rewrittenSources =
          node.getChildren().stream()
              .map(source -> source.accept(this, context))
              .collect(toImmutableList());

      List<SymbolMapper> inputMappers =
          rewrittenSources.stream()
              .map(source -> symbolMapper(new HashMap<>(source.getMappings())))
              .collect(toImmutableList());

      Map<Symbol, Symbol> mapping = new HashMap<>(context.getCorrelationMapping());
      SymbolMapper outputMapper = symbolMapper(mapping);

      ListMultimap<Symbol, Symbol> newOutputToInputs =
          rewriteOutputToInputsMap(node.getSymbolMapping(), outputMapper, inputMappers);
      List<Symbol> newOutputs = outputMapper.mapAndDistinct(node.getOutputSymbols());

      return new PlanAndMappings(
          new UnionNode(
              node.getPlanNodeId(),
              rewrittenSources.stream().map(PlanAndMappings::getRoot).collect(toImmutableList()),
              newOutputToInputs,
              newOutputs),
          mapping);
    }

    @Override
    public PlanAndMappings visitIntersect(IntersectNode node, UnaliasContext context) {

      List<PlanAndMappings> rewrittenSources =
          node.getChildren().stream()
              .map(source -> source.accept(this, context))
              .collect(toImmutableList());

      List<SymbolMapper> inputMappers =
          rewrittenSources.stream()
              .map(source -> symbolMapper(new HashMap<>(source.getMappings())))
              .collect(toImmutableList());

      Map<Symbol, Symbol> mapping = new HashMap<>(context.getCorrelationMapping());
      SymbolMapper outputMapper = symbolMapper(mapping);

      ListMultimap<Symbol, Symbol> newOutputToInputs =
          rewriteOutputToInputsMap(node.getSymbolMapping(), outputMapper, inputMappers);
      List<Symbol> newOutputs = outputMapper.mapAndDistinct(node.getOutputSymbols());

      return new PlanAndMappings(
          new IntersectNode(
              node.getPlanNodeId(),
              rewrittenSources.stream().map(PlanAndMappings::getRoot).collect(toImmutableList()),
              newOutputToInputs,
              newOutputs,
              node.isDistinct()),
          mapping);
    }

    @Override
    public PlanAndMappings visitExcept(ExceptNode node, UnaliasContext context) {

      List<PlanAndMappings> rewrittenSources =
          node.getChildren().stream()
              .map(source -> source.accept(this, context))
              .collect(toImmutableList());

      List<SymbolMapper> inputMappers =
          rewrittenSources.stream()
              .map(source -> symbolMapper(new HashMap<>(source.getMappings())))
              .collect(toImmutableList());

      Map<Symbol, Symbol> mapping = new HashMap<>(context.getCorrelationMapping());
      SymbolMapper outputMapper = symbolMapper(mapping);

      ListMultimap<Symbol, Symbol> newOutputToInputs =
          rewriteOutputToInputsMap(node.getSymbolMapping(), outputMapper, inputMappers);
      List<Symbol> newOutputs = outputMapper.mapAndDistinct(node.getOutputSymbols());

      return new PlanAndMappings(
          new ExceptNode(
              node.getPlanNodeId(),
              rewrittenSources.stream().map(PlanAndMappings::getRoot).collect(toImmutableList()),
              newOutputToInputs,
              newOutputs,
              node.isDistinct()),
          mapping);
    }

    private ListMultimap<Symbol, Symbol> rewriteOutputToInputsMap(
        ListMultimap<Symbol, Symbol> oldMapping,
        SymbolMapper outputMapper,
        List<SymbolMapper> inputMappers) {
      ImmutableListMultimap.Builder<Symbol, Symbol> newMappingBuilder =
          ImmutableListMultimap.builder();
      Set<Symbol> addedSymbols = new HashSet<>();
      for (Map.Entry<Symbol, Collection<Symbol>> entry : oldMapping.asMap().entrySet()) {
        Symbol rewrittenOutput = outputMapper.map(entry.getKey());
        if (addedSymbols.add(rewrittenOutput)) {
          List<Symbol> inputs = ImmutableList.copyOf(entry.getValue());
          ImmutableList.Builder<Symbol> rewrittenInputs = ImmutableList.builder();
          for (int i = 0; i < inputs.size(); i++) {
            rewrittenInputs.add(inputMappers.get(i).map(inputs.get(i)));
          }
          newMappingBuilder.putAll(rewrittenOutput, rewrittenInputs.build());
        }
      }
      return newMappingBuilder.build();
    }
  }

  private static class UnaliasContext {
    // Correlation mapping is a record of how correlation symbols have been mapped in the subplan
    // which provides them.
    // All occurrences of correlation symbols within the correlated subquery must be remapped
    // accordingly.
    // In case of nested correlation, correlationMappings has required mappings for correlation
    // symbols from all levels of nesting.
    private final Map<Symbol, Symbol> correlationMapping;

    public UnaliasContext(Map<Symbol, Symbol> correlationMapping) {
      this.correlationMapping =
          requireNonNull(
              correlationMapping,
              DataNodeQueryMessages.EXCEPTION_CORRELATIONMAPPING_IS_NULL_9D595C82);
    }

    public static UnaliasContext empty() {
      return new UnaliasContext(ImmutableMap.of());
    }

    public Map<Symbol, Symbol> getCorrelationMapping() {
      return correlationMapping;
    }
  }

  private static class PlanAndMappings {
    private final PlanNode root;
    private final Map<Symbol, Symbol> mappings;

    public PlanAndMappings(PlanNode root, Map<Symbol, Symbol> mappings) {
      this.root = requireNonNull(root, DataNodeQueryMessages.EXCEPTION_ROOT_IS_NULL_ECC8987D);
      this.mappings =
          ImmutableMap.copyOf(
              requireNonNull(mappings, DataNodeQueryMessages.EXCEPTION_MAPPINGS_IS_NULL_23BD9025));
    }

    public PlanNode getRoot() {
      return root;
    }

    public Map<Symbol, Symbol> getMappings() {
      return mappings;
    }
  }
}
