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

package org.apache.iotdb.calc.plan.planner;

import org.apache.iotdb.calc.execution.filter.TopKRuntimeFilter;
import org.apache.iotdb.calc.execution.operator.CommonOperatorContext;
import org.apache.iotdb.calc.execution.operator.Operator;
import org.apache.iotdb.calc.execution.operator.SimpleTsBlockWithPositionComparator;
import org.apache.iotdb.calc.execution.operator.TsBlockWithPositionComparator;
import org.apache.iotdb.calc.execution.operator.process.AssignUniqueIdOperator;
import org.apache.iotdb.calc.execution.operator.process.CollectOperator;
import org.apache.iotdb.calc.execution.operator.process.EnforceSingleRowOperator;
import org.apache.iotdb.calc.execution.operator.process.FilterAndProjectOperator;
import org.apache.iotdb.calc.execution.operator.process.LimitOperator;
import org.apache.iotdb.calc.execution.operator.process.MappingCollectOperator;
import org.apache.iotdb.calc.execution.operator.process.OffsetOperator;
import org.apache.iotdb.calc.execution.operator.process.PatternRecognitionOperator;
import org.apache.iotdb.calc.execution.operator.process.PreviousFillWithGroupOperator;
import org.apache.iotdb.calc.execution.operator.process.TableFillOperator;
import org.apache.iotdb.calc.execution.operator.process.TableLinearFillOperator;
import org.apache.iotdb.calc.execution.operator.process.TableLinearFillWithGroupOperator;
import org.apache.iotdb.calc.execution.operator.process.TableMergeSortOperator;
import org.apache.iotdb.calc.execution.operator.process.TableNextFillOperator;
import org.apache.iotdb.calc.execution.operator.process.TableNextFillWithGroupOperator;
import org.apache.iotdb.calc.execution.operator.process.TableSortOperator;
import org.apache.iotdb.calc.execution.operator.process.TableStreamSortOperator;
import org.apache.iotdb.calc.execution.operator.process.TableTopKOperator;
import org.apache.iotdb.calc.execution.operator.process.UnpivotOperator;
import org.apache.iotdb.calc.execution.operator.process.ValuesOperator;
import org.apache.iotdb.calc.execution.operator.process.fill.IFill;
import org.apache.iotdb.calc.execution.operator.process.fill.ILinearFill;
import org.apache.iotdb.calc.execution.operator.process.fill.VariantAwareFill;
import org.apache.iotdb.calc.execution.operator.process.function.TableFunctionLeafOperator;
import org.apache.iotdb.calc.execution.operator.process.function.TableFunctionOperator;
import org.apache.iotdb.calc.execution.operator.process.gapfill.GapFillWGroupWMoOperator;
import org.apache.iotdb.calc.execution.operator.process.gapfill.GapFillWGroupWoMoOperator;
import org.apache.iotdb.calc.execution.operator.process.gapfill.GapFillWoGroupWMoOperator;
import org.apache.iotdb.calc.execution.operator.process.gapfill.GapFillWoGroupWoMoOperator;
import org.apache.iotdb.calc.execution.operator.process.join.SimpleNestedLoopCrossJoinOperator;
import org.apache.iotdb.calc.execution.operator.process.join.merge.comparator.JoinKeyComparatorFactory;
import org.apache.iotdb.calc.execution.operator.process.rowpattern.LogicalIndexNavigation;
import org.apache.iotdb.calc.execution.operator.process.rowpattern.PatternAggregationTracker;
import org.apache.iotdb.calc.execution.operator.process.rowpattern.PatternAggregator;
import org.apache.iotdb.calc.execution.operator.process.rowpattern.PatternVariableRecognizer;
import org.apache.iotdb.calc.execution.operator.process.rowpattern.PhysicalAggregationPointer;
import org.apache.iotdb.calc.execution.operator.process.rowpattern.PhysicalValueAccessor;
import org.apache.iotdb.calc.execution.operator.process.rowpattern.PhysicalValuePointer;
import org.apache.iotdb.calc.execution.operator.process.rowpattern.expression.Computation;
import org.apache.iotdb.calc.execution.operator.process.rowpattern.expression.PatternExpressionComputation;
import org.apache.iotdb.calc.execution.operator.process.rowpattern.matcher.IrRowPatternToProgramRewriter;
import org.apache.iotdb.calc.execution.operator.process.rowpattern.matcher.Matcher;
import org.apache.iotdb.calc.execution.operator.process.rowpattern.matcher.Program;
import org.apache.iotdb.calc.execution.operator.process.window.RowNumberOperator;
import org.apache.iotdb.calc.execution.operator.process.window.TableWindowOperator;
import org.apache.iotdb.calc.execution.operator.process.window.TopKRankingOperator;
import org.apache.iotdb.calc.execution.operator.process.window.function.WindowFunction;
import org.apache.iotdb.calc.execution.operator.process.window.function.WindowFunctionFactory;
import org.apache.iotdb.calc.execution.operator.process.window.function.aggregate.AggregationWindowFunction;
import org.apache.iotdb.calc.execution.operator.process.window.function.aggregate.WindowAggregator;
import org.apache.iotdb.calc.execution.operator.process.window.partition.frame.FrameInfo;
import org.apache.iotdb.calc.execution.operator.source.relational.AsofMergeSortInnerJoinOperator;
import org.apache.iotdb.calc.execution.operator.source.relational.AsofMergeSortLeftJoinOperator;
import org.apache.iotdb.calc.execution.operator.source.relational.MarkDistinctOperator;
import org.apache.iotdb.calc.execution.operator.source.relational.MergeSortFullOuterJoinOperator;
import org.apache.iotdb.calc.execution.operator.source.relational.MergeSortInnerJoinOperator;
import org.apache.iotdb.calc.execution.operator.source.relational.MergeSortLeftJoinOperator;
import org.apache.iotdb.calc.execution.operator.source.relational.MergeSortSemiJoinOperator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.AggregationOperator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.LastByDescAccumulator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.LastDescAccumulator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.TableAccumulator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.TableAggregator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.GroupedAccumulator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.GroupedAggregator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.HashAggregationOperator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.StreamingAggregationOperator;
import org.apache.iotdb.calc.execution.operator.source.relational.aggregation.grouped.StreamingHashAggregationOperator;
import org.apache.iotdb.calc.execution.relational.ColumnTransformerBuilder;
import org.apache.iotdb.calc.i18n.CalcMessages;
import org.apache.iotdb.calc.plan.planner.memory.MemoryReservationManager;
import org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils;
import org.apache.iotdb.calc.plan.relational.metadata.ITypeMetadata;
import org.apache.iotdb.calc.transformation.dag.column.ColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.column.leaf.LeafColumnTransformer;
import org.apache.iotdb.calc.utils.TypeServices;
import org.apache.iotdb.calc.utils.datastructure.SortKey;
import org.apache.iotdb.common.rpc.thrift.TAggregationType;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.plan.analyze.ITableTypeProvider;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.ICoreQueryPlanVisitor;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.process.SingleChildProcessNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.parameter.InputLocation;
import org.apache.iotdb.commons.queryengine.plan.relational.function.BoundSignature;
import org.apache.iotdb.commons.queryengine.plan.relational.function.FunctionKind;
import org.apache.iotdb.commons.queryengine.plan.relational.function.ITableFunctionFactory;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ResolvedFunction;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.DataOrganizationSpecification;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.OrderingScheme;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.SortOrder;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AssignUniqueId;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.CollectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.EnforceSingleRowNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.FilterNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.GapFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.GroupNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.JoinNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.LimitNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.LinearFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.MarkDistinctNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.Measure;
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
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TableFunctionNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TableFunctionProcessorNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TopKNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TopKRankingNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.UnionNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.UnpivotNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ValueFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ValuesNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.WindowNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.rowpattern.AggregationLabelSet;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.rowpattern.AggregationValuePointer;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.rowpattern.ClassifierValuePointer;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.rowpattern.ExpressionAndValuePointers;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.rowpattern.IrLabel;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.rowpattern.LogicalIndexPointer;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.rowpattern.MatchNumberValuePointer;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.rowpattern.ScalarValuePointer;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.rowpattern.ValuePointer;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Literal;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.commons.queryengine.plan.relational.type.InternalTypeManager;
import org.apache.iotdb.udf.api.IoTDBLocal;
import org.apache.iotdb.udf.api.relational.TableFunction;
import org.apache.iotdb.udf.api.relational.table.TableFunctionProcessorProvider;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableMap;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableSet;
import org.apache.ratis.thirdparty.com.google.common.collect.ListMultimap;
import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.type.Type;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static java.util.Objects.requireNonNull;
import static org.apache.iotdb.calc.execution.operator.process.join.merge.MergeSortComparator.getComparatorForTable;
import static org.apache.iotdb.calc.execution.operator.process.rowpattern.PhysicalValuePointer.CLASSIFIER;
import static org.apache.iotdb.calc.execution.operator.process.rowpattern.PhysicalValuePointer.MATCH_NUMBER;
import static org.apache.iotdb.calc.execution.operator.source.relational.aggregation.AccumulatorFactory.createAccumulator;
import static org.apache.iotdb.calc.execution.operator.source.relational.aggregation.AccumulatorFactory.createBuiltinAccumulator;
import static org.apache.iotdb.calc.execution.operator.source.relational.aggregation.AccumulatorFactory.createGroupedAccumulator;
import static org.apache.iotdb.calc.plan.planner.CommonOperatorUtils.TIME_COLUMN_TEMPLATE;
import static org.apache.iotdb.calc.plan.planner.CommonOperatorUtils.getLinearFill;
import static org.apache.iotdb.calc.plan.planner.CommonOperatorUtils.getNextFill;
import static org.apache.iotdb.calc.plan.planner.CommonOperatorUtils.getPreviousFill;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.FIRST_AGGREGATION;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.FIRST_BY_AGGREGATION;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.LAST_AGGREGATION;
import static org.apache.iotdb.calc.utils.constant.SqlConstant.LAST_BY_AGGREGATION;
import static org.apache.iotdb.commons.queryengine.execution.operator.source.relational.aggregation.grouped.hash.GroupByHash.DEFAULT_GROUP_NUMBER;
import static org.apache.iotdb.commons.queryengine.plan.relational.planner.SortOrder.ASC_NULLS_FIRST;
import static org.apache.iotdb.commons.queryengine.plan.relational.planner.SortOrder.ASC_NULLS_LAST;
import static org.apache.iotdb.commons.queryengine.plan.relational.planner.SortOrder.DESC_NULLS_FIRST;
import static org.apache.iotdb.commons.queryengine.plan.relational.planner.SortOrder.DESC_NULLS_LAST;
import static org.apache.iotdb.commons.queryengine.plan.relational.planner.node.RowsPerMatch.ONE;
import static org.apache.iotdb.commons.queryengine.plan.relational.planner.node.SkipToPosition.LAST;
import static org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BooleanLiteral.TRUE_LITERAL;
import static org.apache.iotdb.commons.queryengine.plan.relational.type.InternalTypeManager.getTSDataType;
import static org.apache.iotdb.commons.udf.builtin.relational.TableBuiltinAggregationFunction.getAggregationTypeByFuncName;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkNotNull;
import static org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList.toImmutableList;
import static org.apache.ratis.thirdparty.com.google.common.collect.Iterables.getOnlyElement;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.apache.tsfile.read.common.type.StringType.STRING;
import static org.apache.tsfile.read.common.type.TimestampType.TIMESTAMP;
import static org.apache.tsfile.read.common.type.VariantType.VARIANT;

/** This Visitor is responsible for transferring Table PlanNode Tree to Table Operator Tree. */
public abstract class TableOperatorGenerator<
        C extends ITableOperatorGeneratorContext, M extends ITypeMetadata & ITableFunctionFactory>
    implements ICoreQueryPlanVisitor<Operator, C> {

  /**
   * Aggregates whose arguments are carried raw as VARIANT values instead of being built with the
   * column superType: first/last/mode/*_by return the raw value, count/count_if never read the
   * value through its type.
   */
  private static final Set<String> VARIANT_UNREFINED_AGGREGATES =
      Set.of("first", "last", "mode", "first_by", "last_by", "count", "count_all", "count_if");

  /**
   * Aggregates carrying their returned value (argument 0) raw but comparing their key (argument 1),
   * which is therefore built with the refined superType like min/max.
   */
  private static final Set<String> VARIANT_RAW_VALUE_KEY_AGGREGATES = Set.of("max_by", "min_by");

  protected final M metadata;

  public TableOperatorGenerator(M metadata) {
    this.metadata = metadata;
  }

  @Override
  public Operator visitPlan(PlanNode node, C context) {
    throw new UnsupportedOperationException(CalcMessages.SHOULD_CALL_THE_CONCRETE_VISIT_XX_METHOD);
  }

  public static Map<Symbol, List<InputLocation>> makeLayout(final List<PlanNode> children) {
    final Map<Symbol, List<InputLocation>> outputMappings = new LinkedHashMap<>();
    int tsBlockIndex = 0;
    for (final PlanNode childNode : children) {
      int valueColumnIndex = 0;
      for (final Symbol columnName : childNode.getOutputSymbols()) {
        outputMappings
            .computeIfAbsent(columnName, key -> new ArrayList<>())
            .add(new InputLocation(tsBlockIndex, valueColumnIndex));
        valueColumnIndex++;
      }
      tsBlockIndex++;
    }
    return outputMappings;
  }

  protected ImmutableMap<Symbol, Integer> makeLayoutFromOutputSymbols(List<Symbol> outputSymbols) {
    if (outputSymbols == null) {
      return ImmutableMap.of();
    }
    ImmutableMap.Builder<Symbol, Integer> outputMappings = ImmutableMap.builder();
    int channel = 0;
    for (Symbol symbol : outputSymbols) {
      outputMappings.put(symbol, channel);
      channel++;
    }
    return outputMappings.buildOrThrow();
  }

  @Override
  public Operator visitFilter(FilterNode node, C context) {
    ITableTypeProvider typeProvider = context.getTableTypeProvider();
    Optional<Expression> predicate = Optional.of(node.getPredicate());
    Operator inputOperator = node.getChild().accept(this, context);
    List<TSDataType> inputDataTypes = getInputColumnTypes(node, typeProvider);
    Map<Symbol, List<InputLocation>> inputLocations = makeLayout(node.getChildren());

    return constructFilterAndProjectOperator(
        predicate,
        inputOperator,
        node.getOutputSymbols().stream().map(Symbol::toSymbolReference).toArray(Expression[]::new),
        inputDataTypes,
        inputLocations,
        node.getPlanNodeId(),
        context);
  }

  protected Operator constructFilterAndProjectOperator(
      Optional<Expression> predicate,
      Operator inputOperator,
      Expression[] projectExpressions,
      List<TSDataType> inputDataTypes,
      Map<Symbol, List<InputLocation>> inputLocations,
      PlanNodeId planNodeId,
      C context) {

    String fragmentInstanceId = getFragmentInstanceId(context);
    String outerGlobalQueryId = getQueryId(context);
    long outerQueryDeadlineMs = getOuterQueryDeadlineMs(context);
    IoTDBLocalFactory ioTDBLocalFactory = getIoTDBLocalFactory(context);

    final List<TSDataType> filterOutputDataTypes = new ArrayList<>(inputDataTypes);

    // records LeafColumnTransformer of filter
    List<LeafColumnTransformer> filterLeafColumnTransformerList = new ArrayList<>();

    // records subexpression -> ColumnTransformer for filter
    Map<Expression, ColumnTransformer> filterExpressionColumnTransformerMap = new HashMap<>();

    ColumnTransformerBuilder visitor = new ColumnTransformerBuilder();

    SessionInfo sessionInfo = getSessionInfo(context);
    ColumnTransformer filterOutputTransformer =
        predicate
            .map(
                p -> {
                  ColumnTransformerBuilder.Context filterColumnTransformerContext =
                      new ColumnTransformerBuilder.Context(
                          sessionInfo,
                          filterLeafColumnTransformerList,
                          inputLocations,
                          filterExpressionColumnTransformerMap,
                          ImmutableMap.of(),
                          ImmutableList.of(),
                          ImmutableList.of(),
                          0,
                          context.getTableTypeProvider(),
                          metadata,
                          context.getMemoryReservationManager(),
                          fragmentInstanceId,
                          outerGlobalQueryId,
                          outerQueryDeadlineMs,
                          ioTDBLocalFactory);

                  return visitor.process(p, filterColumnTransformerContext);
                })
            .orElse(null);

    // records LeafColumnTransformer of project expressions
    List<LeafColumnTransformer> projectLeafColumnTransformerList = new ArrayList<>();

    List<ColumnTransformer> projectOutputTransformerList = new ArrayList<>();

    Map<Expression, ColumnTransformer> projectExpressionColumnTransformerMap = new HashMap<>();

    // records common ColumnTransformer between filter and project expressions
    List<ColumnTransformer> commonTransformerList = new ArrayList<>();

    ColumnTransformerBuilder.Context projectColumnTransformerContext =
        new ColumnTransformerBuilder.Context(
            sessionInfo,
            projectLeafColumnTransformerList,
            inputLocations,
            projectExpressionColumnTransformerMap,
            filterExpressionColumnTransformerMap,
            commonTransformerList,
            filterOutputDataTypes,
            inputLocations.size(),
            context.getTableTypeProvider(),
            metadata,
            context.getMemoryReservationManager(),
            fragmentInstanceId,
            outerGlobalQueryId,
            outerQueryDeadlineMs,
            ioTDBLocalFactory);

    for (Expression expression : projectExpressions) {
      projectOutputTransformerList.add(
          visitor.process(expression, projectColumnTransformerContext));
    }

    final CommonOperatorContext operatorContext =
        addOperatorContext(context, planNodeId, FilterAndProjectOperator.class.getSimpleName());

    // Project expressions don't contain Non-Mappable UDF, TransformOperator is not needed
    return new FilterAndProjectOperator(
        operatorContext,
        inputOperator,
        filterOutputDataTypes,
        filterLeafColumnTransformerList,
        filterOutputTransformer,
        commonTransformerList,
        projectLeafColumnTransformerList,
        projectOutputTransformerList,
        false,
        predicate.isPresent());
  }

  protected String getFragmentInstanceId(C context) {
    return null;
  }

  protected String getQueryId(C context) {
    return null;
  }

  protected long getOuterQueryDeadlineMs(C context) {
    return -1L;
  }

  protected IoTDBLocalFactory getIoTDBLocalFactory(C context) {
    return null;
  }

  @Override
  public Operator visitProject(ProjectNode node, C context) {
    ITableTypeProvider typeProvider = context.getTableTypeProvider();
    Optional<Expression> predicate;
    Operator inputOperator;
    List<TSDataType> inputDataTypes;
    Map<Symbol, List<InputLocation>> inputLocations;
    if (node.getChild() instanceof FilterNode) {
      FilterNode filterNode = (FilterNode) node.getChild();
      predicate = Optional.of(filterNode.getPredicate());
      inputOperator = filterNode.getChild().accept(this, context);
      inputDataTypes = getInputColumnTypes(filterNode, typeProvider);
      inputLocations = makeLayout(filterNode.getChildren());
    } else {
      predicate = Optional.empty();
      inputOperator = node.getChild().accept(this, context);
      inputDataTypes = getInputColumnTypes(node, typeProvider);
      inputLocations = makeLayout(node.getChildren());
    }

    return constructFilterAndProjectOperator(
        predicate,
        inputOperator,
        node.getAssignments().getMap().values().toArray(new Expression[0]),
        inputDataTypes,
        inputLocations,
        node.getPlanNodeId(),
        context);
  }

  protected List<TSDataType> getInputColumnTypes(PlanNode node, ITableTypeProvider typeProvider) {
    // ignore "time" column
    return node.getChildren().stream()
        .map(PlanNode::getOutputSymbols)
        .flatMap(List::stream)
        .map(s -> getOutputDataType(s, typeProvider))
        .collect(Collectors.toList());
  }

  /**
   * The data type of the physical column of {@code symbol}: a variant column symbol keeps VARIANT
   * (row-level types preserved) even though its declared type is the refined superType.
   */
  protected TSDataType getOutputDataType(Symbol symbol, ITableTypeProvider typeProvider) {
    return typeProvider.isVariantColumnSymbol(symbol)
        ? TSDataType.VARIANT
        : getTSDataType(typeProvider.getTableModelType(symbol));
  }

  @Override
  public Operator visitGapFill(GapFillNode node, C context) {
    List<TSDataType> inputDataTypes =
        getOutputColumnTypes(node.getChild(), context.getTableTypeProvider());
    int timeColumnIndex = getColumnIndex(node.getGapFillColumn(), node.getChild());
    Set<Integer> groupingKeysIndexSet = new HashSet<>();
    Comparator<SortKey> groupKeyComparator =
        node.getGapFillGroupingKeys().isEmpty()
            ? null
            : genFillGroupKeyComparator(
                node.getGapFillGroupingKeys(),
                node,
                context.getTableTypeProvider(),
                groupingKeysIndexSet);
    Operator child = node.getChild().accept(this, context);
    if (node.getGapFillGroupingKeys().isEmpty()) { // without group keys
      if (node.getMonthDuration() == 0) { // without month interval
        CommonOperatorContext operatorContext =
            addOperatorContext(
                context, node.getPlanNodeId(), GapFillWoGroupWoMoOperator.class.getSimpleName());
        return new GapFillWoGroupWoMoOperator(
            operatorContext,
            child,
            timeColumnIndex,
            node.getStartTime(),
            node.getEndTime(),
            inputDataTypes,
            node.getNonMonthDuration(),
            node.getTimeZone().orElseGet(context::getZoneId),
            node.getTimeZone().isPresent(),
            node.getOrigin());
      } else { // with month interval
        CommonOperatorContext operatorContext =
            addOperatorContext(
                context, node.getPlanNodeId(), GapFillWoGroupWMoOperator.class.getSimpleName());
        return new GapFillWoGroupWMoOperator(
            operatorContext,
            child,
            timeColumnIndex,
            node.getStartTime(),
            node.getEndTime(),
            inputDataTypes,
            node.getMonthDuration(),
            node.getTimeZone().orElseGet(context::getZoneId),
            node.getTimeZone().isPresent(),
            node.getOrigin());
      }

    } else { // with group keys
      if (node.getMonthDuration() == 0) { // without month interval
        CommonOperatorContext operatorContext =
            addOperatorContext(
                context, node.getPlanNodeId(), GapFillWGroupWoMoOperator.class.getSimpleName());
        return new GapFillWGroupWoMoOperator(
            operatorContext,
            child,
            timeColumnIndex,
            node.getStartTime(),
            node.getEndTime(),
            groupKeyComparator,
            inputDataTypes,
            groupingKeysIndexSet,
            node.getNonMonthDuration(),
            node.getTimeZone().orElseGet(context::getZoneId),
            node.getTimeZone().isPresent(),
            node.getOrigin());
      } else { // with month interval
        CommonOperatorContext operatorContext =
            addOperatorContext(
                context, node.getPlanNodeId(), GapFillWGroupWMoOperator.class.getSimpleName());
        return new GapFillWGroupWMoOperator(
            operatorContext,
            child,
            timeColumnIndex,
            node.getStartTime(),
            node.getEndTime(),
            groupKeyComparator,
            inputDataTypes,
            groupingKeysIndexSet,
            node.getMonthDuration(),
            node.getTimeZone().orElseGet(context::getZoneId),
            node.getTimeZone().isPresent(),
            node.getOrigin());
      }
    }
  }

  @Override
  public Operator visitPreviousFill(PreviousFillNode node, C context) {
    List<TSDataType> inputDataTypes =
        getOutputColumnTypes(node.getChild(), context.getTableTypeProvider());
    int inputColumnCount = inputDataTypes.size();
    int helperColumnIndex = -1;
    if (node.getHelperColumn().isPresent()) {
      helperColumnIndex = getColumnIndex(node.getHelperColumn().get(), node.getChild());
    }
    IFill[] fillArray =
        getPreviousFill(
            inputColumnCount,
            inputDataTypes,
            node.getTimeBound().orElse(null),
            context.getZoneId());
    Comparator<SortKey> groupKeyComparator =
        node.getGroupingKeys()
            .map(
                keys ->
                    genFillGroupKeyComparator(
                        keys, node, context.getTableTypeProvider(), new HashSet<>()))
            .orElse(null);
    Operator child = node.getChild().accept(this, context);

    if (groupKeyComparator != null) {
      CommonOperatorContext operatorContext =
          addOperatorContext(
              context, node.getPlanNodeId(), PreviousFillWithGroupOperator.class.getSimpleName());
      return new PreviousFillWithGroupOperator(
          operatorContext, fillArray, child, helperColumnIndex, groupKeyComparator, inputDataTypes);
    } else {
      CommonOperatorContext operatorContext =
          addOperatorContext(
              context, node.getPlanNodeId(), TableFillOperator.class.getSimpleName());
      return new TableFillOperator(operatorContext, fillArray, child, helperColumnIndex);
    }
  }

  // used by fill and gapfill
  private Comparator<SortKey> genFillGroupKeyComparator(
      List<Symbol> groupingKeys,
      SingleChildProcessNode node,
      ITableTypeProvider typeProvider,
      Set<Integer> groupKeysIndex) {
    int groupKeysCount = groupingKeys.size();
    List<SortOrder> sortOrderList = new ArrayList<>(groupKeysCount);
    List<Integer> groupItemIndexList = new ArrayList<>(groupKeysCount);
    List<TSDataType> groupItemDataTypeList = new ArrayList<>(groupKeysCount);
    Map<Symbol, Integer> columnIndex =
        makeLayoutFromOutputSymbols(node.getChild().getOutputSymbols());
    for (Symbol symbol : groupingKeys) {
      // sort order for fill_group should always be ASC_NULLS_LAST, it should be same as
      // QueryPlanner.fillGroup
      sortOrderList.add(ASC_NULLS_LAST);
      int index = columnIndex.get(symbol);
      // The keys are compared by their declared (refined) type: the physical column may still be a
      // variant column read through the widening getters. The keys are sorted by the inner SortNode
      // below the fill node, so an unresolved VARIANT key cannot be ordered; validated here
      // (before the child is built) so the error names FILL_GROUP instead of that internal ORDER
      // BY.
      Type keyType = typeProvider.getTableModelType(symbol);
      VariantOperatorValidator.validateKey(keyType, "FILL_GROUP");
      groupItemIndexList.add(index);
      groupItemDataTypeList.add(getTSDataType(keyType));
    }
    groupKeysIndex.addAll(groupItemIndexList);
    return getComparatorForTable(sortOrderList, groupItemIndexList, groupItemDataTypeList);
  }

  // index starts from 0
  private int getColumnIndex(Symbol symbol, PlanNode node) {
    String name = symbol.getName();
    int channel = 0;
    for (Symbol columnName : node.getOutputSymbols()) {
      if (columnName.getName().equals(name)) {
        return channel;
      }
      channel++;
    }
    throw new IllegalStateException(
        String.format(
            CalcMessages.EXCEPTION_FOUND_NO_COLUMN_ARG_ARG_8CF632F7,
            symbol,
            node.getOutputSymbols()));
  }

  @Override
  public Operator visitLinearFill(LinearFillNode node, C context) {
    List<TSDataType> inputDataTypes =
        getOutputColumnTypes(node.getChild(), context.getTableTypeProvider());
    int inputColumnCount = inputDataTypes.size();
    int helperColumnIndex = getColumnIndex(node.getHelperColumn(), node.getChild());
    ILinearFill[] fillArray = getLinearFill(inputColumnCount, inputDataTypes);
    Comparator<SortKey> groupKeyComparator =
        node.getGroupingKeys()
            .map(
                keys ->
                    genFillGroupKeyComparator(
                        keys, node, context.getTableTypeProvider(), new HashSet<>()))
            .orElse(null);
    Operator child = node.getChild().accept(this, context);

    if (groupKeyComparator != null) {
      CommonOperatorContext operatorContext =
          addOperatorContext(
              context,
              node.getPlanNodeId(),
              TableLinearFillWithGroupOperator.class.getSimpleName());
      return new TableLinearFillWithGroupOperator(
          operatorContext, fillArray, child, helperColumnIndex, groupKeyComparator, inputDataTypes);
    } else {
      CommonOperatorContext operatorContext =
          addOperatorContext(
              context, node.getPlanNodeId(), TableLinearFillOperator.class.getSimpleName());
      return new TableLinearFillOperator(operatorContext, fillArray, child, helperColumnIndex);
    }
  }

  @Override
  public Operator visitNextFill(NextFillNode node, C context) {
    List<TSDataType> inputDataTypes =
        getOutputColumnTypes(node.getChild(), context.getTableTypeProvider());
    int inputColumnCount = inputDataTypes.size();
    int helperColumnIndex = -1;
    if (node.getHelperColumn().isPresent()) {
      helperColumnIndex = getColumnIndex(node.getHelperColumn().get(), node.getChild());
    }
    ILinearFill[] fillArray =
        getNextFill(
            inputColumnCount,
            inputDataTypes,
            node.getTimeBound().orElse(null),
            context.getZoneId());
    Comparator<SortKey> groupKeyComparator =
        node.getGroupingKeys()
            .map(
                keys ->
                    genFillGroupKeyComparator(
                        keys, node, context.getTableTypeProvider(), new HashSet<>()))
            .orElse(null);
    Operator child = node.getChild().accept(this, context);

    if (groupKeyComparator != null) {
      CommonOperatorContext operatorContext =
          addOperatorContext(
              context, node.getPlanNodeId(), TableNextFillWithGroupOperator.class.getSimpleName());
      return new TableNextFillWithGroupOperator(
          operatorContext,
          fillArray,
          child,
          helperColumnIndex,
          node.getTimeBound().isPresent(),
          groupKeyComparator,
          inputDataTypes);
    } else {
      CommonOperatorContext operatorContext =
          addOperatorContext(
              context, node.getPlanNodeId(), TableNextFillOperator.class.getSimpleName());
      return new TableNextFillOperator(
          operatorContext, fillArray, child, helperColumnIndex, node.getTimeBound().isPresent());
    }
  }

  @Override
  public Operator visitValueFill(ValueFillNode node, C context) {
    Operator child = node.getChild().accept(this, context);
    CommonOperatorContext operatorContext =
        addOperatorContext(context, node.getPlanNodeId(), TableFillOperator.class.getSimpleName());
    List<TSDataType> inputDataTypes =
        getOutputColumnTypes(node.getChild(), context.getTableTypeProvider());
    int inputColumnCount = inputDataTypes.size();
    Literal filledValue = node.getFilledValue();
    return new TableFillOperator(
        operatorContext,
        getValueFill(inputColumnCount, inputDataTypes, filledValue, context),
        child,
        -1);
  }

  private IFill[] getValueFill(
      int inputColumnCount, List<TSDataType> inputDataTypes, Literal filledValue, C context) {
    IFill[] constantFill = new IFill[inputColumnCount];
    for (int i = 0; i < inputColumnCount; i++) {
      constantFill[i] =
          new VariantAwareFill(
              TypeServices.VALUE_FILL_SERVICE
                  .call(Type.fromTsDataType(inputDataTypes.get(i)))
                  .create(filledValue, context.getZoneId()),
              TypeServices.VALUE_FILL_SERVICE
                  .call(VARIANT)
                  .create(filledValue, context.getZoneId()));
    }
    return constantFill;
  }

  @Override
  public Operator visitLimit(LimitNode node, C context) {
    Operator child = node.getChild().accept(this, context);
    CommonOperatorContext operatorContext =
        addOperatorContext(context, node.getPlanNodeId(), LimitOperator.class.getSimpleName());

    return new LimitOperator(operatorContext, node.getCount(), child);
  }

  @Override
  public Operator visitUnpivot(UnpivotNode node, C context) {
    Operator child = node.getChild().accept(this, context);
    CommonOperatorContext operatorContext =
        addOperatorContext(context, node.getPlanNodeId(), UnpivotOperator.class.getSimpleName());
    List<Symbol> input = node.getChild().getOutputSymbols();
    int[] retained = node.getRetained().stream().mapToInt(input::indexOf).toArray();
    int[][] sources =
        node.getSources().stream()
            .map(group -> group.stream().mapToInt(input::indexOf).toArray())
            .toArray(int[][]::new);
    return new UnpivotOperator(
        operatorContext,
        child,
        retained,
        sources,
        node.getNames(),
        node.isIncludeNulls(),
        getOutputColumnTypes(node, context.getTableTypeProvider()));
  }

  @Override
  public Operator visitOffset(OffsetNode node, C context) {
    Operator child = node.getChild().accept(this, context);
    CommonOperatorContext operatorContext =
        addOperatorContext(context, node.getPlanNodeId(), OffsetOperator.class.getSimpleName());

    return new OffsetOperator(operatorContext, node.getCount(), child);
  }

  @Override
  public Operator visitOutput(OutputNode node, C context) {
    return node.getChild().accept(this, context);
  }

  @Override
  public Operator visitCollect(CollectNode node, C context) {
    CommonOperatorContext operatorContext =
        addOperatorContext(context, node.getPlanNodeId(), CollectOperator.class.getSimpleName());
    List<Operator> children = new ArrayList<>(node.getChildren().size());
    for (PlanNode child : node.getChildren()) {
      children.add(this.process(child, context));
    }
    return new CollectOperator(operatorContext, children);
  }

  @Override
  public Operator visitMergeSort(MergeSortNode node, C context) {
    CommonOperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), TableMergeSortOperator.class.getSimpleName());
    List<Operator> children = new ArrayList<>(node.getChildren().size());
    for (PlanNode child : node.getChildren()) {
      children.add(this.process(child, context));
    }
    List<TSDataType> dataTypes = getOutputColumnTypes(node, context.getTableTypeProvider());
    int sortItemsCount = node.getOrderingScheme().getOrderBy().size();

    List<Integer> sortItemIndexList = new ArrayList<>(sortItemsCount);
    List<TSDataType> sortItemDataTypeList = new ArrayList<>(sortItemsCount);
    genSortInformation(
        node.getOutputSymbols(),
        node.getOrderingScheme(),
        sortItemIndexList,
        sortItemDataTypeList,
        context.getTableTypeProvider());

    return new TableMergeSortOperator(
        operatorContext,
        children,
        dataTypes,
        getComparatorForTable(
            node.getOrderingScheme().getOrderingList(), sortItemIndexList, sortItemDataTypeList));
  }

  @Override
  public Operator visitSort(SortNode node, C context) {
    CommonOperatorContext operatorContext =
        addOperatorContext(context, node.getPlanNodeId(), TableSortOperator.class.getSimpleName());
    List<TSDataType> dataTypes = getOutputColumnTypes(node, context.getTableTypeProvider());
    int sortItemsCount = node.getOrderingScheme().getOrderBy().size();

    List<Integer> sortItemIndexList = new ArrayList<>(sortItemsCount);
    List<TSDataType> sortItemDataTypeList = new ArrayList<>(sortItemsCount);
    genSortInformation(
        node.getOutputSymbols(),
        node.getOrderingScheme(),
        sortItemIndexList,
        sortItemDataTypeList,
        context.getTableTypeProvider());

    Operator child = node.getChild().accept(this, context);

    return new TableSortOperator(
        operatorContext,
        child,
        dataTypes,
        getSortTmpDir(operatorContext),
        getComparatorForTable(
            node.getOrderingScheme().getOrderingList(), sortItemIndexList, sortItemDataTypeList));
  }

  protected abstract String getSortTmpDir(CommonOperatorContext operatorContext);

  protected abstract CommonOperatorContext addOperatorContext(
      C context, PlanNodeId planNodeId, String operatorType);

  @Override
  public Operator visitTopK(TopKNode node, C context) {
    CommonOperatorContext operatorContext =
        addOperatorContext(context, node.getPlanNodeId(), TableTopKOperator.class.getSimpleName());
    TopKRuntimeFilter topKRuntimeFilter = registerRuntimeFilter(context, node);
    List<Operator> children = new ArrayList<>(node.getChildren().size());
    for (PlanNode child : node.getChildren()) {
      children.add(this.process(child, context));
    }
    List<TSDataType> dataTypes = getOutputColumnTypes(node, context.getTableTypeProvider());
    int sortItemsCount = node.getOrderingScheme().getOrderBy().size();

    List<Integer> sortItemIndexList = new ArrayList<>(sortItemsCount);
    List<TSDataType> sortItemDataTypeList = new ArrayList<>(sortItemsCount);
    genSortInformation(
        node.getOutputSymbols(),
        node.getOrderingScheme(),
        sortItemIndexList,
        sortItemDataTypeList,
        context.getTableTypeProvider());
    if (topKRuntimeFilter != null) {
      checkArgument(
          sortItemsCount == 1,
          CalcMessages.EXCEPTION_TOPK_RUNTIME_FILTER_REQUIRES_SINGLE_TIME_ORDER_BY_7EED6208);
      TSDataType sortType = sortItemDataTypeList.get(0);
      checkArgument(
          sortType == TSDataType.INT64 || sortType == TSDataType.TIMESTAMP,
          CalcMessages.EXCEPTION_TOPK_RUNTIME_FILTER_REQUIRES_SINGLE_TIME_ORDER_BY_7EED6208);
      return new TableTopKOperator(
          operatorContext,
          children,
          dataTypes,
          getComparatorForTable(
              node.getOrderingScheme().getOrderingList(), sortItemIndexList, sortItemDataTypeList),
          (int) node.getCount(),
          node.isChildrenDataInOrder(),
          topKRuntimeFilter,
          sortItemIndexList.get(0));
    }
    return new TableTopKOperator(
        operatorContext,
        children,
        dataTypes,
        getComparatorForTable(
            node.getOrderingScheme().getOrderingList(), sortItemIndexList, sortItemDataTypeList),
        (int) node.getCount(),
        node.isChildrenDataInOrder());
  }

  protected TopKRuntimeFilter registerRuntimeFilter(C context, TopKNode node) {
    return null;
  }

  protected List<TSDataType> getOutputColumnTypes(PlanNode node, ITableTypeProvider typeProvider) {
    return node.getOutputSymbols().stream()
        .map(s -> getOutputDataType(s, typeProvider))
        .collect(Collectors.toList());
  }

  protected void genSortInformation(
      List<Symbol> outputSymbols,
      OrderingScheme orderingScheme,
      List<Integer> sortItemIndexList,
      List<TSDataType> sortItemDataTypeList,
      ITableTypeProvider typeProvider) {
    Map<Symbol, Integer> columnIndex = new HashMap<>();
    int index = 0;
    for (Symbol symbol : outputSymbols) {
      columnIndex.put(symbol, index++);
    }
    orderingScheme
        .getOrderBy()
        .forEach(
            sortItem -> {
              Integer i = columnIndex.get(sortItem);
              if (i == null) {
                throw new IllegalStateException(
                    String.format(
                        CalcMessages
                            .EXCEPTION_SORT_ITEM_ARG_NOT_INCLUDED_CHILDREN_S_OUTPUT_COLUMNS_CC911999,
                        sortItem));
              }
              sortItemIndexList.add(i);
              Type sortItemType = typeProvider.getTableModelType(sortItem);
              VariantOperatorValidator.validateKey(sortItemType, "ORDER BY");
              sortItemDataTypeList.add(getTSDataType(sortItemType));
            });
  }

  @Override
  public Operator visitStreamSort(StreamSortNode node, C context) {
    CommonOperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), TableStreamSortOperator.class.getSimpleName());
    List<TSDataType> dataTypes = getOutputColumnTypes(node, context.getTableTypeProvider());
    int sortItemsCount = node.getOrderingScheme().getOrderBy().size();

    List<Integer> sortItemIndexList = new ArrayList<>(sortItemsCount);
    List<TSDataType> sortItemDataTypeList = new ArrayList<>(sortItemsCount);
    genSortInformation(
        node.getOutputSymbols(),
        node.getOrderingScheme(),
        sortItemIndexList,
        sortItemDataTypeList,
        context.getTableTypeProvider());

    Operator child = node.getChild().accept(this, context);

    return new TableStreamSortOperator(
        operatorContext,
        child,
        dataTypes,
        getSortTmpDir(operatorContext),
        getComparatorForTable(
            node.getOrderingScheme().getOrderingList(), sortItemIndexList, sortItemDataTypeList),
        getComparatorForTable(
            node.getOrderingScheme()
                .getOrderingList()
                .subList(0, node.getStreamCompareKeyEndIndex() + 1),
            sortItemIndexList.subList(0, node.getStreamCompareKeyEndIndex() + 1),
            sortItemDataTypeList.subList(0, node.getStreamCompareKeyEndIndex() + 1)),
        TSFileDescriptor.getInstance().getConfig().getMaxTsBlockLineNumber());
  }

  @Override
  public Operator visitGroup(GroupNode node, C context) {
    if (node.getPartitionKeyCount() == 0) {
      SortNode sortNode =
          new SortNode(
              node.getPlanNodeId(), node.getChild(), node.getOrderingScheme(), false, false);
      return visitSort(sortNode, context);
    } else {
      StreamSortNode streamSortNode =
          new StreamSortNode(
              node.getPlanNodeId(),
              node.getChild(),
              node.getOrderingScheme(),
              false,
              false,
              node.getPartitionKeyCount() - 1);
      return visitStreamSort(streamSortNode, context);
    }
  }

  @Override
  public Operator visitJoin(JoinNode node, C context) {
    List<TSDataType> dataTypes = getOutputColumnTypes(node, context.getTableTypeProvider());

    Operator leftChild = node.getLeftChild().accept(this, context);
    Operator rightChild = node.getRightChild().accept(this, context);

    ImmutableMap<Symbol, Integer> leftColumnNamesMap =
        makeLayoutFromOutputSymbols(node.getLeftChild().getOutputSymbols());
    int[] leftOutputSymbolIdx = new int[node.getLeftOutputSymbols().size()];
    for (int i = 0; i < leftOutputSymbolIdx.length; i++) {
      Integer index = leftColumnNamesMap.get(node.getLeftOutputSymbols().get(i));
      if (index == null) {
        throw new IllegalStateException(
            CalcMessages.EXCEPTION_LEFT_CHILD_JOINNODE_DOESN_T_CONTAIN_LEFTOUTPUTSYMBOL_0C8AA216
                + node.getLeftOutputSymbols().get(i));
      }
      leftOutputSymbolIdx[i] = index;
    }

    ImmutableMap<Symbol, Integer> rightColumnNamesMap =
        makeLayoutFromOutputSymbols(node.getRightChild().getOutputSymbols());
    int[] rightOutputSymbolIdx = new int[node.getRightOutputSymbols().size()];
    for (int i = 0; i < rightOutputSymbolIdx.length; i++) {
      Integer index = rightColumnNamesMap.get(node.getRightOutputSymbols().get(i));
      if (index == null) {
        throw new IllegalStateException(
            CalcMessages.EXCEPTION_RIGHT_CHILD_JOINNODE_DOESN_T_CONTAIN_RIGHTOUTPUTSYMBOL_10A86F63
                + node.getLeftOutputSymbols().get(i));
      }
      rightOutputSymbolIdx[i] = index;
    }

    // cross join does not need time column
    if (node.isCrossJoin()) {
      CommonOperatorContext operatorContext =
          addOperatorContext(
              context,
              node.getPlanNodeId(),
              SimpleNestedLoopCrossJoinOperator.class.getSimpleName());
      return new SimpleNestedLoopCrossJoinOperator(
          operatorContext,
          leftChild,
          rightChild,
          leftOutputSymbolIdx,
          rightOutputSymbolIdx,
          dataTypes);
    }

    semanticCheckForJoin(node);

    JoinNode.AsofJoinClause asofJoinClause = node.getAsofCriteria().orElse(null);
    int equiSize = node.getCriteria().size();
    int size = equiSize + (asofJoinClause == null ? 0 : 1);
    int[] leftJoinKeyPositions = new int[size];
    for (int i = 0; i < equiSize; i++) {
      Integer leftJoinKeyPosition = leftColumnNamesMap.get(node.getCriteria().get(i).getLeft());
      if (leftJoinKeyPosition == null) {
        throw new IllegalStateException(
            CalcMessages.LEFT_CHILD_OF_JOIN_NODE_DOESNT_CONTAIN_LEFT_JOIN_KEY);
      }
      leftJoinKeyPositions[i] = leftJoinKeyPosition;
    }

    List<Type> joinKeyTypes = new ArrayList<>(size);
    int[] rightJoinKeyPositions = new int[size];
    for (int i = 0; i < equiSize; i++) {
      Integer rightJoinKeyPosition = rightColumnNamesMap.get(node.getCriteria().get(i).getRight());
      if (rightJoinKeyPosition == null) {
        throw new IllegalStateException(
            CalcMessages.RIGHT_CHILD_OF_JOIN_NODE_DOESNT_CONTAIN_RIGHT_JOIN_KEY);
      }
      rightJoinKeyPositions[i] = rightJoinKeyPosition;

      Type leftJoinKeyType =
          context.getTableTypeProvider().getTableModelType(node.getCriteria().get(i).getLeft());
      Type rightJoinKeyType =
          context.getTableTypeProvider().getTableModelType(node.getCriteria().get(i).getRight());
      VariantOperatorValidator.validateKey(leftJoinKeyType, "JOIN");
      VariantOperatorValidator.validateKey(rightJoinKeyType, "JOIN");
      checkIfJoinKeyTypeMatches(leftJoinKeyType, rightJoinKeyType);
      joinKeyTypes.add(leftJoinKeyType);
    }

    if (asofJoinClause != null) {
      Integer leftAsofJoinKeyPosition = leftColumnNamesMap.get(asofJoinClause.getLeft());
      if (leftAsofJoinKeyPosition == null) {
        throw new IllegalStateException(
            CalcMessages
                .EXCEPTION_LEFT_CHILD_JOINNODE_DOESN_T_CONTAIN_LEFT_ASOF_MAIN_JOIN_2850234A);
      }
      leftJoinKeyPositions[equiSize] = leftAsofJoinKeyPosition;
      Integer rightAsofJoinKeyPosition = rightColumnNamesMap.get(asofJoinClause.getRight());
      if (rightAsofJoinKeyPosition == null) {
        throw new IllegalStateException(
            CalcMessages
                .EXCEPTION_RIGHT_CHILD_JOINNODE_DOESN_T_CONTAIN_RIGHT_ASOF_MAIN_JOIN_1A9631C9);
      }
      rightJoinKeyPositions[equiSize] = rightAsofJoinKeyPosition;

      if (context.getTableTypeProvider().getTableModelType(asofJoinClause.getLeft()) != TIMESTAMP) {
        throw new IllegalStateException(CalcMessages.TYPE_OF_LEFT_ASOF_JOIN_KEY_IS_NOT_TIMESTAMP);
      }
      if (context.getTableTypeProvider().getTableModelType(asofJoinClause.getRight())
          != TIMESTAMP) {
        throw new IllegalStateException(CalcMessages.TYPE_OF_RIGHT_ASOF_JOIN_KEY_IS_NOT_TIMESTAMP);
      }

      ComparisonExpression.Operator asofOperator = asofJoinClause.getOperator();

      if (requireNonNull(node.getJoinType()) == JoinNode.JoinType.INNER) {
        CommonOperatorContext operatorContext =
            addOperatorContext(
                context,
                node.getPlanNodeId(),
                AsofMergeSortInnerJoinOperator.class.getSimpleName());
        return new AsofMergeSortInnerJoinOperator(
            operatorContext,
            leftChild,
            leftJoinKeyPositions,
            leftOutputSymbolIdx,
            rightChild,
            rightJoinKeyPositions,
            rightOutputSymbolIdx,
            JoinKeyComparatorFactory.getAsofComparators(
                joinKeyTypes,
                asofOperator == ComparisonExpression.Operator.LESS_THAN_OR_EQUAL
                    || asofOperator == ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL,
                !asofJoinClause.isOperatorContainsGreater()),
            dataTypes);
      } else if (requireNonNull(node.getJoinType()) == JoinNode.JoinType.LEFT) {
        CommonOperatorContext operatorContext =
            addOperatorContext(
                context, node.getPlanNodeId(), AsofMergeSortLeftJoinOperator.class.getSimpleName());
        return new AsofMergeSortLeftJoinOperator(
            operatorContext,
            leftChild,
            leftJoinKeyPositions,
            leftOutputSymbolIdx,
            rightChild,
            rightJoinKeyPositions,
            rightOutputSymbolIdx,
            JoinKeyComparatorFactory.getAsofComparators(
                joinKeyTypes,
                asofOperator == ComparisonExpression.Operator.LESS_THAN_OR_EQUAL
                    || asofOperator == ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL,
                !asofJoinClause.isOperatorContainsGreater()),
            dataTypes);
      } else {
        throw new IllegalStateException(
            CalcMessages.UNSUPPORTED_ASOF_JOIN_TYPE + node.getJoinType());
      }
    }

    if (requireNonNull(node.getJoinType()) == JoinNode.JoinType.INNER) {
      CommonOperatorContext operatorContext =
          addOperatorContext(
              context, node.getPlanNodeId(), MergeSortInnerJoinOperator.class.getSimpleName());
      return new MergeSortInnerJoinOperator(
          operatorContext,
          leftChild,
          leftJoinKeyPositions,
          leftOutputSymbolIdx,
          rightChild,
          rightJoinKeyPositions,
          rightOutputSymbolIdx,
          JoinKeyComparatorFactory.getComparators(joinKeyTypes, true),
          dataTypes);
    } else if (requireNonNull(node.getJoinType()) == JoinNode.JoinType.FULL) {
      CommonOperatorContext operatorContext =
          addOperatorContext(
              context, node.getPlanNodeId(), MergeSortFullOuterJoinOperator.class.getSimpleName());
      return new MergeSortFullOuterJoinOperator(
          operatorContext,
          leftChild,
          leftJoinKeyPositions,
          leftOutputSymbolIdx,
          rightChild,
          rightJoinKeyPositions,
          rightOutputSymbolIdx,
          JoinKeyComparatorFactory.getComparators(joinKeyTypes, true),
          dataTypes,
          joinKeyTypes.stream()
              .map(TypeServices.UPDATE_LAST_ROW_SERVICE::call)
              .collect(Collectors.toList()));
    } else if (requireNonNull(node.getJoinType()) == JoinNode.JoinType.LEFT) {
      CommonOperatorContext operatorContext =
          addOperatorContext(
              context, node.getPlanNodeId(), MergeSortLeftJoinOperator.class.getSimpleName());
      return new MergeSortLeftJoinOperator(
          operatorContext,
          leftChild,
          leftJoinKeyPositions,
          leftOutputSymbolIdx,
          rightChild,
          rightJoinKeyPositions,
          rightOutputSymbolIdx,
          JoinKeyComparatorFactory.getComparators(joinKeyTypes, true),
          dataTypes);
    }

    throw new IllegalStateException(CalcMessages.UNSUPPORTED_JOIN_TYPE + node.getJoinType());
  }

  protected void semanticCheckForJoin(JoinNode node) {
    try {
      checkArgument(
          !node.getFilter().isPresent() || node.getFilter().get().equals(TRUE_LITERAL),
          String.format(
              CalcMessages.EXCEPTION_FILTER_IS_NOT_SUPPORTED_IN_ARG_DOT_FILTER_IS_ARG_DOT_417C4F3C,
              node.getJoinType(),
              node.getFilter()
                  .map(Expression::toString)
                  .orElse(CalcMessages.EXCEPTION_NULL_9B41EF67)));
      checkArgument(
          !node.getCriteria().isEmpty() || node.getAsofCriteria().isPresent(),
          String.format(
              CalcMessages.EXCEPTION_ARG_MUST_HAVE_JOIN_KEYS_DOT_C24DAB2D, node.getJoinType()));
    } catch (IllegalArgumentException e) {
      throw new SemanticException(e.getMessage());
    }
  }

  @Override
  public Operator visitSemiJoin(SemiJoinNode node, C context) {
    List<TSDataType> dataTypes = getOutputColumnTypes(node, context.getTableTypeProvider());

    Operator leftChild = node.getLeftChild().accept(this, context);
    Operator rightChild = node.getRightChild().accept(this, context);

    ImmutableMap<Symbol, Integer> sourceColumnNamesMap =
        makeLayoutFromOutputSymbols(node.getSource().getOutputSymbols());
    List<Symbol> sourceOutputSymbols = node.getSource().getOutputSymbols();
    int[] sourceOutputSymbolIdx = new int[node.getSource().getOutputSymbols().size()];
    for (int i = 0; i < sourceOutputSymbolIdx.length; i++) {
      Integer index = sourceColumnNamesMap.get(sourceOutputSymbols.get(i));
      checkNotNull(
          index,
          CalcMessages
              .EXCEPTION_SOURCE_OF_SEMIJOINNODE_DOESN_QUOTE_T_CONTAIN_SOURCEOUTPUTSYMBOL_DOT_527996EC);
      sourceOutputSymbolIdx[i] = index;
    }

    ImmutableMap<Symbol, Integer> filteringSourceColumnNamesMap =
        makeLayoutFromOutputSymbols(node.getRightChild().getOutputSymbols());

    Integer sourceJoinKeyPosition = sourceColumnNamesMap.get(node.getSourceJoinSymbol());
    checkNotNull(
        sourceJoinKeyPosition,
        CalcMessages
            .EXCEPTION_SOURCE_OF_SEMIJOINNODE_DOESN_QUOTE_T_CONTAIN_SOURCEJOINSYMBOL_DOT_32209273);

    Integer filteringSourceJoinKeyPosition =
        filteringSourceColumnNamesMap.get(node.getFilteringSourceJoinSymbol());
    checkNotNull(
        filteringSourceJoinKeyPosition,
        CalcMessages
            .EXCEPTION_FILTERINGSOURCE_OF_SEMIJOINNODE_DOESN_QUOTE_T_CONTAIN_FILTERINGSOURCEJOINSYMBOL__1B75DDE2);

    Type sourceJoinKeyType =
        context.getTableTypeProvider().getTableModelType(node.getSourceJoinSymbol());
    Type filteringSourceJoinKeyType =
        context.getTableTypeProvider().getTableModelType(node.getFilteringSourceJoinSymbol());
    VariantOperatorValidator.validateKey(sourceJoinKeyType, "JOIN");
    VariantOperatorValidator.validateKey(filteringSourceJoinKeyType, "JOIN");
    checkIfJoinKeyTypeMatches(sourceJoinKeyType, filteringSourceJoinKeyType);

    CommonOperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), MergeSortSemiJoinOperator.class.getSimpleName());
    return new MergeSortSemiJoinOperator(
        operatorContext,
        leftChild,
        sourceJoinKeyPosition,
        sourceOutputSymbolIdx,
        rightChild,
        filteringSourceJoinKeyPosition,
        JoinKeyComparatorFactory.getComparator(sourceJoinKeyType, true),
        dataTypes);
  }

  protected void checkIfJoinKeyTypeMatches(Type leftJoinKeyType, Type rightJoinKeyType) {
    if (leftJoinKeyType != rightJoinKeyType) {
      throw new SemanticException(
          CalcMessages.EXCEPTION_JOIN_KEY_TYPE_MISMATCH_LEFT_JOIN_KEY_TYPE_072E692E
              + leftJoinKeyType
              + CalcMessages.EXCEPTION_RIGHT_JOIN_KEY_TYPE_56895767
              + rightJoinKeyType);
    }
  }

  @Override
  public Operator visitEnforceSingleRow(EnforceSingleRowNode node, C context) {
    Operator child = node.getChild().accept(this, context);
    CommonOperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), EnforceSingleRowOperator.class.getSimpleName());

    return new EnforceSingleRowOperator(operatorContext, child);
  }

  @Override
  public Operator visitAssignUniqueId(AssignUniqueId node, C context) {
    Operator child = node.getChild().accept(this, context);
    CommonOperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), EnforceSingleRowOperator.class.getSimpleName());

    return new AssignUniqueIdOperator(operatorContext, child);
  }

  @Override
  public Operator visitAggregation(AggregationNode node, C context) {

    Operator child = node.getChild().accept(this, context);
    validateVariantAggregation(node, context.getTableTypeProvider());

    if (node.getGroupingKeys().isEmpty()) {
      return planGlobalAggregation(node, child, context.getTableTypeProvider(), context);
    }

    return planGroupByAggregation(node, child, context.getTableTypeProvider(), context);
  }

  private void validateVariantAggregation(AggregationNode node, ITableTypeProvider typeProvider) {
    for (AggregationNode.Aggregation aggregation : node.getAggregations().values()) {
      List<Type> argumentTypes =
          resolveArgumentSymbolTypes(aggregation.getArguments(), typeProvider);
      String functionName = aggregation.getResolvedFunction().getSignature().getName();
      VariantOperatorValidator.validateAggregate(functionName, argumentTypes);
      // DISTINCT aggregation keys and approx_count_distinct values are hashed by type, like GROUP
      // BY keys.
      if (aggregation.isDistinct() || "approx_count_distinct".equalsIgnoreCase(functionName)) {
        List<Type> hashKeyTypes =
            aggregation.isDistinct() ? argumentTypes : argumentTypes.subList(0, 1);
        for (Type keyType : hashKeyTypes) {
          VariantOperatorValidator.validateKey(keyType, "DISTINCT");
        }
      }
    }
    for (Symbol groupingKey : node.getGroupingKeys()) {
      VariantOperatorValidator.validateKey(typeProvider.getTableModelType(groupingKey), "GROUP BY");
    }
  }

  /** Resolves the declared (refined) symbol type of each aggregate argument, null if absent. */
  private static List<Type> resolveArgumentSymbolTypes(
      List<Expression> arguments, ITableTypeProvider typeProvider) {
    List<Type> argumentTypes = new ArrayList<>(arguments.size());
    for (Expression argument : arguments) {
      Symbol argumentSymbol = Symbol.from(argument);
      argumentTypes.add(
          typeProvider.isSymbolExist(argumentSymbol)
              ? typeProvider.getTableModelType(argumentSymbol)
              : null);
    }
    return argumentTypes;
  }

  /**
   * The aggregation signature carries the analyze-time VARIANT placeholder for VARIANT arguments;
   * the FE VariantTypeRefiner replaced the refined symbol type with the column superType, so the
   * accumulator must be built with the superType (e.g. MIN/MAX of a numeric VARIANT column read
   * through the INT64 getters). first/last/mode keep the raw VARIANT value; max_by/min_by keep the
   * returned value (argument 0) raw but compare the key (argument 1) through the superType.
   */
  static List<TSDataType> resolveAggregationArgumentTypes(
      AggregationNode.Aggregation aggregation, ITableTypeProvider typeProvider) {
    return resolveAggregationArgumentTypes(
        aggregation.getResolvedFunction(),
        aggregation.getArguments(),
        aggregation.isDistinct(),
        typeProvider);
  }

  /**
   * Window aggregates share the aggregate argument refinement: the window function carries no
   * DISTINCT and its accumulator is built from the same refined argument types.
   */
  static List<TSDataType> resolveAggregationArgumentTypes(
      ResolvedFunction resolvedFunction,
      List<Expression> arguments,
      boolean distinct,
      ITableTypeProvider typeProvider) {
    String functionName = resolvedFunction.getSignature().getName();
    List<Type> signatureTypes = resolvedFunction.getSignature().getArgumentTypes();
    List<TSDataType> argumentTypes = new ArrayList<>(signatureTypes.size());
    for (int i = 0; i < signatureTypes.size(); i++) {
      TSDataType signatureType = InternalTypeManager.getTSDataType(signatureTypes.get(i));
      if (isRefinableVariantArgument(functionName, distinct, i)
          && signatureType == TSDataType.VARIANT
          && i < arguments.size()
          && arguments.get(i) instanceof SymbolReference) {
        Symbol argumentSymbol = Symbol.from(arguments.get(i));
        if (typeProvider.isSymbolExist(argumentSymbol)) {
          Type refinedType = typeProvider.getTableModelType(argumentSymbol);
          if (refinedType != null && !CommonMetadataUtils.isVariantType(refinedType)) {
            argumentTypes.add(InternalTypeManager.getTSDataType(refinedType));
            continue;
          }
        }
      }
      argumentTypes.add(signatureType);
    }
    return argumentTypes;
  }

  /**
   * Whether a VARIANT argument of the aggregate is built with the refined superType. The value an
   * aggregate returns (first/last/mode/*_by argument 0) is carried raw; the comparison key of
   * max_by/min_by (argument 1) is compared like min/max, so it keeps the refined superType;
   * count/count_if never read the argument type unless DISTINCT hashes it.
   */
  static boolean isRefinableVariantArgument(String functionName, boolean distinct, int position) {
    if (distinct) {
      // DISTINCT hashes the argument by its type, like GROUP BY keys
      return true;
    }
    String name = functionName.toLowerCase(Locale.ENGLISH);
    if (VARIANT_RAW_VALUE_KEY_AGGREGATES.contains(name)) {
      return position == 1;
    }
    return !VARIANT_UNREFINED_AGGREGATES.contains(name);
  }

  protected AggregationOperator planGlobalAggregation(
      AggregationNode node, Operator child, ITableTypeProvider typeProvider, C context) {
    CommonOperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), AggregationOperator.class.getSimpleName());
    Map<Symbol, AggregationNode.Aggregation> aggregationMap = node.getAggregations();
    ImmutableList.Builder<TableAggregator> aggregatorBuilder = new ImmutableList.Builder<>();
    Map<Symbol, Integer> childLayout =
        makeLayoutFromOutputSymbols(node.getChild().getOutputSymbols());

    node.getOutputSymbols()
        .forEach(
            symbol ->
                aggregatorBuilder.add(
                    buildAggregator(
                        childLayout,
                        symbol,
                        aggregationMap.get(symbol),
                        node.getStep(),
                        typeProvider,
                        true,
                        false,
                        null,
                        Collections.emptySet(),
                        operatorContext.getMemoryReservationContext(),
                        context)));
    return createAggregationOperator(operatorContext, child, aggregatorBuilder.build());
  }

  // timeColumnName and measurementColumnNames will only be set for AggTableScan.
  protected TableAggregator buildAggregator(
      Map<Symbol, Integer> childLayout,
      Symbol symbol,
      AggregationNode.Aggregation aggregation,
      AggregationNode.Step step,
      ITableTypeProvider typeProvider,
      boolean scanAscending,
      boolean isAggTableScan,
      String timeColumnName,
      Set<String> measurementColumnNames,
      MemoryReservationManager memoryReservationManager,
      C context) {
    List<Integer> argumentChannels = new ArrayList<>();
    for (Expression argument : aggregation.getArguments()) {
      Symbol argumentSymbol = Symbol.from(argument);
      argumentChannels.add(childLayout.get(argumentSymbol));
    }

    String functionName = aggregation.getResolvedFunction().getSignature().getName();
    List<TSDataType> originalArgumentTypes =
        resolveAggregationArgumentTypes(aggregation, typeProvider);
    IoTDBLocal ioTDBLocal =
        getAggregationTypeByFuncName(functionName) == TAggregationType.UDAF
            ? createIoTDBLocal(context)
            : null;
    TableAccumulator accumulator =
        createAccumulator(
            functionName,
            getAggregationTypeByFuncName(functionName),
            originalArgumentTypes,
            aggregation.getArguments(),
            Collections.emptyMap(),
            scanAscending,
            isAggTableScan,
            timeColumnName,
            measurementColumnNames,
            aggregation.isDistinct(),
            step,
            aggregation.isInputOrderedByTimeAscending(),
            memoryReservationManager,
            ioTDBLocal);

    OptionalInt maskChannel = OptionalInt.empty();
    if (aggregation.hasMask()) {
      maskChannel = OptionalInt.of(childLayout.get(aggregation.getMask().get()));
    }

    return new TableAggregator(
        accumulator,
        step,
        getTSDataType(typeProvider.getTableModelType(symbol)),
        argumentChannels,
        maskChannel);
  }

  protected Operator planGroupByAggregation(
      AggregationNode node, Operator child, ITableTypeProvider typeProvider, C context) {
    Map<Symbol, Integer> childLayout =
        makeLayoutFromOutputSymbols(node.getChild().getOutputSymbols());

    List<Integer> groupByChannels = getChannelsForSymbols(node.getGroupingKeys(), childLayout);
    List<Type> groupByTypes =
        node.getGroupingKeys().stream()
            .map(typeProvider::getTableModelType)
            .collect(toImmutableList());

    if (node.isStreamable()) {
      if (groupByTypes.size() == node.getPreGroupedSymbols().size()) {
        ImmutableList.Builder<TableAggregator> aggregatorBuilder = new ImmutableList.Builder<>();
        node.getAggregations()
            .forEach(
                (k, v) ->
                    aggregatorBuilder.add(
                        buildAggregator(
                            childLayout,
                            k,
                            v,
                            node.getStep(),
                            typeProvider,
                            true,
                            false,
                            null,
                            Collections.emptySet(),
                            context.getMemoryReservationManager(),
                            context)));

        CommonOperatorContext operatorContext =
            addOperatorContext(
                context, node.getPlanNodeId(), StreamingAggregationOperator.class.getSimpleName());
        return createStreamingAggregationOperator(
            operatorContext,
            child,
            groupByTypes,
            groupByChannels,
            genGroupKeyComparator(groupByTypes, groupByChannels),
            aggregatorBuilder.build(),
            Long.MAX_VALUE,
            false,
            Long.MAX_VALUE);
      }

      ImmutableList.Builder<GroupedAggregator> aggregatorBuilder = new ImmutableList.Builder<>();
      node.getAggregations()
          .forEach(
              (k, v) ->
                  aggregatorBuilder.add(
                      buildGroupByAggregator(
                          childLayout,
                          k,
                          v,
                          node.getStep(),
                          typeProvider,
                          context.getMemoryReservationManager(),
                          context)));

      Set<Symbol> preGroupedKeys = ImmutableSet.copyOf(node.getPreGroupedSymbols());
      List<Symbol> groupingKeys = node.getGroupingKeys();
      ImmutableList.Builder<Type> preGroupedTypesBuilder = new ImmutableList.Builder<>();
      ImmutableList.Builder<Integer> preGroupedChannelsBuilder = new ImmutableList.Builder<>();
      ImmutableList.Builder<Integer> preGroupedIndexInResultBuilder = new ImmutableList.Builder<>();
      ImmutableList.Builder<Type> unPreGroupedTypesBuilder = new ImmutableList.Builder<>();
      ImmutableList.Builder<Integer> unPreGroupedChannelsBuilder = new ImmutableList.Builder<>();
      ImmutableList.Builder<Integer> unPreGroupedIndexInResultBuilder =
          new ImmutableList.Builder<>();
      for (int i = 0; i < groupByTypes.size(); i++) {
        if (preGroupedKeys.contains(groupingKeys.get(i))) {
          preGroupedTypesBuilder.add(groupByTypes.get(i));
          preGroupedChannelsBuilder.add(groupByChannels.get(i));
          preGroupedIndexInResultBuilder.add(i);
        } else {
          unPreGroupedTypesBuilder.add(groupByTypes.get(i));
          unPreGroupedChannelsBuilder.add(groupByChannels.get(i));
          unPreGroupedIndexInResultBuilder.add(i);
        }
      }

      List<Type> preGroupedTypes = preGroupedTypesBuilder.build();
      List<Integer> preGroupedChannels = preGroupedChannelsBuilder.build();
      CommonOperatorContext operatorContext =
          addOperatorContext(
              context,
              node.getPlanNodeId(),
              StreamingHashAggregationOperator.class.getSimpleName());
      return createStreamingHashAggregationOperator(
          operatorContext,
          child,
          preGroupedChannels,
          preGroupedIndexInResultBuilder.build(),
          preGroupedTypes,
          unPreGroupedTypesBuilder.build(),
          unPreGroupedChannelsBuilder.build(),
          unPreGroupedIndexInResultBuilder.build(),
          genGroupKeyComparator(preGroupedTypes, preGroupedChannels),
          aggregatorBuilder.build(),
          node.getStep(),
          DEFAULT_GROUP_NUMBER,
          Long.MAX_VALUE,
          false,
          Long.MAX_VALUE);
    }

    ImmutableList.Builder<GroupedAggregator> aggregatorBuilder = new ImmutableList.Builder<>();
    node.getAggregations()
        .forEach(
            (k, v) ->
                aggregatorBuilder.add(
                    buildGroupByAggregator(
                        childLayout,
                        k,
                        v,
                        node.getStep(),
                        typeProvider,
                        context.getMemoryReservationManager(),
                        context)));
    CommonOperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), HashAggregationOperator.class.getSimpleName());

    return createHashAggregationOperator(
        operatorContext,
        child,
        groupByTypes,
        groupByChannels,
        aggregatorBuilder.build(),
        node.getStep(),
        DEFAULT_GROUP_NUMBER,
        Long.MAX_VALUE,
        false,
        Long.MAX_VALUE);
  }

  protected AggregationOperator createAggregationOperator(
      CommonOperatorContext operatorContext, Operator child, List<TableAggregator> aggregators) {
    return new AggregationOperator(operatorContext, child, aggregators);
  }

  protected StreamingAggregationOperator createStreamingAggregationOperator(
      CommonOperatorContext operatorContext,
      Operator child,
      List<Type> groupByTypes,
      List<Integer> groupByChannels,
      Comparator<SortKey> groupKeyComparator,
      List<TableAggregator> aggregators,
      long maxPartialMemory,
      boolean spillEnabled,
      long unSpillMemoryLimit) {
    return new StreamingAggregationOperator(
        operatorContext,
        child,
        groupByTypes,
        groupByChannels,
        groupKeyComparator,
        aggregators,
        maxPartialMemory,
        spillEnabled,
        unSpillMemoryLimit);
  }

  protected StreamingHashAggregationOperator createStreamingHashAggregationOperator(
      CommonOperatorContext operatorContext,
      Operator child,
      List<Integer> preGroupedChannels,
      List<Integer> preGroupedIndexInResult,
      List<Type> preGroupedTypes,
      List<Type> unPreGroupedTypes,
      List<Integer> unPreGroupedChannels,
      List<Integer> unPreGroupedIndexInResult,
      Comparator<SortKey> groupKeyComparator,
      List<GroupedAggregator> aggregators,
      AggregationNode.Step step,
      int expectedGroups,
      long maxPartialMemory,
      boolean spillEnabled,
      long unSpillMemoryLimit) {
    return new StreamingHashAggregationOperator(
        operatorContext,
        child,
        preGroupedChannels,
        preGroupedIndexInResult,
        preGroupedTypes,
        unPreGroupedTypes,
        unPreGroupedChannels,
        unPreGroupedIndexInResult,
        groupKeyComparator,
        aggregators,
        step,
        expectedGroups,
        maxPartialMemory,
        spillEnabled,
        unSpillMemoryLimit);
  }

  protected HashAggregationOperator createHashAggregationOperator(
      CommonOperatorContext operatorContext,
      Operator child,
      List<Type> groupByTypes,
      List<Integer> groupByChannels,
      List<GroupedAggregator> aggregators,
      AggregationNode.Step step,
      int expectedGroups,
      long maxPartialMemory,
      boolean spillEnabled,
      long unSpillMemoryLimit) {
    return new HashAggregationOperator(
        operatorContext,
        child,
        groupByTypes,
        groupByChannels,
        aggregators,
        step,
        expectedGroups,
        maxPartialMemory,
        spillEnabled,
        unSpillMemoryLimit);
  }

  protected Comparator<SortKey> genGroupKeyComparator(
      List<Type> groupTypes, List<Integer> groupByChannels) {
    return getComparatorForTable(
        // SortOrder is not sensitive here, the comparator is just used to judge equality.
        groupTypes.stream().map(k -> ASC_NULLS_LAST).collect(Collectors.toList()),
        groupByChannels,
        groupTypes.stream().map(InternalTypeManager::getTSDataType).collect(Collectors.toList()));
  }

  protected static List<Integer> getChannelsForSymbols(
      List<Symbol> symbols, Map<Symbol, Integer> layout) {
    ImmutableList.Builder<Integer> builder = ImmutableList.builder();
    for (Symbol symbol : symbols) {
      builder.add(layout.get(symbol));
    }
    return builder.build();
  }

  protected GroupedAggregator buildGroupByAggregator(
      Map<Symbol, Integer> childLayout,
      Symbol symbol,
      AggregationNode.Aggregation aggregation,
      AggregationNode.Step step,
      ITableTypeProvider typeProvider,
      MemoryReservationManager memoryReservationManager,
      C context) {
    List<Integer> argumentChannels = new ArrayList<>();
    for (Expression argument : aggregation.getArguments()) {
      Symbol argumentSymbol = Symbol.from(argument);
      argumentChannels.add(childLayout.get(argumentSymbol));
    }

    String functionName = aggregation.getResolvedFunction().getSignature().getName();
    List<TSDataType> originalArgumentTypes =
        resolveAggregationArgumentTypes(aggregation, typeProvider);
    IoTDBLocal ioTDBLocal =
        getAggregationTypeByFuncName(functionName) == TAggregationType.UDAF
            ? createIoTDBLocal(context)
            : null;
    GroupedAccumulator accumulator =
        createGroupedAccumulator(
            functionName,
            getAggregationTypeByFuncName(functionName),
            originalArgumentTypes,
            Collections.emptyList(),
            Collections.emptyMap(),
            true,
            aggregation.isDistinct(),
            step,
            aggregation.isInputOrderedByTimeAscending(),
            memoryReservationManager,
            ioTDBLocal);

    OptionalInt maskChannel = OptionalInt.empty();
    if (aggregation.hasMask()) {
      maskChannel = OptionalInt.of(childLayout.get(aggregation.getMask().get()));
    }

    return new GroupedAggregator(
        accumulator,
        step,
        getTSDataType(typeProvider.getTableModelType(symbol)),
        argumentChannels,
        maskChannel);
  }

  @Override
  public Operator visitTableFunctionProcessor(TableFunctionProcessorNode node, C context) {
    TableFunction tableFunction = metadata.getTableFunction(node.getName());
    TableFunctionProcessorProvider processorProvider =
        tableFunction.getProcessorProvider(node.getTableFunctionHandle());
    if (node.getChildren().isEmpty()) {
      List<TSDataType> outputDataTypes =
          node.getOutputSymbols().stream()
              .map(context.getTableTypeProvider()::getTableModelType)
              .map(InternalTypeManager::getTSDataType)
              .collect(Collectors.toList());
      CommonOperatorContext operatorContext =
          addOperatorContext(
              context, node.getPlanNodeId(), TableFunctionLeafOperator.class.getSimpleName());
      IoTDBLocal ioTDBLocal = createIoTDBLocal(context);
      return new TableFunctionLeafOperator(
          operatorContext, processorProvider, outputDataTypes, ioTDBLocal);
    } else {
      Operator operator = node.getChild().accept(this, context);
      CommonOperatorContext operatorContext =
          addOperatorContext(
              context, node.getPlanNodeId(), TableFunctionOperator.class.getSimpleName());

      List<TSDataType> inputDataTypes =
          node.getChild().getOutputSymbols().stream()
              .map(context.getTableTypeProvider()::getTableModelType)
              .map(InternalTypeManager::getTSDataType)
              .collect(Collectors.toList());

      List<TSDataType> outputDataTypes =
          node.getOutputSymbols().stream()
              .map(context.getTableTypeProvider()::getTableModelType)
              .map(InternalTypeManager::getTSDataType)
              .collect(Collectors.toList());

      int properChannelCount = node.getProperOutputs().size();
      Optional<TableFunctionNode.PassThroughSpecification> passThroughSpecification =
          node.getPassThroughSpecification();

      Map<Symbol, Integer> childLayout =
          makeLayoutFromOutputSymbols(node.getChild().getOutputSymbols());
      List<Integer> requiredChannels =
          getChannelsForSymbols(node.getRequiredSymbols(), childLayout);
      List<Integer> passThroughChannels =
          passThroughSpecification
              .map(
                  passThrough ->
                      getChannelsForSymbols(
                          passThrough.getColumns().stream()
                              .map(TableFunctionNode.PassThroughColumn::getSymbol)
                              .collect(Collectors.toList()),
                          childLayout))
              .orElse(Collections.emptyList());
      List<Integer> partitionChannels;
      if (node.getDataOrganizationSpecification().isPresent()) {
        partitionChannels =
            getChannelsForSymbols(
                node.getDataOrganizationSpecification().get().getPartitionBy(), childLayout);
      } else {
        partitionChannels = Collections.emptyList();
      }
      IoTDBLocal ioTDBLocal = createIoTDBLocal(context);
      return new TableFunctionOperator(
          operatorContext,
          processorProvider,
          operator,
          inputDataTypes,
          outputDataTypes,
          properChannelCount,
          requiredChannels,
          passThroughChannels,
          passThroughSpecification
              .map(TableFunctionNode.PassThroughSpecification::isDeclaredAsPassThrough)
              .orElse(false),
          partitionChannels,
          node.isRequireRecordSnapshot(),
          ioTDBLocal);
    }
  }

  private PatternAggregator buildPatternAggregator(
      ResolvedFunction resolvedFunction,
      List<Map.Entry<Expression, Type>> arguments,
      List<Integer> argumentChannels,
      PatternAggregationTracker patternAggregationTracker,
      MemoryReservationManager memoryReservationManager) {
    String functionName = resolvedFunction.getSignature().getName();
    List<TSDataType> originalArgumentTypes =
        resolvedFunction.getSignature().getArgumentTypes().stream()
            .map(InternalTypeManager::getTSDataType)
            .collect(Collectors.toList());

    TableAccumulator accumulator =
        createBuiltinAccumulator(
            getAggregationTypeByFuncName(functionName),
            originalArgumentTypes,
            memoryReservationManager);

    BoundSignature signature = resolvedFunction.getSignature();

    return new PatternAggregator(
        signature, accumulator, argumentChannels, patternAggregationTracker);
  }

  @Override
  public Operator visitPatternRecognition(PatternRecognitionNode node, C context) {
    CommonOperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), PatternRecognitionOperator.class.getSimpleName());

    Operator child = node.getChild().accept(this, context);

    Map<Symbol, Integer> childLayout =
        makeLayoutFromOutputSymbols(node.getChild().getOutputSymbols());

    List<Symbol> partitionBySymbols = node.getPartitionBy();
    List<Integer> partitionChannels =
        ImmutableList.copyOf(getChannelsForSymbols(partitionBySymbols, childLayout));

    List<Integer> sortChannels = ImmutableList.of();
    List<SortOrder> sortOrder = ImmutableList.of();

    if (node.getOrderingScheme().isPresent()) {
      OrderingScheme orderingScheme = node.getOrderingScheme().get();
      sortChannels = getChannelsForSymbols(orderingScheme.getOrderBy(), childLayout);
      sortOrder = orderingScheme.getOrderingList();
    }

    // The output order for pattern recognition operation is defined as follows:
    // - for ONE ROW PER MATCH: partition by symbols, then measures,
    // - for ALL ROWS PER MATCH: partition by symbols, order by symbols, measures, remaining input
    // symbols.

    // all input column types of the input table: declared (refined) types for the partition/sort
    // comparison; the output block keeps the physical types (variant columns stay VARIANT)
    ITableTypeProvider typeProvider = context.getTableTypeProvider();
    List<Symbol> childSymbols = node.getChild().getOutputSymbols();
    List<TSDataType> inputDataTypes =
        childSymbols.stream()
            .map(symbol -> getTSDataType(typeProvider.getTableModelType(symbol)))
            .collect(Collectors.toList());

    // input channels to be passed directly to output, excluding MEASURES columns
    ImmutableList.Builder<Integer> outputChannels = ImmutableList.builder();
    // output dataTypes, used to construct the output TsBlock, including MEASURES columns
    ImmutableList.Builder<TSDataType> outputDataTypes = ImmutableList.builder();

    if (node.getRowsPerMatch() == ONE) {
      // ONE ROW PER MATCH: partition columns, MEASURES

      // add all partition columns
      outputChannels.addAll(partitionChannels);
      for (int i = 0; i < partitionBySymbols.size(); i++) {
        Symbol symbol = partitionBySymbols.get(i);
        outputDataTypes.add(getOutputDataType(symbol, typeProvider));
      }
    } else {
      // ALL ROWS PER MATCH: all input columns, MEASURES

      outputChannels.addAll(
          IntStream.range(0, inputDataTypes.size()).boxed().collect(toImmutableList()));
      for (Symbol symbol : childSymbols) {
        outputDataTypes.add(getOutputDataType(symbol, typeProvider));
      }
    }

    // add MEASURES columns
    for (Map.Entry<Symbol, Measure> measure : node.getMeasures().entrySet()) {
      outputDataTypes.add(getTSDataType(measure.getValue().getType()));
    }

    // prepare structures specific to PatternRecognitionNode
    // 1. establish a two-way mapping of IrLabels to `int`
    List<IrLabel> primaryLabels = ImmutableList.copyOf(node.getVariableDefinitions().keySet());
    ImmutableList.Builder<String> labelNamesBuilder = ImmutableList.builder();
    ImmutableMap.Builder<IrLabel, Integer> mappingBuilder = ImmutableMap.builder();
    for (int i = 0; i < primaryLabels.size(); i++) {
      IrLabel label = primaryLabels.get(i);
      labelNamesBuilder.add(label.getName());
      mappingBuilder.put(label, i);
    }
    Map<IrLabel, Integer> mapping = mappingBuilder.buildOrThrow();
    List<String> labelNames = labelNamesBuilder.build();

    // 2. rewrite pattern to program
    Program program = IrRowPatternToProgramRewriter.rewrite(node.getPattern(), mapping);

    // 3. DEFINE: prepare patternVariableComputation (PatternVariableRecognizer is to be
    // instantiated once per partition)

    // during pattern matching, each thread will have a list of aggregations necessary for label
    // evaluations.
    // the list of aggregations for a thread will be produced at thread creation time from this
    // supplier list, respecting the order.
    // pointers in LabelEvaluator and ThreadEquivalence will access aggregations by position in
    // list.
    int matchAggregationIndex = 0;
    ImmutableList.Builder<PatternAggregator> variableRecognizerAggregatorBuilder =
        ImmutableList.builder();
    List<PatternAggregator> variableRecognizerAggregators = ImmutableList.of();

    ImmutableList.Builder<PatternVariableRecognizer.PatternVariableComputation> evaluationsBuilder =
        ImmutableList.builder();

    for (Map.Entry<IrLabel, ExpressionAndValuePointers> entry :
        node.getVariableDefinitions().entrySet()) {
      String variableName = entry.getKey().getName();
      ExpressionAndValuePointers expressionAndValuePointers = entry.getValue();

      // convert the `ValuePointer` in the `Assignment` to `PhysicalValueAccessor`
      List<PhysicalValueAccessor> valueAccessors = new ArrayList<>();
      for (ExpressionAndValuePointers.Assignment assignment :
          expressionAndValuePointers.getAssignments()) {
        ValuePointer pointer = assignment.getValuePointer();
        if (pointer instanceof MatchNumberValuePointer) {
          valueAccessors.add(
              new PhysicalValuePointer(MATCH_NUMBER, INT64, LogicalIndexNavigation.NO_OP));
        } else if (pointer instanceof ClassifierValuePointer) {
          ClassifierValuePointer classifierPointer = (ClassifierValuePointer) pointer;
          valueAccessors.add(
              new PhysicalValuePointer(
                  CLASSIFIER,
                  STRING,
                  new LogicalIndexNavigation(classifierPointer.getLogicalIndexPointer(), mapping)));
        } else if (pointer instanceof ScalarValuePointer) {
          ScalarValuePointer scalarPointer = (ScalarValuePointer) pointer;
          valueAccessors.add(
              new PhysicalValuePointer(
                  getOnlyElement(
                      getChannelsForSymbols(
                          ImmutableList.of(scalarPointer.getInputSymbol()), childLayout)),
                  context.getTableTypeProvider().getTableModelType(scalarPointer.getInputSymbol()),
                  new LogicalIndexNavigation(scalarPointer.getLogicalIndexPointer(), mapping)));
        } else if (pointer instanceof AggregationValuePointer) {
          AggregationValuePointer aggregationPointer = (AggregationValuePointer) pointer;

          ResolvedFunction resolvedFunction = aggregationPointer.getFunction();

          ImmutableList.Builder<Map.Entry<Expression, Type>> builder = ImmutableList.builder();
          List<Type> signatureTypes = resolvedFunction.getSignature().getArgumentTypes();
          for (int i = 0; i < aggregationPointer.getArguments().size(); i++) {
            builder.add(
                new AbstractMap.SimpleEntry<>(
                    aggregationPointer.getArguments().get(i), signatureTypes.get(i)));
          }
          List<Map.Entry<Expression, Type>> arguments = builder.build();

          List<Integer> valueChannels = new ArrayList<>();

          for (Map.Entry<Expression, Type> argumentWithType : arguments) {
            Expression argument = argumentWithType.getKey();
            valueChannels.add(childLayout.get(Symbol.from(argument)));
          }

          AggregationLabelSet labelSet = aggregationPointer.getSetDescriptor();
          Set<Integer> labels =
              labelSet.getLabels().stream().map(mapping::get).collect(Collectors.toSet());
          PatternAggregationTracker patternAggregationTracker =
              new PatternAggregationTracker(
                  labels, aggregationPointer.getSetDescriptor().isRunning());

          PatternAggregator variableRecognizerAggregator =
              buildPatternAggregator(
                  resolvedFunction,
                  arguments,
                  valueChannels,
                  patternAggregationTracker,
                  context.getMemoryReservationManager());

          variableRecognizerAggregatorBuilder.add(variableRecognizerAggregator);

          valueAccessors.add(new PhysicalAggregationPointer(matchAggregationIndex));
          matchAggregationIndex++;
        }
      }

      variableRecognizerAggregators = variableRecognizerAggregatorBuilder.build();

      // transform the symbolic expression tree in the logical planning stage into a parametric
      // expression tree
      Computation computation = Computation.ComputationParser.parse(expressionAndValuePointers);

      // construct a `PatternVariableComputation` object, where valueAccessors is a parameter list
      // and computation is a parametric expression tree, encapsulating the computation logic
      PatternVariableRecognizer.PatternVariableComputation patternVariableComputation =
          new PatternVariableRecognizer.PatternVariableComputation(
              valueAccessors, computation, ImmutableList.of(), labelNames);

      evaluationsBuilder.add(patternVariableComputation);
    }

    // 4. MEASURES: prepare measures computations
    ImmutableList.Builder<PatternExpressionComputation> measureComputationsBuilder =
        ImmutableList.builder();

    matchAggregationIndex = 0;
    ImmutableList.Builder<PatternAggregator> measurePatternAggregatorBuilder =
        ImmutableList.builder();
    List<PatternAggregator> measurePatternAggregators = ImmutableList.of();

    for (Measure measure : node.getMeasures().values()) {
      ExpressionAndValuePointers expressionAndValuePointers =
          measure.getExpressionAndValuePointers();

      // convert the `ValuePointer` in the `Assignment` to `PhysicalValueAccessor`
      List<PhysicalValueAccessor> valueAccessors = new ArrayList<>();
      for (ExpressionAndValuePointers.Assignment assignment :
          expressionAndValuePointers.getAssignments()) {
        ValuePointer pointer = assignment.getValuePointer();
        if (pointer instanceof MatchNumberValuePointer) {
          valueAccessors.add(
              new PhysicalValuePointer(MATCH_NUMBER, INT64, LogicalIndexNavigation.NO_OP));
        } else if (pointer instanceof ClassifierValuePointer) {
          ClassifierValuePointer classifierPointer = (ClassifierValuePointer) pointer;
          valueAccessors.add(
              new PhysicalValuePointer(
                  CLASSIFIER,
                  STRING,
                  new LogicalIndexNavigation(classifierPointer.getLogicalIndexPointer(), mapping)));
        } else if (pointer instanceof ScalarValuePointer) {
          ScalarValuePointer scalarPointer = (ScalarValuePointer) pointer;
          valueAccessors.add(
              new PhysicalValuePointer(
                  getOnlyElement(
                      getChannelsForSymbols(
                          ImmutableList.of(scalarPointer.getInputSymbol()), childLayout)),
                  context.getTableTypeProvider().getTableModelType(scalarPointer.getInputSymbol()),
                  new LogicalIndexNavigation(scalarPointer.getLogicalIndexPointer(), mapping)));
        } else if (pointer instanceof AggregationValuePointer) {
          AggregationValuePointer aggregationPointer = (AggregationValuePointer) pointer;

          ResolvedFunction resolvedFunction = aggregationPointer.getFunction();

          ImmutableList.Builder<Map.Entry<Expression, Type>> builder = ImmutableList.builder();
          List<Type> signatureTypes = resolvedFunction.getSignature().getArgumentTypes();
          for (int i = 0; i < aggregationPointer.getArguments().size(); i++) {
            builder.add(
                new AbstractMap.SimpleEntry<>(
                    aggregationPointer.getArguments().get(i), signatureTypes.get(i)));
          }
          List<Map.Entry<Expression, Type>> arguments = builder.build();

          List<Integer> valueChannels = new ArrayList<>();

          for (Map.Entry<Expression, Type> argumentWithType : arguments) {
            Expression argument = argumentWithType.getKey();
            valueChannels.add(childLayout.get(Symbol.from(argument)));
          }

          AggregationLabelSet labelSet = aggregationPointer.getSetDescriptor();
          Set<Integer> labels =
              labelSet.getLabels().stream().map(mapping::get).collect(Collectors.toSet());
          PatternAggregationTracker patternAggregationTracker =
              new PatternAggregationTracker(
                  labels, aggregationPointer.getSetDescriptor().isRunning());

          PatternAggregator measurePatternAggregator =
              buildPatternAggregator(
                  resolvedFunction,
                  arguments,
                  valueChannels,
                  patternAggregationTracker,
                  context.getMemoryReservationManager());

          measurePatternAggregatorBuilder.add(measurePatternAggregator);

          valueAccessors.add(new PhysicalAggregationPointer(matchAggregationIndex));
          matchAggregationIndex++;
        }
      }

      measurePatternAggregators = measurePatternAggregatorBuilder.build();

      // transform the symbolic expression tree in the logical planning stage into a parametric
      // expression tree
      Computation computation = Computation.ComputationParser.parse(expressionAndValuePointers);

      // construct a `PatternExpressionComputation` object, where valueAccessors is a parameter
      // list and computation is a parametric expression tree, encapsulating the computation logic.
      PatternExpressionComputation measureComputation =
          new PatternExpressionComputation(valueAccessors, computation, measurePatternAggregators);

      measureComputationsBuilder.add(measureComputation);
    }

    // 5. prepare SKIP TO navigation
    Optional<LogicalIndexNavigation> skipToNavigation = Optional.empty();
    if (!node.getSkipToLabels().isEmpty()) {
      boolean last = node.getSkipToPosition().equals(LAST);
      skipToNavigation =
          Optional.of(
              new LogicalIndexNavigation(
                  new LogicalIndexPointer(node.getSkipToLabels(), last, false, 0, 0), mapping));
    }

    return new PatternRecognitionOperator(
        operatorContext,
        child,
        inputDataTypes,
        outputDataTypes.build(),
        outputChannels.build(),
        partitionChannels,
        sortChannels,
        node.getRowsPerMatch(),
        node.getSkipToPosition(),
        skipToNavigation,
        new Matcher(program, variableRecognizerAggregators),
        evaluationsBuilder.build(),
        measurePatternAggregators,
        measureComputationsBuilder.build(),
        labelNames);
  }

  /**
   * Checks if the ordering column in aggregations matches the time column. only check for
   * FIRST/LAST/FIRST_BY/LAST_BY
   */
  protected boolean checkOrderColumnIsTime(
      Map<Symbol, AggregationNode.Aggregation> aggregations, String timeColumnName) {

    for (Map.Entry<Symbol, AggregationNode.Aggregation> entry : aggregations.entrySet()) {
      String functionName =
          entry.getValue().getResolvedFunction().getSignature().getName().toLowerCase();
      List<Expression> arguments = entry.getValue().getArguments();
      Expression lastParam = entry.getValue().getArguments().get(arguments.size() - 1);

      switch (functionName) {
        case FIRST_AGGREGATION:
        case LAST_AGGREGATION:
        case FIRST_BY_AGGREGATION:
        case LAST_BY_AGGREGATION:
          if (!((SymbolReference) lastParam).getName().equalsIgnoreCase(timeColumnName)) {
            return false;
          }
          break;
      }
    }
    return true;
  }

  protected boolean canUseLastRowOptimize(List<TableAggregator> aggregators) {
    for (TableAggregator aggregator : aggregators) {
      if (aggregator.getAccumulator() instanceof LastDescAccumulator) {
        if (!((LastDescAccumulator) aggregator.getAccumulator()).isTimeColumn()) {
          return false;
        }
      } else if (aggregator.getAccumulator() instanceof LastByDescAccumulator) {
        if (!((LastByDescAccumulator) aggregator.getAccumulator()).yIsTimeColumn()) {
          return false;
        }
      } else {
        return false;
      }
    }
    return true;
  }

  protected boolean canUseLastValuesOptimize(List<TableAggregator> aggregators) {
    for (TableAggregator aggregator : aggregators) {
      if (aggregator.getAccumulator() instanceof LastByDescAccumulator) {
        // cannot optimize when x is Measurement or y is not Measurement
        if (((LastByDescAccumulator) aggregator.getAccumulator()).xIsMeasurementColumn()
            || !((LastByDescAccumulator) aggregator.getAccumulator()).yIsMeasurementColumn()) {
          return false;
        }
      } else if (!(aggregator.getAccumulator() instanceof LastDescAccumulator)) {
        return false;
      }
    }
    return true;
  }

  protected enum OptimizeType {
    LAST_ROW,
    LAST_VALUES,
    NOOP
  }

  @Override
  public Operator visitMarkDistinct(MarkDistinctNode node, C context) {
    Operator child = node.getChild().accept(this, context);
    CommonOperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), MarkDistinctOperator.class.getSimpleName());

    ITableTypeProvider typeProvider = context.getTableTypeProvider();
    Map<Symbol, Integer> childLayout =
        makeLayoutFromOutputSymbols(node.getChild().getOutputSymbols());
    for (Symbol distinctSymbol : node.getDistinctSymbols()) {
      VariantOperatorValidator.validateKey(
          typeProvider.getTableModelType(distinctSymbol), "DISTINCT");
    }

    return new MarkDistinctOperator(
        operatorContext,
        child,
        node.getChild().getOutputSymbols().stream()
            .map(typeProvider::getTableModelType)
            .collect(Collectors.toList()),
        node.getDistinctSymbols().stream().map(childLayout::get).collect(Collectors.toList()),
        Optional.empty());
  }

  @Override
  public Operator visitWindowFunction(WindowNode node, C context) {
    ITableTypeProvider typeProvider = context.getTableTypeProvider();
    // Window partition and order keys are sorted by the GroupNode below the window node; validate
    // here so the error names the window clause key instead of that internal ORDER BY.
    validateVariantWindowKeys(node.getSpecification(), typeProvider);
    Operator child = node.getChild().accept(this, context);
    CommonOperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), TableWindowOperator.class.getSimpleName());

    Map<Symbol, Integer> childLayout =
        makeLayoutFromOutputSymbols(node.getChild().getOutputSymbols());

    // Partition channel
    List<Symbol> partitionBySymbols = node.getSpecification().getPartitionBy();
    List<Integer> partitionChannels =
        ImmutableList.copyOf(getChannelsForSymbols(partitionBySymbols, childLayout));

    // Sort channel
    List<Integer> sortChannels = ImmutableList.of();
    List<SortOrder> sortOrder = ImmutableList.of();
    if (node.getSpecification().getOrderingScheme().isPresent()) {
      OrderingScheme orderingScheme = node.getSpecification().getOrderingScheme().get();
      sortChannels = getChannelsForSymbols(orderingScheme.getOrderBy(), childLayout);
      sortOrder = orderingScheme.getOrderingList();
    }

    // Output channel: the operator reads the input columns through their declared (refined)
    // types; the pass-through output columns keep the physical type (a variant column symbol
    // stays VARIANT).
    ImmutableList.Builder<Integer> outputChannels = ImmutableList.builder();
    List<TSDataType> outputDataTypes = new ArrayList<>();
    List<Symbol> childOutputSymbols = node.getChild().getOutputSymbols();
    List<TSDataType> inputDataTypes = new ArrayList<>(childOutputSymbols.size());
    for (int i = 0; i < childOutputSymbols.size(); i++) {
      Symbol symbol = childOutputSymbols.get(i);
      outputChannels.add(i);
      inputDataTypes.add(getTSDataType(typeProvider.getTableModelType(symbol)));
      outputDataTypes.add(getOutputDataType(symbol, typeProvider));
    }

    // Window functions
    List<FrameInfo> frameInfoList = new ArrayList<>();
    List<WindowFunction> windowFunctions = new ArrayList<>();
    List<Symbol> windowFunctionOutputSymbols = new ArrayList<>();
    List<TSDataType> windowFunctionOutputDataTypes = new ArrayList<>();
    for (Map.Entry<Symbol, WindowNode.Function> entry : node.getWindowFunctions().entrySet()) {
      // Create FrameInfo
      WindowNode.Frame frame = entry.getValue().getFrame();

      Optional<Integer> frameStartChannel = Optional.empty();
      if (frame.getStartValue().isPresent()) {
        frameStartChannel = Optional.ofNullable(childLayout.get(frame.getStartValue().get()));
      }
      Optional<Integer> frameEndChannel = Optional.empty();
      if (frame.getEndValue().isPresent()) {
        frameEndChannel = Optional.ofNullable(childLayout.get(frame.getEndValue().get()));
      }

      Optional<Integer> sortKeyChannel = Optional.empty();
      Optional<SortOrder> ordering = Optional.empty();
      if (node.getSpecification().getOrderingScheme().isPresent()) {
        sortKeyChannel = Optional.of(sortChannels.get(0));
        if (sortOrder.get(0).isNullsFirst()) {
          if (sortOrder.get(0).isAscending()) {
            ordering = Optional.of(ASC_NULLS_FIRST);
          } else {
            ordering = Optional.of(DESC_NULLS_FIRST);
          }
        } else {
          if (sortOrder.get(0).isAscending()) {
            ordering = Optional.of(ASC_NULLS_LAST);
          } else {
            ordering = Optional.of(DESC_NULLS_LAST);
          }
        }
      }
      FrameInfo frameInfo =
          new FrameInfo(
              frame.getType(),
              frame.getStartType(),
              frameStartChannel,
              frame.getEndType(),
              frameEndChannel,
              sortKeyChannel,
              ordering);
      frameInfoList.add(frameInfo);

      // Arguments
      WindowNode.Function function = entry.getValue();
      ResolvedFunction resolvedFunction = function.getResolvedFunction();
      List<Integer> argumentChannels = new ArrayList<>();
      for (Expression argument : function.getArguments()) {
        Symbol argumentSymbol = Symbol.from(argument);
        argumentChannels.add(childLayout.get(argumentSymbol));
      }

      // Return value: the symbol type. Value-type aggregate windows carry the refined superType
      // (the VariantTypeRefiner replaces the VARIANT placeholder); value window functions and raw
      // aggregates (first/last/mode) keep VARIANT and preserve the row-level types.
      Symbol symbol = entry.getKey();
      windowFunctionOutputDataTypes.add(getTSDataType(typeProvider.getTableModelType(symbol)));

      // Window function
      WindowFunction windowFunction;
      FunctionKind functionKind = resolvedFunction.getFunctionKind();
      if (functionKind == FunctionKind.AGGREGATE) {
        VariantOperatorValidator.validateAggregate(
            resolvedFunction.getSignature().getName(),
            resolveArgumentSymbolTypes(function.getArguments(), typeProvider));
        WindowAggregator tableWindowAggregator =
            buildWindowAggregator(
                symbol,
                function,
                typeProvider,
                argumentChannels,
                context.getMemoryReservationManager());
        windowFunction = new AggregationWindowFunction(tableWindowAggregator);
      } else if (functionKind == FunctionKind.WINDOW) {
        String functionName = function.getResolvedFunction().getSignature().getName();
        windowFunction =
            WindowFunctionFactory.createBuiltinWindowFunction(
                functionName, argumentChannels, function.isIgnoreNulls());
      } else {
        throw new UnsupportedOperationException(
            CalcMessages.UNSUPPORTED_FUNCTION_KIND + functionKind);
      }

      windowFunctions.add(windowFunction);
      windowFunctionOutputSymbols.add(symbol);
    }

    // Compute layout
    ImmutableMap.Builder<Symbol, Integer> outputMappings = ImmutableMap.builder();
    for (Symbol symbol : node.getChild().getOutputSymbols()) {
      outputMappings.put(symbol, childLayout.get(symbol));
    }
    int channel = inputDataTypes.size();

    for (Symbol symbol : windowFunctionOutputSymbols) {
      outputMappings.put(symbol, channel);
      channel++;
    }

    outputDataTypes.addAll(windowFunctionOutputDataTypes);
    return new TableWindowOperator(
        operatorContext,
        child,
        inputDataTypes,
        outputDataTypes,
        outputChannels.build(),
        windowFunctions,
        frameInfoList,
        partitionChannels,
        sortChannels);
  }

  private static void validateVariantWindowKeys(
      DataOrganizationSpecification specification, ITableTypeProvider typeProvider) {
    for (Symbol partitionSymbol : specification.getPartitionBy()) {
      VariantOperatorValidator.validateKey(
          typeProvider.getTableModelType(partitionSymbol), "PARTITION BY");
    }
    specification
        .getOrderingScheme()
        .ifPresent(
            orderingScheme -> {
              for (Symbol orderSymbol : orderingScheme.getOrderBy()) {
                VariantOperatorValidator.validateKey(
                    typeProvider.getTableModelType(orderSymbol), "ORDER BY");
              }
            });
  }

  private WindowAggregator buildWindowAggregator(
      Symbol symbol,
      WindowNode.Function function,
      ITableTypeProvider typeProvider,
      List<Integer> argumentChannels,
      MemoryReservationManager memoryReservationManager) {
    // Create accumulator first
    String functionName = function.getResolvedFunction().getSignature().getName();
    List<TSDataType> originalArgumentTypes =
        resolveAggregationArgumentTypes(
            function.getResolvedFunction(), function.getArguments(), false, typeProvider);
    TableAccumulator accumulator =
        createBuiltinAccumulator(
            getAggregationTypeByFuncName(functionName),
            originalArgumentTypes,
            memoryReservationManager);

    // Create aggregator by accumulator
    return new WindowAggregator(
        accumulator, getTSDataType(typeProvider.getTableModelType(symbol)), argumentChannels);
  }

  @Override
  public Operator visitUnion(UnionNode node, C context) {
    List<Operator> children =
        node.getChildren().stream()
            .map(child -> child.accept(this, context))
            .collect(Collectors.toList());
    CommonOperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), MappingCollectOperator.class.getSimpleName());

    int size = children.size();
    List<List<Integer>> mappings = new ArrayList<>(size);
    List<Symbol> unionOutputs = node.getOutputSymbols();
    ListMultimap<Symbol, Symbol> outputToInputs = node.getSymbolMapping();
    for (int i = 0; i < size; i++) {
      Map<Symbol, Integer> childOutputs =
          makeLayoutFromOutputSymbols(node.getChildren().get(i).getOutputSymbols());
      int finalI = i;
      mappings.add(
          unionOutputs.stream()
              .map(symbol -> childOutputs.get(outputToInputs.get(symbol).get(finalI)))
              .collect(Collectors.toList()));
    }
    return new MappingCollectOperator(operatorContext, children, mappings);
  }

  @Override
  public Operator visitValuesNode(ValuesNode node, C context) {
    CommonOperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), MappingCollectOperator.class.getSimpleName());

    // Currently we only support empty values operator
    if (node.getRowCount() == 0) {
      return new ValuesOperator(operatorContext, ImmutableList.of());
    }

    // No-FROM query (e.g. SELECT 1+1): produce rowCount rows with no value columns so that the
    // upstream ProjectNode can evaluate expressions once per row.
    if (node.getRowCount() == 1) {
      TsBlock oneRowWithoutColumnsBlock =
          new TsBlock(
              node.getRowCount(),
              new RunLengthEncodedColumn(TIME_COLUMN_TEMPLATE, node.getRowCount()),
              new Column[0]);
      return new ValuesOperator(operatorContext, ImmutableList.of(oneRowWithoutColumnsBlock));
    } else {
      throw new IllegalArgumentException(CalcMessages.EXCEPTION_ROW_COUNT_MUST_0_1_8D44189F);
    }
  }

  @Override
  public Operator visitRowNumber(RowNumberNode node, C context) {
    for (Symbol partitionSymbol : node.getPartitionBy()) {
      VariantOperatorValidator.validateKey(
          context.getTableTypeProvider().getTableModelType(partitionSymbol), "PARTITION BY");
    }
    Operator child = node.getChild().accept(this, context);
    CommonOperatorContext operatorContext =
        addOperatorContext(context, node.getPlanNodeId(), RowNumberOperator.class.getSimpleName());

    List<Symbol> partitionBySymbols = node.getPartitionBy();
    Map<Symbol, Integer> childLayout =
        makeLayoutFromOutputSymbols(node.getChild().getOutputSymbols());
    List<Integer> partitionChannels = getChannelsForSymbols(partitionBySymbols, childLayout);
    List<TSDataType> inputDataTypes =
        getOutputColumnTypes(node.getChild(), context.getTableTypeProvider());
    // partition keys are hashed by their declared (refined) types
    List<Type> partitionTypes =
        partitionBySymbols.stream()
            .map(symbol -> context.getTableTypeProvider().getTableModelType(symbol))
            .collect(toImmutableList());

    ImmutableList.Builder<Integer> outputChannels = ImmutableList.builder();
    for (int i = 0; i < inputDataTypes.size(); i++) {
      outputChannels.add(i);
    }

    // compute the layout of the output from the window operator
    ImmutableMap.Builder<Symbol, Integer> outputMappings = ImmutableMap.builder();
    outputMappings.putAll(childLayout);

    // row number function goes in the last channel
    int channel = inputDataTypes.size();
    outputMappings.put(node.getRowNumberSymbol(), channel);

    return new RowNumberOperator(
        operatorContext,
        child,
        inputDataTypes,
        outputChannels.build(),
        partitionChannels,
        partitionTypes,
        node.getMaxRowCountPerPartition(),
        10_000);
  }

  @Override
  public Operator visitTopKRanking(TopKRankingNode node, C context) {
    validateVariantWindowKeys(node.getSpecification(), context.getTableTypeProvider());
    Operator child = node.getChild().accept(this, context);
    CommonOperatorContext operatorContext =
        addOperatorContext(
            context, node.getPlanNodeId(), MappingCollectOperator.class.getSimpleName());

    List<Symbol> partitionBySymbols = node.getSpecification().getPartitionBy();
    Map<Symbol, Integer> childLayout =
        makeLayoutFromOutputSymbols(node.getChild().getOutputSymbols());
    List<Integer> partitionChannels = getChannelsForSymbols(partitionBySymbols, childLayout);
    List<TSDataType> inputDataTypes =
        getOutputColumnTypes(node.getChild(), context.getTableTypeProvider());
    ITableTypeProvider typeProvider = context.getTableTypeProvider();
    List<TSDataType> partitionTypes =
        partitionBySymbols.stream()
            .map(symbol -> getTSDataType(typeProvider.getTableModelType(symbol)))
            .collect(toImmutableList());

    List<Symbol> orderBySymbols = new ArrayList<>();
    Optional<OrderingScheme> orderingScheme = node.getSpecification().getOrderingScheme();
    if (orderingScheme.isPresent()) {
      orderBySymbols = orderingScheme.get().getOrderBy();
    }

    List<SortOrder> sortOrder = new ArrayList<>();
    List<Integer> sortChannels = getChannelsForSymbols(orderBySymbols, childLayout);
    if (orderingScheme.isPresent()) {
      sortOrder =
          orderBySymbols.stream()
              .map(symbol -> orderingScheme.get().getOrdering(symbol))
              .collect(toImmutableList());
    }

    // the ranking sort keys are compared by their declared (refined) types; the output block
    // keeps the physical types
    List<TSDataType> declaredInputDataTypes =
        node.getChild().getOutputSymbols().stream()
            .map(symbol -> getTSDataType(typeProvider.getTableModelType(symbol)))
            .collect(toImmutableList());
    TsBlockWithPositionComparator comparator =
        new SimpleTsBlockWithPositionComparator(declaredInputDataTypes, sortChannels, sortOrder);

    // compute the layout of the output from the window operator
    ImmutableMap.Builder<Symbol, Integer> outputMappings = ImmutableMap.builder();
    outputMappings.putAll(childLayout);

    if (!node.isPartial() || !partitionChannels.isEmpty()) {
      // ranking function goes in the last channel
      int channel = inputDataTypes.size();
      outputMappings.put(node.getRankingSymbol(), channel);
    }

    return new TopKRankingOperator(
        operatorContext,
        child,
        node.getRankingType(),
        inputDataTypes,
        comparator,
        partitionChannels,
        partitionTypes,
        node.getMaxRankingPerPartition(),
        node.isPartial(),
        Optional.empty(),
        1000,
        Optional.empty());
  }

  protected abstract SessionInfo getSessionInfo(C context);

  protected IoTDBLocal createIoTDBLocal(C context) {
    return IoTDBLocalFactory.createIoTDBLocal(
        getIoTDBLocalFactory(context),
        getSessionInfo(context),
        getFragmentInstanceId(context),
        getQueryId(context),
        getOuterQueryDeadlineMs(context));
  }

  /** Factory for creating {@link IoTDBLocal} inside UDF column transformers. */
  @FunctionalInterface
  public interface IoTDBLocalFactory {

    IoTDBLocal create(
        SessionInfo sessionInfo,
        String fragmentInstanceId,
        String outerGlobalQueryId,
        long outerQueryDeadlineMs);

    static IoTDBLocal createIoTDBLocal(
        IoTDBLocalFactory factory,
        SessionInfo sessionInfo,
        String fragmentInstanceId,
        String outerGlobalQueryId,
        long outerQueryDeadlineMs) {
      checkArgument(
          factory != null,
          CalcMessages.EXCEPTION_IOTDBLOCALFACTORY_MUST_NOT_BE_NULL_FOR_UDF_EXECUTION_97022410);
      checkArgument(
          fragmentInstanceId != null,
          CalcMessages.EXCEPTION_FRAGMENTINSTANCEID_MUST_NOT_BE_NULL_FOR_UDF_EXECUTION_877C90A5);
      checkArgument(
          outerGlobalQueryId != null,
          CalcMessages.EXCEPTION_QUERYID_MUST_NOT_BE_NULL_FOR_UDF_EXECUTION_CF534D6A);
      checkArgument(
          outerQueryDeadlineMs > 0,
          CalcMessages.EXCEPTION_OUTERQUERYDEADLINEMS_MUST_BE_POSITIVE_FOR_UDF_EXECUTION_4A7B2F18);
      return factory.create(
          sessionInfo, fragmentInstanceId, outerGlobalQueryId, outerQueryDeadlineMs);
    }
  }
}
