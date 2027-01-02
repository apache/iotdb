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

package org.apache.iotdb.db.queryengine.plan.relational.planner.optimizations;

import org.apache.iotdb.calc.plan.planner.TableOperatorGenerator;
import org.apache.iotdb.calc.plan.planner.VariantValidator;
import org.apache.iotdb.calc.utils.constant.SqlConstant;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.relational.analyzer.NodeRef;
import org.apache.iotdb.commons.queryengine.plan.relational.function.FunctionKind;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ResolvedFunction;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.VariantColumnSummary;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.DataOrganizationSpecification;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.OrderingScheme;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ExceptNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.FilterNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.GapFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.GroupNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.IntersectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.JoinNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.LinearFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.MarkDistinctNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.Measure;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.MergeSortNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.NextFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.OutputNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.PatternRecognitionNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.PreviousFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ProjectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.RowNumberNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.SemiJoinNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.SetOperationNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.SortNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.StreamSortNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TableFunctionProcessorNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TopKNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TopKRankingNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.UnionNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.WindowNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.rowpattern.AggregationValuePointer;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.rowpattern.ClassifierValuePointer;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.rowpattern.ExpressionAndValuePointers;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.rowpattern.MatchNumberValuePointer;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.rowpattern.ScalarValuePointer;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.rowpattern.ValuePointer;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ArithmeticBinaryExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ArithmeticUnaryExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BetweenPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FunctionCall;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IfExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InListExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LikePredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LogicalExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Node;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NotExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SearchedCaseExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.WhenClause;
import org.apache.iotdb.commons.queryengine.plan.relational.type.InternalTypeManager;
import org.apache.iotdb.commons.schema.column.ColumnHeader;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.commons.udf.builtin.relational.TableBuiltinAggregationFunction;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.plan.analyze.TypeProvider;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanVisitor;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.ExpressionAnalyzer;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.RelationId;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.RelationType;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.Scope;
import org.apache.iotdb.db.queryengine.plan.relational.planner.IrTypeAnalyzer;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolAllocator;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.DeviceTableScanNode;
import org.apache.iotdb.db.queryengine.plan.relational.security.AccessControl;
import org.apache.iotdb.db.queryengine.plan.relational.security.AllowAllAccessControl;

import org.apache.tsfile.read.common.type.Type;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static java.util.Objects.requireNonNull;
import static org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils.isUnknownType;
import static org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils.isVariantType;
import static org.apache.tsfile.read.common.type.BooleanType.BOOLEAN;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.apache.tsfile.read.common.type.StringType.STRING;
import static org.apache.tsfile.read.common.type.VariantType.VARIANT;

/**
 * Re-infers the output types of expressions that consume VARIANT columns from the column superType
 * accumulated by fetchSchema (recorded as {@link VariantColumnSummary} on the {@link
 * DeviceTableScanNode} by PushPredicateIntoTableScan).
 *
 * <p>Analyze leaves VARIANT columns without validation and types every expression whose output type
 * depends on the VARIANT input as a {@code VARIANT} placeholder. This optimizer runs right after
 * predicate pushdown and:
 *
 * <ol>
 *   <li>refines the symbol type of each VARIANT column with a resolvable superType (the scan column
 *       stays a VARIANT column), so the BE pushdown filter conversion and the expression
 *       transformers read the column through the superType;
 *   <li>re-infers placeholder-typed project expressions bottom-up from the refined inputs;
 *   <li>refines the output of value-type aggregates (MIN/MAX/EXTREME/PERCENTILE/APPROX_PERCENTILE,
 *       also as window functions) to the argument superType;
 *   <li>validates the variant column keys and function arguments ({@link VariantValidator}): a
 *       VARIANT column without a resolvable superType cannot be used as a sort / join / group /
 *       hash key or as a typed function argument, and a refined superType must fit the function
 *       family;
 *   <li>updates the response dataset header of refined output columns.
 * </ol>
 *
 * <p>Columns without a usable superType stay VARIANT; plans without any VARIANT column (flagged in
 * {@code MPPQueryContext} by the index scan) are skipped.
 */
public class VariantTypeRefiner implements PlanOptimizer {

  /**
   * Aggregates whose result is a value of argument 0 (also used as window functions): the output
   * type follows the refined superType of that argument. first/last/mode/*_by and the value window
   * functions (first_value/last_value/nth_value/lead/lag) carry raw values and stay VARIANT.
   */
  private static final Set<String> VALUE_TYPE_AGGREGATES =
      Set.of(
          SqlConstant.MIN,
          SqlConstant.MAX,
          SqlConstant.EXTREME,
          SqlConstant.PERCENTILE,
          SqlConstant.APPROX_PERCENTILE);

  private static final AccessControl ACCESS_CONTROL = new AllowAllAccessControl();

  private final IrTypeAnalyzer typeAnalyzer;

  public VariantTypeRefiner(IrTypeAnalyzer typeAnalyzer) {
    this.typeAnalyzer = requireNonNull(typeAnalyzer);
  }

  @Override
  public PlanNode optimize(PlanNode plan, Context context) {
    if (context.getQueryContext().hasVariantColumn()) {
      Refiner refiner = new Refiner(context);
      plan.accept(refiner, null);
      if (!refiner.symbolReplacements.isEmpty()) {
        plan =
            new UnaliasSymbolReferences(context.getMetadata())
                .replaceSymbols(plan, refiner.symbolReplacements);
      }
    }
    return plan;
  }

  private final class Refiner implements PlanVisitor<Void, Void> {

    private final PlanOptimizer.Context context;
    private final SessionInfo session;
    private final SymbolAllocator symbolAllocator;
    private final TypeProvider typeProvider;
    // carried to the fragments: records the symbols whose physical column stays a variant column
    private final TypeProvider queryTypeProvider;
    // type view used to type expressions while validating them (overridden for pattern pointers)
    private TypeProvider currentTypeProvider;

    // Computed outputs whose type was re-inferred; raw VARIANT column outputs are not included
    // and keep their analyzed VARIANT type in the response header.
    private final Set<Symbol> refinedSymbols = new HashSet<>();

    // Grouping keys materialized to their superType by an AggregationNode; once materialized the
    // original symbol is no longer a variant column for the operators above the aggregation.
    private final Set<Symbol> materializedSymbols = new HashSet<>();

    // Aggregation output grouping key replacements: old raw variant symbol -> new materialized
    // symbol, applied to the plan above the aggregation after refinement.
    private final Map<PlanNodeId, Map<Symbol, Symbol>> symbolReplacements = new HashMap<>();

    private Refiner(PlanOptimizer.Context context) {
      this.context = context;
      this.session = context.sessionInfo();
      this.symbolAllocator = context.getSymbolAllocator();
      this.typeProvider = symbolAllocator.getTypes();
      this.currentTypeProvider = typeProvider;
      this.queryTypeProvider = context.getQueryContext().getTypeProvider();
    }

    @Override
    public Void visitPlan(PlanNode node, Void ignored) {
      node.getChildren().forEach(child -> child.accept(this, null));
      return null;
    }

    @Override
    public Void visitDeviceTableScan(DeviceTableScanNode scanNode, Void ignored) {
      refineScan(scanNode);
      if (scanNode.getPushDownPredicate() != null) {
        validatePredicate(scanNode.getPushDownPredicate());
      }
      return null;
    }

    @Override
    public Void visitProject(ProjectNode projectNode, Void ignored) {
      visitPlan(projectNode, null);
      Map<Symbol, Type> inferredTypes = new HashMap<>();
      projectNode
          .getAssignments()
          .getMap()
          .forEach(
              (symbol, expression) -> inferredTypes.put(symbol, validateExpression(expression)));
      refineProject(projectNode, inferredTypes);
      return null;
    }

    @Override
    public Void visitFilter(FilterNode filterNode, Void ignored) {
      visitPlan(filterNode, null);
      validatePredicate(filterNode.getPredicate());
      return null;
    }

    @Override
    public Void visitUnion(UnionNode unionNode, Void ignored) {
      visitPlan(unionNode, null);
      refineSetOperationOutputs(unionNode);
      return null;
    }

    @Override
    public Void visitIntersect(IntersectNode intersectNode, Void ignored) {
      visitPlan(intersectNode, null);
      refineSetOperationOutputs(intersectNode);
      return null;
    }

    @Override
    public Void visitExcept(ExceptNode exceptNode, Void ignored) {
      visitPlan(exceptNode, null);
      refineSetOperationOutputs(exceptNode);
      return null;
    }

    @Override
    public Void visitPatternRecognition(PatternRecognitionNode node, Void ignored) {
      visitPlan(node, null);
      for (Symbol symbol : node.getPartitionBy()) {
        VariantValidator.validateKey(symbolType(symbol), "PARTITION BY");
      }
      node.getOrderingScheme().ifPresent(scheme -> validateOrderingKeys(scheme, "ORDER BY"));
      node.getHashSymbol()
          .ifPresent(symbol -> VariantValidator.validateKey(symbolType(symbol), "HASH"));

      node.getVariableDefinitions()
          .values()
          .forEach(
              pointers ->
                  validatePatternPointers(
                      pointers,
                      DataNodeQueryMessages
                          .EXPRESSION_DEFINING_A_LABEL_MUST_BE_BOOLEAN_ACTUAL_TYPE_S));
      Map<Symbol, Measure> refinedMeasures = null;
      for (Map.Entry<Symbol, Measure> entry : node.getMeasures().entrySet()) {
        Measure measure = entry.getValue();
        Type measureType = validatePatternPointers(measure.getExpressionAndValuePointers(), null);
        if (measureType != null && !VARIANT.equals(measureType)) {
          refineSymbol(entry.getKey(), measureType, true);
          if (refinedMeasures == null) {
            refinedMeasures = new LinkedHashMap<>(node.getMeasures());
          }
          refinedMeasures.put(
              entry.getKey(), new Measure(measure.getExpressionAndValuePointers(), measureType));
        } else if (refinedMeasures != null) {
          refinedMeasures.put(entry.getKey(), measure);
        }
      }
      if (refinedMeasures != null) {
        node.setMeasures(refinedMeasures);
      }
      return null;
    }

    @Override
    public Void visitAggregation(AggregationNode aggregationNode, Void ignored) {
      visitPlan(aggregationNode, null);
      aggregationNode
          .getAggregations()
          .forEach(
              (symbol, aggregation) -> {
                aggregation.getArguments().forEach(this::validateExpression);
                aggregation
                    .getFilter()
                    .ifPresent(
                        filter ->
                            validateBooleanType(
                                symbolType(filter),
                                DataNodeQueryMessages
                                    .EXCEPTION_CONDITION_MUST_BE_BOOLEAN_COLON_ARG_806C2960));
                aggregation
                    .getMask()
                    .ifPresent(
                        mask ->
                            validateBooleanType(
                                symbolType(mask),
                                DataNodeQueryMessages
                                    .EXCEPTION_CONDITION_MUST_BE_BOOLEAN_COLON_ARG_806C2960));
                refineValueTypedOutput(
                    symbol, aggregation.getResolvedFunction(), aggregation.getArguments());
                validateAggregate(aggregation);
              });
      for (Symbol groupingKey : aggregationNode.getGroupingKeys()) {
        VariantValidator.validateKey(symbolType(groupingKey), "GROUP BY");
      }
      // A variant column group key is materialized with its declared (refined) type by the
      // aggregation. Keep the input symbol marked as a physical variant column (it is read raw
      // below the node), and expose the materialized output through a new symbol so the operators
      // above the node see a typed column while the raw symbol stays untouched below.
      for (Symbol groupingKey : aggregationNode.getGroupingKeys()) {
        if (queryTypeProvider.isVariantColumnSymbol(groupingKey)
            && !materializedSymbols.contains(groupingKey)) {
          Type refinedType = symbolType(groupingKey);
          if (refinedType != null && !VARIANT.equals(refinedType)) {
            Symbol materializedKey =
                symbolAllocator.newSymbol(groupingKey.getName(), refinedType, "mat");
            symbolReplacements
                .computeIfAbsent(aggregationNode.getPlanNodeId(), id -> new HashMap<>())
                .put(groupingKey, materializedKey);
            materializedSymbols.add(groupingKey);
            // the response header uses the materialized output symbol after the replacement pass
            refinedSymbols.add(groupingKey);
            refinedSymbols.add(materializedKey);
          }
        }
      }
      return null;
    }

    @Override
    public Void visitWindowFunction(WindowNode windowNode, Void ignored) {
      visitPlan(windowNode, null);
      validateWindowSpecification(windowNode.getSpecification());
      windowNode
          .getWindowFunctions()
          .forEach(
              (symbol, function) -> {
                function.getArguments().forEach(this::validateExpression);
                refineValueTypedOutput(
                    symbol, function.getResolvedFunction(), function.getArguments());
                if (function.getResolvedFunction().getFunctionKind() == FunctionKind.AGGREGATE) {
                  validateAggregateFunction(
                      function.getResolvedFunction().getSignature().getName(),
                      argumentSymbolTypes(function.getArguments()));
                }
              });
      return null;
    }

    @Override
    public Void visitSort(SortNode sortNode, Void ignored) {
      visitPlan(sortNode, null);
      validateOrderingKeys(sortNode.getOrderingScheme(), "ORDER BY");
      return null;
    }

    @Override
    public Void visitStreamSort(StreamSortNode streamSortNode, Void ignored) {
      visitPlan(streamSortNode, null);
      validateOrderingKeys(streamSortNode.getOrderingScheme(), "ORDER BY");
      return null;
    }

    @Override
    public Void visitGroup(GroupNode groupNode, Void ignored) {
      visitPlan(groupNode, null);
      validateOrderingKeys(groupNode.getOrderingScheme(), "ORDER BY");
      return null;
    }

    @Override
    public Void visitTopK(TopKNode topKNode, Void ignored) {
      visitPlan(topKNode, null);
      validateOrderingKeys(topKNode.getOrderingScheme(), "ORDER BY");
      return null;
    }

    @Override
    public Void visitMergeSort(MergeSortNode mergeSortNode, Void ignored) {
      visitPlan(mergeSortNode, null);
      validateOrderingKeys(mergeSortNode.getOrderingScheme(), "ORDER BY");
      return null;
    }

    @Override
    public Void visitJoin(JoinNode joinNode, Void ignored) {
      visitPlan(joinNode, null);
      joinNode.getFilter().ifPresent(this::validatePredicate);
      for (JoinNode.EquiJoinClause criterion : joinNode.getCriteria()) {
        VariantValidator.validateKey(symbolType(criterion.getLeft()), "JOIN");
        VariantValidator.validateKey(symbolType(criterion.getRight()), "JOIN");
      }
      return null;
    }

    @Override
    public Void visitSemiJoin(SemiJoinNode semiJoinNode, Void ignored) {
      visitPlan(semiJoinNode, null);
      VariantValidator.validateKey(symbolType(semiJoinNode.getSourceJoinSymbol()), "JOIN");
      VariantValidator.validateKey(symbolType(semiJoinNode.getFilteringSourceJoinSymbol()), "JOIN");
      return null;
    }

    @Override
    public Void visitMarkDistinct(MarkDistinctNode markDistinctNode, Void ignored) {
      visitPlan(markDistinctNode, null);
      for (Symbol distinctSymbol : markDistinctNode.getDistinctSymbols()) {
        VariantValidator.validateKey(symbolType(distinctSymbol), "DISTINCT");
      }
      return null;
    }

    @Override
    public Void visitGapFill(GapFillNode gapFillNode, Void ignored) {
      visitPlan(gapFillNode, null);
      validateFillGroupingKeys(gapFillNode.getGapFillGroupingKeys());
      return null;
    }

    @Override
    public Void visitPreviousFill(PreviousFillNode previousFillNode, Void ignored) {
      visitPlan(previousFillNode, null);
      previousFillNode.getGroupingKeys().ifPresent(this::validateFillGroupingKeys);
      return null;
    }

    @Override
    public Void visitLinearFill(LinearFillNode linearFillNode, Void ignored) {
      visitPlan(linearFillNode, null);
      linearFillNode.getGroupingKeys().ifPresent(this::validateFillGroupingKeys);
      return null;
    }

    @Override
    public Void visitNextFill(NextFillNode nextFillNode, Void ignored) {
      visitPlan(nextFillNode, null);
      nextFillNode.getGroupingKeys().ifPresent(this::validateFillGroupingKeys);
      return null;
    }

    @Override
    public Void visitRowNumber(RowNumberNode rowNumberNode, Void ignored) {
      visitPlan(rowNumberNode, null);
      for (Symbol partitionSymbol : rowNumberNode.getPartitionBy()) {
        VariantValidator.validateKey(symbolType(partitionSymbol), "PARTITION BY");
      }
      return null;
    }

    @Override
    public Void visitTopKRanking(TopKRankingNode topKRankingNode, Void ignored) {
      visitPlan(topKRankingNode, null);
      validateWindowSpecification(topKRankingNode.getSpecification());
      return null;
    }

    /**
     * Validates the variant column keys and arguments of the operator once the symbol types are
     * refined: a VARIANT column without a resolvable superType stays as the VARIANT placeholder,
     * which cannot be used as a sort / join / group / hash key, and a refined superType must fit
     * the function family (see {@link VariantValidator}). The BE operators no longer perform these
     * checks themselves.
     */
    private void validateAggregate(AggregationNode.Aggregation aggregation) {
      List<Type> argumentTypes = argumentSymbolTypes(aggregation.getArguments());
      String functionName = aggregation.getResolvedFunction().getSignature().getName();
      validateAggregateFunction(functionName, argumentTypes);
      // DISTINCT aggregation keys and approx_count_distinct values are hashed by type, like GROUP
      // BY keys
      if (aggregation.isDistinct()
          || SqlConstant.APPROX_COUNT_DISTINCT.equalsIgnoreCase(functionName)) {
        List<Type> hashKeyTypes =
            aggregation.isDistinct()
                ? argumentTypes
                : argumentTypes.isEmpty() ? argumentTypes : argumentTypes.subList(0, 1);
        for (Type keyType : hashKeyTypes) {
          VariantValidator.validateKey(keyType, "DISTINCT");
        }
      }
    }

    /**
     * Validates an aggregate function after refinement: unresolved VARIANT arguments are rejected
     * by {@link VariantValidator}; refined argument families are validated by the regular metadata
     * lookup, like analyze. UDAFs own their dynamic VARIANT handling and are skipped.
     */
    private void validateAggregateFunction(String functionName, List<Type> argumentTypes) {
      VariantValidator.validateAggregate(functionName, argumentTypes);
      if (!TableBuiltinAggregationFunction.getBuiltInAggregateFunctionName()
          .contains(functionName.toLowerCase(Locale.ENGLISH))) {
        return;
      }
      context.getMetadata().getFunctionReturnType(functionName, argumentTypes);
    }

    private List<Type> argumentSymbolTypes(List<Expression> arguments) {
      List<Type> argumentTypes = new ArrayList<>(arguments.size());
      for (Expression argument : arguments) {
        argumentTypes.add(expressionType(argument));
      }
      return argumentTypes;
    }

    private void validatePredicate(Expression predicate) {
      validateExpression(
          predicate, DataNodeQueryMessages.WHERE_CLAUSE_MUST_EVALUATE_TO_A_BOOLEAN_ACTUAL_TYPE_S);
    }

    private void validateBooleanType(Type actualType, String message) {
      if (actualType == null || !BOOLEAN.equals(actualType)) {
        throw new SemanticException(
            String.format(message, actualType == null ? "null" : actualType.getDisplayName()));
      }
    }

    /**
     * Validates a MATCH_RECOGNIZE expression (DEFINE / MEASURES) and refines its assignment symbols
     * from their value pointers: a scalar pointer takes the refined type of its input symbol, and
     * an aggregate assignment takes the refined return type of the aggregate, instead of the
     * analyze-time VARIANT placeholder. Returns the refined type of the expression.
     */
    private Type validatePatternPointers(
        ExpressionAndValuePointers pointers, String booleanMessage) {
      // Resolve non-aggregate assignments first so aggregate arguments referencing them see the
      // refined types.
      for (ExpressionAndValuePointers.Assignment assignment : pointers.getAssignments()) {
        if (!(assignment.getValuePointer() instanceof AggregationValuePointer)) {
          refinePatternAssignment(assignment.getSymbol(), patternAssignmentType(assignment));
        }
      }
      for (ExpressionAndValuePointers.Assignment assignment : pointers.getAssignments()) {
        if (assignment.getValuePointer() instanceof AggregationValuePointer aggregationPointer) {
          refinePatternAssignment(
              assignment.getSymbol(), validatePatternAggregation(aggregationPointer));
        }
      }
      return validateExpression(pointers.getExpression(), booleanMessage);
    }

    private void refinePatternAssignment(Symbol symbol, Type type) {
      if (type != null && !VARIANT.equals(type) && typeProvider.isSymbolExist(symbol)) {
        symbolAllocator.setType(symbol, type);
      }
    }

    private Type patternAssignmentType(ExpressionAndValuePointers.Assignment assignment) {
      ValuePointer pointer = assignment.getValuePointer();
      if (pointer instanceof ScalarValuePointer scalarPointer) {
        Type inputType = symbolType(scalarPointer.getInputSymbol());
        // an unresolved VARIANT scalar pointer cannot be evaluated by the pattern computation
        VariantValidator.requireResolvedSuperType(inputType, "Pattern expression");
        return inputType;
      }
      if (pointer instanceof MatchNumberValuePointer) {
        return INT64;
      }
      if (pointer instanceof ClassifierValuePointer) {
        return STRING;
      }
      return symbolType(assignment.getSymbol());
    }

    /**
     * Validates the arguments and function of a pattern aggregate pointer and returns its refined
     * result type; raw-value aggregates keep their analyze-time type.
     */
    private Type validatePatternAggregation(AggregationValuePointer aggregationPointer) {
      String functionName = aggregationPointer.getFunction().getSignature().getName();
      List<Type> argumentTypes = new ArrayList<>(aggregationPointer.getArguments().size());
      for (Expression argument : aggregationPointer.getArguments()) {
        argumentTypes.add(validateExpression(argument));
      }
      validateAggregateFunction(functionName, argumentTypes);
      String lowerName = functionName.toLowerCase(Locale.ENGLISH);
      if (TableOperatorGenerator.isVariantUnrefinedAggregate(lowerName)
          || !TableBuiltinAggregationFunction.getBuiltInAggregateFunctionName()
              .contains(lowerName)) {
        return null;
      }
      // reuse the aggregation return type rules: value-type aggregates follow argument 0, the
      // others use their statically known result type
      return context.getMetadata().getFunctionReturnType(functionName, argumentTypes);
    }

    /**
     * A UNION / INTERSECT / EXCEPT maps each output to one input symbol per child. Branches that
     * refine to different types are rejected; branches with the same resolved logical type are
     * refined, and the output stays a physical VARIANT column only when every branch does.
     */
    private void refineSetOperationOutputs(SetOperationNode node) {
      String operationName =
          node.getClass().getSimpleName().replace("Node", "").toUpperCase(Locale.ENGLISH);
      List<Symbol> outputs = node.getOutputSymbols();
      for (int outputIndex = 0; outputIndex < outputs.size(); outputIndex++) {
        Symbol output = outputs.get(outputIndex);
        List<Symbol> inputs = node.getSymbolMapping().get(output);
        if (inputs.isEmpty()) {
          continue;
        }
        Type commonType = null;
        boolean physicalVariant = false;
        boolean samePhysicalType = true;
        for (Symbol input : inputs) {
          Type inputType = symbolType(input);
          // UNKNOWN (e.g. a NULL literal branch) combines with any type
          if (inputType == null || isUnknownType(inputType)) {
            continue;
          }
          boolean inputVariant = queryTypeProvider.isVariantColumnSymbol(input);
          if (commonType == null) {
            commonType = inputType;
            physicalVariant = inputVariant;
          } else {
            if (!commonType.equals(inputType)) {
              throw new SemanticException(
                  String.format(
                      DataNodeQueryMessages.COLUMN_D_IN_S_QUERY_HAS_INCOMPATIBLE_TYPES_S_S,
                      outputIndex + 1,
                      operationName,
                      commonType.getDisplayName(),
                      inputType.getDisplayName()));
            }
            samePhysicalType &= physicalVariant == inputVariant;
          }
        }
        if (commonType == null || !samePhysicalType) {
          queryTypeProvider.removeVariantColumnSymbol(output);
          continue;
        }
        if (!VARIANT.equals(commonType)) {
          refineSymbol(output, commonType, true);
        }
        if (physicalVariant) {
          queryTypeProvider.putVariantColumnSymbol(output);
        } else {
          queryTypeProvider.removeVariantColumnSymbol(output);
        }
      }
    }

    private void validateWindowSpecification(DataOrganizationSpecification specification) {
      for (Symbol partitionSymbol : specification.getPartitionBy()) {
        VariantValidator.validateKey(symbolType(partitionSymbol), "PARTITION BY");
      }
      specification
          .getOrderingScheme()
          .ifPresent(scheme -> validateOrderingKeys(scheme, "ORDER BY"));
    }

    private void validateOrderingKeys(OrderingScheme orderingScheme, String operation) {
      for (Symbol orderSymbol : orderingScheme.getOrderBy()) {
        VariantValidator.validateKey(symbolType(orderSymbol), operation);
      }
    }

    private void validateFillGroupingKeys(List<Symbol> groupingKeys) {
      for (Symbol key : groupingKeys) {
        VariantValidator.validateKey(symbolType(key), "FILL_GROUP");
      }
    }

    /**
     * Re-runs the analyze-time expression validation with the refined symbol types: operators,
     * function signatures, boolean contexts, LIKE and comparisons are checked by the regular
     * analyzer. What analyze cannot decide is an unresolved VARIANT placeholder (the analyzer lets
     * VARIANT through for later refinement); those are rejected here with the VARIANT-specific
     * error messages.
     */
    private Type validateExpression(Expression expression) {
      return validateExpression(expression, null);
    }

    private Type validateExpression(Expression expression, String booleanMessage) {
      Map<NodeRef<Expression>, Type> types = reanalyze(expression);
      validateExpressionTree(expression, types);
      Type expressionType = typeOf(types, expression);
      if (booleanMessage != null) {
        validateBooleanType(expressionType, booleanMessage);
      }
      return expressionType;
    }

    private Map<NodeRef<Expression>, Type> reanalyze(Expression expression) {
      ExpressionAnalyzer analyzer =
          ExpressionAnalyzer.createWithoutSubqueries(
              context.getMetadata(),
              context.getQueryContext(),
              ACCESS_CONTROL,
              session,
              currentTypeProvider,
              context.getAnalysis().getParameters(),
              node ->
                  new SemanticException(
                      DataNodeQueryMessages
                          .EXCEPTION_CONSTANT_EXPRESSION_CANNOT_CONTAIN_A_SUBQUERY_60319D92),
              context.warningCollector());
      Scope scope =
          Scope.builder().withRelationType(RelationId.anonymous(), new RelationType()).build();
      try {
        analyzer.analyze(expression, scope);
      } catch (IllegalArgumentException e) {
        throw new SemanticException(e.getMessage());
      }
      return analyzer.getExpressionTypes();
    }

    private void validateExpressionTree(
        Expression expression, Map<NodeRef<Expression>, Type> types) {
      for (Node child : expression.getChildren()) {
        if (child instanceof Expression childExpression) {
          validateExpressionTree(childExpression, types);
        }
      }
      if (expression instanceof FunctionCall functionCall) {
        List<Type> argumentTypes = new ArrayList<>(functionCall.getArguments().size());
        for (Expression argument : functionCall.getArguments()) {
          argumentTypes.add(typeOf(types, argument));
        }
        VariantValidator.validateScalar(functionCall.getName().getSuffix(), argumentTypes);
      } else if (expression instanceof LikePredicate likePredicate) {
        validateLikeType(typeOf(types, likePredicate.getValue()));
        validateLikeType(typeOf(types, likePredicate.getPattern()));
        likePredicate.getEscape().ifPresent(e -> validateLikeType(typeOf(types, e)));
      } else if (expression instanceof IfExpression ifExpression) {
        validateBooleanType(
            typeOf(types, ifExpression.getCondition()),
            DataNodeQueryMessages.EXCEPTION_CONDITION_MUST_BE_BOOLEAN_COLON_ARG_806C2960);
      } else if (expression instanceof SearchedCaseExpression caseExpression) {
        for (WhenClause whenClause : caseExpression.getWhenClauses()) {
          validateBooleanType(
              typeOf(types, whenClause.getOperand()),
              DataNodeQueryMessages.EXCEPTION_WHEN_CLAUSE_OPERAND_MUST_BE_BOOLEAN_ARG_16BDCAFD);
        }
      } else if (expression instanceof NotExpression notExpression) {
        validateBooleanType(
            typeOf(types, notExpression.getValue()),
            DataNodeQueryMessages.EXCEPTION_CONDITION_MUST_BE_BOOLEAN_COLON_ARG_806C2960);
      } else if (expression instanceof LogicalExpression logicalExpression) {
        for (Expression term : logicalExpression.getTerms()) {
          validateBooleanType(
              typeOf(types, term),
              DataNodeQueryMessages.EXCEPTION_CONDITION_MUST_BE_BOOLEAN_COLON_ARG_806C2960);
        }
      } else if (expression instanceof ComparisonExpression comparison) {
        requireResolvedType(typeOf(types, comparison.getLeft()), "Comparison");
        requireResolvedType(typeOf(types, comparison.getRight()), "Comparison");
      } else if (expression instanceof BetweenPredicate between) {
        requireResolvedType(typeOf(types, between.getValue()), "BETWEEN");
        requireResolvedType(typeOf(types, between.getMin()), "BETWEEN");
        requireResolvedType(typeOf(types, between.getMax()), "BETWEEN");
      } else if (expression instanceof InPredicate inPredicate) {
        if (inPredicate.getValueList() instanceof InListExpression inList) {
          requireResolvedType(typeOf(types, inPredicate.getValue()), "IN");
          for (Expression item : inList.getValues()) {
            requireResolvedType(typeOf(types, item), "IN");
          }
        }
      } else if (expression instanceof ArithmeticBinaryExpression arithmetic) {
        requireResolvedType(typeOf(types, arithmetic.getLeft()), "Arithmetic expression");
        requireResolvedType(typeOf(types, arithmetic.getRight()), "Arithmetic expression");
      } else if (expression instanceof ArithmeticUnaryExpression unary) {
        requireResolvedType(typeOf(types, unary.getValue()), "Arithmetic expression");
      }
    }

    private Type typeOf(Map<NodeRef<Expression>, Type> types, Expression expression) {
      Type type = types.get(NodeRef.of(expression));
      return type != null ? type : expressionType(expression);
    }

    private void validateLikeType(Type type) {
      VariantValidator.validateLike(type);
    }

    private void requireResolvedType(Type type, String expressionKind) {
      if (type != null && isVariantType(type)) {
        VariantValidator.requireResolvedSuperType(type, expressionKind);
      }
    }

    @Override
    public Void visitOutput(OutputNode outputNode, Void ignored) {
      visitPlan(outputNode, null);
      refineOutputHeader(outputNode);
      return null;
    }

    @Override
    public Void visitTableFunctionProcessor(TableFunctionProcessorNode node, Void ignored) {
      visitPlan(node, null);
      refineTableFunction(node);
      return null;
    }

    /**
     * Re-runs the table function analysis with the refined types of the required VARIANT columns,
     * so the derived proper output types and the type properties in the handle follow the column
     * superType. Pass-through columns take no part in the computation and keep VARIANT.
     */
    private void refineTableFunction(TableFunctionProcessorNode node) {
      // Table UDFs are the user-facing boundary for VARIANT. Their analyze() method must keep
      // seeing Type.VARIANT and decide its own dynamic-value semantics; only built-in SQL
      // operators are refined to the column superType.
    }

    /**
     * Refines the symbol type of each VARIANT column with a resolvable superType. The scan
     * assignment keeps the VARIANT column schema: the scan operator still outputs a VariantColumn
     * (each value keeps its row-level type), and the refined symbol type is the declared type the
     * operators reading the column use (transformers through widening getters, comparators, the
     * predicate-to-filter conversion).
     */
    private void refineScan(DeviceTableScanNode scanNode) {
      Map<String, Type> superTypes = new HashMap<>();
      for (VariantColumnSummary summary : scanNode.getVariantColumnSummaries()) {
        if (summary.getSuperType() != null) {
          superTypes.put(summary.getColumnName(), summary.getSuperType());
        }
      }
      if (superTypes.isEmpty()) {
        return;
      }
      for (Map.Entry<Symbol, ColumnSchema> entry : scanNode.getAssignments().entrySet()) {
        ColumnSchema schema = entry.getValue();
        if (!TsTableColumnCategory.FIELD.equals(schema.getColumnCategory())
            || !VARIANT.equals(schema.getType())) {
          continue;
        }
        // the scan keeps outputting a VariantColumn for this symbol
        queryTypeProvider.putVariantColumnSymbol(entry.getKey());
        Type superType = superTypes.get(schema.getName());
        if (superType != null && typeProvider.isSymbolExist(entry.getKey())) {
          symbolAllocator.setType(entry.getKey(), superType);
        }
      }
    }

    /**
     * Re-infers placeholder-typed projections from the already refined inputs; a pass-through
     * {@link SymbolReference} mirrors the refined input type.
     */
    private void refineProject(ProjectNode projectNode, Map<Symbol, Type> inferredTypes) {
      projectNode
          .getAssignments()
          .getMap()
          .forEach(
              (symbol, expression) -> {
                if (!VARIANT.equals(symbolType(symbol))) {
                  return;
                }
                if (expression instanceof SymbolReference reference) {
                  // an alias is not a computed output, so the response header keeps its analyzed
                  // VARIANT type
                  Symbol source = Symbol.from(reference);
                  if (queryTypeProvider.isVariantColumnSymbol(source)
                      && !materializedSymbols.contains(source)) {
                    // the alias passes the variant column through
                    queryTypeProvider.putVariantColumnSymbol(symbol);
                  }
                  refineSymbol(symbol, symbolType(source), false);
                } else {
                  refineSymbol(symbol, inferredTypes.get(symbol), true);
                }
              });
    }

    /** Refines a value-type aggregate output (also as window function) to argument 0's type. */
    private void refineValueTypedOutput(
        Symbol symbol, ResolvedFunction function, List<Expression> arguments) {
      if (!VARIANT.equals(symbolType(symbol))
          || !VALUE_TYPE_AGGREGATES.contains(
              function.getSignature().getName().toLowerCase(Locale.ENGLISH))
          || arguments.isEmpty()
          || !(arguments.get(0) instanceof SymbolReference reference)) {
        return;
      }
      refineSymbol(symbol, symbolType(Symbol.from(reference)), true);
    }

    /** Replaces a placeholder VARIANT symbol type with {@code refinedType}. */
    private void refineSymbol(Symbol symbol, Type refinedType, boolean updateHeader) {
      if (refinedType == null || VARIANT.equals(refinedType)) {
        return;
      }
      symbolAllocator.setType(symbol, refinedType);
      if (updateHeader) {
        refinedSymbols.add(symbol);
      }
    }

    /** Refreshes the response dataset header types of refined output columns. */
    private void refineOutputHeader(OutputNode outputNode) {
      DatasetHeader header = context.getAnalysis().getRespDatasetHeader();
      if (header == null || refinedSymbols.isEmpty()) {
        return;
      }
      List<Symbol> outputSymbols = outputNode.getOutputSymbols();
      List<ColumnHeader> columnHeaders = header.getColumnHeaders();
      for (int i = 0; i < outputSymbols.size() && i < columnHeaders.size(); i++) {
        Symbol symbol = outputSymbols.get(i);
        Type refinedType = symbolType(symbol);
        if (refinedSymbols.contains(symbol)
            && refinedType != null
            && !VARIANT.equals(refinedType)) {
          header.updateColumnType(i, InternalTypeManager.getTSDataType(refinedType));
        }
      }
    }

    private Type symbolType(Symbol symbol) {
      return currentTypeProvider.isSymbolExist(symbol)
          ? currentTypeProvider.getTableModelType(symbol)
          : null;
    }

    private Type expressionType(Expression expression) {
      return expression instanceof SymbolReference reference
          ? symbolType(Symbol.from(reference))
          : inferType(expression);
    }

    private Type inferType(Expression expression) {
      // the validated symbol types prove the expression invalid: report the analyzer's error here
      try {
        return typeAnalyzer.getType(session, currentTypeProvider, expression);
      } catch (IllegalArgumentException e) {
        throw new SemanticException(e.getMessage());
      }
    }
  }
}
