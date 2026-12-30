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

import org.apache.iotdb.calc.plan.planner.VariantOperatorValidator;
import org.apache.iotdb.calc.utils.constant.SqlConstant;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.TableScanNode;
import org.apache.iotdb.commons.queryengine.plan.relational.function.FunctionKind;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ResolvedFunction;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.VariantColumnSummary;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.DataOrganizationSpecification;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.OrderingScheme;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.FilterNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.GapFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.GroupNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.JoinNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.LinearFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.MarkDistinctNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.MergeSortNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.NextFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.OutputNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.PreviousFillNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ProjectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.RowNumberNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.SemiJoinNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.SortNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.StreamSortNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TableFunctionProcessorNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TopKNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TopKRankingNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.WindowNode;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FunctionCall;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Node;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.commons.queryengine.plan.relational.type.InternalTypeManager;
import org.apache.iotdb.commons.schema.column.ColumnHeader;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.commons.udf.utils.UDFDataTypeTransformer;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.plan.analyze.TypeProvider;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.PlanVisitor;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.tablefunction.TableArgumentAnalysis;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.tablefunction.TableFunctionInvocationAnalysis;
import org.apache.iotdb.db.queryengine.plan.relational.planner.IrTypeAnalyzer;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolAllocator;
import org.apache.iotdb.udf.api.exception.UDFException;
import org.apache.iotdb.udf.api.relational.table.TableFunctionAnalysis;
import org.apache.iotdb.udf.api.relational.table.argument.Argument;
import org.apache.iotdb.udf.api.relational.table.argument.DescribedSchema;
import org.apache.iotdb.udf.api.relational.table.argument.TableArgument;

import org.apache.tsfile.read.common.type.Type;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static java.util.Objects.requireNonNull;
import static org.apache.tsfile.read.common.type.VariantType.VARIANT;

/**
 * Re-infers the output types of expressions that consume VARIANT columns from the column superType
 * accumulated by fetchSchema (recorded as {@link VariantColumnSummary} on the {@link TableScanNode}
 * by PushPredicateIntoTableScan).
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
 *   <li>validates the variant column keys and function arguments ({@link
 *       VariantOperatorValidator}): a VARIANT column without a resolvable superType cannot be a
 *       sort / join / group / hash key, and a refined superType must fit the function family;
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

  private final IrTypeAnalyzer typeAnalyzer;

  public VariantTypeRefiner(IrTypeAnalyzer typeAnalyzer) {
    this.typeAnalyzer = requireNonNull(typeAnalyzer);
  }

  @Override
  public PlanNode optimize(PlanNode plan, Context context) {
    if (context.getQueryContext().hasVariantColumn()) {
      plan.accept(new Refiner(context), null);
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

    // Computed outputs whose type was re-inferred; raw VARIANT column outputs are not included
    // and keep their analyzed VARIANT type in the response header.
    private final Set<Symbol> refinedSymbols = new HashSet<>();

    private Refiner(PlanOptimizer.Context context) {
      this.context = context;
      this.session = context.sessionInfo();
      this.symbolAllocator = context.getSymbolAllocator();
      this.typeProvider = symbolAllocator.getTypes();
      this.queryTypeProvider = context.getQueryContext().getTypeProvider();
    }

    @Override
    public Void visitPlan(PlanNode node, Void ignored) {
      node.getChildren().forEach(child -> child.accept(this, null));
      return null;
    }

    @Override
    public Void visitTableScan(TableScanNode scanNode, Void ignored) {
      refineScan(scanNode);
      return null;
    }

    @Override
    public Void visitProject(ProjectNode projectNode, Void ignored) {
      visitPlan(projectNode, null);
      refineProject(projectNode);
      projectNode.getAssignments().getMap().values().forEach(this::validateScalarFunctions);
      return null;
    }

    @Override
    public Void visitFilter(FilterNode filterNode, Void ignored) {
      visitPlan(filterNode, null);
      validateScalarFunctions(filterNode.getPredicate());
      return null;
    }

    @Override
    public Void visitAggregation(AggregationNode aggregationNode, Void ignored) {
      visitPlan(aggregationNode, null);
      aggregationNode
          .getAggregations()
          .forEach(
              (symbol, aggregation) -> {
                refineValueTypedOutput(
                    symbol, aggregation.getResolvedFunction(), aggregation.getArguments());
                validateAggregate(aggregation);
              });
      for (Symbol groupingKey : aggregationNode.getGroupingKeys()) {
        VariantOperatorValidator.validateKey(symbolType(groupingKey), "GROUP BY");
      }
      // a variant column group key is materialized with its declared (refined) type, so the
      // response header follows the superType like the other computed outputs
      for (Symbol groupingKey : aggregationNode.getGroupingKeys()) {
        if (queryTypeProvider.isVariantColumnSymbol(groupingKey)) {
          refinedSymbols.add(groupingKey);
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
                refineValueTypedOutput(
                    symbol, function.getResolvedFunction(), function.getArguments());
                if (function.getResolvedFunction().getFunctionKind() == FunctionKind.AGGREGATE) {
                  VariantOperatorValidator.validateAggregate(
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
      for (JoinNode.EquiJoinClause criterion : joinNode.getCriteria()) {
        VariantOperatorValidator.validateKey(symbolType(criterion.getLeft()), "JOIN");
        VariantOperatorValidator.validateKey(symbolType(criterion.getRight()), "JOIN");
      }
      return null;
    }

    @Override
    public Void visitSemiJoin(SemiJoinNode semiJoinNode, Void ignored) {
      visitPlan(semiJoinNode, null);
      VariantOperatorValidator.validateKey(symbolType(semiJoinNode.getSourceJoinSymbol()), "JOIN");
      VariantOperatorValidator.validateKey(
          symbolType(semiJoinNode.getFilteringSourceJoinSymbol()), "JOIN");
      return null;
    }

    @Override
    public Void visitMarkDistinct(MarkDistinctNode markDistinctNode, Void ignored) {
      visitPlan(markDistinctNode, null);
      for (Symbol distinctSymbol : markDistinctNode.getDistinctSymbols()) {
        VariantOperatorValidator.validateKey(symbolType(distinctSymbol), "DISTINCT");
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
        VariantOperatorValidator.validateKey(symbolType(partitionSymbol), "PARTITION BY");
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
     * the function family (see {@link VariantOperatorValidator}). The BE operators no longer
     * perform these checks themselves.
     */
    private void validateAggregate(AggregationNode.Aggregation aggregation) {
      List<Type> argumentTypes = argumentSymbolTypes(aggregation.getArguments());
      String functionName = aggregation.getResolvedFunction().getSignature().getName();
      VariantOperatorValidator.validateAggregate(functionName, argumentTypes);
      // DISTINCT aggregation keys and approx_count_distinct values are hashed by type, like GROUP
      // BY keys
      if (aggregation.isDistinct() || "approx_count_distinct".equalsIgnoreCase(functionName)) {
        List<Type> hashKeyTypes =
            aggregation.isDistinct()
                ? argumentTypes
                : argumentTypes.isEmpty() ? argumentTypes : argumentTypes.subList(0, 1);
        for (Type keyType : hashKeyTypes) {
          VariantOperatorValidator.validateKey(keyType, "DISTINCT");
        }
      }
    }

    private List<Type> argumentSymbolTypes(List<Expression> arguments) {
      List<Type> argumentTypes = new ArrayList<>(arguments.size());
      for (Expression argument : arguments) {
        argumentTypes.add(
            argument instanceof SymbolReference ? symbolType(Symbol.from(argument)) : null);
      }
      return argumentTypes;
    }

    private void validateWindowSpecification(DataOrganizationSpecification specification) {
      for (Symbol partitionSymbol : specification.getPartitionBy()) {
        VariantOperatorValidator.validateKey(symbolType(partitionSymbol), "PARTITION BY");
      }
      specification
          .getOrderingScheme()
          .ifPresent(scheme -> validateOrderingKeys(scheme, "ORDER BY"));
    }

    private void validateOrderingKeys(OrderingScheme orderingScheme, String operation) {
      for (Symbol orderSymbol : orderingScheme.getOrderBy()) {
        VariantOperatorValidator.validateKey(symbolType(orderSymbol), operation);
      }
    }

    private void validateFillGroupingKeys(List<Symbol> groupingKeys) {
      for (Symbol key : groupingKeys) {
        VariantOperatorValidator.validateKey(symbolType(key), "FILL_GROUP");
      }
    }

    /** Validates the scalar function arguments of an expression tree (e.g. {@code sin(v)}). */
    private void validateScalarFunctions(Expression expression) {
      if (expression instanceof FunctionCall functionCall) {
        VariantOperatorValidator.validateScalar(
            functionCall.getName().getSuffix(), argumentSymbolTypes(functionCall.getArguments()));
      }
      for (Node child : expression.getChildren()) {
        if (child instanceof Expression childExpression) {
          validateScalarFunctions(childExpression);
        }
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
      TableFunctionInvocationAnalysis invocation =
          context.getAnalysis().getTableFunctionNodeAnalysis(node.getPlanNodeId());
      if (invocation == null) {
        return;
      }
      Map<String, Argument> refinedArguments = refineTableFunctionArguments(invocation, node);
      if (refinedArguments == null) {
        return;
      }
      TableFunctionAnalysis analysis;
      try {
        analysis = context.getMetadata().getTableFunction(node.getName()).analyze(refinedArguments);
      } catch (UDFException e) {
        throw new SemanticException(e.getMessage());
      }
      analysis
          .getProperColumnSchema()
          .ifPresent(
              schema -> {
                List<DescribedSchema.Field> fields = schema.getFields();
                List<Symbol> properOutputs = node.getProperOutputs();
                for (int i = 0; i < properOutputs.size() && i < fields.size(); i++) {
                  refineSymbol(
                      properOutputs.get(i),
                      UDFDataTypeTransformer.transformUDFDataTypeToReadType(
                          fields.get(i).getType()),
                      true);
                }
              });
      node.setTableFunctionHandle(analysis.getTableFunctionHandle());
    }

    /**
     * Replaces the VARIANT placeholder of a required table argument field with the UDF type of its
     * refined superType; returns null when no field is refined.
     */
    private Map<String, Argument> refineTableFunctionArguments(
        TableFunctionInvocationAnalysis invocation, TableFunctionProcessorNode node) {
      Map<String, Argument> refined = new HashMap<>(invocation.getPassedArguments().size());
      boolean changed = false;
      int offset = 0;
      // table arguments in declaration order, matching the flattened required symbols
      for (TableArgumentAnalysis tableArgumentAnalysis : invocation.getTableArgumentAnalyses()) {
        String argumentName = tableArgumentAnalysis.getArgumentName();
        List<Integer> requiredIndexes = requiredColumnIndexes(invocation, argumentName);
        if (!(invocation.getPassedArguments().get(argumentName)
            instanceof TableArgument tableArgument)) {
          continue;
        }
        List<org.apache.iotdb.udf.api.type.Type> fieldTypes =
            new ArrayList<>(tableArgument.getFieldTypes());
        boolean fieldChanged = false;
        for (int j = 0; j < requiredIndexes.size(); j++) {
          int fieldIndex = requiredIndexes.get(j);
          int symbolIndex = offset + j;
          if (fieldTypes.get(fieldIndex) != org.apache.iotdb.udf.api.type.Type.VARIANT
              || symbolIndex >= node.getRequiredSymbols().size()) {
            continue;
          }
          Type refinedType = symbolType(node.getRequiredSymbols().get(symbolIndex));
          if (refinedType == null || VARIANT.equals(refinedType)) {
            continue;
          }
          fieldTypes.set(
              fieldIndex, UDFDataTypeTransformer.transformReadTypeToUDFDataType(refinedType));
          fieldChanged = true;
        }
        offset += requiredIndexes.size();
        changed |= fieldChanged;
        refined.put(
            argumentName,
            fieldChanged
                ? new TableArgument(
                    tableArgument.getFieldNames(),
                    fieldTypes,
                    tableArgument.getPartitionBy(),
                    tableArgument.getOrderBy(),
                    tableArgument.isRowSemantics())
                : tableArgument);
      }
      for (Map.Entry<String, Argument> entry : invocation.getPassedArguments().entrySet()) {
        if (!(entry.getValue() instanceof TableArgument)) {
          refined.put(entry.getKey(), entry.getValue());
        }
      }
      return changed ? refined : null;
    }

    private static List<Integer> requiredColumnIndexes(
        TableFunctionInvocationAnalysis invocation, String argumentName) {
      List<Integer> indexes = invocation.getRequiredColumns().get(argumentName);
      return indexes == null ? List.of() : indexes;
    }

    /**
     * Refines the symbol type of each VARIANT column with a resolvable superType. The scan
     * assignment keeps the VARIANT column schema: the scan operator still outputs a VariantColumn
     * (each value keeps its row-level type), and the refined symbol type is the declared type the
     * operators reading the column use (transformers through widening getters, comparators, the
     * predicate-to-filter conversion).
     */
    private void refineScan(TableScanNode scanNode) {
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
    private void refineProject(ProjectNode projectNode) {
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
                  if (queryTypeProvider.isVariantColumnSymbol(source)) {
                    // the alias passes the variant column through
                    queryTypeProvider.putVariantColumnSymbol(symbol);
                  }
                  refineSymbol(symbol, symbolType(source), false);
                } else {
                  refineSymbol(symbol, inferType(expression), true);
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
      return typeProvider.isSymbolExist(symbol) ? typeProvider.getTableModelType(symbol) : null;
    }

    private Type inferType(Expression expression) {
      try {
        return typeAnalyzer.getType(session, typeProvider, expression);
      } catch (SemanticException e) {
        // The superType proves the expression invalid; keep the placeholder so the BE validator
        // rejects it at operator build time with its own message.
        return null;
      }
    }
  }
}
