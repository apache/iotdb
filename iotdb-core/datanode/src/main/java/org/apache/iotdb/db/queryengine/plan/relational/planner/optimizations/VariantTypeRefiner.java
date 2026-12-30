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

import org.apache.iotdb.calc.utils.constant.SqlConstant;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.TableScanNode;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ResolvedFunction;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.VariantColumnSummary;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.OutputNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ProjectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TableFunctionProcessorNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.WindowNode;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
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
 *   <li>updates the response dataset header of refined output columns.
 * </ol>
 *
 * <p>Columns without a usable superType stay VARIANT and are rejected by the BE at operator build
 * time; plans without any VARIANT column (flagged in {@code MPPQueryContext} by the index scan) are
 * skipped.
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
      return null;
    }

    @Override
    public Void visitAggregation(AggregationNode aggregationNode, Void ignored) {
      visitPlan(aggregationNode, null);
      aggregationNode
          .getAggregations()
          .forEach(
              (symbol, aggregation) ->
                  refineValueTypedOutput(
                      symbol, aggregation.getResolvedFunction(), aggregation.getArguments()));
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
      windowNode
          .getWindowFunctions()
          .forEach(
              (symbol, function) ->
                  refineValueTypedOutput(
                      symbol, function.getResolvedFunction(), function.getArguments()));
      return null;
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
