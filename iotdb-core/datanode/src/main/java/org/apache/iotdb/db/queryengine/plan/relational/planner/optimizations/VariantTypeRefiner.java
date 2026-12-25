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
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.VariantColumnSummary;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.OutputNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ProjectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.commons.queryengine.plan.relational.type.InternalTypeManager;
import org.apache.iotdb.commons.schema.column.ColumnHeader;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.plan.analyze.TypeProvider;
import org.apache.iotdb.db.queryengine.plan.relational.planner.IrTypeAnalyzer;
import org.apache.iotdb.db.queryengine.plan.relational.planner.PlannerContext;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolAllocator;

import org.apache.tsfile.read.common.type.Type;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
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
 *   <li>refines the scan column schema and symbol type of each VARIANT column with a resolvable
 *       superType, so the pushed-down predicate converts to the superType-corresponding typed
 *       TsFile Filter on the BE and expression transformers read the VariantColumn through the
 *       superType getters;
 *   <li>re-infers placeholder-typed project expressions bottom-up from the refined inputs and
 *       writes the refined output types into the TypeProvider ({@link SymbolAllocator});
 *   <li>refines the output of value-type aggregations (MIN/MAX/EXTREME/PERCENTILE/
 *       APPROX_PERCENTILE) to the argument superType (first/last/mode/*_by keep the raw VARIANT
 *       value and stay VARIANT);
 *   <li>updates the response dataset header of refined output columns.
 * </ol>
 *
 * <p>Columns without a usable superType (mixed families, unresolved device types) stay VARIANT and
 * are rejected by the BE at operator build time. Plans without any refinable VARIANT column pass
 * through untouched, so pure scalar queries keep their plan byte-for-byte.
 */
public class VariantTypeRefiner implements PlanOptimizer {

  /**
   * Aggregates whose result is a value of the input column type (argument 0), so the output symbol
   * type follows the refined superType of that argument.
   */
  private static final Set<String> VALUE_TYPE_AGGREGATES =
      Set.of(
          SqlConstant.MIN,
          SqlConstant.MAX,
          SqlConstant.EXTREME,
          SqlConstant.PERCENTILE,
          SqlConstant.APPROX_PERCENTILE);

  private final PlannerContext plannerContext;
  private final IrTypeAnalyzer typeAnalyzer;

  public VariantTypeRefiner(PlannerContext plannerContext, IrTypeAnalyzer typeAnalyzer) {
    this.plannerContext = requireNonNull(plannerContext);
    this.typeAnalyzer = requireNonNull(typeAnalyzer);
  }

  @Override
  public PlanNode optimize(PlanNode plan, Context context) {
    // Front pruning: plans without a VARIANT scan column carrying a superType skip refinement.
    if (!hasRefinableVariantColumn(plan)) {
      return plan;
    }
    new Refiner(context).refineTree(plan);
    return plan;
  }

  private static boolean hasRefinableVariantColumn(PlanNode node) {
    if (node instanceof TableScanNode scanNode) {
      for (VariantColumnSummary summary : scanNode.getVariantColumnSummaries()) {
        if (summary.getSuperType() != null) {
          return true;
        }
      }
    }
    for (PlanNode child : node.getChildren()) {
      if (hasRefinableVariantColumn(child)) {
        return true;
      }
    }
    return false;
  }

  private final class Refiner {

    private final PlanOptimizer.Context context;
    private final SessionInfo session;
    private final SymbolAllocator symbolAllocator;
    private final TypeProvider typeProvider;

    // Output symbols of computed expressions whose type was re-inferred; raw VARIANT column
    // outputs keep the analyzed VARIANT type in the response header.
    private final Set<Symbol> refinedSymbols = new HashSet<>();

    private Refiner(PlanOptimizer.Context context) {
      this.context = context;
      this.session = context.sessionInfo();
      this.symbolAllocator = context.getSymbolAllocator();
      this.typeProvider = symbolAllocator.getTypes();
    }

    private void refineTree(PlanNode node) {
      for (PlanNode child : node.getChildren()) {
        refineTree(child);
      }
      if (node instanceof TableScanNode scanNode) {
        refineScan(scanNode);
      } else if (node instanceof ProjectNode projectNode) {
        refineProject(projectNode);
      } else if (node instanceof AggregationNode aggregationNode) {
        refineAggregation(aggregationNode);
      } else if (node instanceof OutputNode outputNode) {
        refineOutputHeader(outputNode);
      }
    }

    /**
     * Refines the scan assignments of VARIANT columns with a known superType. This both updates the
     * symbol type registered in the TypeProvider and lets the BE pushdown filter conversion read
     * the superType from the column schema, producing the typed TsFile Filter directly.
     */
    private void refineScan(TableScanNode scanNode) {
      List<VariantColumnSummary> summaries = scanNode.getVariantColumnSummaries();
      if (summaries.isEmpty()) {
        return;
      }
      Map<String, Type> superTypes = new HashMap<>(summaries.size());
      for (VariantColumnSummary summary : summaries) {
        if (summary.getSuperType() != null) {
          superTypes.put(summary.getColumnName(), summary.getSuperType());
        }
      }
      if (superTypes.isEmpty()) {
        return;
      }

      Map<Symbol, ColumnSchema> assignments = scanNode.getAssignments();
      Map<Symbol, ColumnSchema> refinedAssignments = new LinkedHashMap<>(assignments);
      boolean changed = false;
      for (Map.Entry<Symbol, ColumnSchema> entry : assignments.entrySet()) {
        ColumnSchema schema = entry.getValue();
        if (!TsTableColumnCategory.FIELD.equals(schema.getColumnCategory())
            || !VARIANT.equals(schema.getType())) {
          continue;
        }
        Type superType = superTypes.get(schema.getName());
        if (superType == null) {
          continue;
        }
        refinedAssignments.put(
            entry.getKey(),
            new ColumnSchema(
                schema.getName(), superType, schema.isHidden(), TsTableColumnCategory.FIELD));
        if (typeProvider.isSymbolExist(entry.getKey())) {
          symbolAllocator.setType(entry.getKey(), superType);
        }
        changed = true;
      }
      if (changed) {
        scanNode.setAssignments(refinedAssignments);
      }
    }

    /**
     * Re-infers placeholder-typed projections from the already refined inputs. A pass-through
     * {@link SymbolReference} to a VARIANT column already carries the refined symbol type and needs
     * no re-inference.
     */
    private void refineProject(ProjectNode projectNode) {
      for (Map.Entry<Symbol, Expression> entry : projectNode.getAssignments().getMap().entrySet()) {
        Symbol symbol = entry.getKey();
        Type currentType = symbolType(symbol);
        if (!VARIANT.equals(currentType)) {
          continue;
        }
        Expression expression = entry.getValue();
        if (expression instanceof SymbolReference) {
          // Alias of a refined symbol mirrors the input type; raw VARIANT column outputs keep
          // their analyzed VARIANT type in the response header (not added to refinedSymbols).
          Type inputType = symbolType(Symbol.from((SymbolReference) expression));
          if (inputType != null && !VARIANT.equals(inputType)) {
            symbolAllocator.setType(symbol, inputType);
          }
          continue;
        }
        Type refinedType = inferType(expression);
        if (refinedType == null || VARIANT.equals(refinedType) || refinedType.equals(currentType)) {
          continue;
        }
        symbolAllocator.setType(symbol, refinedType);
        refinedSymbols.add(symbol);
      }
    }

    /**
     * Aggregates whose result is a value of the input column's type (MIN/MAX/EXTREME/PERCENTILE/
     * APPROX_PERCENTILE) output the superType of the input column, so a placeholder VARIANT output
     * is replaced by the refined argument type. first/last/mode/*_by keep the raw VARIANT value and
     * stay VARIANT.
     */
    private void refineAggregation(AggregationNode aggregationNode) {
      for (Map.Entry<Symbol, AggregationNode.Aggregation> entry :
          aggregationNode.getAggregations().entrySet()) {
        Symbol symbol = entry.getKey();
        Type currentType = symbolType(symbol);
        if (!VARIANT.equals(currentType)) {
          continue;
        }
        AggregationNode.Aggregation aggregation = entry.getValue();
        String functionName = aggregation.getResolvedFunction().getSignature().getName();
        if (!VALUE_TYPE_AGGREGATES.contains(functionName.toLowerCase(Locale.ENGLISH))) {
          continue;
        }
        Expression argument = aggregation.getArguments().get(0);
        if (!(argument instanceof SymbolReference)) {
          continue;
        }
        Type argumentType = symbolType(Symbol.from(argument));
        if (argumentType == null || VARIANT.equals(argumentType)) {
          continue;
        }
        symbolAllocator.setType(symbol, argumentType);
        refinedSymbols.add(symbol);
      }
    }

    /** Refreshes the response dataset header types of computed output columns. */
    private void refineOutputHeader(OutputNode outputNode) {
      if (refinedSymbols.isEmpty()) {
        return;
      }
      DatasetHeader header = context.getAnalysis().getRespDatasetHeader();
      if (header == null) {
        return;
      }
      List<Symbol> outputSymbols = outputNode.getOutputSymbols();
      List<ColumnHeader> columnHeaders = header.getColumnHeaders();
      for (int i = 0; i < outputSymbols.size() && i < columnHeaders.size(); i++) {
        Symbol symbol = outputSymbols.get(i);
        if (!refinedSymbols.contains(symbol)) {
          continue;
        }
        Type refinedType = symbolType(symbol);
        if (refinedType == null || VARIANT.equals(refinedType)) {
          continue;
        }
        header.updateColumnType(i, InternalTypeManager.getTSDataType(refinedType));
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
