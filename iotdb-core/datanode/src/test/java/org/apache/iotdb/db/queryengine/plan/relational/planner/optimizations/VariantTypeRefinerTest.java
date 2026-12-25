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

import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.relational.function.BoundSignature;
import org.apache.iotdb.commons.queryengine.plan.relational.function.FunctionId;
import org.apache.iotdb.commons.queryengine.plan.relational.function.FunctionKind;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.FunctionNullability;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.QualifiedObjectName;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ResolvedFunction;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.VariantColumnSummary;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Assignments;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.OutputNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ProjectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ArithmeticBinaryExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.commons.queryengine.plan.relational.type.InternalTypeManager;
import org.apache.iotdb.commons.schema.column.ColumnHeader;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.execution.warnings.WarningCollector;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.Analysis;
import org.apache.iotdb.db.queryengine.plan.relational.execution.querystats.PlanOptimizersStatsCollector;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.TableMetadataImpl;
import org.apache.iotdb.db.queryengine.plan.relational.planner.IrTypeAnalyzer;
import org.apache.iotdb.db.queryengine.plan.relational.planner.PlannerContext;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolAllocator;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.DeviceTableScanNode;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableMap;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.type.Type;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.SESSION_INFO;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.TestUtils.TEST_MATADATA;
import static org.apache.tsfile.read.common.type.DoubleType.DOUBLE;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.apache.tsfile.read.common.type.TimestampType.TIMESTAMP;
import static org.apache.tsfile.read.common.type.VariantType.VARIANT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;

/**
 * The FE refiner consumes the fetchSchema VARIANT column summary: it rewrites a scan column's
 * symbol type to its superType and re-infers the placeholder-typed expressions / value-typed
 * aggregation outputs from it. A column without a resolvable superType is left untouched.
 */
public class VariantTypeRefinerTest {

  private static final Symbol TIME = new Symbol("time");
  private static final Symbol V = new Symbol("v");

  private static DeviceTableScanNode scanWithSummary(VariantColumnSummary summary) {
    Map<Symbol, ColumnSchema> assignments = new LinkedHashMap<>();
    assignments.put(TIME, new ColumnSchema("time", TIMESTAMP, false, TsTableColumnCategory.TIME));
    assignments.put(V, new ColumnSchema("v", VARIANT, false, TsTableColumnCategory.FIELD));
    DeviceTableScanNode scan =
        new DeviceTableScanNode(
            new PlanNodeId("scan"),
            QualifiedObjectName.valueOf("db.table1"),
            ImmutableList.of(TIME, V),
            assignments,
            Collections.emptyMap());
    scan.setVariantColumnSummaries(List.of(summary));
    return scan;
  }

  private static VariantColumnSummary int64Summary() {
    return new VariantColumnSummary("v", INT64, Set.of(TSDataType.INT32, TSDataType.INT64));
  }

  private static SymbolAllocator initialSymbolAllocator() {
    SymbolAllocator symbolAllocator = new SymbolAllocator();
    symbolAllocator.newSymbol("time", TIMESTAMP);
    symbolAllocator.newSymbol("v", VARIANT);
    return symbolAllocator;
  }

  private static Analysis newAnalysis() {
    Analysis analysis = new Analysis(null, Collections.emptyMap());
    analysis.setQuery(true);
    return analysis;
  }

  private static PlanNode optimize(
      PlanNode plan, SymbolAllocator symbolAllocator, Analysis analysis) {
    PlannerContext plannerContext =
        new PlannerContext(new TableMetadataImpl(), new InternalTypeManager());
    VariantTypeRefiner refiner =
        new VariantTypeRefiner(plannerContext, new IrTypeAnalyzer(plannerContext));
    MPPQueryContext queryContext = new MPPQueryContext(new QueryId("variant_refiner"));
    return refiner.optimize(
        plan,
        new PlanOptimizer.Context(
            SESSION_INFO,
            analysis,
            TEST_MATADATA,
            queryContext,
            symbolAllocator,
            new QueryId("variant_refiner"),
            WarningCollector.NOOP,
            PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector()));
  }

  private static Type symbolType(SymbolAllocator symbolAllocator, Symbol symbol) {
    return symbolAllocator.getTypes().getTableModelType(symbol);
  }

  private static AggregationNode.Aggregation aggregation(
      String name, List<Type> signatureArgumentTypes, List<Expression> arguments) {
    ResolvedFunction function =
        new ResolvedFunction(
            new BoundSignature(name, VARIANT, ImmutableList.copyOf(signatureArgumentTypes)),
            new FunctionId(name),
            FunctionKind.AGGREGATE,
            true,
            FunctionNullability.getAggregationFunctionNullability(signatureArgumentTypes.size()));
    return new AggregationNode.Aggregation(
        function, arguments, false, Optional.empty(), Optional.empty(), Optional.empty());
  }

  @Test
  public void testScanAssignmentAndSymbolRefinedToSuperType() {
    SymbolAllocator symbolAllocator = initialSymbolAllocator();
    DeviceTableScanNode scan = scanWithSummary(int64Summary());

    PlanNode result = optimize(scan, symbolAllocator, newAnalysis());

    assertSame(scan, result);
    assertSame(INT64, scan.getAssignments().get(V).getType());
    assertSame(INT64, symbolType(symbolAllocator, V));
  }

  @Test
  public void testUnresolvedSummaryLeavesPlanUntouched() {
    SymbolAllocator symbolAllocator = initialSymbolAllocator();
    // mixed families: superType is null
    VariantColumnSummary mixed =
        new VariantColumnSummary("v", null, Set.of(TSDataType.INT32, TSDataType.TEXT));
    DeviceTableScanNode scan = scanWithSummary(mixed);

    PlanNode result = optimize(scan, symbolAllocator, newAnalysis());

    assertSame(scan, result);
    assertSame(VARIANT, scan.getAssignments().get(V).getType());
    assertSame(VARIANT, symbolType(symbolAllocator, V));
  }

  @Test
  public void testProjectPlaceholderExpressionReinferredFromSuperType() {
    SymbolAllocator symbolAllocator = initialSymbolAllocator();
    Symbol plus = symbolAllocator.newSymbol("plus", VARIANT);

    DeviceTableScanNode scan = scanWithSummary(int64Summary());
    ProjectNode project =
        new ProjectNode(
            new PlanNodeId("project"),
            scan,
            new Assignments(
                ImmutableMap.of(
                    plus,
                    new ArithmeticBinaryExpression(
                        ArithmeticBinaryExpression.Operator.ADD,
                        new SymbolReference("v"),
                        new LongLiteral("3")))));
    OutputNode output =
        new OutputNode(new PlanNodeId("output"), project, List.of("plus"), ImmutableList.of(plus));
    Analysis analysis = newAnalysis();
    DatasetHeader header =
        new DatasetHeader(
            new ArrayList<>(List.of(new ColumnHeader("plus", TSDataType.VARIANT))), false);
    analysis.setRespDatasetHeader(header);

    optimize(output, symbolAllocator, analysis);

    // INT64 (refined v) + INT32 (literal 3) -> INT64
    assertSame(INT64, symbolType(symbolAllocator, plus));
    assertEquals(TSDataType.INT64, header.getColumnHeaders().get(0).getColumnType());
  }

  @Test
  public void testValueTypeAggregationsRefinedRawValueAggregationsKept() {
    SymbolAllocator symbolAllocator = initialSymbolAllocator();
    Symbol minV = new Symbol("min_v");
    Symbol maxV = new Symbol("max_v");
    Symbol extremeV = new Symbol("extreme_v");
    Symbol percentileV = new Symbol("percentile_v");
    Symbol approxPercentileV = new Symbol("approx_percentile_v");
    Symbol firstV = new Symbol("first_v");
    Symbol modeV = new Symbol("mode_v");

    Map<Symbol, AggregationNode.Aggregation> aggregations = new LinkedHashMap<>();
    aggregations.put(minV, aggregation("min", List.of(VARIANT), List.of(new SymbolReference("v"))));
    aggregations.put(maxV, aggregation("max", List.of(VARIANT), List.of(new SymbolReference("v"))));
    aggregations.put(
        extremeV, aggregation("extreme", List.of(VARIANT), List.of(new SymbolReference("v"))));
    aggregations.put(
        percentileV,
        aggregation(
            "percentile",
            List.of(VARIANT, DOUBLE),
            List.of(new SymbolReference("v"), new SymbolReference("p"))));
    aggregations.put(
        approxPercentileV,
        aggregation(
            "approx_percentile",
            List.of(VARIANT, DOUBLE),
            List.of(new SymbolReference("v"), new SymbolReference("p"))));
    aggregations.put(
        firstV, aggregation("first", List.of(VARIANT), List.of(new SymbolReference("v"))));
    aggregations.put(
        modeV, aggregation("mode", List.of(VARIANT), List.of(new SymbolReference("v"))));

    List<Symbol> outputs = new ArrayList<>(aggregations.keySet());
    List<String> columnNames = new ArrayList<>(outputs.size());
    List<ColumnHeader> columnHeaders = new ArrayList<>(outputs.size());
    for (Symbol symbol : outputs) {
      symbolAllocator.newSymbol(symbol.getName(), VARIANT);
      columnNames.add(symbol.getName());
      columnHeaders.add(new ColumnHeader(symbol.getName(), TSDataType.VARIANT));
    }

    DeviceTableScanNode scan = scanWithSummary(int64Summary());
    AggregationNode aggregationNode =
        new AggregationNode(
            new PlanNodeId("aggregation"),
            scan,
            aggregations,
            AggregationNode.singleGroupingSet(Collections.emptyList()),
            Collections.emptyList(),
            AggregationNode.Step.SINGLE,
            Optional.empty(),
            Optional.empty());
    OutputNode output =
        new OutputNode(new PlanNodeId("output"), aggregationNode, columnNames, outputs);
    Analysis analysis = newAnalysis();
    DatasetHeader header = new DatasetHeader(columnHeaders, false);
    analysis.setRespDatasetHeader(header);

    optimize(output, symbolAllocator, analysis);

    // value-type aggregations output a value of the refined column type
    assertSame(INT64, symbolType(symbolAllocator, minV));
    assertSame(INT64, symbolType(symbolAllocator, maxV));
    assertSame(INT64, symbolType(symbolAllocator, extremeV));
    assertSame(INT64, symbolType(symbolAllocator, percentileV));
    assertSame(INT64, symbolType(symbolAllocator, approxPercentileV));
    // raw value aggregations keep the VARIANT value
    assertSame(VARIANT, symbolType(symbolAllocator, firstV));
    assertSame(VARIANT, symbolType(symbolAllocator, modeV));

    List<ColumnHeader> updatedHeaders = header.getColumnHeaders();
    for (int i = 0; i < outputs.size(); i++) {
      Symbol symbol = outputs.get(i);
      TSDataType expected =
          symbol == firstV || symbol == modeV ? TSDataType.VARIANT : TSDataType.INT64;
      assertEquals(symbol.getName(), expected, updatedHeaders.get(i).getColumnType());
    }
  }
}
