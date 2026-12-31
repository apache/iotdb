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

import org.apache.iotdb.commons.exception.SemanticException;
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
import org.apache.iotdb.commons.queryengine.plan.relational.planner.DataOrganizationSpecification;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.OrderingScheme;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.SortOrder;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.OutputNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.ProjectNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.SortNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.TableFunctionProcessorNode;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.WindowNode;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ArithmeticBinaryExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FunctionCall;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.QualifiedName;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Table;
import org.apache.iotdb.commons.queryengine.plan.relational.type.InternalTypeManager;
import org.apache.iotdb.commons.schema.column.ColumnHeader;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.execution.warnings.WarningCollector;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.Analysis;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.tablefunction.TableArgumentAnalysis;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.tablefunction.TableFunctionInvocationAnalysis;
import org.apache.iotdb.db.queryengine.plan.relational.execution.querystats.PlanOptimizersStatsCollector;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.TableMetadataImpl;
import org.apache.iotdb.db.queryengine.plan.relational.planner.IrTypeAnalyzer;
import org.apache.iotdb.db.queryengine.plan.relational.planner.PlannerContext;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolAllocator;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.DeviceTableScanNode;
import org.apache.iotdb.udf.api.relational.TableFunction;
import org.apache.iotdb.udf.api.relational.table.MapTableFunctionHandle;
import org.apache.iotdb.udf.api.relational.table.TableFunctionAnalysis;
import org.apache.iotdb.udf.api.relational.table.argument.Argument;
import org.apache.iotdb.udf.api.relational.table.argument.ScalarArgument;
import org.apache.iotdb.udf.api.relational.table.argument.TableArgument;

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
import static org.apache.tsfile.read.common.type.BinaryType.TEXT;
import static org.apache.tsfile.read.common.type.DoubleType.DOUBLE;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.apache.tsfile.read.common.type.TimestampType.TIMESTAMP;
import static org.apache.tsfile.read.common.type.VariantType.VARIANT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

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

  private static MPPQueryContext newQueryContext() {
    MPPQueryContext queryContext = new MPPQueryContext(new QueryId("variant_refiner"));
    queryContext.setHasVariantColumn(true);
    return queryContext;
  }

  private static PlanNode optimize(
      PlanNode plan, SymbolAllocator symbolAllocator, Analysis analysis) {
    return optimize(plan, symbolAllocator, analysis, newQueryContext());
  }

  private static PlanNode optimize(
      PlanNode plan,
      SymbolAllocator symbolAllocator,
      Analysis analysis,
      MPPQueryContext queryContext) {
    PlannerContext plannerContext =
        new PlannerContext(new TableMetadataImpl(), new InternalTypeManager());
    VariantTypeRefiner refiner = new VariantTypeRefiner(new IrTypeAnalyzer(plannerContext));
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

  private static WindowNode.Function windowFunction(
      String name,
      FunctionKind kind,
      List<Type> signatureArgumentTypes,
      List<Expression> arguments) {
    ResolvedFunction function =
        new ResolvedFunction(
            new BoundSignature(name, VARIANT, ImmutableList.copyOf(signatureArgumentTypes)),
            new FunctionId(name),
            kind,
            true,
            kind == FunctionKind.WINDOW
                ? FunctionNullability.getWindowFunctionNullability(signatureArgumentTypes.size())
                : FunctionNullability.getAggregationFunctionNullability(
                    signatureArgumentTypes.size()));
    return new WindowNode.Function(function, arguments, WindowNode.Frame.DEFAULT_FRAME, false);
  }

  @Test
  public void testScanSymbolRefinedToSuperTypeAssignmentKeepsVariant() {
    SymbolAllocator symbolAllocator = initialSymbolAllocator();
    DeviceTableScanNode scan = scanWithSummary(int64Summary());
    MPPQueryContext queryContext = newQueryContext();

    PlanNode result = optimize(scan, symbolAllocator, newAnalysis(), queryContext);

    assertSame(scan, result);
    // the scan keeps a VARIANT column schema: the scan operator still outputs a VariantColumn
    assertSame(VARIANT, scan.getAssignments().get(V).getType());
    // the symbol type is refined to the superType
    assertSame(INT64, symbolType(symbolAllocator, V));
    // the symbol is marked as a physical variant column for the fragments
    assertTrue(queryContext.getTypeProvider().isVariantColumnSymbol(V));
  }

  @Test
  public void testVariantColumnSymbolMarkedThroughProjectAlias() {
    SymbolAllocator symbolAllocator = initialSymbolAllocator();
    Symbol alias = symbolAllocator.newSymbol("v_alias", VARIANT);
    DeviceTableScanNode scan = scanWithSummary(int64Summary());
    ProjectNode project =
        new ProjectNode(
            new PlanNodeId("project"),
            scan,
            new Assignments(ImmutableMap.of(alias, new SymbolReference("v"))));
    MPPQueryContext queryContext = newQueryContext();

    optimize(project, symbolAllocator, newAnalysis(), queryContext);

    assertSame(INT64, symbolType(symbolAllocator, alias));
    // the alias passes the variant column through and is marked as well
    assertTrue(queryContext.getTypeProvider().isVariantColumnSymbol(alias));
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

  private static VariantColumnSummary mixedSummary() {
    return new VariantColumnSummary("v", null, Set.of(TSDataType.INT32, TSDataType.TEXT));
  }

  private static VariantColumnSummary textSummary() {
    return new VariantColumnSummary("v", TEXT, Set.of(TSDataType.TEXT));
  }

  @Test
  public void testUnresolvedVariantGroupKeyRejected() {
    SymbolAllocator symbolAllocator = initialSymbolAllocator();
    Symbol countAll = new Symbol("count_all");
    symbolAllocator.newSymbol(countAll.getName(), INT64);
    Map<Symbol, AggregationNode.Aggregation> aggregations = new LinkedHashMap<>();
    aggregations.put(
        countAll, aggregation("count", Collections.emptyList(), Collections.emptyList()));
    AggregationNode aggregationNode =
        new AggregationNode(
            new PlanNodeId("aggregation"),
            scanWithSummary(mixedSummary()),
            aggregations,
            AggregationNode.singleGroupingSet(ImmutableList.of(V)),
            Collections.emptyList(),
            AggregationNode.Step.SINGLE,
            Optional.empty(),
            Optional.empty());

    assertThrows(
        SemanticException.class, () -> optimize(aggregationNode, symbolAllocator, newAnalysis()));
  }

  @Test
  public void testUnresolvedVariantSortKeyRejected() {
    SymbolAllocator symbolAllocator = initialSymbolAllocator();
    SortNode sortNode =
        new SortNode(
            new PlanNodeId("sort"),
            scanWithSummary(mixedSummary()),
            new OrderingScheme(ImmutableList.of(V), ImmutableMap.of(V, SortOrder.ASC_NULLS_LAST)),
            false,
            false);

    assertThrows(SemanticException.class, () -> optimize(sortNode, symbolAllocator, newAnalysis()));
  }

  @Test
  public void testAggregateArgumentFamilyMismatchRejected() {
    SymbolAllocator symbolAllocator = initialSymbolAllocator();
    Symbol sumV = new Symbol("sum_v");
    symbolAllocator.newSymbol(sumV.getName(), VARIANT);
    Map<Symbol, AggregationNode.Aggregation> aggregations = new LinkedHashMap<>();
    aggregations.put(sumV, aggregation("sum", List.of(VARIANT), List.of(new SymbolReference("v"))));
    AggregationNode aggregationNode =
        new AggregationNode(
            new PlanNodeId("aggregation"),
            scanWithSummary(textSummary()),
            aggregations,
            AggregationNode.singleGroupingSet(Collections.emptyList()),
            Collections.emptyList(),
            AggregationNode.Step.SINGLE,
            Optional.empty(),
            Optional.empty());

    assertThrows(
        SemanticException.class, () -> optimize(aggregationNode, symbolAllocator, newAnalysis()));
  }

  @Test
  public void testScalarFunctionArgumentFamilyMismatchRejected() {
    SymbolAllocator symbolAllocator = initialSymbolAllocator();
    Symbol sinV = symbolAllocator.newSymbol("sin_v", VARIANT);
    ProjectNode project =
        new ProjectNode(
            new PlanNodeId("project"),
            scanWithSummary(textSummary()),
            new Assignments(
                ImmutableMap.of(
                    sinV,
                    new FunctionCall(QualifiedName.of("sin"), List.of(new SymbolReference("v"))))));

    assertThrows(SemanticException.class, () -> optimize(project, symbolAllocator, newAnalysis()));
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

  @Test
  public void testGroupKeyOutputHeaderRefinedToSuperType() {
    SymbolAllocator symbolAllocator = initialSymbolAllocator();
    Symbol countAll = new Symbol("count_all");
    symbolAllocator.newSymbol(
        countAll.getName(), org.apache.tsfile.read.common.type.LongType.INT64);

    Map<Symbol, AggregationNode.Aggregation> aggregations = new LinkedHashMap<>();
    aggregations.put(
        countAll, aggregation("count", Collections.emptyList(), Collections.emptyList()));

    DeviceTableScanNode scan = scanWithSummary(int64Summary());
    AggregationNode aggregationNode =
        new AggregationNode(
            new PlanNodeId("aggregation"),
            scan,
            aggregations,
            AggregationNode.singleGroupingSet(ImmutableList.of(V)),
            Collections.emptyList(),
            AggregationNode.Step.SINGLE,
            Optional.empty(),
            Optional.empty());
    OutputNode output =
        new OutputNode(
            new PlanNodeId("output"),
            aggregationNode,
            ImmutableList.of("v", "count_all"),
            ImmutableList.of(V, countAll));
    Analysis analysis = newAnalysis();
    DatasetHeader header =
        new DatasetHeader(
            new ArrayList<>(
                List.of(
                    new ColumnHeader("v", TSDataType.VARIANT),
                    new ColumnHeader("count_all", TSDataType.INT64))),
            false);
    analysis.setRespDatasetHeader(header);

    optimize(output, symbolAllocator, analysis);

    // the group key is output with the refined superType, and the header follows it
    assertSame(INT64, symbolType(symbolAllocator, V));
    assertEquals(TSDataType.INT64, header.getColumnHeaders().get(0).getColumnType());
    assertEquals(TSDataType.INT64, header.getColumnHeaders().get(1).getColumnType());
  }

  @Test
  public void testGroupKeyMaterializedSymbolDropsVariantColumnMark() {
    SymbolAllocator symbolAllocator = initialSymbolAllocator();
    Symbol countAll = new Symbol("count_all");
    symbolAllocator.newSymbol(
        countAll.getName(), org.apache.tsfile.read.common.type.LongType.INT64);

    Map<Symbol, AggregationNode.Aggregation> aggregations = new LinkedHashMap<>();
    aggregations.put(
        countAll, aggregation("count", Collections.emptyList(), Collections.emptyList()));

    DeviceTableScanNode scan = scanWithSummary(int64Summary());
    AggregationNode aggregationNode =
        new AggregationNode(
            new PlanNodeId("aggregation"),
            scan,
            aggregations,
            AggregationNode.singleGroupingSet(ImmutableList.of(V)),
            Collections.emptyList(),
            AggregationNode.Step.SINGLE,
            Optional.empty(),
            Optional.empty());
    MPPQueryContext queryContext = newQueryContext();

    optimize(aggregationNode, symbolAllocator, newAnalysis(), queryContext);

    // the aggregation materializes the group key to its superType, so operators above it must not
    // treat the symbol as a physical variant column
    assertSame(INT64, symbolType(symbolAllocator, V));
    assertFalse(queryContext.getTypeProvider().isVariantColumnSymbol(V));
  }

  @Test
  public void testWindowFunctionOutputsRefined() {
    SymbolAllocator symbolAllocator = initialSymbolAllocator();
    Symbol firstValue = new Symbol("first_value_v");
    Symbol lagV = new Symbol("lag_v");
    Symbol minV = new Symbol("min_v");
    Symbol first = new Symbol("first_v");

    Map<Symbol, WindowNode.Function> functions = new LinkedHashMap<>();
    functions.put(
        firstValue,
        windowFunction(
            "first_value",
            FunctionKind.WINDOW,
            List.of(VARIANT),
            List.of(new SymbolReference("v"))));
    functions.put(
        lagV,
        windowFunction(
            "lag", FunctionKind.WINDOW, List.of(VARIANT), List.of(new SymbolReference("v"))));
    functions.put(
        minV,
        windowFunction(
            "min", FunctionKind.AGGREGATE, List.of(VARIANT), List.of(new SymbolReference("v"))));
    functions.put(
        first,
        windowFunction(
            "first", FunctionKind.AGGREGATE, List.of(VARIANT), List.of(new SymbolReference("v"))));

    List<Symbol> outputs = new ArrayList<>(functions.keySet());
    List<ColumnHeader> columnHeaders = new ArrayList<>(outputs.size());
    for (Symbol symbol : outputs) {
      symbolAllocator.newSymbol(symbol.getName(), VARIANT);
      columnHeaders.add(new ColumnHeader(symbol.getName(), TSDataType.VARIANT));
    }

    DeviceTableScanNode scan = scanWithSummary(int64Summary());
    WindowNode windowNode =
        new WindowNode(
            new PlanNodeId("window"),
            scan,
            new DataOrganizationSpecification(Collections.emptyList(), Optional.empty()),
            functions,
            Optional.empty(),
            Collections.emptySet(),
            0);
    OutputNode output =
        new OutputNode(
            new PlanNodeId("output"),
            windowNode,
            outputs.stream().map(Symbol::getName).toList(),
            outputs);
    Analysis analysis = newAnalysis();
    DatasetHeader header = new DatasetHeader(columnHeaders, false);
    analysis.setRespDatasetHeader(header);

    optimize(output, symbolAllocator, analysis);

    // only the value-type aggregate window follows the refined column type
    assertSame(INT64, symbolType(symbolAllocator, minV));
    // the value window functions and the raw first aggregate keep the VARIANT value
    assertSame(VARIANT, symbolType(symbolAllocator, firstValue));
    assertSame(VARIANT, symbolType(symbolAllocator, lagV));
    assertSame(VARIANT, symbolType(symbolAllocator, first));

    List<ColumnHeader> updatedHeaders = header.getColumnHeaders();
    for (int i = 0; i < outputs.size(); i++) {
      TSDataType expected = outputs.get(i) == minV ? TSDataType.INT64 : TSDataType.VARIANT;
      assertEquals(outputs.get(i).getName(), expected, updatedHeaders.get(i).getColumnType());
    }
  }

  @Test
  public void testTableFunctionKeepsVariantFieldTypes() throws Exception {
    SymbolAllocator symbolAllocator = initialSymbolAllocator();
    DeviceTableScanNode scan = scanWithSummary(int64Summary());

    // analyze-time arguments of sample(TABLE t, N => 4): v is still a VARIANT placeholder
    TableArgument dataArgument =
        new TableArgument(
            List.of(Optional.of("time"), Optional.of("v")),
            List.of(
                org.apache.iotdb.udf.api.type.Type.TIMESTAMP,
                org.apache.iotdb.udf.api.type.Type.VARIANT),
            Collections.emptyList(),
            Collections.emptyList(),
            false);
    Map<String, Argument> passedArguments = new LinkedHashMap<>();
    passedArguments.put("DATA", dataArgument);
    passedArguments.put("N", new ScalarArgument(org.apache.iotdb.udf.api.type.Type.INT32, 4));
    TableFunction sample = TEST_MATADATA.getTableFunction("sample");
    TableFunctionAnalysis analyzeTime = sample.analyze(passedArguments);

    PlanNodeId nodeId = new PlanNodeId("sample");
    Analysis analysis = newAnalysis();
    analysis.setTableFunctionNodeAnalysis(
        nodeId,
        new TableFunctionInvocationAnalysis(
            "sample",
            passedArguments,
            analyzeTime.getTableFunctionHandle(),
            ImmutableList.of(
                TableArgumentAnalysis.builder()
                    .withArgumentName("DATA")
                    .withRelation(new Table(QualifiedName.of("testdb", "table1")))
                    .build()),
            analyzeTime.getRequiredColumns(),
            analyzeTime.getProperColumnSchema().get().getFields().size(),
            false));

    // the proper outputs carry the analyze-time schema: time TIMESTAMP, v VARIANT placeholder
    Symbol outTime = symbolAllocator.newSymbol("out_time", TIMESTAMP);
    Symbol outV = symbolAllocator.newSymbol("out_v", VARIANT);
    TableFunctionProcessorNode node =
        new TableFunctionProcessorNode(
            nodeId,
            "sample",
            ImmutableList.of(outTime, outV),
            Optional.of(scan),
            Optional.empty(),
            ImmutableList.of(TIME, V),
            Optional.empty(),
            false,
            analyzeTime.getTableFunctionHandle(),
            false);

    optimize(node, symbolAllocator, analysis);

    // table UDFs are the user-facing boundary for VARIANT: the analysis keeps seeing the VARIANT
    // placeholder, so the proper output type and the handle's OUTPUT_TYPES stay VARIANT
    assertSame(VARIANT, symbolType(symbolAllocator, outV));
    MapTableFunctionHandle handle = (MapTableFunctionHandle) node.getTableFunctionHandle();
    assertEquals("TIMESTAMP,VARIANT", handle.getProperty("OUTPUT_TYPES"));
  }
}
