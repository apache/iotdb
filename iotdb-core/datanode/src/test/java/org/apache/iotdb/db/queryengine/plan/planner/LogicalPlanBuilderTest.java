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
package org.apache.iotdb.db.queryengine.plan.planner;

import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.aggregation.timerangeiterator.ITimeRangeIterator;
import org.apache.iotdb.db.queryengine.execution.operator.AggregationUtil;
import org.apache.iotdb.db.queryengine.plan.analyze.Analysis;
import org.apache.iotdb.db.queryengine.plan.analyze.TypeProvider;
import org.apache.iotdb.db.queryengine.plan.expression.leaf.TimeSeriesOperand;
import org.apache.iotdb.db.queryengine.plan.expression.multi.FunctionExpression;
import org.apache.iotdb.db.queryengine.plan.parser.StatementGenerator;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.process.RawDataAggregationNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.process.SortNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.parameter.AggregationDescriptor;
import org.apache.iotdb.db.queryengine.plan.planner.plan.parameter.AggregationStep;
import org.apache.iotdb.db.queryengine.plan.planner.plan.parameter.CrossSeriesAggregationDescriptor;
import org.apache.iotdb.db.queryengine.plan.statement.component.OrderByKey;
import org.apache.iotdb.db.queryengine.plan.statement.component.Ordering;
import org.apache.iotdb.db.queryengine.plan.statement.component.SortItem;
import org.apache.iotdb.db.queryengine.plan.statement.crud.QueryStatement;

import org.apache.tsfile.enums.TSDataType;
import org.junit.Test;

import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class LogicalPlanBuilderTest {

  @Test
  public void testPlanDeviceViewDoesNotAppendDefaultSortItemsToStatement() {
    QueryStatement queryStatement =
        (QueryStatement)
            StatementGenerator.createStatement(
                "select s1 from root.sg.* order by time desc align by device",
                ZonedDateTime.now().getOffset());
    int originalSortItemCount = queryStatement.getSortItemList().size();

    planDeviceView(queryStatement, "first_plan");
    int sortItemCountAfterFirstPlan = queryStatement.getSortItemList().size();
    planDeviceView(queryStatement, "retry_plan");

    assertEquals(
        Arrays.asList(originalSortItemCount, originalSortItemCount),
        Arrays.asList(sortItemCountAfterFirstPlan, queryStatement.getSortItemList().size()));
  }

  @Test
  public void testPlanOrderByUsesDeviceViewMergeKeysWithoutMutatingStatement() {
    QueryStatement queryStatement =
        (QueryStatement)
            StatementGenerator.createStatement(
                "select s1 from root.sg.* order by s1 desc align by device",
                ZonedDateTime.now().getOffset());
    List<SortItem> originalSortItems = new ArrayList<>(queryStatement.getSortItemList());
    String originalOrderByClause = queryStatement.getOrderByComponent().toSQLString();
    List<SortItem> expectedSortItems = new ArrayList<>(originalSortItems);
    expectedSortItems.add(new SortItem(OrderByKey.DEVICE, Ordering.ASC));
    expectedSortItems.add(new SortItem(OrderByKey.TIME, Ordering.ASC));

    Analysis analysis = new Analysis();
    analysis.setOrderByExpressions(Collections.emptySet());
    analysis.setSelectExpressions(Collections.emptySet());
    LogicalPlanBuilder builder =
        new LogicalPlanBuilder(analysis, new MPPQueryContext(new QueryId("two_stage_plan")))
            .planDeviceView(
                Collections.emptyMap(),
                Collections.emptySet(),
                Collections.emptyMap(),
                Collections.emptySet(),
                queryStatement,
                analysis)
            .planOrderBy(queryStatement, analysis);

    assertTrue(builder.getRoot() instanceof SortNode);
    assertTrue(
        ((SortNode) builder.getRoot())
            .getOrderByParameter()
            .getSortItemList()
            .get(0)
            .isExpression());
    assertEquals(
        expectedSortItems, ((SortNode) builder.getRoot()).getOrderByParameter().getSortItemList());
    assertEquals(originalSortItems, queryStatement.getSortItemList());
    assertEquals(originalOrderByClause, queryStatement.getOrderByComponent().toSQLString());
  }

  @Test
  public void testPlanRawDataPartialAggregationForUDAFWithAttributes() throws IllegalPathException {
    MeasurementPath path = new MeasurementPath("root.sg1.d1.temperature", TSDataType.DOUBLE);
    LinkedHashMap<String, String> attributes = new LinkedHashMap<>();
    attributes.put("min", "50");
    attributes.put("max", "100");
    FunctionExpression udafExpression =
        new FunctionExpression(
            "count_range_udaf", attributes, Collections.singletonList(new TimeSeriesOperand(path)));

    Analysis analysis = new Analysis();
    analysis.setExpressionType(udafExpression, TSDataType.INT64);
    MPPQueryContext context = new MPPQueryContext(new QueryId("udaf_partial_agg_attr"));
    LogicalPlanBuilder builder =
        new LogicalPlanBuilder(analysis, context)
            .planRawDataAggregation(
                Collections.singleton(udafExpression),
                null,
                null,
                null,
                false,
                AggregationStep.PARTIAL,
                Ordering.ASC);

    RawDataAggregationNode node = (RawDataAggregationNode) builder.getRoot();
    TypeProvider typeProvider = context.getTypeProvider();
    List<AggregationDescriptor> descriptors = node.getAggregationDescriptorList();
    String expectedPartialColumn =
        "count_range_udaf_partial(root.sg1.d1.temperature, \"min\"=\"50\", \"max\"=\"100\")";
    assertEquals(Collections.singletonList(expectedPartialColumn), node.getOutputColumnNames());
    assertEquals(TSDataType.TEXT, typeProvider.getTreeModelType(expectedPartialColumn));
    assertEquals(
        TSDataType.INT64, typeProvider.getTreeModelType(udafExpression.getExpressionString()));
    assertNull(typeProvider.getTreeModelType("count_range_udaf_partial(root.sg1.d1.temperature)"));

    ITimeRangeIterator timeRangeIterator =
        AggregationUtil.initTimeRangeIterator(null, true, true, ZoneId.systemDefault());
    assertTrue(
        AggregationUtil.calculateMaxAggregationResultSize(
                descriptors, timeRangeIterator, typeProvider)
            > 0);
  }

  @Test
  public void testUpdateTypeProviderByPartialAggregationForCrossSeriesUDAF()
      throws IllegalPathException {
    MeasurementPath d1Path = new MeasurementPath("root.sg1.d1.temperature", TSDataType.DOUBLE);
    MeasurementPath d2Path = new MeasurementPath("root.sg1.d2.temperature", TSDataType.DOUBLE);
    MeasurementPath groupedPath = new MeasurementPath("root.sg1.*.temperature", TSDataType.DOUBLE);
    LinkedHashMap<String, String> attributes = new LinkedHashMap<>();
    attributes.put("min", "50");
    attributes.put("max", "100");

    CrossSeriesAggregationDescriptor withAttrs =
        new CrossSeriesAggregationDescriptor(
            "count_range_udaf",
            AggregationStep.INTERMEDIATE,
            Arrays.asList(new TimeSeriesOperand(d1Path), new TimeSeriesOperand(d2Path)),
            2,
            attributes,
            Collections.singletonList(new TimeSeriesOperand(groupedPath)));
    CrossSeriesAggregationDescriptor withoutAttrs =
        new CrossSeriesAggregationDescriptor(
            "count_udaf",
            AggregationStep.INTERMEDIATE,
            Arrays.asList(new TimeSeriesOperand(d1Path), new TimeSeriesOperand(d2Path)),
            2,
            Collections.emptyMap(),
            Collections.singletonList(new TimeSeriesOperand(groupedPath)));

    TypeProvider typeProvider = new TypeProvider();
    String finalWithAttrs =
        "count_range_udaf(root.sg1.*.temperature, \"min\"=\"50\", \"max\"=\"100\")";
    typeProvider.setTreeModelType(finalWithAttrs, TSDataType.INT64);

    LogicalPlanBuilder.updateTypeProviderByPartialAggregation(withAttrs, typeProvider);
    LogicalPlanBuilder.updateTypeProviderByPartialAggregation(withoutAttrs, typeProvider);

    String expectedPartialWithAttrs =
        "count_range_udaf_partial(root.sg1.*.temperature, \"min\"=\"50\", \"max\"=\"100\")";
    String expectedPartialWithoutAttrs = "count_udaf_partial(root.sg1.*.temperature)";
    assertEquals(
        Collections.singletonList(expectedPartialWithAttrs), withAttrs.getOutputColumnNames());
    assertEquals(
        Collections.singletonList(expectedPartialWithoutAttrs),
        withoutAttrs.getOutputColumnNames());
    assertEquals(TSDataType.TEXT, typeProvider.getTreeModelType(expectedPartialWithAttrs));
    assertEquals(TSDataType.TEXT, typeProvider.getTreeModelType(expectedPartialWithoutAttrs));
    assertNull(
        typeProvider.getTreeModelType(
            "count_range_udaf_partial(root.sg1.d1.temperature, \"min\"=\"50\", \"max\"=\"100\")"));
    assertNull(typeProvider.getTreeModelType("count_range_udaf_partial(root.sg1.d1.temperature)"));
    assertEquals(TSDataType.INT64, typeProvider.getTreeModelType(finalWithAttrs));

    ITimeRangeIterator timeRangeIterator =
        AggregationUtil.initTimeRangeIterator(null, true, false, ZoneId.systemDefault());
    assertTrue(
        AggregationUtil.calculateMaxAggregationResultSize(
                Arrays.asList(withAttrs, withoutAttrs), timeRangeIterator, typeProvider)
            > 0);

    withAttrs.setStep(AggregationStep.FINAL);
    LogicalPlanBuilder.updateTypeProviderByPartialAggregation(withAttrs, typeProvider);
    assertEquals(TSDataType.INT64, typeProvider.getTreeModelType(finalWithAttrs));
  }

  private static void planDeviceView(QueryStatement queryStatement, String queryId) {
    Analysis analysis = new Analysis();
    new LogicalPlanBuilder(analysis, new MPPQueryContext(new QueryId(queryId)))
        .planDeviceView(
            Collections.emptyMap(),
            Collections.emptySet(),
            Collections.emptyMap(),
            Collections.emptySet(),
            queryStatement,
            analysis);
  }
}
