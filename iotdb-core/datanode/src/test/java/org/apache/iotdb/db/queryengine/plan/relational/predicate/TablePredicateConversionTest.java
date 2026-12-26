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

package org.apache.iotdb.db.queryengine.plan.relational.predicate;

import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BetweenPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.DoubleLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InListExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NullLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.StringLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.db.queryengine.plan.analyze.PredicateUtils;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.predicate.PredicateCombineIntoTableScanChecker;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.predicate.PredicatePushIntoMetadataChecker;

import org.apache.tsfile.read.common.type.IntType;
import org.apache.tsfile.read.common.type.LongType;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.read.filter.operator.FalseLiteralFilter;
import org.apache.tsfile.read.filter.operator.IntegerFilterOperators;
import org.apache.tsfile.read.filter.operator.LongFilterOperators;
import org.apache.tsfile.read.filter.operator.ValueIsNotNullOperator;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory.FIELD;

public class TablePredicateConversionTest {

  SymbolReference int64Column = new SymbolReference("int64Column");
  Map<String, Integer> int64MeasurementColumnsIndexMap = Collections.singletonMap("int64Column", 0);
  Map<Symbol, ColumnSchema> int64SchemaMap =
      Collections.singletonMap(
          new Symbol("int64Column"), new ColumnSchema("int64Column", LongType.INT64, false, FIELD));

  SymbolReference int32Column = new SymbolReference("int32Column");
  Map<String, Integer> int32MeasurementColumnsIndexMap = Collections.singletonMap("int32Column", 0);
  Map<Symbol, ColumnSchema> int32SchemaMap =
      Collections.singletonMap(
          new Symbol("int32Column"), new ColumnSchema("int32Column", IntType.INT32, false, FIELD));

  @Test
  public void testInListScanPushdown() {
    Set<String> columns = Set.of(int64Column.getName());
    LongLiteral one = new LongLiteral("1");
    Assert.assertTrue(
        PredicateCombineIntoTableScanChecker.check(
            columns, in(int64Column, one, new LongLiteral("2"))));
    Assert.assertFalse(
        PredicateCombineIntoTableScanChecker.check(
            columns, in(int64Column, one, new NullLiteral())));
    Assert.assertFalse(
        PredicateCombineIntoTableScanChecker.check(columns, in(int64Column, one, int32Column)));
  }

  @Test
  public void testInListMetadataPushdown() {
    SymbolReference tag = new SymbolReference("tag");
    Set<String> tags = Set.of(tag.getName());
    StringLiteral a = new StringLiteral("a");
    Assert.assertTrue(
        PredicatePushIntoMetadataChecker.check(tags, in(tag, a, new StringLiteral("b"))));
    Assert.assertFalse(PredicatePushIntoMetadataChecker.check(tags, in(tag, a, new NullLiteral())));
    Assert.assertFalse(
        PredicatePushIntoMetadataChecker.check(tags, in(tag, a, new SymbolReference("field"))));
  }

  private static InPredicate in(SymbolReference input, Expression... candidates) {
    return new InPredicate(input, new InListExpression(List.of(candidates)));
  }

  @Test
  public void testDoubleLiteralAndInt64Column() {

    // 1. GreaterEqual (>=): int64 >= 123.3 -> int64 >= 124 (ceil)
    // Result: ValueGtEq(124)
    DoubleLiteral doubleLiteral = new DoubleLiteral("123.3");
    Expression predicate1 =
        new ComparisonExpression(
            ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL, int64Column, doubleLiteral);

    Filter actualFilter1 =
        PredicateUtils.convertPredicateToFilter(
            predicate1, int64MeasurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new LongFilterOperators.ValueGtEq(0, 124), actualFilter1);

    // 2. LessThanOrEqual (<=): int64 <= 123.3 -> int64 <= 123 (floor)
    // Result: ValueLtEq(123)
    Expression predicate2 =
        new ComparisonExpression(
            ComparisonExpression.Operator.LESS_THAN_OR_EQUAL, int64Column, doubleLiteral);
    Filter actualFilter2 =
        PredicateUtils.convertPredicateToFilter(
            predicate2, int64MeasurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new LongFilterOperators.ValueLtEq(0, 123), actualFilter2);

    // 3. GreaterThan (>): int64 > 123.3 -> int64 > 123 (floor)
    // Result: ValueGt(123)
    Expression predicate3 =
        new ComparisonExpression(
            ComparisonExpression.Operator.GREATER_THAN, int64Column, doubleLiteral);
    Filter actualFilter3 =
        PredicateUtils.convertPredicateToFilter(
            predicate3, int64MeasurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new LongFilterOperators.ValueGt(0, 123), actualFilter3);

    // 4. LessThan (<): int64 < 123.3 -> int64 < 124 (ceil)
    // Result: ValueLt(124)
    Expression predicate4 =
        new ComparisonExpression(
            ComparisonExpression.Operator.LESS_THAN, int64Column, doubleLiteral);
    Filter actualFilter4 =
        PredicateUtils.convertPredicateToFilter(
            predicate4, int64MeasurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new LongFilterOperators.ValueLt(0, 124), actualFilter4);

    // 5. Equal (=): int64 = 123.3 -> Impossible for int64
    // Result: FalseLiteralFilter (Always False)
    Expression predicate5 =
        new ComparisonExpression(ComparisonExpression.Operator.EQUAL, int64Column, doubleLiteral);
    Filter actualFilter5 =
        PredicateUtils.convertPredicateToFilter(
            predicate5, int64MeasurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new FalseLiteralFilter(), actualFilter5);

    // 6. NotEqual (!=): int64 != 123.3
    // Result: ValueIsNotNullOperator (Always True, as long as value exists)
    Expression predicate6 =
        new ComparisonExpression(
            ComparisonExpression.Operator.NOT_EQUAL, int64Column, doubleLiteral);
    Filter actualFilter6 =
        PredicateUtils.convertPredicateToFilter(
            predicate6, int64MeasurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new ValueIsNotNullOperator(0), actualFilter6);
  }

  @Test
  public void testNegativeDoubleLiteralAndInt64Column() {
    DoubleLiteral doubleLiteral = new DoubleLiteral("-123.3");

    // 1. GreaterEqual (>=): int64 >= -123.3 -> int64 >= -123 (ceil)
    // Result: ValueGtEq(-123)
    Expression predicate1 =
        new ComparisonExpression(
            ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL, int64Column, doubleLiteral);
    Filter actualFilter1 =
        PredicateUtils.convertPredicateToFilter(
            predicate1, int64MeasurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new LongFilterOperators.ValueGtEq(0, -123), actualFilter1);

    // 2. LessThanOrEqual (<=): int64 <= -123.3 -> int64 <= -124 (floor)
    // Result: ValueLtEq(-124)
    Expression predicate2 =
        new ComparisonExpression(
            ComparisonExpression.Operator.LESS_THAN_OR_EQUAL, int64Column, doubleLiteral);
    Filter actualFilter2 =
        PredicateUtils.convertPredicateToFilter(
            predicate2, int64MeasurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new LongFilterOperators.ValueLtEq(0, -124), actualFilter2);

    // 3. GreaterThan (>): int64 > -123.3 -> int64 > -124 (floor)
    // Note: > -124 (integer) is logically equivalent to >= -123
    // Result: ValueGt(-124)
    Expression predicate3 =
        new ComparisonExpression(
            ComparisonExpression.Operator.GREATER_THAN, int64Column, doubleLiteral);
    Filter actualFilter3 =
        PredicateUtils.convertPredicateToFilter(
            predicate3, int64MeasurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new LongFilterOperators.ValueGt(0, -124), actualFilter3);

    // 4. LessThan (<): int64 < -123.3 -> int64 < -123 (ceil)
    // Note: < -123 (integer) is logically equivalent to <= -124
    // Result: ValueLt(-123)
    Expression predicate4 =
        new ComparisonExpression(
            ComparisonExpression.Operator.LESS_THAN, int64Column, doubleLiteral);
    Filter actualFilter4 =
        PredicateUtils.convertPredicateToFilter(
            predicate4, int64MeasurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new LongFilterOperators.ValueLt(0, -123), actualFilter4);

    // 5. Equal (=): int64 = -123.3 -> Impossible for int64
    // Result: FalseLiteralFilter (Always False)
    Expression predicate5 =
        new ComparisonExpression(ComparisonExpression.Operator.EQUAL, int64Column, doubleLiteral);
    Filter actualFilter5 =
        PredicateUtils.convertPredicateToFilter(
            predicate5, int64MeasurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new FalseLiteralFilter(), actualFilter5);

    // 6. NotEqual (!=): int64 != -123.3
    // Result: ValueIsNotNullOperator (Always True, as long as value exists)
    Expression predicate6 =
        new ComparisonExpression(
            ComparisonExpression.Operator.NOT_EQUAL, int64Column, doubleLiteral);
    Filter actualFilter6 =
        PredicateUtils.convertPredicateToFilter(
            predicate6, int64MeasurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new ValueIsNotNullOperator(0), actualFilter6);
  }

  @Test
  public void testDoubleLiteralOverLongMaxAndInt64Column() {
    // Long.MAX_VALUE is approximately 9.22E18.
    // We use "1.0E19" which is definitely greater than Long.MAX_VALUE.
    DoubleLiteral outPositiveRangeDoubleConstant = new DoubleLiteral("1.0E19");
    Map<String, Integer> measurementColumnsIndexMap = Collections.singletonMap("int64Column", 0);

    // 1. GreaterEqual (>=): int64 >= 1.0E19
    // Result: FalseLiteralFilter (Always False)
    Expression predicate1 =
        new ComparisonExpression(
            ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL,
            int64Column,
            outPositiveRangeDoubleConstant);
    Filter actualFilter1 =
        PredicateUtils.convertPredicateToFilter(
            predicate1, measurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new FalseLiteralFilter(), actualFilter1);

    // 2. LessThanOrEqual (<=): int64 <= 1.0E19
    // Result: ValueIsNotNullOperator (Always True, as long as value exists)
    Expression predicate2 =
        new ComparisonExpression(
            ComparisonExpression.Operator.LESS_THAN_OR_EQUAL,
            int64Column,
            outPositiveRangeDoubleConstant);
    Filter actualFilter2 =
        PredicateUtils.convertPredicateToFilter(
            predicate2, measurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new ValueIsNotNullOperator(0), actualFilter2);

    // 3. GreaterThan (>): int64 > 1.0E19
    // Result: FalseLiteralFilter
    Expression predicate3 =
        new ComparisonExpression(
            ComparisonExpression.Operator.GREATER_THAN,
            int64Column,
            outPositiveRangeDoubleConstant);
    Filter actualFilter3 =
        PredicateUtils.convertPredicateToFilter(
            predicate3, measurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new FalseLiteralFilter(), actualFilter3);

    // 4. LessThan (<): int64 < 1.0E19
    // Result: ValueIsNotNullOperator
    Expression predicate4 =
        new ComparisonExpression(
            ComparisonExpression.Operator.LESS_THAN, int64Column, outPositiveRangeDoubleConstant);
    Filter actualFilter4 =
        PredicateUtils.convertPredicateToFilter(
            predicate4, measurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new ValueIsNotNullOperator(0), actualFilter4);

    // 5. Equal (=): int64 = 1.0E19
    // Result: FalseLiteralFilter
    Expression predicate5 =
        new ComparisonExpression(
            ComparisonExpression.Operator.EQUAL, int64Column, outPositiveRangeDoubleConstant);
    Filter actualFilter5 =
        PredicateUtils.convertPredicateToFilter(
            predicate5, measurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new FalseLiteralFilter(), actualFilter5);

    // 6. NotEqual (!=): int64 != 1.0E19
    // Result: ValueIsNotNullOperator
    Expression predicate6 =
        new ComparisonExpression(
            ComparisonExpression.Operator.NOT_EQUAL, int64Column, outPositiveRangeDoubleConstant);
    Filter actualFilter6 =
        PredicateUtils.convertPredicateToFilter(
            predicate6, measurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new ValueIsNotNullOperator(0), actualFilter6);
  }

  @Test
  public void testDoubleLiteralUnderLongMinAndInt64Column() {
    // Long.MIN_VALUE is approximately -9.22E18.
    // We use "-1.0E19" which is definitely smaller than Long.MIN_VALUE.
    DoubleLiteral outNegativeRangeDoubleConstant = new DoubleLiteral("-1.0E19");
    Map<String, Integer> measurementColumnsIndexMap = Collections.singletonMap("int64Column", 0);

    // 1. GreaterEqual (>=): int64 >= -1.0E19
    // Result: ValueIsNotNullOperator (Always True, as long as value exists)
    Expression predicate1 =
        new ComparisonExpression(
            ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL,
            int64Column,
            outNegativeRangeDoubleConstant);
    Filter actualFilter1 =
        PredicateUtils.convertPredicateToFilter(
            predicate1, measurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new ValueIsNotNullOperator(0), actualFilter1);

    // 2. LessThanOrEqual (<=): int64 <= -1.0E19
    // Result: FalseLiteralFilter (Always False)
    Expression predicate2 =
        new ComparisonExpression(
            ComparisonExpression.Operator.LESS_THAN_OR_EQUAL,
            int64Column,
            outNegativeRangeDoubleConstant);
    Filter actualFilter2 =
        PredicateUtils.convertPredicateToFilter(
            predicate2, measurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new FalseLiteralFilter(), actualFilter2);

    // 3. GreaterThan (>): int64 > -1.0E19
    // Result: ValueIsNotNullOperator
    Expression predicate3 =
        new ComparisonExpression(
            ComparisonExpression.Operator.GREATER_THAN,
            int64Column,
            outNegativeRangeDoubleConstant);
    Filter actualFilter3 =
        PredicateUtils.convertPredicateToFilter(
            predicate3, measurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new ValueIsNotNullOperator(0), actualFilter3);

    // 4. LessThan (<): int64 < -1.0E19
    // Result: FalseLiteralFilter
    Expression predicate4 =
        new ComparisonExpression(
            ComparisonExpression.Operator.LESS_THAN, int64Column, outNegativeRangeDoubleConstant);
    Filter actualFilter4 =
        PredicateUtils.convertPredicateToFilter(
            predicate4, measurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new FalseLiteralFilter(), actualFilter4);

    // 5. Equal (=): int64 = -1.0E19
    // Result: FalseLiteralFilter
    Expression predicate5 =
        new ComparisonExpression(
            ComparisonExpression.Operator.EQUAL, int64Column, outNegativeRangeDoubleConstant);
    Filter actualFilter5 =
        PredicateUtils.convertPredicateToFilter(
            predicate5, measurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new FalseLiteralFilter(), actualFilter5);

    // 6. NotEqual (!=): int64 != -1.0E19
    // Result: ValueIsNotNullOperator
    Expression predicate6 =
        new ComparisonExpression(
            ComparisonExpression.Operator.NOT_EQUAL, int64Column, outNegativeRangeDoubleConstant);
    Filter actualFilter6 =
        PredicateUtils.convertPredicateToFilter(
            predicate6, measurementColumnsIndexMap, int64SchemaMap, null, null, null);
    Assert.assertEquals(new ValueIsNotNullOperator(0), actualFilter6);
  }

  @Test
  public void testDoubleLiteralOverIntegerMaxAndInt32Column() {
    // Integer.MAX_VALUE is approximately 2.14E9.
    // We use "3.0E9" which is definitely greater than Integer.MAX_VALUE.
    DoubleLiteral outPositiveRangeDoubleConstant = new DoubleLiteral("3.0E9");
    Map<String, Integer> measurementColumnsIndexMap = Collections.singletonMap("int32Column", 0);

    // 1. GreaterEqual (>=): int32 >= 3.0E9
    // Result: FalseLiteralFilter (Always False)
    Expression predicate1 =
        new ComparisonExpression(
            ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL,
            int32Column,
            outPositiveRangeDoubleConstant);
    Filter actualFilter1 =
        PredicateUtils.convertPredicateToFilter(
            predicate1, measurementColumnsIndexMap, int32SchemaMap, null, null, null);
    Assert.assertEquals(new FalseLiteralFilter(), actualFilter1);

    // 2. LessThanOrEqual (<=): int32 <= 3.0E9
    // Result: ValueIsNotNullOperator (Always True, as long as value exists)
    Expression predicate2 =
        new ComparisonExpression(
            ComparisonExpression.Operator.LESS_THAN_OR_EQUAL,
            int32Column,
            outPositiveRangeDoubleConstant);
    Filter actualFilter2 =
        PredicateUtils.convertPredicateToFilter(
            predicate2, measurementColumnsIndexMap, int32SchemaMap, null, null, null);
    Assert.assertEquals(new ValueIsNotNullOperator(0), actualFilter2);

    // 3. GreaterThan (>): int32 > 3.0E9
    // Result: FalseLiteralFilter
    Expression predicate3 =
        new ComparisonExpression(
            ComparisonExpression.Operator.GREATER_THAN,
            int32Column,
            outPositiveRangeDoubleConstant);
    Filter actualFilter3 =
        PredicateUtils.convertPredicateToFilter(
            predicate3, measurementColumnsIndexMap, int32SchemaMap, null, null, null);
    Assert.assertEquals(new FalseLiteralFilter(), actualFilter3);

    // 4. LessThan (<): int32 < 3.0E9
    // Result: ValueIsNotNullOperator
    Expression predicate4 =
        new ComparisonExpression(
            ComparisonExpression.Operator.LESS_THAN, int32Column, outPositiveRangeDoubleConstant);
    Filter actualFilter4 =
        PredicateUtils.convertPredicateToFilter(
            predicate4, measurementColumnsIndexMap, int32SchemaMap, null, null, null);
    Assert.assertEquals(new ValueIsNotNullOperator(0), actualFilter4);

    // 5. Equal (=): int32 = 3.0E9
    // Result: FalseLiteralFilter
    Expression predicate5 =
        new ComparisonExpression(
            ComparisonExpression.Operator.EQUAL, int32Column, outPositiveRangeDoubleConstant);
    Filter actualFilter5 =
        PredicateUtils.convertPredicateToFilter(
            predicate5, measurementColumnsIndexMap, int32SchemaMap, null, null, null);
    Assert.assertEquals(new FalseLiteralFilter(), actualFilter5);

    // 6. NotEqual (!=): int32 != 3.0E9
    // Result: ValueIsNotNullOperator
    Expression predicate6 =
        new ComparisonExpression(
            ComparisonExpression.Operator.NOT_EQUAL, int32Column, outPositiveRangeDoubleConstant);
    Filter actualFilter6 =
        PredicateUtils.convertPredicateToFilter(
            predicate6, measurementColumnsIndexMap, int32SchemaMap, null, null, null);
    Assert.assertEquals(new ValueIsNotNullOperator(0), actualFilter6);
  }

  @Test
  public void testDoubleLiteralUnderIntegerMinAndInt32Column() {
    // Integer.MIN_VALUE is approximately -2.14E9.
    // We use "-3.0E9" which is definitely smaller than Integer.MIN_VALUE.
    DoubleLiteral outNegativeRangeDoubleConstant = new DoubleLiteral("-3.0E9");

    // 1. GreaterEqual (>=): int32 >= -3.0E9
    // Result: ValueIsNotNullOperator (Always True, as long as value exists)
    Expression predicate1 =
        new ComparisonExpression(
            ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL,
            int32Column,
            outNegativeRangeDoubleConstant);
    Filter actualFilter1 =
        PredicateUtils.convertPredicateToFilter(
            predicate1, int32MeasurementColumnsIndexMap, int32SchemaMap, null, null, null);
    Assert.assertEquals(new ValueIsNotNullOperator(0), actualFilter1);

    // 2. LessThanOrEqual (<=): int32 <= -3.0E9
    // Result: FalseLiteralFilter (Always False)
    Expression predicate2 =
        new ComparisonExpression(
            ComparisonExpression.Operator.LESS_THAN_OR_EQUAL,
            int32Column,
            outNegativeRangeDoubleConstant);
    Filter actualFilter2 =
        PredicateUtils.convertPredicateToFilter(
            predicate2, int32MeasurementColumnsIndexMap, int32SchemaMap, null, null, null);
    Assert.assertEquals(new FalseLiteralFilter(), actualFilter2);

    // 3. GreaterThan (>): int32 > -3.0E9
    // Result: ValueIsNotNullOperator
    Expression predicate3 =
        new ComparisonExpression(
            ComparisonExpression.Operator.GREATER_THAN,
            int32Column,
            outNegativeRangeDoubleConstant);
    Filter actualFilter3 =
        PredicateUtils.convertPredicateToFilter(
            predicate3, int32MeasurementColumnsIndexMap, int32SchemaMap, null, null, null);
    Assert.assertEquals(new ValueIsNotNullOperator(0), actualFilter3);

    // 4. LessThan (<): int32 < -3.0E9
    // Result: FalseLiteralFilter
    Expression predicate4 =
        new ComparisonExpression(
            ComparisonExpression.Operator.LESS_THAN, int32Column, outNegativeRangeDoubleConstant);
    Filter actualFilter4 =
        PredicateUtils.convertPredicateToFilter(
            predicate4, int32MeasurementColumnsIndexMap, int32SchemaMap, null, null, null);
    Assert.assertEquals(new FalseLiteralFilter(), actualFilter4);

    // 5. Equal (=): int32 = -3.0E9
    // Result: FalseLiteralFilter
    Expression predicate5 =
        new ComparisonExpression(
            ComparisonExpression.Operator.EQUAL, int32Column, outNegativeRangeDoubleConstant);
    Filter actualFilter5 =
        PredicateUtils.convertPredicateToFilter(
            predicate5, int32MeasurementColumnsIndexMap, int32SchemaMap, null, null, null);
    Assert.assertEquals(new FalseLiteralFilter(), actualFilter5);

    // 6. NotEqual (!=): int32 != -3.0E9
    // Result: ValueIsNotNullOperator
    Expression predicate6 =
        new ComparisonExpression(
            ComparisonExpression.Operator.NOT_EQUAL, int32Column, outNegativeRangeDoubleConstant);
    Filter actualFilter6 =
        PredicateUtils.convertPredicateToFilter(
            predicate6, int32MeasurementColumnsIndexMap, int32SchemaMap, null, null, null);
    Assert.assertEquals(new ValueIsNotNullOperator(0), actualFilter6);
  }

  @Test
  public void testInt64LiteralAndInt32Column() {
    // Test INT64 constant ("123") with INT32 column.
    // Since this logic relies on standard type promotion (INT32 -> INT64) and shares the same
    // construction path for all operators, verifying one operator (>=) is sufficient.
    LongLiteral int64Constant = new LongLiteral("123");

    // int32Column >= 123 (Long)
    // result: LongFilterOperators.ValueGtEq(123)
    Expression predicate =
        new ComparisonExpression(
            ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL,
            new SymbolReference("int32Column"),
            int64Constant);

    Filter actualFilter =
        PredicateUtils.convertPredicateToFilter(
            predicate, int32MeasurementColumnsIndexMap, int32SchemaMap, null, null, null);

    Assert.assertEquals(new LongFilterOperators.ValueGtEq(0, 123), actualFilter);
  }

  @Test
  public void testBetweenIntAndDoubleLiteralAndInt32Column() {
    // int32Column BETWEEN 1 AND 2.5
    // The lower bound is rounded up to 1 and the upper bound is rounded down to 2, so the
    // floating point bounds are converted to the integral bounds [1, 2].
    // Result: IntegerFilterOperators.ValueBetweenAnd(1, 2)
    LongLiteral int64Constant = new LongLiteral("1");
    DoubleLiteral doubleLiteral = new DoubleLiteral("2.5");

    Expression predicate = new BetweenPredicate(int32Column, int64Constant, doubleLiteral);

    Filter actualFilter =
        PredicateUtils.convertPredicateToFilter(
            predicate, int32MeasurementColumnsIndexMap, int32SchemaMap, null, null, null);

    Assert.assertEquals(new IntegerFilterOperators.ValueBetweenAnd(0, 1, 2), actualFilter);
  }

  @Test
  public void testBetweenDoubleLiteralsAndInt32Column() {
    // int32Column BETWEEN 1.5 AND 2.5
    // The range [1.5, 2.5] contains only one integer, so the filter is converted to an
    // equality predicate.
    // Result: IntegerFilterOperators.ValueEq(2)
    DoubleLiteral lowerDoubleLiteral = new DoubleLiteral("1.5");
    DoubleLiteral upperDoubleLiteral = new DoubleLiteral("2.5");

    Expression predicate =
        new BetweenPredicate(int32Column, lowerDoubleLiteral, upperDoubleLiteral);

    Filter actualFilter =
        PredicateUtils.convertPredicateToFilter(
            predicate, int32MeasurementColumnsIndexMap, int32SchemaMap, null, null, null);

    Assert.assertEquals(new IntegerFilterOperators.ValueEq(0, 2), actualFilter);
  }

  @Test
  public void testBetweenDoubleLiteralsWithoutIntegerAndInt32Column() {
    // int32Column BETWEEN 1.2 AND 1.8
    // No integer lies in [1.2, 1.8], so the range is empty.
    // Result: FalseLiteralFilter (Always False)
    DoubleLiteral lowerDoubleLiteral = new DoubleLiteral("1.2");
    DoubleLiteral upperDoubleLiteral = new DoubleLiteral("1.8");

    Expression predicate =
        new BetweenPredicate(int32Column, lowerDoubleLiteral, upperDoubleLiteral);

    Filter actualFilter =
        PredicateUtils.convertPredicateToFilter(
            predicate, int32MeasurementColumnsIndexMap, int32SchemaMap, null, null, null);

    Assert.assertEquals(new FalseLiteralFilter(), actualFilter);
  }

  @Test
  public void testBetweenIntLiteralOverIntegerMaxAndInt32Column() {
    // int32Column BETWEEN 1 AND 4294967298
    // 4294967298 is greater than Integer.MAX_VALUE, so the bounds are kept as Long values and
    // the filter is constructed with INT64, which is the same promotion as the compare filter.
    // Result: LongFilterOperators.ValueBetweenAnd(1, 4294967298)
    LongLiteral int64Constant = new LongLiteral("1");
    LongLiteral overIntegerMaxConstant = new LongLiteral("4294967298");

    Expression predicate = new BetweenPredicate(int32Column, int64Constant, overIntegerMaxConstant);

    Filter actualFilter =
        PredicateUtils.convertPredicateToFilter(
            predicate, int32MeasurementColumnsIndexMap, int32SchemaMap, null, null, null);

    Assert.assertEquals(new LongFilterOperators.ValueBetweenAnd(0, 1L, 4294967298L), actualFilter);
  }

  @Test
  public void testBetweenIntLiteralsOverIntegerMaxAndInt32Column() {
    // Both bounds are greater than Integer.MAX_VALUE (approximately 2.14E9), so no value of
    // int32Column can satisfy the predicate.
    // Result: FalseLiteralFilter (Always False)
    LongLiteral outPositiveRangeLowerConstant = new LongLiteral("3000000000");
    LongLiteral outPositiveRangeUpperConstant = new LongLiteral("4000000000");

    Expression predicate =
        new BetweenPredicate(
            int32Column, outPositiveRangeLowerConstant, outPositiveRangeUpperConstant);

    Filter actualFilter =
        PredicateUtils.convertPredicateToFilter(
            predicate, int32MeasurementColumnsIndexMap, int32SchemaMap, null, null, null);

    Assert.assertEquals(new FalseLiteralFilter(), actualFilter);
  }

  @Test
  public void testBetweenLargeIntLiteralAndInt64Column() {
    // int64Column BETWEEN 9007199254740993 AND 9007199254740995
    // Both bounds are greater than 2^53, so converting them to double would lose precision.
    // The integral bounds are passed to the filter as they are.
    // Result: LongFilterOperators.ValueBetweenAnd(9007199254740993, 9007199254740995)
    LongLiteral belowPrecisionLimitLowerConstant = new LongLiteral("9007199254740993");
    LongLiteral belowPrecisionLimitUpperConstant = new LongLiteral("9007199254740995");

    Expression predicate =
        new BetweenPredicate(
            int64Column, belowPrecisionLimitLowerConstant, belowPrecisionLimitUpperConstant);

    Filter actualFilter =
        PredicateUtils.convertPredicateToFilter(
            predicate, int64MeasurementColumnsIndexMap, int64SchemaMap, null, null, null);

    Assert.assertEquals(
        new LongFilterOperators.ValueBetweenAnd(0, 9007199254740993L, 9007199254740995L),
        actualFilter);
  }

  @Test
  public void testBetweenIntLiteralsAndInt32Column() {
    // Regression test: both bounds are within the range of INT32, the filter keeps unchanged.
    // Result: IntegerFilterOperators.ValueBetweenAnd(1, 2)
    LongLiteral int64Constant = new LongLiteral("1");
    LongLiteral int64UpperConstant = new LongLiteral("2");

    Expression predicate = new BetweenPredicate(int32Column, int64Constant, int64UpperConstant);

    Filter actualFilter =
        PredicateUtils.convertPredicateToFilter(
            predicate, int32MeasurementColumnsIndexMap, int32SchemaMap, null, null, null);

    Assert.assertEquals(new IntegerFilterOperators.ValueBetweenAnd(0, 1, 2), actualFilter);
  }

  @Test
  public void testBetweenDoubleLiteralsAtLongMaxBoundaryAndInt64Column() {
    // 9223372036854775808.0 is exactly 2^63, which is out of the range of INT64.
    // (double) Long.MAX_VALUE rounds to the same value, so a "greater than Long.MAX_VALUE" check
    // would let it through and saturate to Long.MAX_VALUE, while the correct result is empty.
    // Result: FalseLiteralFilter
    DoubleLiteral boundaryConstant = new DoubleLiteral("9223372036854775808.0");

    Expression predicate = new BetweenPredicate(int64Column, boundaryConstant, boundaryConstant);

    Filter actualFilter =
        PredicateUtils.convertPredicateToFilter(
            predicate, int64MeasurementColumnsIndexMap, int64SchemaMap, null, null, null);

    Assert.assertEquals(new FalseLiteralFilter(), actualFilter);
  }

  @Test
  public void testBetweenDoubleLiteralAtLongMaxBoundaryAndInt64Column() {
    // int64Column BETWEEN 0.0 AND 9223372036854775808.0
    // The lower bound keeps 0, while the upper bound is 2^63 and saturates to Long.MAX_VALUE,
    // which is the expected upper bound of the whole INT64 range.
    // Result: LongFilterOperators.ValueBetweenAnd(0, Long.MAX_VALUE)
    DoubleLiteral zeroConstant = new DoubleLiteral("0.0");
    DoubleLiteral boundaryConstant = new DoubleLiteral("9223372036854775808.0");

    Expression predicate = new BetweenPredicate(int64Column, zeroConstant, boundaryConstant);

    Filter actualFilter =
        PredicateUtils.convertPredicateToFilter(
            predicate, int64MeasurementColumnsIndexMap, int64SchemaMap, null, null, null);

    Assert.assertEquals(
        new LongFilterOperators.ValueBetweenAnd(0, 0L, Long.MAX_VALUE), actualFilter);
  }
}
