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

package org.apache.iotdb.calc.execution.operator.process;

import org.apache.iotdb.calc.execution.relational.ColumnTransformerBuilder;
import org.apache.iotdb.calc.i18n.CalcMessages;
import org.apache.iotdb.calc.transformation.dag.column.ColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.column.leaf.IdentityColumnTransformer;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.DoubleLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FloatLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.GenericLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InListExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Literal;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NullLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Row;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.StringLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.read.common.block.column.TimeColumn;
import org.apache.tsfile.read.common.type.DoubleType;
import org.apache.tsfile.read.common.type.FloatType;
import org.apache.tsfile.read.common.type.IntType;
import org.apache.tsfile.read.common.type.LongType;
import org.apache.tsfile.read.common.type.StringType;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.utils.Binary;
import org.junit.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class ColumnTransformerBuilderTest {

  private static final List<ColumnTransformer> NO_VALUE_TRANSFORMERS = ImmutableList.of();

  @Test
  public void testTupleInWithDuplicateNullableKeys() {
    SymbolReference first = new SymbolReference("tag1");
    SymbolReference second = new SymbolReference("tag2");
    Row exact = new Row(List.of(new StringLiteral("a"), new StringLiteral("b")));
    Row nullable = new Row(List.of(new StringLiteral("a"), new NullLiteral()));
    InPredicate predicate =
        new InPredicate(
            new Row(List.of(first, second)),
            new InListExpression(List.of(nullable, exact, nullable)));

    TsBlockBuilder builder = new TsBlockBuilder(List.of(TSDataType.STRING, TSDataType.STRING));
    for (String[] pair :
        List.of(new String[] {"a", "b"}, new String[] {"a", "c"}, new String[] {"b", "a"})) {
      builder.getTimeColumnBuilder().writeLong(builder.getPositionCount());
      for (int i = 0; i < pair.length; i++) {
        builder.getColumnBuilder(i).writeBinary(new Binary(pair[i], TSFileConfig.STRING_CHARSET));
      }
      builder.declarePosition();
    }
    TsBlock block = builder.build();
    Map<Expression, ColumnTransformer> cache = new HashMap<>();
    for (int i = 0; i < 2; i++) {
      IdentityColumnTransformer input = new IdentityColumnTransformer(StringType.STRING, i);
      input.initFromTsBlock(block);
      cache.put(i == 0 ? first : second, input);
    }
    ColumnTransformerBuilder.Context context =
        new ColumnTransformerBuilder.Context(
            null, List.of(), Map.of(), cache, Map.of(), List.of(), List.of(), 2, null, null, null);
    ColumnTransformer in = new ColumnTransformerBuilder().process(predicate, context);
    in.tryEvaluate();
    Column result = in.getColumn();
    assertEquals(3, result.getPositionCount());
    assertFalse(result.isNull(0));
    assertTrue(result.getBoolean(0));
    assertTrue(result.isNull(1));
    assertFalse(result.isNull(2));
    assertFalse(result.getBoolean(2));
  }

  @Test
  public void testInTransformerWithMatchingLiteralTypes() {
    // INT64 value accepts INT32 literals; FLOAT value accepts FLOAT literals.
    assertNotNull(
        ColumnTransformerBuilder.constructInColumnTransformerForTest(
            LongType.INT64,
            NO_VALUE_TRANSFORMERS,
            ImmutableList.of(new LongLiteral("1"), new LongLiteral("2147483648"))));
    assertNotNull(
        ColumnTransformerBuilder.constructInColumnTransformerForTest(
            FloatType.FLOAT, NO_VALUE_TRANSFORMERS, ImmutableList.of(new FloatLiteral("1.5"))));
  }

  @Test
  public void testFloatingPointInWithMixedNumericLiterals() {
    // Just above the midpoint between two floats. The scan filter rounds to double first,
    // landing on the midpoint, then rounds to the lower float.
    long lower = 1L << 53;
    long value = lower + (1L << 29) + 1;
    List<Literal> literals =
        List.of(
            new LongLiteral("18"),
            new LongLiteral(Long.toString(value)),
            new FloatLiteral("1.5"),
            new DoubleLiteral("27.5"));
    assertInMatchesOnlyFirst(FloatType.FLOAT, literals, (float) lower, Math.nextUp((float) lower));
    assertInMatchesOnlyFirst(
        DoubleType.DOUBLE, literals, (double) value, Math.nextUp((double) value));
  }

  private static void assertInMatchesOnlyFirst(
      Type type, List<Literal> literals, Object match, Object miss) {
    ColumnBuilder column = type.createColumnBuilder(2);
    column.writeObject(match);
    column.writeObject(miss);
    IdentityColumnTransformer input = new IdentityColumnTransformer(type, 0);
    input.addReferenceCount();
    input.initFromTsBlock(
        new TsBlock(new TimeColumn(2, new long[2]), new Column[] {column.build()}));
    ColumnTransformer in =
        ColumnTransformerBuilder.constructInColumnTransformerForTest(
            type, List.of(input), literals);
    in.addReferenceCount();
    in.tryEvaluate();
    Column result = in.getColumn();
    assertFalse(result.isNull(0));
    assertTrue(result.getBoolean(0));
    assertFalse(result.isNull(1));
    assertFalse(result.getBoolean(1));
  }

  @Test
  public void testInTransformerMismatchReportsSpecificConversion() {
    // The first literal is valid. Report the incompatible string that follows it.
    Throwable e =
        assertThrows(
            SemanticException.class,
            () ->
                ColumnTransformerBuilder.constructInColumnTransformerForTest(
                    FloatType.FLOAT,
                    NO_VALUE_TRANSFORMERS,
                    ImmutableList.of(new LongLiteral("18"), new StringLiteral("invalid"))));
    // The raw ClassCastException must be converted into a semantic error (701), so that it is
    // reported as a user-facing query error instead of an internal failure.
    assertTrue(e instanceof SemanticException);
    assertEquals(
        TSStatusCode.SEMANTIC_ERROR.getStatusCode(), ((SemanticException) e).getErrorCode());
    assertEquals(
        String.format(CalcMessages.IN_LIST_LITERAL_CANNOT_BE_CONVERTED_TO_TYPE, "STRING", "FLOAT"),
        e.getMessage());
  }

  @Test
  public void testInTransformerMismatchReportsFirstFailingLiteral() {
    // The reported literal type is the first one the transformer cannot convert, in list order.
    Throwable e =
        assertThrows(
            SemanticException.class,
            () ->
                ColumnTransformerBuilder.constructInColumnTransformerForTest(
                    IntType.INT32,
                    NO_VALUE_TRANSFORMERS,
                    ImmutableList.<Literal>of(
                        new DoubleLiteral("1.5"), new GenericLiteral("DATE", "2024-08-01"))));
    assertTrue(e instanceof SemanticException);
    assertEquals(
        TSStatusCode.SEMANTIC_ERROR.getStatusCode(), ((SemanticException) e).getErrorCode());
    assertEquals(
        String.format(CalcMessages.IN_LIST_LITERAL_CANNOT_BE_CONVERTED_TO_TYPE, "DOUBLE", "INT32"),
        e.getMessage());
  }

  @Test
  public void testInTransformerMismatchReportsGenericLiteralType() {
    // A GenericLiteral reports its own type name (here DATE) when it is the failing item.
    Throwable e =
        assertThrows(
            SemanticException.class,
            () ->
                ColumnTransformerBuilder.constructInColumnTransformerForTest(
                    IntType.INT32,
                    NO_VALUE_TRANSFORMERS,
                    ImmutableList.<Literal>of(new GenericLiteral("DATE", "2024-08-01"))));
    assertEquals(
        String.format(CalcMessages.IN_LIST_LITERAL_CANNOT_BE_CONVERTED_TO_TYPE, "DATE", "INT32"),
        e.getMessage());
  }
}
