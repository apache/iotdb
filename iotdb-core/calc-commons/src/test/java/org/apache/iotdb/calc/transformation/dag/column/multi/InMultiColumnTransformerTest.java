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

package org.apache.iotdb.calc.transformation.dag.column.multi;

import org.apache.iotdb.calc.execution.relational.ColumnTransformerBuilder;
import org.apache.iotdb.calc.transformation.dag.column.ColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.column.leaf.IdentityColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.column.leaf.LeafColumnTransformer;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BooleanLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.DoubleLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FloatLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InListExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Literal;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NullLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.StringLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.TimeColumn;
import org.apache.tsfile.read.common.type.BooleanType;
import org.apache.tsfile.read.common.type.DoubleType;
import org.apache.tsfile.read.common.type.FloatType;
import org.apache.tsfile.read.common.type.IntType;
import org.apache.tsfile.read.common.type.LongType;
import org.apache.tsfile.read.common.type.StringType;
import org.apache.tsfile.read.common.type.Type;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;

@RunWith(Parameterized.class)
public class InMultiColumnTransformerTest {
  @Parameterized.Parameters(name = "{0}")
  public static Object[][] types() {
    return new Object[][] {
      {IntType.INT32, 1, 0, new LongLiteral("0")},
      {LongType.INT64, 1L, 0L, new LongLiteral("0")},
      {FloatType.FLOAT, 1.0f, 0.0f, new FloatLiteral("0.0")},
      {DoubleType.DOUBLE, 1.0, 0.0, new DoubleLiteral("0.0")},
      {BooleanType.BOOLEAN, true, false, BooleanLiteral.FALSE_LITERAL},
      {
        StringType.STRING,
        new StringLiteral("a").getTsValue(),
        new StringLiteral("b").getTsValue(),
        new StringLiteral("b")
      }
    };
  }

  private final Type type;
  private final Object a;
  private final Object b;
  private final Literal literalB;

  public InMultiColumnTransformerTest(Type type, Object a, Object b, Literal literalB) {
    this.type = type;
    this.a = a;
    this.b = b;
    this.literalB = literalB;
  }

  @Test
  public void testDynamicAndConstantMatches() {
    ColumnTransformer in = transformer(List.of(literalB), column(a, b), column(a, null));
    in.tryEvaluate();
    assertResult(in.getColumn(), true, true);
  }

  @Test
  public void testNullLiteralWithDynamicAndConstantCandidates() {
    ColumnTransformer in =
        transformer(List.of(new NullLiteral(), literalB), column(a, a, b), column(b, a, null));
    in.tryEvaluate();
    assertResult(in.getColumn(), null, true, true);
  }

  @Test
  public void testMaskedRowDoesNotHideMatch() {
    ColumnTransformer in = transformer(List.of(literalB), column(a, b), column(a, b));
    in.evaluateWithSelection(new boolean[] {true, false});
    assertResult(in.getColumn(), true, null);
  }

  @Test
  public void testTwoCandidatesWithTwoRows() {
    ColumnTransformer in = transformer(List.of(), column(a, b), column(a, b), column(b, a));
    in.evaluateWithSelection(new boolean[] {true, false});
    assertResult(in.getColumn(), true, null);
  }

  @Test
  public void testNullCandidateDoesNotMatchDefaultValue() {
    // A null slot can contain 0 or false in the underlying array.
    ColumnTransformer in = transformer(List.of(), column(b, a), column(null, a));
    in.tryEvaluate();
    assertResult(in.getColumn(), null, true);
  }

  @Test
  public void testNullableCandidatesWithSelection() {
    ColumnTransformer in =
        transformer(
            List.of(),
            column(a, a, a, a, a),
            column(null, b, null, b, a),
            column(b, null, a, b, a));
    in.evaluateWithSelection(new boolean[] {true, true, true, true, false});
    assertResult(in.getColumn(), null, null, true, false, null);
  }

  @Test
  public void testSecondCandidateMatchAndNullInput() {
    ColumnTransformer in =
        transformer(List.of(), column(a, null, a), column(null, a, b), column(a, a, b));
    in.tryEvaluate();
    assertResult(in.getColumn(), true, null, false);
  }

  @Test
  public void testEmptyBlock() {
    ColumnTransformer in = transformer(List.of(), column(), column());
    in.tryEvaluate();
    assertResult(in.getColumn());
  }

  private ColumnTransformer transformer(List<Literal> literals, Column... columns) {
    int size = columns[0].getPositionCount();
    TsBlock block = new TsBlock(new TimeColumn(size, new long[size]), columns);
    SymbolReference input = new SymbolReference("x");
    List<Expression> candidates = new ArrayList<>(literals);
    Map<Expression, ColumnTransformer> cache = new HashMap<>();
    List<LeafColumnTransformer> leaves = new ArrayList<>();
    for (int i = 0; i < columns.length; i++) {
      SymbolReference symbol = i == 0 ? input : new SymbolReference("y" + i);
      if (i > 0) {
        candidates.add(symbol);
      }
      IdentityColumnTransformer child = new IdentityColumnTransformer(type, i);
      cache.put(symbol, child);
      leaves.add(child);
    }
    ColumnTransformerBuilder.Context context =
        new ColumnTransformerBuilder.Context(
            null,
            leaves,
            Map.of(),
            cache,
            Map.of(),
            List.of(),
            List.of(),
            columns.length,
            null,
            null,
            null);
    InPredicate predicate = new InPredicate(input, new InListExpression(candidates));
    ColumnTransformer in = new ColumnTransformerBuilder().process(predicate, context);
    leaves.forEach(leaf -> leaf.initFromTsBlock(block));
    return in;
  }

  private Column column(Object... values) {
    ColumnBuilder builder = type.createColumnBuilder(values.length);
    for (Object value : values) {
      if (value == null) {
        builder.appendNull();
      } else {
        builder.writeObject(value);
      }
    }
    return builder.build();
  }

  private static void assertResult(Column actual, Boolean... expected) {
    assertEquals(expected.length, actual.getPositionCount());
    for (int i = 0; i < expected.length; i++) {
      assertEquals("row " + i, expected[i], actual.isNull(i) ? null : actual.getBoolean(i));
    }
  }
}
