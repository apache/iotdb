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

package org.apache.iotdb.calc.plan.planner;

import org.apache.iotdb.commons.queryengine.plan.analyze.ITableTypeProvider;
import org.apache.iotdb.commons.queryengine.plan.relational.function.BoundSignature;
import org.apache.iotdb.commons.queryengine.plan.relational.function.FunctionId;
import org.apache.iotdb.commons.queryengine.plan.relational.function.FunctionKind;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.FunctionNullability;
import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ResolvedFunction;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.node.AggregationNode;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.type.Type;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.tsfile.read.common.type.DoubleType.DOUBLE;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.apache.tsfile.read.common.type.VariantType.VARIANT;
import static org.junit.Assert.assertEquals;

/**
 * The aggregation signature carries the analyze-time VARIANT placeholder; the accumulator must be
 * built with the refined superType only for the arguments that take part in a computation. This
 * covers the per-argument refinement decision.
 */
public class AggregationVariantRefinementTest {

  private static class MapTypeProvider implements ITableTypeProvider {
    private final Map<Symbol, Type> types = new HashMap<>();

    MapTypeProvider put(Symbol symbol, Type type) {
      types.put(symbol, type);
      return this;
    }

    @Override
    public Type getTableModelType(Symbol symbol) {
      return types.get(symbol);
    }

    @Override
    public boolean isSymbolExist(Symbol symbol) {
      return types.containsKey(symbol);
    }

    @Override
    public void putTableModelType(Symbol symbol, Type type) {
      types.put(symbol, type);
    }

    @Override
    public Map<Symbol, Type> allTableModelTypes() {
      return types;
    }
  }

  private static AggregationNode.Aggregation aggregation(
      String name,
      List<Type> signatureArgumentTypes,
      List<Expression> arguments,
      boolean distinct) {
    ResolvedFunction function =
        new ResolvedFunction(
            new BoundSignature(name, VARIANT, ImmutableList.copyOf(signatureArgumentTypes)),
            new FunctionId(name),
            FunctionKind.AGGREGATE,
            true,
            FunctionNullability.getAggregationFunctionNullability(signatureArgumentTypes.size()));
    return new AggregationNode.Aggregation(
        function, arguments, distinct, Optional.empty(), Optional.empty(), Optional.empty());
  }

  private static List<TSDataType> resolve(
      String name,
      List<Type> signatureArgumentTypes,
      List<Expression> arguments,
      boolean distinct,
      ITableTypeProvider typeProvider) {
    return TableOperatorGenerator.resolveAggregationArgumentTypes(
        aggregation(name, signatureArgumentTypes, arguments, distinct), typeProvider);
  }

  private static Expression ref(String name) {
    return new SymbolReference(name);
  }

  @Test
  public void testValueComparingAggregatesUseSuperType() {
    MapTypeProvider provider = new MapTypeProvider().put(new Symbol("v"), INT64);

    assertEquals(
        List.of(TSDataType.INT64),
        resolve("min", List.of(VARIANT), List.of(ref("v")), false, provider));
    assertEquals(
        List.of(TSDataType.INT64),
        resolve("max", List.of(VARIANT), List.of(ref("v")), false, provider));
    assertEquals(
        List.of(TSDataType.INT64),
        resolve("sum", List.of(VARIANT), List.of(ref("v")), false, provider));
    assertEquals(
        List.of(TSDataType.INT64),
        resolve("approx_count_distinct", List.of(VARIANT), List.of(ref("v")), false, provider));
    // percentile(v, percentage): only the value column is refined
    assertEquals(
        List.of(TSDataType.INT64, TSDataType.DOUBLE),
        resolve(
            "percentile", List.of(VARIANT, DOUBLE), List.of(ref("v"), ref("p")), false, provider));
  }

  @Test
  public void testRawValueAggregatesKeepVariant() {
    MapTypeProvider provider = new MapTypeProvider().put(new Symbol("v"), INT64);

    for (String name : Arrays.asList("first", "last", "mode", "count", "count_all", "count_if")) {
      assertEquals(
          List.of(TSDataType.VARIANT),
          resolve(name, List.of(VARIANT), List.of(ref("v")), false, provider));
    }
  }

  @Test
  public void testDistinctAlwaysUsesSuperType() {
    MapTypeProvider provider = new MapTypeProvider().put(new Symbol("v"), INT64);

    // count(DISTINCT v) hashes the value by its type, so the refined type is needed
    assertEquals(
        List.of(TSDataType.INT64),
        resolve("count", List.of(VARIANT), List.of(ref("v")), true, provider));
    assertEquals(
        List.of(TSDataType.INT64),
        resolve("first", List.of(VARIANT), List.of(ref("v")), true, provider));
  }

  @Test
  public void testMaxMinByRefineOnlyKey() {
    MapTypeProvider provider =
        new MapTypeProvider().put(new Symbol("x"), INT64).put(new Symbol("y"), INT64);
    List<Expression> arguments = List.of(ref("x"), ref("y"));

    // x is returned raw, y is the comparison key
    assertEquals(
        List.of(TSDataType.VARIANT, TSDataType.INT64),
        resolve("max_by", List.of(VARIANT, VARIANT), arguments, false, provider));
    assertEquals(
        List.of(TSDataType.VARIANT, TSDataType.INT64),
        resolve("min_by", List.of(VARIANT, VARIANT), arguments, false, provider));

    // unresolved key stays VARIANT
    MapTypeProvider unresolved =
        new MapTypeProvider().put(new Symbol("x"), INT64).put(new Symbol("y"), VARIANT);
    assertEquals(
        List.of(TSDataType.VARIANT, TSDataType.VARIANT),
        resolve("max_by", List.of(VARIANT, VARIANT), arguments, false, unresolved));
  }

  @Test
  public void testFirstByKeepsAllArgumentsRaw() {
    MapTypeProvider provider =
        new MapTypeProvider()
            .put(new Symbol("x"), INT64)
            .put(new Symbol("y"), INT64)
            .put(new Symbol("t"), INT64);
    List<Expression> arguments = List.of(ref("x"), ref("y"), ref("t"));

    // y only filters nulls and t is the time column: neither takes part in the comparison
    assertEquals(
        List.of(TSDataType.VARIANT, TSDataType.VARIANT, TSDataType.VARIANT),
        resolve("first_by", List.of(VARIANT, VARIANT, VARIANT), arguments, false, provider));
    assertEquals(
        List.of(TSDataType.VARIANT, TSDataType.VARIANT, TSDataType.VARIANT),
        resolve("last_by", List.of(VARIANT, VARIANT, VARIANT), arguments, false, provider));
  }

  @Test
  public void testUnresolvedArgumentFallsBackToPlaceholder() {
    MapTypeProvider provider = new MapTypeProvider().put(new Symbol("v"), VARIANT);

    assertEquals(
        List.of(TSDataType.VARIANT),
        resolve("min", List.of(VARIANT), List.of(ref("v")), false, provider));
  }

  @Test
  public void testWindowAggregateSharesAggregateRefinement() {
    MapTypeProvider provider = new MapTypeProvider().put(new Symbol("v"), INT64);

    // window aggregates have no DISTINCT and resolve the refined symbol type like group aggregates
    assertEquals(
        List.of(TSDataType.INT64),
        TableOperatorGenerator.resolveAggregationArgumentTypes(
            aggregation("sum", List.of(VARIANT), List.of(ref("v")), false).getResolvedFunction(),
            List.of(ref("v")),
            false,
            provider));
    assertEquals(
        List.of(TSDataType.VARIANT),
        TableOperatorGenerator.resolveAggregationArgumentTypes(
            aggregation("first", List.of(VARIANT), List.of(ref("v")), false).getResolvedFunction(),
            List.of(ref("v")),
            false,
            provider));
  }
}
