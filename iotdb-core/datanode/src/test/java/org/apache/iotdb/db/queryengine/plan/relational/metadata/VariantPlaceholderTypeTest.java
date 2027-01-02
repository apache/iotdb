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

package org.apache.iotdb.db.queryengine.plan.relational.metadata;

import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.plan.relational.function.OperatorType;

import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.TypeEnum;
import org.junit.Test;

import java.util.Collections;
import java.util.List;

import static org.apache.tsfile.read.common.type.IntType.INT32;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.apache.tsfile.read.common.type.TimestampType.TIMESTAMP;
import static org.apache.tsfile.read.common.type.VariantType.VARIANT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/**
 * Analyze leaves VARIANT arguments without validation: operators and functions with a statically
 * known output type keep it (count/sum/approx_most_frequent/comparison), the rest yields a VARIANT
 * placeholder that the FE refiner re-infers from the column superType.
 */
public class VariantPlaceholderTypeTest {

  private static Type functionType(String functionName) {
    return TableMetadataImpl.getFunctionType(functionName, List.of(VARIANT));
  }

  private static Type functionType(String functionName, int argumentCount) {
    return TableMetadataImpl.getFunctionType(
        functionName, Collections.nCopies(argumentCount, VARIANT));
  }

  @Test
  public void testStaticallyTypedAggregatesKeepTheirType() {
    for (String countFunction :
        List.of("count", "count_all", "count_if", "approx_count_distinct")) {
      assertEquals(TypeEnum.INT64, functionType(countFunction).getTypeEnum());
    }
    for (String singleArgDoubleFunction :
        List.of(
            "sum",
            "avg",
            "stddev",
            "stddev_pop",
            "stddev_samp",
            "variance",
            "var_pop",
            "var_samp",
            "skewness",
            "kurtosis",
            "integral")) {
      assertEquals(
          singleArgDoubleFunction,
          TypeEnum.DOUBLE,
          functionType(singleArgDoubleFunction).getTypeEnum());
    }
    for (String twoArgDoubleFunction :
        List.of("corr", "covar_pop", "covar_samp", "regr_slope", "regr_intercept")) {
      assertEquals(
          twoArgDoubleFunction,
          TypeEnum.DOUBLE,
          functionType(twoArgDoubleFunction, 2).getTypeEnum());
    }
    assertEquals(TypeEnum.DOUBLE, functionType("irate", 2).getTypeEnum());
    for (String fourArgDoubleFunction : List.of("rate", "increase", "delta")) {
      assertEquals(
          fourArgDoubleFunction,
          TypeEnum.DOUBLE,
          functionType(fourArgDoubleFunction, 4).getTypeEnum());
    }
    assertEquals(TypeEnum.STRING, functionType("approx_most_frequent", 3).getTypeEnum());
  }

  @Test
  public void testOtherAggregatesAndFunctionsUseVariantPlaceholder() {
    for (String singleArgFunction : List.of("mode", "min", "max", "extreme", "percentile")) {
      assertEquals(
          singleArgFunction,
          TypeEnum.VARIANT,
          functionType(singleArgFunction, singleArgFunction.equals("percentile") ? 2 : 1)
              .getTypeEnum());
    }
    // first/last take the value and the time column
    for (String twoArgFunction : List.of("first", "last")) {
      assertEquals(twoArgFunction, TypeEnum.VARIANT, functionType(twoArgFunction, 2).getTypeEnum());
    }
    for (String functionName : List.of("abs", "upper", "substring", "date_bin")) {
      assertEquals(functionName, TypeEnum.VARIANT, functionType(functionName).getTypeEnum());
    }
  }

  @Test
  public void testVariantCallsStillValidateArityAndNonVariantArguments() {
    // MODE(v, time), FIRST(v, time, x) and MAX_BY(v, x, x) are rejected just like calls without a
    // VARIANT argument
    assertThrows(
        SemanticException.class,
        () -> TableMetadataImpl.getFunctionType("mode", List.of(VARIANT, TIMESTAMP)));
    assertThrows(
        SemanticException.class,
        () -> TableMetadataImpl.getFunctionType("first", List.of(VARIANT, TIMESTAMP, INT32)));
    assertThrows(
        SemanticException.class,
        () -> TableMetadataImpl.getFunctionType("max_by", List.of(VARIANT, INT32, INT32)));
  }

  @Test
  public void testVariantComparisonYieldsBooleanOtherOperatorsPlaceholder() throws Exception {
    TableMetadataImpl metadata = new TableMetadataImpl();

    for (OperatorType comparison :
        List.of(
            OperatorType.EQUAL,
            OperatorType.LESS_THAN,
            OperatorType.LESS_THAN_OR_EQUAL,
            OperatorType.IS_DISTINCT_FROM,
            OperatorType.COMPARISON_UNORDERED_LAST,
            OperatorType.COMPARISON_UNORDERED_FIRST)) {
      assertEquals(
          comparison.name(),
          TypeEnum.BOOLEAN,
          metadata.getOperatorReturnType(comparison, List.of(VARIANT, INT64)).getTypeEnum());
    }
    assertEquals(
        TypeEnum.VARIANT,
        metadata.getOperatorReturnType(OperatorType.ADD, List.of(VARIANT, INT64)).getTypeEnum());
  }
}
