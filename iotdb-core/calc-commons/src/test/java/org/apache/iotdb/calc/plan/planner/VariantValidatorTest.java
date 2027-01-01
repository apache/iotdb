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

import org.apache.iotdb.commons.exception.SemanticException;

import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.tsfile.read.common.type.BinaryType.TEXT;
import static org.apache.tsfile.read.common.type.BooleanType.BOOLEAN;
import static org.apache.tsfile.read.common.type.DoubleType.DOUBLE;
import static org.apache.tsfile.read.common.type.IntType.INT32;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.apache.tsfile.read.common.type.TimestampType.TIMESTAMP;
import static org.apache.tsfile.read.common.type.VariantType.VARIANT;

public class VariantValidatorTest {

  private static void assertRejected(Runnable validation) {
    try {
      validation.run();
      Assert.fail("expected SemanticException");
    } catch (SemanticException e) {
      // expected
    }
  }

  @Test
  public void testNumericAggregates() {
    // refined superTypes pass; their family is validated by the regular metadata lookup
    VariantValidator.validateAggregate("sum", List.of(INT64));
    VariantValidator.validateAggregate("avg", List.of(DOUBLE));
    VariantValidator.validateAggregate("sum", List.of(TEXT));
    // unresolved superType (leftover VARIANT placeholder) is rejected
    assertRejected(() -> VariantValidator.validateAggregate("sum", List.of(VARIANT)));
    // absent argument types (not a plain column reference) are left to execution
    VariantValidator.validateAggregate("sum", Collections.singletonList(null));
    VariantValidator.validateAggregate("sum", Collections.emptyList());
    assertRejected(() -> VariantValidator.validateAggregate("stddev_pop", List.of(VARIANT)));
  }

  @Test
  public void testTwoArgumentAggregates() {
    VariantValidator.validateAggregate("corr", List.of(INT32, TIMESTAMP));
    assertRejected(() -> VariantValidator.validateAggregate("corr", List.of(VARIANT, INT64)));
    assertRejected(() -> VariantValidator.validateAggregate("corr", List.of(INT64, VARIANT)));
    // refined family compatibility is validated by the metadata lookup
    VariantValidator.validateAggregate("corr", List.of(TEXT, INT64));
    VariantValidator.validateAggregate("regr_slope", List.of(DOUBLE, TEXT));
  }

  @Test
  public void testPassThroughAggregates() {
    for (String functionName : Arrays.asList("first", "last", "mode", "count")) {
      VariantValidator.validateAggregate(functionName, List.of(TEXT));
      VariantValidator.validateAggregate(functionName, List.of(VARIANT));
    }
    // min/max require an orderable argument: a resolved superType passes, unresolved is rejected
    for (String functionName : Arrays.asList("min", "max")) {
      VariantValidator.validateAggregate(functionName, List.of(TEXT));
      VariantValidator.validateAggregate(functionName, List.of(INT64));
      assertRejected(() -> VariantValidator.validateAggregate(functionName, List.of(VARIANT)));
    }
    // extreme also requires numeric: resolved non-numeric fails the numeric check, unresolved has
    // no superType; max_by/min_by order key (arg 1) must be orderable
    VariantValidator.validateAggregate("extreme", List.of(DOUBLE));
    assertRejected(() -> VariantValidator.validateAggregate("extreme", List.of(VARIANT)));
    VariantValidator.validateAggregate("max_by", List.of(VARIANT, INT64));
    assertRejected(() -> VariantValidator.validateAggregate("max_by", List.of(INT64, VARIANT)));
    assertRejected(() -> VariantValidator.validateAggregate("min_by", List.of(INT64, VARIANT)));
  }

  @Test
  public void testCountIfAndApproxMostFrequentRequireResolvedValueArgument() {
    VariantValidator.validateAggregate("count_if", List.of(BOOLEAN));
    assertRejected(() -> VariantValidator.validateAggregate("count_if", List.of(VARIANT)));
    VariantValidator.validateAggregate("approx_most_frequent", List.of(TEXT, INT32, INT32));
    assertRejected(
        () ->
            VariantValidator.validateAggregate(
                "approx_most_frequent", List.of(VARIANT, INT32, INT32)));
    // resolved families are validated by the regular metadata lookup
    VariantValidator.validateAggregate("count_if", List.of(INT64));
  }

  @Test
  public void testKeys() {
    VariantValidator.validateKey(INT64, "GROUP BY");
    VariantValidator.validateKey(DOUBLE, "ORDER BY");
    VariantValidator.validateKey(TEXT, "DISTINCT");
    VariantValidator.validateKey(TIMESTAMP, "JOIN");
    // any known superType is accepted
    VariantValidator.validateKey(BOOLEAN, "ORDER BY");
    // unresolved VARIANT placeholder is rejected because no key encoding can be built
    assertRejected(() -> VariantValidator.validateKey(VARIANT, "GROUP BY"));
    assertRejected(() -> VariantValidator.validateKey(null, "GROUP BY"));
  }

  @Test
  public void testScalarFunctionsRejectUnresolvedVariant() {
    VariantValidator.validateScalar("sin", List.of(INT32));
    VariantValidator.validateScalar("round", List.of(DOUBLE, INT32));
    VariantValidator.validateScalar("upper", List.of(TEXT));
    // refined family compatibility is validated by the regular analyze pass
    VariantValidator.validateScalar("abs", List.of(TEXT));
    VariantValidator.validateScalar("round", List.of(DOUBLE, TEXT));
    VariantValidator.validateScalar("upper", List.of(INT64));
    VariantValidator.validateScalar("substring", List.of(INT64, INT64));
    VariantValidator.validateScalar("concat", List.of(TEXT, INT64));
    // unresolved superType (leftover VARIANT placeholder) is rejected
    assertRejected(() -> VariantValidator.validateScalar("abs", List.of(VARIANT)));
    assertRejected(() -> VariantValidator.validateScalar("concat", List.of(TEXT, VARIANT)));
    // UDFs own their dynamic VARIANT handling
    VariantValidator.validateScalar("my_udf", List.of(VARIANT));
  }
}
