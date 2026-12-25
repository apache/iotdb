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

public class VariantOperatorValidatorTest {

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
    // refined numeric superType passes
    VariantOperatorValidator.validateAggregate("sum", List.of(INT64));
    VariantOperatorValidator.validateAggregate("avg", List.of(DOUBLE));
    // unresolved VARIANT placeholder is deferred to execution
    VariantOperatorValidator.validateAggregate("sum", List.of(VARIANT));
    VariantOperatorValidator.validateAggregate("sum", Collections.singletonList(null));
    VariantOperatorValidator.validateAggregate("sum", Collections.emptyList());
    // non-numeric superType is rejected
    assertRejected(() -> VariantOperatorValidator.validateAggregate("sum", List.of(TEXT)));
    assertRejected(
        () -> VariantOperatorValidator.validateAggregate("stddev_pop", List.of(BOOLEAN)));
    // sum requires a math numeric type, TIMESTAMP is rejected
    assertRejected(() -> VariantOperatorValidator.validateAggregate("sum", List.of(TIMESTAMP)));
  }

  @Test
  public void testTwoArgumentAggregates() {
    VariantOperatorValidator.validateAggregate("corr", List.of(INT32, TIMESTAMP));
    VariantOperatorValidator.validateAggregate("corr", List.of(VARIANT, INT64));
    assertRejected(() -> VariantOperatorValidator.validateAggregate("corr", List.of(TEXT, INT64)));
    assertRejected(
        () -> VariantOperatorValidator.validateAggregate("regr_slope", List.of(DOUBLE, TEXT)));
  }

  @Test
  public void testPassThroughAggregates() {
    for (String functionName : Arrays.asList("first", "last", "mode", "count")) {
      VariantOperatorValidator.validateAggregate(functionName, List.of(TEXT));
      VariantOperatorValidator.validateAggregate(functionName, List.of(VARIANT));
    }
    // min/max require an orderable argument: a resolved superType passes, unresolved is rejected
    for (String functionName : Arrays.asList("min", "max")) {
      VariantOperatorValidator.validateAggregate(functionName, List.of(TEXT));
      VariantOperatorValidator.validateAggregate(functionName, List.of(INT64));
      assertRejected(
          () -> VariantOperatorValidator.validateAggregate(functionName, List.of(VARIANT)));
    }
    // extreme also requires numeric: resolved non-numeric fails the numeric check, unresolved has
    // no superType; max_by/min_by order key (arg 1) must be orderable
    VariantOperatorValidator.validateAggregate("extreme", List.of(DOUBLE));
    assertRejected(() -> VariantOperatorValidator.validateAggregate("extreme", List.of(VARIANT)));
    VariantOperatorValidator.validateAggregate("max_by", List.of(VARIANT, INT64));
    assertRejected(
        () -> VariantOperatorValidator.validateAggregate("max_by", List.of(INT64, VARIANT)));
    assertRejected(
        () -> VariantOperatorValidator.validateAggregate("min_by", List.of(INT64, VARIANT)));
  }

  @Test
  public void testKeys() {
    VariantOperatorValidator.validateKey(INT64, "GROUP BY");
    VariantOperatorValidator.validateKey(DOUBLE, "ORDER BY");
    VariantOperatorValidator.validateKey(TEXT, "DISTINCT");
    VariantOperatorValidator.validateKey(TIMESTAMP, "JOIN");
    // any known superType is accepted
    VariantOperatorValidator.validateKey(BOOLEAN, "ORDER BY");
    // unresolved VARIANT placeholder is rejected because no key encoding can be built
    assertRejected(() -> VariantOperatorValidator.validateKey(VARIANT, "GROUP BY"));
    assertRejected(() -> VariantOperatorValidator.validateKey(null, "GROUP BY"));
  }

  @Test
  public void testNumericScalarFunctions() {
    VariantOperatorValidator.validateScalar("sin", List.of(INT32));
    VariantOperatorValidator.validateScalar("abs", List.of(VARIANT));
    VariantOperatorValidator.validateScalar("round", List.of(DOUBLE, INT32));
    assertRejected(() -> VariantOperatorValidator.validateScalar("abs", List.of(TEXT)));
    assertRejected(() -> VariantOperatorValidator.validateScalar("round", List.of(DOUBLE, TEXT)));
  }

  @Test
  public void testCharScalarFunctions() {
    VariantOperatorValidator.validateScalar("upper", List.of(TEXT));
    VariantOperatorValidator.validateScalar("concat", List.of(TEXT, VARIANT));
    // substring's positions are integer, only the first argument is a string
    VariantOperatorValidator.validateScalar("substring", List.of(TEXT, INT64, INT64));
    assertRejected(() -> VariantOperatorValidator.validateScalar("upper", List.of(INT64)));
    assertRejected(
        () -> VariantOperatorValidator.validateScalar("substring", List.of(INT64, INT64)));
    assertRejected(() -> VariantOperatorValidator.validateScalar("concat", List.of(TEXT, INT64)));
  }
}
