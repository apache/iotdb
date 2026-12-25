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

import org.apache.iotdb.calc.i18n.CalcMessages;
import org.apache.iotdb.commons.exception.SemanticException;

import org.apache.tsfile.read.common.type.Type;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils.isCharType;
import static org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils.isNumericType;
import static org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils.isSupportedMathNumericType;
import static org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils.isUnknownType;
import static org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils.isVariantType;

/**
 * Inline validation of VARIANT arguments when the operator is built. The FE {@code
 * VariantTypeRefiner} replaces the VARIANT placeholder of a scan column with its superType, so a
 * non-VARIANT argument type here is the superType and is validated as such. A leftover VARIANT
 * placeholder (or no type at all) means the superType is unresolved — no device type reported, or
 * mixed families. Keys (GROUP BY / ORDER BY / DISTINCT / JOIN) and orderable aggregate arguments
 * (min/max/extreme, *_by order key) are rejected in that case because no hash or comparator can be
 * built; other aggregate and scalar arguments are let through and execution fails on the per-value
 * mismatch.
 */
public final class VariantOperatorValidator {

  /** Aggregates whose value argument must be INT32/INT64/FLOAT/DOUBLE. */
  private static final Set<String> MATH_NUMERIC_AGGREGATES =
      Set.of(
          "avg",
          "sum",
          "extreme",
          "integral",
          "stddev",
          "stddev_pop",
          "stddev_samp",
          "variance",
          "var_pop",
          "var_samp",
          "rate",
          "increase",
          "irate",
          "delta");

  /** Aggregates whose value argument must be numeric or TIMESTAMP. */
  private static final Set<String> NUMERIC_AGGREGATES =
      Set.of("skewness", "kurtosis", "percentile", "approx_percentile");

  /** Aggregates whose two arguments must both be numeric or TIMESTAMP. */
  private static final Set<String> TWO_NUMERIC_AGGREGATES =
      Set.of("corr", "covar_pop", "covar_samp", "regr_slope", "regr_intercept");

  /** Scalar math functions whose argument must be INT32/INT64/FLOAT/DOUBLE. */
  private static final Set<String> MATH_NUMERIC_SCALAR_FUNCTIONS =
      Set.of(
          "sin", "cos", "tan", "asin", "acos", "atan", "sinh", "cosh", "tanh", "degrees", "radians",
          "abs", "sign", "ceil", "floor", "exp", "ln", "log10", "sqrt", "round");

  /** Scalar string functions whose string arguments must be TEXT/STRING. */
  private static final Set<String> CHAR_SCALAR_FUNCTIONS =
      Set.of(
          "upper",
          "lower",
          "replace",
          "substring",
          "trim",
          "ltrim",
          "rtrim",
          "regexp_like",
          "strpos",
          "starts_with",
          "ends_with",
          "concat",
          "strcmp");

  /** Orderable aggregate argument positions: min/max/extreme value, max_by/min_by order key. */
  private static final Map<String, Integer> ORDERABLE_ARGUMENT_POSITIONS =
      Map.of("min", 0, "max", 0, "extreme", 0, "max_by", 1, "min_by", 1);

  private VariantOperatorValidator() {}

  public static void validateAggregate(String functionName, List<Type> argumentTypes) {
    String name = functionName.toLowerCase(Locale.ENGLISH);
    Integer orderablePosition = ORDERABLE_ARGUMENT_POSITIONS.get(name);
    if (orderablePosition != null) {
      checkOrderableArgument(functionName, argumentTypes, orderablePosition);
    }
    if (MATH_NUMERIC_AGGREGATES.contains(name)) {
      checkNumericArgument(
          CalcMessages
              .EXCEPTION_AGGREGATE_FUNCTION_ARG_REQUIRES_A_NUMERIC_ARGUMENT_BUT_THE_VARIANT_COLUMN_SUPER_TYPE_IS_ARG_D0677F86,
          functionName,
          argumentTypes,
          0,
          true);
    } else if (NUMERIC_AGGREGATES.contains(name)) {
      checkNumericArgument(
          CalcMessages
              .EXCEPTION_AGGREGATE_FUNCTION_ARG_REQUIRES_A_NUMERIC_ARGUMENT_BUT_THE_VARIANT_COLUMN_SUPER_TYPE_IS_ARG_D0677F86,
          functionName,
          argumentTypes,
          0,
          false);
    } else if (TWO_NUMERIC_AGGREGATES.contains(name)) {
      checkNumericArgument(
          CalcMessages
              .EXCEPTION_AGGREGATE_FUNCTION_ARG_REQUIRES_A_NUMERIC_ARGUMENT_BUT_THE_VARIANT_COLUMN_SUPER_TYPE_IS_ARG_D0677F86,
          functionName,
          argumentTypes,
          0,
          false);
      checkNumericArgument(
          CalcMessages
              .EXCEPTION_AGGREGATE_FUNCTION_ARG_REQUIRES_A_NUMERIC_ARGUMENT_BUT_THE_VARIANT_COLUMN_SUPER_TYPE_IS_ARG_D0677F86,
          functionName,
          argumentTypes,
          1,
          false);
    }
  }

  /** GROUP BY / ORDER BY / DISTINCT / JOIN-equi-key on a VARIANT column requires a superType. */
  public static void validateKey(Type keyType, String operation) {
    if (keyType == null || isVariantType(keyType)) {
      throw new SemanticException(
          String.format(
              CalcMessages
                  .EXCEPTION_VARIANT_COLUMN_CANNOT_BE_USED_AS_ARG_KEY_BECAUSE_IT_HAS_NO_SUPER_TYPE_A18EB465,
              operation));
    }
  }

  public static void validateScalar(String functionName, List<Type> argumentTypes) {
    String name = functionName.toLowerCase(Locale.ENGLISH);
    if (MATH_NUMERIC_SCALAR_FUNCTIONS.contains(name)) {
      checkNumericArgument(
          CalcMessages
              .EXCEPTION_SCALAR_FUNCTION_ARG_REQUIRES_A_NUMERIC_ARGUMENT_BUT_THE_VARIANT_COLUMN_SUPER_TYPE_IS_ARG_AF849851,
          functionName,
          argumentTypes,
          0,
          true);
      if ("round".equals(name)) {
        checkNumericArgument(
            CalcMessages
                .EXCEPTION_SCALAR_FUNCTION_ARG_REQUIRES_A_NUMERIC_ARGUMENT_BUT_THE_VARIANT_COLUMN_SUPER_TYPE_IS_ARG_AF849851,
            functionName,
            argumentTypes,
            1,
            true);
      }
    } else if (CHAR_SCALAR_FUNCTIONS.contains(name)) {
      checkCharArgument(functionName, argumentTypes, 0);
      // substring's remaining arguments are integer positions, all other string functions take
      // string arguments only
      if (!"substring".equals(name)) {
        for (int i = 1; i < argumentTypes.size(); i++) {
          checkCharArgument(functionName, argumentTypes, i);
        }
      }
    }
  }

  /**
   * An orderable aggregation argument on an unresolved VARIANT column fails the build with a clear
   * message instead of a datatype error at execution: without a superType the values have no common
   * order.
   */
  private static void checkOrderableArgument(
      String functionName, List<Type> argumentTypes, int position) {
    if (position < argumentTypes.size() && isVariantType(argumentTypes.get(position))) {
      throw new SemanticException(
          String.format(
              CalcMessages
                  .EXCEPTION_AGGREGATE_FUNCTION_ARG_REQUIRES_AN_ORDERABLE_ARGUMENT_BUT_THE_VARIANT_COLUMN_HAS_NO_SUPER_TYPE_17746E73,
              functionName));
    }
  }

  private static void checkNumericArgument(
      String message,
      String functionName,
      List<Type> argumentTypes,
      int position,
      boolean mathSupportedOnly) {
    if (position >= argumentTypes.size()) {
      return;
    }
    Type type = argumentTypes.get(position);
    if (type == null || isVariantType(type) || isUnknownType(type)) {
      return; // unresolved superType, deferred to execution
    }
    boolean numeric = mathSupportedOnly ? isSupportedMathNumericType(type) : isNumericType(type);
    if (!numeric) {
      throw new SemanticException(String.format(message, functionName, type.getDisplayName()));
    }
  }

  private static void checkCharArgument(
      String functionName, List<Type> argumentTypes, int position) {
    if (position >= argumentTypes.size()) {
      return;
    }
    Type type = argumentTypes.get(position);
    if (type == null || isVariantType(type) || isUnknownType(type)) {
      return; // unresolved superType, deferred to execution
    }
    if (!isCharType(type)) {
      throw new SemanticException(
          String.format(
              CalcMessages
                  .EXCEPTION_SCALAR_FUNCTION_ARG_REQUIRES_A_STRING_ARGUMENT_BUT_THE_VARIANT_COLUMN_SUPER_TYPE_IS_ARG_986CD18C,
              functionName,
              type.getDisplayName()));
    }
  }
}
