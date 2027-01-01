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
import org.apache.iotdb.calc.utils.constant.SqlConstant;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.udf.builtin.relational.TableBuiltinScalarFunction;

import org.apache.tsfile.read.common.type.Type;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils.isUnknownType;
import static org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils.isVariantType;

/**
 * Validation of unresolved VARIANT arguments, run by the FE {@code VariantTypeRefiner} after it
 * replaces the VARIANT placeholder of a scan column with its superType.
 *
 * <p>The regular analyze pass validates a refined superType: re-running {@code ExpressionAnalyzer}
 * with the refined types rejects incompatible operators, function families, boolean contexts and
 * LIKE operands. A leftover VARIANT placeholder means the superType is unresolved — no device type
 * reported, or mixed families — and is rejected here, because no hash, comparator or typed function
 * can be built from it. Aggregate function family checks for refined arguments are performed by the
 * regular metadata function lookup, like analyze.
 */
public final class VariantValidator {

  /** Aggregates whose value argument has to be resolved to a typed operand. */
  private static final Set<String> TYPED_AGGREGATES =
      Set.of(
          SqlConstant.AVG,
          SqlConstant.SUM,
          SqlConstant.EXTREME,
          SqlConstant.INTEGRAL,
          SqlConstant.STDDEV,
          SqlConstant.STDDEV_POP,
          SqlConstant.STDDEV_SAMP,
          SqlConstant.VARIANCE,
          SqlConstant.VAR_POP,
          SqlConstant.VAR_SAMP,
          SqlConstant.RATE,
          SqlConstant.INCREASE,
          SqlConstant.IRATE,
          SqlConstant.DELTA,
          SqlConstant.SKEWNESS,
          SqlConstant.KURTOSIS,
          SqlConstant.PERCENTILE,
          SqlConstant.APPROX_PERCENTILE);

  /** Aggregates whose two arguments both have to be resolved to typed operands. */
  private static final Set<String> TWO_TYPED_AGGREGATES =
      Set.of(
          SqlConstant.CORR,
          SqlConstant.COVAR_POP,
          SqlConstant.COVAR_SAMP,
          SqlConstant.REGR_SLOPE,
          SqlConstant.REGR_INTERCEPT);

  /** Orderable aggregate argument positions: min/max/extreme value, max_by/min_by order key. */
  private static final Map<String, Integer> ORDERABLE_ARGUMENT_POSITIONS =
      Map.of(
          SqlConstant.MIN, 0,
          SqlConstant.MAX, 0,
          SqlConstant.EXTREME, 0,
          SqlConstant.MAX_BY, 1,
          SqlConstant.MIN_BY, 1);

  private VariantValidator() {}

  /**
   * Rejects an aggregate argument that is still the unresolved VARIANT placeholder. Raw-value
   * aggregates (first/last/mode/*_by value argument, count) are not listed here and accept an
   * unresolved VARIANT; refined argument families are validated by the metadata lookup that
   * VariantTypeRefiner performs for built-in aggregates.
   */
  public static void validateAggregate(String functionName, List<Type> argumentTypes) {
    String name = functionName.toLowerCase(Locale.ENGLISH);
    // count_if reads a boolean argument and approx_most_frequent reads its value argument;
    // both need a resolved superType, and count_if's boolean family is checked by the regular
    // metadata lookup once resolved
    if ((SqlConstant.COUNT_IF.equals(name) || SqlConstant.APPROX_MOST_FREQUENT.equals(name))
        && !argumentTypes.isEmpty()) {
      requireResolvedSuperType(argumentTypes.get(0), "Aggregate function " + functionName);
    }
    Integer orderablePosition = ORDERABLE_ARGUMENT_POSITIONS.get(name);
    if (orderablePosition != null) {
      checkOrderableArgument(functionName, argumentTypes, orderablePosition);
    }
    if (TYPED_AGGREGATES.contains(name)) {
      checkResolvedArgument(functionName, argumentTypes, 0);
    } else if (TWO_TYPED_AGGREGATES.contains(name)) {
      checkResolvedArgument(functionName, argumentTypes, 0);
      checkResolvedArgument(functionName, argumentTypes, 1);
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

  /**
   * A built-in scalar function needs resolved argument types. Typed compatibility for refined
   * arguments is validated by the regular analyze pass; only a remaining VARIANT placeholder (no
   * superType) is rejected here. UDFs own their dynamic VARIANT handling at the boundary and are
   * left to their own analyze().
   */
  public static void validateScalar(String functionName, List<Type> argumentTypes) {
    if (!TableBuiltinScalarFunction.getBuiltInScalarFunctionName()
        .contains(functionName.toLowerCase(Locale.ENGLISH))) {
      return;
    }
    for (Type argumentType : argumentTypes) {
      if (argumentType != null && isVariantType(argumentType)) {
        throw new SemanticException(
            String.format(
                CalcMessages.EXCEPTION_VARIANT_COLUMN_HAS_NO_SUPER_TYPE_FOR_ARG_5F2C9E37,
                "Scalar function " + functionName));
      }
    }
  }

  /**
   * LIKE requires a string (TEXT/STRING) value: refined argument compatibility is validated by
   * ExpressionAnalyzer, a VARIANT argument is rejected here only when it has no superType.
   */
  public static void validateLike(Type valueType) {
    requireResolvedSuperType(valueType, "LIKE");
  }

  /**
   * Operators that need a typed operand (comparison, BETWEEN, arithmetic) cannot work on an
   * unresolved VARIANT placeholder: there is no common operator implementation for the mixed
   * values.
   */
  public static void requireResolvedSuperType(Type type, String expressionKind) {
    if (type != null && !isVariantType(type)) {
      return;
    }
    throw new SemanticException(
        String.format(
            CalcMessages.EXCEPTION_VARIANT_COLUMN_HAS_NO_SUPER_TYPE_FOR_ARG_5F2C9E37,
            expressionKind));
  }

  /**
   * An orderable aggregation argument on an unresolved VARIANT column is rejected: without a
   * superType the values have no common order.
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

  /** A typed aggregate argument on an unresolved VARIANT column has no superType to read. */
  private static void checkResolvedArgument(
      String functionName, List<Type> argumentTypes, int position) {
    if (position >= argumentTypes.size()) {
      return;
    }
    Type type = argumentTypes.get(position);
    if (type == null || isUnknownType(type)) {
      return;
    }
    if (isVariantType(type)) {
      throw new SemanticException(
          String.format(
              CalcMessages
                  .EXCEPTION_AGGREGATE_FUNCTION_ARG_REQUIRES_A_NUMERIC_ARGUMENT_BUT_THE_VARIANT_COLUMN_SUPER_TYPE_IS_ARG_D0677F86,
              functionName,
              "null"));
    }
  }
}
