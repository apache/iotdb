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
import org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils;
import org.apache.iotdb.calc.utils.constant.SqlConstant;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.udf.builtin.relational.TableBuiltinScalarFunction;

import org.apache.tsfile.read.common.type.Type;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils.isCharType;
import static org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils.isNumericType;
import static org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils.isSupportedMathNumericType;
import static org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils.isUnknownType;
import static org.apache.iotdb.calc.plan.relational.metadata.CommonMetadataUtils.isVariantType;

/**
 * Validation of VARIANT arguments, run by the FE {@code VariantTypeRefiner} after it replaces the
 * VARIANT placeholder of a scan column with its superType: a non-VARIANT argument type here is the
 * superType and is validated as such. A leftover VARIANT placeholder means the superType is
 * unresolved — no device type reported, or mixed families — and the argument is rejected, because
 * no hash, comparator or typed function can be built from it.
 */
public final class VariantValidator {

  /** Aggregates whose value argument must be INT32/INT64/FLOAT/DOUBLE. */
  private static final Set<String> MATH_NUMERIC_AGGREGATES =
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
          SqlConstant.DELTA);

  /** Aggregates whose value argument must be numeric or TIMESTAMP. */
  private static final Set<String> NUMERIC_AGGREGATES =
      Set.of(
          SqlConstant.SKEWNESS,
          SqlConstant.KURTOSIS,
          SqlConstant.PERCENTILE,
          SqlConstant.APPROX_PERCENTILE);

  /** Aggregates whose two arguments must both be numeric or TIMESTAMP. */
  private static final Set<String> TWO_NUMERIC_AGGREGATES =
      Set.of(
          SqlConstant.CORR,
          SqlConstant.COVAR_POP,
          SqlConstant.COVAR_SAMP,
          SqlConstant.REGR_SLOPE,
          SqlConstant.REGR_INTERCEPT);

  /** Scalar math functions whose argument must be INT32/INT64/FLOAT/DOUBLE. */
  private static final Set<String> MATH_NUMERIC_SCALAR_FUNCTIONS =
      scalarNames(
          TableBuiltinScalarFunction.SIN,
          TableBuiltinScalarFunction.COS,
          TableBuiltinScalarFunction.TAN,
          TableBuiltinScalarFunction.ASIN,
          TableBuiltinScalarFunction.ACOS,
          TableBuiltinScalarFunction.ATAN,
          TableBuiltinScalarFunction.SINH,
          TableBuiltinScalarFunction.COSH,
          TableBuiltinScalarFunction.TANH,
          TableBuiltinScalarFunction.DEGREES,
          TableBuiltinScalarFunction.RADIANS,
          TableBuiltinScalarFunction.ABS,
          TableBuiltinScalarFunction.SIGN,
          TableBuiltinScalarFunction.CEIL,
          TableBuiltinScalarFunction.FLOOR,
          TableBuiltinScalarFunction.EXP,
          TableBuiltinScalarFunction.LN,
          TableBuiltinScalarFunction.LOG10,
          TableBuiltinScalarFunction.SQRT,
          TableBuiltinScalarFunction.ROUND);

  /** Scalar string functions whose string arguments must be TEXT/STRING. */
  private static final Set<String> CHAR_SCALAR_FUNCTIONS =
      scalarNames(
          TableBuiltinScalarFunction.UPPER,
          TableBuiltinScalarFunction.LOWER,
          TableBuiltinScalarFunction.REPLACE,
          TableBuiltinScalarFunction.SUBSTRING,
          TableBuiltinScalarFunction.TRIM,
          TableBuiltinScalarFunction.LTRIM,
          TableBuiltinScalarFunction.RTRIM,
          TableBuiltinScalarFunction.REGEXP_LIKE,
          TableBuiltinScalarFunction.STRPOS,
          TableBuiltinScalarFunction.STARTS_WITH,
          TableBuiltinScalarFunction.ENDS_WITH,
          TableBuiltinScalarFunction.CONCAT,
          TableBuiltinScalarFunction.STRCMP);

  /** Scalar bitwise functions whose arguments must be INT32/INT64. */
  private static final Set<String> INTEGER_SCALAR_FUNCTIONS =
      scalarNames(
          TableBuiltinScalarFunction.BIT_COUNT,
          TableBuiltinScalarFunction.BITWISE_AND,
          TableBuiltinScalarFunction.BITWISE_OR,
          TableBuiltinScalarFunction.BITWISE_XOR,
          TableBuiltinScalarFunction.BITWISE_NOT,
          TableBuiltinScalarFunction.BITWISE_LEFT_SHIFT,
          TableBuiltinScalarFunction.BITWISE_RIGHT_SHIFT,
          TableBuiltinScalarFunction.BITWISE_RIGHT_SHIFT_ARITHMETIC);

  /** Orderable aggregate argument positions: min/max/extreme value, max_by/min_by order key. */
  private static final Map<String, Integer> ORDERABLE_ARGUMENT_POSITIONS =
      Map.of(
          SqlConstant.MIN, 0,
          SqlConstant.MAX, 0,
          SqlConstant.EXTREME, 0,
          SqlConstant.MAX_BY, 1,
          SqlConstant.MIN_BY, 1);

  private VariantValidator() {}

  private static Set<String> scalarNames(TableBuiltinScalarFunction... functions) {
    return Arrays.stream(functions)
        .map(TableBuiltinScalarFunction::getFunctionName)
        .collect(Collectors.toUnmodifiableSet());
  }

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
      if (TableBuiltinScalarFunction.ROUND.getFunctionName().equals(name)) {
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
      if (!TableBuiltinScalarFunction.SUBSTRING.getFunctionName().equals(name)) {
        for (int i = 1; i < argumentTypes.size(); i++) {
          checkCharArgument(functionName, argumentTypes, i);
        }
      }
    } else if (INTEGER_SCALAR_FUNCTIONS.contains(name)) {
      for (int i = 0; i < argumentTypes.size(); i++) {
        checkIntegerArgument(functionName, argumentTypes, i);
      }
    }
  }

  /**
   * LIKE requires a string (TEXT/STRING) value: a VARIANT argument is valid only once its refined
   * superType is a string type.
   */
  public static void validateLike(Type valueType) {
    if (valueType == null || isVariantType(valueType)) {
      throw new SemanticException(
          String.format(
              CalcMessages
                  .EXCEPTION_VARIANT_COLUMN_CANNOT_BE_USED_AS_ARG_KEY_BECAUSE_IT_HAS_NO_SUPER_TYPE_A18EB465,
              "LIKE"));
    }
    if (!isCharType(valueType)) {
      throw new SemanticException(
          String.format(
              CalcMessages
                  .EXCEPTION_VARIANT_COLUMN_LIKE_REQUIRES_A_STRING_SUPER_TYPE_BUT_IS_ARG_9A4E112C,
              valueType.getDisplayName()));
    }
  }

  private static void checkIntegerArgument(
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
                  .EXCEPTION_SCALAR_FUNCTION_ARG_REQUIRES_AN_INTEGER_ARGUMENT_BUT_THE_VARIANT_COLUMN_SUPER_TYPE_IS_ARG_6C36C5D0,
              functionName,
              "null"));
    }
    if (!CommonMetadataUtils.isIntegerNumber(type)) {
      throw new SemanticException(
          String.format(
              CalcMessages
                  .EXCEPTION_SCALAR_FUNCTION_ARG_REQUIRES_AN_INTEGER_ARGUMENT_BUT_THE_VARIANT_COLUMN_SUPER_TYPE_IS_ARG_6C36C5D0,
              functionName,
              type.getDisplayName()));
    }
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
    if (type == null) {
      return; // the argument is not a plain column reference; nothing to validate statically
    }
    if (isUnknownType(type)) {
      return;
    }
    if (isVariantType(type)) {
      // the superType is unresolved — no device type reported, or mixed families
      throw new SemanticException(String.format(message, functionName, "null"));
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
    if (type == null) {
      return; // the argument is not a plain column reference; nothing to validate statically
    }
    if (isUnknownType(type)) {
      return;
    }
    if (isVariantType(type)) {
      // the superType is unresolved — no device type reported, or mixed families
      throw new SemanticException(
          String.format(
              CalcMessages
                  .EXCEPTION_SCALAR_FUNCTION_ARG_REQUIRES_A_STRING_ARGUMENT_BUT_THE_VARIANT_COLUMN_SUPER_TYPE_IS_ARG_986CD18C,
              functionName,
              "null"));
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
