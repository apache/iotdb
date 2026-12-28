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

package org.apache.iotdb.db.queryengine.plan.relational.analyzer.predicate;

import org.apache.iotdb.commons.queryengine.plan.relational.metadata.ColumnSchema;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BetweenPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.DoubleLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Extract;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FloatLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IfExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InListExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IsNotNullPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IsNullPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LikePredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Literal;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LogicalExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NotExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NullIfExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SearchedCaseExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SimpleCaseExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.StringLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.commons.queryengine.plan.relational.type.InternalTypeManager;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.utils.TypeServices;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.ratis.thirdparty.com.google.common.math.DoubleMath;
import org.apache.tsfile.common.regexp.LikePattern;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.type.LongType;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.read.filter.factory.FilterFactory;
import org.apache.tsfile.read.filter.factory.ValueFilterApi;
import org.apache.tsfile.read.filter.operator.ExtractTimeFilterOperators;
import org.apache.tsfile.read.filter.operator.FalseLiteralFilter;
import org.apache.tsfile.read.filter.operator.ValueIsNotNullOperator;

import javax.annotation.Nullable;

import java.time.ZoneId;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.iotdb.calc.plan.relational.planner.ir.GlobalTimePredicateExtractVisitor.isExtractTimeColumn;
import static org.apache.iotdb.calc.plan.relational.planner.ir.GlobalTimePredicateExtractVisitor.isTimeColumn;
import static org.apache.iotdb.calc.transformation.dag.util.CommonTransformUtils.getEscapeCharacter;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.predicate.ConvertPredicateToTimeFilterVisitor.getLongValue;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.predicate.PredicatePushIntoScanChecker.isLiteral;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.predicate.PredicatePushIntoScanChecker.isSymbolReference;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;
import static org.apache.tsfile.enums.TSDataType.INT32;
import static org.apache.tsfile.enums.TSDataType.INT64;
import static org.apache.tsfile.read.common.type.TimestampType.TIMESTAMP;

public class ConvertPredicateToFilterVisitor
    extends PredicateVisitor<Filter, ConvertPredicateToFilterVisitor.Context> {

  @Nullable private final String timeColumnName;
  private final ConvertPredicateToTimeFilterVisitor timeFilterVisitor;
  private final ZoneId zoneId;
  private final TimeUnit currPrecision;

  public ConvertPredicateToFilterVisitor(
      @Nullable String timeColumnName, ZoneId zoneId, TimeUnit currPrecision) {
    this.timeColumnName = timeColumnName;
    this.timeFilterVisitor = new ConvertPredicateToTimeFilterVisitor(zoneId, currPrecision);
    this.zoneId = zoneId;
    this.currPrecision = currPrecision;
  }

  @Override
  public Filter visitInPredicate(InPredicate node, Context context) {
    Expression operand = node.getValue();
    if (isTimeColumn(operand, timeColumnName)) {
      return timeFilterVisitor.process(node, null);
    }

    checkArgument(isSymbolReference(operand));

    Expression valueList = node.getValueList();
    checkArgument(valueList instanceof InListExpression);
    List<Expression> values = ((InListExpression) valueList).getValues();
    for (Expression value : values) {
      checkArgument(value instanceof Literal);
    }

    if (values.size() == 1) {
      return constructCompareFilter(
          ComparisonExpression.Operator.EQUAL,
          (SymbolReference) operand,
          (Literal) values.get(0),
          context);
    }

    return constructInFilter(
        (SymbolReference) operand,
        values.stream().map(v -> (Literal) v).collect(Collectors.toList()),
        context);
  }

  private <T extends Comparable<T>> Filter constructInFilter(
      SymbolReference operand, List<Literal> values, Context context) {
    int measurementIndex = context.getMeasurementIndex((operand).getName());
    Type type = context.getType(Symbol.from(operand));
    TSDataType dataType = InternalTypeManager.getTSDataType(type);
    Set<T> inSet = constructInSet(values, type);
    return ValueFilterApi.in(measurementIndex, inSet, dataType);
  }

  private <T extends Comparable<T>> Set<T> constructInSet(List<Literal> literals, Type dataType) {
    Set<T> values = new HashSet<>();
    for (Literal literal : literals) {
      values.add(getValue(literal, dataType));
    }
    return values;
  }

  public static <T extends Comparable<T>> Filter constructCompareFilter(
      ComparisonExpression.Operator operator,
      SymbolReference symbolReference,
      Literal literal,
      Context context) {

    if (!context.isMeasurementColumn(symbolReference)) {
      throw new IllegalStateException(
          String.format(
              DataNodeQueryMessages
                  .QUERY_EXCEPTION_ONLY_SUPPORT_MEASUREMENT_COLUMN_IN_FILTER_S_140800D9,
              symbolReference));
    }

    int measurementIndex = context.getMeasurementIndex(symbolReference.getName());
    Type type = context.getType(Symbol.from(symbolReference));
    TSDataType columnDataType = InternalTypeManager.getTSDataType(type);

    // the literal could be the floatLiteral, select * from table where s1 > cast(1.1 as float)
    // convert the floatLiteral to doubleLiteral
    Double floatPoint = null;
    if (literal instanceof DoubleLiteral) {
      floatPoint = ((DoubleLiteral) literal).getValue();
    } else if (literal instanceof FloatLiteral) {
      floatPoint = (double) ((FloatLiteral) literal).getValue();
    }

    // when literal is the doubleLiteral type and the columnDataType is INT64 or INT32,
    // the doubleLiteral has to be converted.
    if (floatPoint != null) {
      double floatPointValue = floatPoint;

      if (columnDataType == INT64) {
        if (floatPointValue > Long.MAX_VALUE) {
          return constructFilterForGreaterThanMax(operator, measurementIndex);
        }
        if (floatPointValue < Long.MIN_VALUE) {
          return constructFilterForLessThanMin(operator, measurementIndex);
        }
        return constructFilterFromDouble(operator, floatPointValue, measurementIndex, type);

      } else if (columnDataType == INT32) {
        if (floatPointValue > Integer.MAX_VALUE) {
          return constructFilterForGreaterThanMax(operator, measurementIndex);
        }

        if (floatPointValue < Integer.MIN_VALUE) {
          return constructFilterForLessThanMin(operator, measurementIndex);
        }
        return constructFilterFromDouble(operator, floatPointValue, measurementIndex, type);
      }
    }

    if (literal instanceof LongLiteral && columnDataType == INT32) {
      return constructValueFilter(operator, literal, LongType.INT64, measurementIndex);
    }

    return constructValueFilter(operator, literal, type, measurementIndex);
  }

  private static Filter constructFilterFromDouble(
      ComparisonExpression.Operator operator, double doubleValue, int measurementIndex, Type type) {

    switch (operator) {
      case GREATER_THAN_OR_EQUAL:
      case LESS_THAN:
        double ceil = Math.ceil(doubleValue);
        //  for targeted type is INT32 or INT64, transformed the double value to LongLiteral
        Literal ceilLiteral = new LongLiteral(String.valueOf((long) ceil));
        return constructValueFilter(operator, ceilLiteral, type, measurementIndex);

      case LESS_THAN_OR_EQUAL:
      case GREATER_THAN:
        double floor = Math.floor(doubleValue);
        Literal floorLiteral = new LongLiteral(String.valueOf((long) floor));
        return constructValueFilter(operator, floorLiteral, type, measurementIndex);

      case EQUAL:
      case NOT_EQUAL:
        if (DoubleMath.isMathematicalInteger(doubleValue)) {
          Literal literal = new LongLiteral(String.valueOf((long) doubleValue));
          return constructValueFilter(operator, literal, type, measurementIndex);
        }

        return (operator == ComparisonExpression.Operator.EQUAL)
            ? new FalseLiteralFilter()
            : new ValueIsNotNullOperator(measurementIndex);

      default:
        throw new IllegalArgumentException(
            String.format(
                DataNodeQueryMessages.QUERY_EXCEPTION_UNSUPPORTED_COMPARISON_OPERATOR_S_8357E642,
                operator));
    }
  }

  private static Filter constructFilterForLessThanMin(
      ComparisonExpression.Operator operator, int measurementIndex) {
    switch (operator) {
      case LESS_THAN_OR_EQUAL:
      case LESS_THAN:
      case EQUAL:
        return new FalseLiteralFilter();
      case GREATER_THAN_OR_EQUAL:
      case GREATER_THAN:
      case NOT_EQUAL:
        return new ValueIsNotNullOperator(measurementIndex);
      default:
        throw new IllegalArgumentException(
            String.format(
                DataNodeQueryMessages.QUERY_EXCEPTION_UNSUPPORTED_COMPARISON_OPERATOR_S_8357E642,
                operator));
    }
  }

  private static Filter constructFilterForGreaterThanMax(
      ComparisonExpression.Operator operator, int measurementIndex) {
    switch (operator) {
      case GREATER_THAN_OR_EQUAL:
      case GREATER_THAN:
      case EQUAL:
        return new FalseLiteralFilter();

      case LESS_THAN_OR_EQUAL:
      case LESS_THAN:
      case NOT_EQUAL:
        return new ValueIsNotNullOperator(measurementIndex);

      default:
        throw new IllegalArgumentException(
            String.format(
                DataNodeQueryMessages.QUERY_EXCEPTION_UNSUPPORTED_COMPARISON_OPERATOR_S_8357E642,
                operator));
    }
  }

  private static <T extends Comparable<T>> Filter constructValueFilter(
      ComparisonExpression.Operator operator, Literal literal, Type type, int measurementIndex) {

    T value = getValue(literal, type);
    TSDataType dataType = InternalTypeManager.getTSDataType(type);
    switch (operator) {
      case EQUAL:
        return ValueFilterApi.eq(measurementIndex, value, dataType);
      case NOT_EQUAL:
        return ValueFilterApi.notEq(measurementIndex, value, dataType);
      case GREATER_THAN:
        return ValueFilterApi.gt(measurementIndex, value, dataType);
      case GREATER_THAN_OR_EQUAL:
        return ValueFilterApi.gtEq(measurementIndex, value, dataType);
      case LESS_THAN:
        return ValueFilterApi.lt(measurementIndex, value, dataType);
      case LESS_THAN_OR_EQUAL:
        return ValueFilterApi.ltEq(measurementIndex, value, dataType);
      default:
        throw new IllegalArgumentException(
            String.format(
                DataNodeQueryMessages.QUERY_EXCEPTION_UNSUPPORTED_COMPARISON_OPERATOR_S_8357E642,
                operator));
    }
  }

  private Filter constructExtractCompareFilter(
      ComparisonExpression.Operator operator,
      SymbolReference symbolReference,
      Extract.Field field,
      Literal literal,
      Context context) {

    if (!context.isMeasurementColumn(symbolReference)) {
      throw new IllegalStateException(
          String.format(
              DataNodeQueryMessages
                  .QUERY_EXCEPTION_ONLY_SUPPORT_MEASUREMENT_COLUMN_IN_FILTER_S_140800D9,
              symbolReference));
    }

    int measurementIndex = context.getMeasurementIndex(symbolReference.getName());
    long value = getValue(literal, TIMESTAMP);
    ExtractTimeFilterOperators.Field field1 =
        ExtractTimeFilterOperators.Field.values()[field.ordinal()];

    switch (operator) {
      case EQUAL:
        return ValueFilterApi.extractValueEq(
            measurementIndex, value, field1, zoneId, currPrecision);
      case NOT_EQUAL:
        return ValueFilterApi.extractValueNotEq(
            measurementIndex, value, field1, zoneId, currPrecision);
      case GREATER_THAN:
        return ValueFilterApi.extractValueGt(
            measurementIndex, value, field1, zoneId, currPrecision);
      case GREATER_THAN_OR_EQUAL:
        return ValueFilterApi.extractValueGtEq(
            measurementIndex, value, field1, zoneId, currPrecision);
      case LESS_THAN:
        return ValueFilterApi.extractValueLt(
            measurementIndex, value, field1, zoneId, currPrecision);
      case LESS_THAN_OR_EQUAL:
        return ValueFilterApi.extractValueLtEq(
            measurementIndex, value, field1, zoneId, currPrecision);
      default:
        throw new IllegalArgumentException(
            String.format(
                DataNodeQueryMessages
                    .QUERY_EXCEPTION_UNSUPPORTED_EXTRACT_COMPARISON_OPERATOR_S_38A9CDFA,
                operator));
    }
  }

  @SuppressWarnings("unchecked")
  public static <T extends Comparable<T>> T getValue(Literal value, Type dataType) {
    try {
      return (T)
          TypeServices.Predicate.RELATIONAL_CONVERT_PREDICATE_VALUE_PARSER_SERVICE
              .call(dataType)
              .apply(value);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          String.format(
              DataNodeQueryMessages.EXCEPTION_ARG_CANNOT_BE_CAST_TO_ARG_28F0C5FC, value, dataType));
    }
  }

  @Override
  public Filter visitIsNullPredicate(IsNullPredicate node, Context context) {
    throw new IllegalArgumentException(DataNodeQueryMessages.IS_NULL_CANNOT_BE_PUSHED_DOWN);
  }

  @Override
  public Filter visitIsNotNullPredicate(IsNotNullPredicate node, Context context) {
    checkArgument(isSymbolReference(node.getValue()));
    SymbolReference operand = (SymbolReference) node.getValue();
    checkArgument(context.isMeasurementColumn(operand));
    int measurementIndex = context.getMeasurementIndex(operand.getName());
    return ValueFilterApi.isNotNull(measurementIndex);
  }

  @Override
  public Filter visitLikePredicate(LikePredicate node, Context context) {
    checkArgument(isSymbolReference(node.getValue()));
    SymbolReference operand = (SymbolReference) node.getValue();
    checkArgument(context.isMeasurementColumn(operand));
    int measurementIndex = context.getMeasurementIndex(operand.getName());
    Optional<Character> escapeSet =
        node.getEscape().isPresent()
            ? getEscapeCharacter(((StringLiteral) node.getEscape().get()).getValue())
            : Optional.empty();
    Type type = context.getType(Symbol.from(operand));
    TSDataType dataType = InternalTypeManager.getTSDataType(type);
    return ValueFilterApi.like(
        measurementIndex,
        LikePattern.compile(((StringLiteral) node.getPattern()).getValue(), escapeSet),
        dataType);
  }

  @Override
  public Filter visitLogicalExpression(LogicalExpression node, Context context) {
    switch (node.getOperator()) {
      case OR:
        return FilterFactory.or(
            node.getTerms().stream().map(n -> process(n, context)).collect(Collectors.toList()));
      case AND:
        return FilterFactory.and(
            node.getTerms().stream().map(n -> process(n, context)).collect(Collectors.toList()));
      default:
        throw new IllegalArgumentException(
            String.format(
                DataNodeQueryMessages.QUERY_EXCEPTION_UNSUPPORTED_LOGICAL_OPERATOR_S_FDC60986,
                node.getOperator()));
    }
  }

  @Override
  public Filter visitNotExpression(NotExpression node, Context context) {
    return FilterFactory.not(process(node.getValue(), context));
  }

  @Override
  public Filter visitComparisonExpression(ComparisonExpression node, Context context) {
    if (isTimeColumn(node.getLeft(), timeColumnName)
        || isTimeColumn(node.getRight(), timeColumnName)) {
      return timeFilterVisitor.process(node, null);
    }

    Expression left = node.getLeft();
    Expression right = node.getRight();

    if (isSymbolReference(left)
        && context.isMeasurementColumn((SymbolReference) left)
        && isLiteral(right)) {
      return constructCompareFilter(
          node.getOperator(), (SymbolReference) left, (Literal) right, context);
    } else if (isLiteral(left)
        && isSymbolReference(right)
        && context.isMeasurementColumn((SymbolReference) right)) {
      return constructCompareFilter(
          node.getOperator().flip(), (SymbolReference) right, (Literal) left, context);
    } else if (context.isExtractMeasurementColumn(left) && isLiteral(right)) {
      Extract extract = (Extract) left;
      return constructExtractCompareFilter(
          node.getOperator(),
          (SymbolReference) extract.getExpression(),
          extract.getField(),
          (Literal) right,
          context);
    } else if (isLiteral(left) && context.isExtractMeasurementColumn(right)) {
      Extract extract = (Extract) right;
      return constructExtractCompareFilter(
          node.getOperator().flip(),
          (SymbolReference) extract.getExpression(),
          extract.getField(),
          (Literal) left,
          context);
    } else {
      throw new IllegalStateException(
          String.format(
              DataNodeQueryMessages.QUERY_EXCEPTION_S_IS_NOT_SUPPORTED_IN_VALUE_PUSH_DOWN_DD54E38A,
              node));
    }
  }

  @Override
  public Filter visitSimpleCaseExpression(SimpleCaseExpression node, Context context) {
    throw new UnsupportedOperationException(
        DataNodeQueryMessages.FILTER_PUSH_DOWN_DOES_NOT_SUPPORT_CASE_WHEN);
  }

  @Override
  public Filter visitSearchedCaseExpression(SearchedCaseExpression node, Context context) {
    throw new UnsupportedOperationException(
        DataNodeQueryMessages.FILTER_PUSH_DOWN_DOES_NOT_SUPPORT_CASE_WHEN);
  }

  @Override
  public Filter visitIfExpression(IfExpression node, Context context) {
    throw new UnsupportedOperationException(
        DataNodeQueryMessages.FILTER_PUSH_DOWN_DOES_NOT_SUPPORT_IF);
  }

  @Override
  public Filter visitNullIfExpression(NullIfExpression node, Context context) {
    throw new UnsupportedOperationException(
        DataNodeQueryMessages.FILTER_PUSH_DOWN_DOES_NOT_SUPPORT_NULLIF);
  }

  @Override
  public Filter visitBetweenPredicate(BetweenPredicate node, Context context) {
    Expression firstExpression = node.getValue();
    Expression secondExpression = node.getMin();
    Expression thirdExpression = node.getMax();

    if (isTimeColumn(firstExpression, timeColumnName)
        || isTimeColumn(secondExpression, timeColumnName)
        || isTimeColumn(thirdExpression, timeColumnName)
        || isExtractTimeColumn(firstExpression, timeColumnName)
        || isExtractTimeColumn(secondExpression, timeColumnName)
        || isExtractTimeColumn(thirdExpression, timeColumnName)) {
      return timeFilterVisitor.process(node, null);
    }

    if (isSymbolReference(firstExpression)
        && context.isMeasurementColumn((SymbolReference) firstExpression)) {
      return constructBetweenFilter(
          (SymbolReference) firstExpression, secondExpression, thirdExpression, context);
    } else if (isSymbolReference(secondExpression)
        && context.isMeasurementColumn((SymbolReference) secondExpression)) {
      checkArgument(isLiteral(firstExpression));
      return constructCompareFilter(
          ComparisonExpression.Operator.LESS_THAN_OR_EQUAL,
          (SymbolReference) secondExpression,
          (Literal) firstExpression,
          context);
    } else if (isSymbolReference(thirdExpression)
        && context.isMeasurementColumn((SymbolReference) thirdExpression)) {
      checkArgument(isLiteral(firstExpression));
      return constructCompareFilter(
          ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL,
          (SymbolReference) thirdExpression,
          (Literal) firstExpression,
          context);
    } else if (context.isExtractMeasurementColumn(firstExpression)) {
      checkArgument(isLiteral(secondExpression));
      checkArgument(isLiteral(thirdExpression));
      long minValue = getLongValue(secondExpression);
      long maxValue = getLongValue(thirdExpression);
      Extract extract = (Extract) firstExpression;
      int measurementIndex =
          context.getMeasurementIndex(((SymbolReference) extract.getExpression()).getName());
      ExtractTimeFilterOperators.Field field =
          ExtractTimeFilterOperators.Field.values()[extract.getField().ordinal()];

      if (minValue == maxValue) {
        return ValueFilterApi.extractValueEq(
            measurementIndex, minValue, field, zoneId, currPrecision);
      }
      return FilterFactory.and(
          ImmutableList.of(
              ValueFilterApi.extractValueGtEq(
                  measurementIndex, minValue, field, zoneId, currPrecision),
              ValueFilterApi.extractValueLtEq(
                  measurementIndex, maxValue, field, zoneId, currPrecision)));
    } else if (context.isExtractMeasurementColumn(secondExpression)) {
      throw new IllegalStateException(
          DataNodeQueryMessages
              .QUERY_EXCEPTION_SHOULD_NOT_REACH_HERE_BEFORE_PREDICATECOMBINEINTOTABLESCANCHECKER_C591ED7D);
    } else if (context.isExtractMeasurementColumn(thirdExpression)) {
      throw new IllegalStateException(
          DataNodeQueryMessages
              .QUERY_EXCEPTION_SHOULD_NOT_REACH_HERE_BEFORE_PREDICATECOMBINEINTOTABLESCANCHECKER_C591ED7D);
    } else {
      throw new IllegalStateException(
          String.format(
              DataNodeQueryMessages.QUERY_EXCEPTION_S_IS_NOT_SUPPORTED_IN_VALUE_PUSH_DOWN_DD54E38A,
              node));
    }
  }

  private <T extends Comparable<T>> Filter constructBetweenFilter(
      SymbolReference measurementReference,
      Expression minValue,
      Expression maxValue,
      ConvertPredicateToFilterVisitor.Context context) {
    int measurementIndex = context.getMeasurementIndex(measurementReference.getName());
    Type type = context.getType(Symbol.from(measurementReference));
    TSDataType dataType = InternalTypeManager.getTSDataType(type);
    checkArgument(isLiteral(minValue) && isLiteral(maxValue));

    boolean isNumericBound =
        (minValue instanceof LongLiteral
                || minValue instanceof DoubleLiteral
                || minValue instanceof FloatLiteral)
            && (maxValue instanceof LongLiteral
                || maxValue instanceof DoubleLiteral
                || maxValue instanceof FloatLiteral);

    // the bounded literals could be the floatLiteral or the doubleLiteral,
    // e.g. select * from table where s1 between 1.1 and 2.2
    // when the columnDataType is INT32 or INT64, both the bounded literals have to be converted
    // to the integer boundary of the column type
    if (isNumericBound && (dataType == INT32 || dataType == INT64)) {
      long lowerBound;
      if (minValue instanceof LongLiteral) {
        lowerBound = ((LongLiteral) minValue).getParsedValue();
      } else {
        double minFloatPoint;
        if (minValue instanceof DoubleLiteral) {
          minFloatPoint = ((DoubleLiteral) minValue).getValue();
        } else {
          minFloatPoint = (double) ((FloatLiteral) minValue).getValue();
        }

        // (double) Long.MAX_VALUE rounds to 2^63, so compare with 0x1p63 instead, otherwise the
        // literal exactly equal to 2^63 would saturate to Long.MAX_VALUE
        if (minFloatPoint >= 0x1p63) {
          return new FalseLiteralFilter();
        }
        // the lower bound is rounded up, e.g. s1 between 1.1 and 2.9 means s1 between 2 and 2
        lowerBound = (long) Math.ceil(minFloatPoint);
      }

      long upperBound;
      if (maxValue instanceof LongLiteral) {
        upperBound = ((LongLiteral) maxValue).getParsedValue();
      } else {
        double maxFloatPoint;
        if (maxValue instanceof DoubleLiteral) {
          maxFloatPoint = ((DoubleLiteral) maxValue).getValue();
        } else {
          maxFloatPoint = (double) ((FloatLiteral) maxValue).getValue();
        }

        if (maxFloatPoint < Long.MIN_VALUE) {
          return new FalseLiteralFilter();
        }
        // the upper bound is rounded down, so that the values between the literals are kept
        upperBound = (long) Math.floor(maxFloatPoint);
      }

      // no value can satisfy the predicate, e.g. s1 between 1.2 and 1.8
      if (lowerBound > upperBound) {
        return new FalseLiteralFilter();
      }

      if (dataType == INT32) {
        if (upperBound < Integer.MIN_VALUE || lowerBound > Integer.MAX_VALUE) {
          return new FalseLiteralFilter();
        }
        if (lowerBound == upperBound) {
          return ValueFilterApi.eq(measurementIndex, (int) lowerBound, INT32);
        }
        if (lowerBound >= Integer.MIN_VALUE && upperBound <= Integer.MAX_VALUE) {
          return ValueFilterApi.between(
              measurementIndex, (int) lowerBound, (int) upperBound, INT32);
        }

        // the range is beyond INT32, use INT64 to avoid the boundary being truncated
        return ValueFilterApi.between(measurementIndex, lowerBound, upperBound, INT64);

      } else {
        if (lowerBound == upperBound) {
          return ValueFilterApi.eq(measurementIndex, lowerBound, INT64);
        }
        return ValueFilterApi.between(measurementIndex, lowerBound, upperBound, INT64);
      }
    }

    T min = getValue((Literal) minValue, type);
    T max = getValue((Literal) maxValue, type);

    if (min.compareTo(max) == 0) {
      return ValueFilterApi.eq(measurementIndex, min, dataType);
    }
    return ValueFilterApi.between(measurementIndex, min, max, dataType);
  }

  public static class Context {

    private final Map<String, Integer> measuremrntsMap;
    private final Map<Symbol, ColumnSchema> schemaMap;

    public Context(
        Map<String, Integer> measurementColumnsIndexMap, Map<Symbol, ColumnSchema> schemaMap) {
      this.measuremrntsMap = measurementColumnsIndexMap;
      this.schemaMap = schemaMap;
    }

    public int getMeasurementIndex(String measurement) {
      Integer index = measuremrntsMap.get(measurement);
      if (index == null) {
        throw new IllegalArgumentException(
            String.format(
                DataNodeQueryMessages.QUERY_EXCEPTION_MEASUREMENT_S_DOES_NOT_EXIST_23D2B5BE,
                measurement));
      }
      return index;
    }

    public Type getType(Symbol symbol) {
      Type type = schemaMap.get(symbol).getType();
      if (type == null) {
        throw new IllegalArgumentException(
            String.format(
                DataNodeQueryMessages
                    .QUERY_EXCEPTION_COLUMNSCHEMA_OF_SYMBOL_S_ISN_T_SAVED_IN_SCHEMAMAP_3A172EBC,
                symbol));
      }
      return type;
    }

    public boolean isMeasurementColumn(SymbolReference symbolReference) {
      ColumnSchema schema = schemaMap.get(Symbol.from(symbolReference));
      return schema != null && schema.getColumnCategory() == TsTableColumnCategory.FIELD;
    }

    public boolean isExtractMeasurementColumn(Expression expression) {
      if (expression instanceof Extract
          && ((Extract) expression).getExpression() instanceof SymbolReference) {
        ColumnSchema schema = schemaMap.get(Symbol.from(((Extract) expression).getExpression()));
        return schema != null && schema.getColumnCategory() == TsTableColumnCategory.FIELD;
      }
      return false;
    }
  }
}
