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

package org.apache.iotdb.db.queryengine.plan.relational.planner.ir;

import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BetweenPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.GenericLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LogicalExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Node;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.plan.relational.planner.IrExpressionInterpreter;
import org.apache.iotdb.db.queryengine.plan.relational.planner.PlannerContext;
import org.apache.iotdb.db.queryengine.plan.relational.planner.SymbolsExtractor;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.AstVisitor;

import org.apache.ratis.thirdparty.com.google.common.base.VerifyException;

import javax.annotation.Nullable;

import java.time.ZoneId;
import java.util.OptionalLong;

import static org.apache.iotdb.calc.transformation.dag.column.unary.scalar.DateBinFunctionColumnTransformer.dateBin;
import static org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression.Operator.GREATER_THAN;
import static org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL;
import static org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression.Operator.LESS_THAN;
import static org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression.Operator.LESS_THAN_OR_EQUAL;
import static org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LogicalExpression.Operator.AND;
import static org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LogicalExpression.Operator.OR;

public class GapFillStartAndEndTimeExtractVisitor
    implements AstVisitor<Boolean, GapFillStartAndEndTimeExtractVisitor.Context> {

  private static final String UPDATE_START_TIME_ERROR_MSG =
      DataNodeQueryMessages
          .EXCEPTION_OPERATOR_OF_UPDATESTATTIME_SHOULD_ONLY_BE_GREATER_THAN_AND_GREATER_THAN_OR_EQUAL_NOW_IS_ARG_25D66791;

  private static final String UPDATE_END_TIME_ERROR_MSG =
      DataNodeQueryMessages
          .EXCEPTION_OPERATOR_OF_UPDATEENDTIME_SHOULD_ONLY_BE_LESS_THAN_AND_LESS_THAN_OR_EQUAL_NOW_IS_ARG_BF20DCC9;

  private final Symbol timeColumn;
  private final PlannerContext plannerContext;
  private final SessionInfo session;

  public GapFillStartAndEndTimeExtractVisitor(
      Symbol timeColumn, PlannerContext plannerContext, SessionInfo session) {
    this.timeColumn = timeColumn;
    this.plannerContext = plannerContext;
    this.session = session;
  }

  public static final String CAN_NOT_INFER_TIME_RANGE =
      DataNodeQueryMessages
          .EXCEPTION_COULD_NOT_INFER_STARTTIME_OR_ENDTIME_FROM_WHERE_CLAUSE_9F371997;

  @Override
  public Boolean visitNode(Node node, GapFillStartAndEndTimeExtractVisitor.Context context) {
    for (Node child : node.getChildren()) {
      if (Boolean.TRUE.equals(AstVisitor.super.process(child, context))) {
        throw new SemanticException(CAN_NOT_INFER_TIME_RANGE);
      }
    }
    return Boolean.FALSE;
  }

  @Override
  public Boolean visitSymbolReference(
      SymbolReference node, GapFillStartAndEndTimeExtractVisitor.Context context) {
    return isTimeIdentifier(node);
  }

  @Override
  public Boolean visitLogicalExpression(
      LogicalExpression node, GapFillStartAndEndTimeExtractVisitor.Context context) {
    if (node.getOperator() == AND) {
      boolean hasMeetGapFillTimeFilter = false;
      for (Expression term : node.getTerms()) {
        hasMeetGapFillTimeFilter = term.accept(this, context) || hasMeetGapFillTimeFilter;
      }
      return hasMeetGapFillTimeFilter;
    } else if (node.getOperator() == OR) {
      for (Expression term : node.getTerms()) {
        if (Boolean.TRUE.equals(term.accept(this, context))) {
          throw new SemanticException(CAN_NOT_INFER_TIME_RANGE);
        }
      }
      return false;
    } else {
      throw new IllegalStateException(
          DataNodeQueryMessages.ILLEGAL_STATE_IN_VISITLOGICALEXPRESSION);
    }
  }

  @Override
  public Boolean visitComparisonExpression(
      ComparisonExpression node, GapFillStartAndEndTimeExtractVisitor.Context context) {
    Expression leftExpression = node.getLeft();
    Expression rightExpression = node.getRight();
    if (checkIsValidTimeFilter(leftExpression, rightExpression, node.getOperator(), context)
        || checkIsValidTimeFilter(
            rightExpression, leftExpression, node.getOperator().flip(), context)) {
      return Boolean.TRUE;
    } else {
      if (Boolean.TRUE.equals(leftExpression.accept(this, context))
          || Boolean.TRUE.equals(rightExpression.accept(this, context))) {
        throw new SemanticException(CAN_NOT_INFER_TIME_RANGE);
      } else {
        return Boolean.FALSE;
      }
    }
  }

  @Override
  public Boolean visitBetweenPredicate(
      BetweenPredicate node, GapFillStartAndEndTimeExtractVisitor.Context context) {
    Expression firstExpression = node.getValue();
    Expression secondExpression = node.getMin();
    Expression thirdExpression = node.getMax();

    boolean result1 =
        checkIsValidTimeFilter(firstExpression, secondExpression, GREATER_THAN_OR_EQUAL, context);
    boolean result2 =
        checkIsValidTimeFilter(firstExpression, thirdExpression, LESS_THAN_OR_EQUAL, context);

    if (result1 || result2) {
      return Boolean.TRUE;
    } else {
      if (Boolean.TRUE.equals(firstExpression.accept(this, context))
          || Boolean.TRUE.equals(secondExpression.accept(this, context))
          || Boolean.TRUE.equals(thirdExpression.accept(this, context))) {
        throw new SemanticException(CAN_NOT_INFER_TIME_RANGE);
      } else {
        return Boolean.FALSE;
      }
    }
  }

  private boolean isTimeIdentifier(Expression e) {
    return e instanceof SymbolReference
        && timeColumn.getName().equalsIgnoreCase(((SymbolReference) e).getName());
  }

  private boolean checkIsValidTimeFilter(
      Expression timeExpression,
      Expression valueExpression,
      ComparisonExpression.Operator operator,
      GapFillStartAndEndTimeExtractVisitor.Context context) {
    OptionalLong timeValue =
        isTimeIdentifier(timeExpression) ? extractTimeValue(valueExpression) : OptionalLong.empty();
    if (timeValue.isPresent()) {
      long value = timeValue.getAsLong();
      switch (operator) {
        case EQUAL:
        case NOT_EQUAL:
        case IS_DISTINCT_FROM:
          return false;
        case LESS_THAN:
        case LESS_THAN_OR_EQUAL:
          context.updateEndTime(value, operator);
          return true;
        case GREATER_THAN_OR_EQUAL:
        case GREATER_THAN:
          context.updateStartTime(value, operator);
          return true;
      }
    }
    return false;
  }

  private OptionalLong extractTimeValue(Expression expression) {
    if (expression instanceof LongLiteral) {
      return OptionalLong.of(((LongLiteral) expression).getParsedValue());
    }
    if (expression instanceof GenericLiteral) {
      return OptionalLong.of(Long.parseLong(((GenericLiteral) expression).getValue()));
    }
    if (!SymbolsExtractor.extractUnique(expression).isEmpty()) {
      return OptionalLong.empty();
    }
    try {
      Object value =
          IrExpressionInterpreter.evaluateConstantExpression(expression, plannerContext, session);
      if (value instanceof Byte
          || value instanceof Short
          || value instanceof Integer
          || value instanceof Long) {
        return OptionalLong.of(((Number) value).longValue());
      }
    } catch (VerifyException ignored) {
      // A non-constant value cannot define the gap-fill range.
    }
    return OptionalLong.empty();
  }

  public static class Context {
    @Nullable public ComparisonExpression.Operator leftOperator;
    long startTime;
    @Nullable public ComparisonExpression.Operator rightOperator;
    long endTime;

    void updateStartTime(long startTime, ComparisonExpression.Operator operator) {
      if (leftOperator == null) {
        leftOperator = operator;
        this.startTime = startTime;
      } else if (leftOperator == GREATER_THAN) {
        if (operator == GREATER_THAN) {
          this.startTime = Math.max(this.startTime, startTime);
        } else if (operator == GREATER_THAN_OR_EQUAL) {
          if (startTime > this.startTime) {
            leftOperator = operator;
            this.startTime = startTime;
          }
        } else {
          throw new IllegalArgumentException(String.format(UPDATE_START_TIME_ERROR_MSG, operator));
        }
      } else if (leftOperator == GREATER_THAN_OR_EQUAL) {
        if (operator == GREATER_THAN) {
          if (startTime >= this.startTime) {
            leftOperator = operator;
            this.startTime = startTime;
          }
        } else if (operator == GREATER_THAN_OR_EQUAL) {
          this.startTime = Math.max(this.startTime, startTime);
        } else {
          throw new IllegalArgumentException(String.format(UPDATE_START_TIME_ERROR_MSG, operator));
        }
      } else {
        throw new IllegalArgumentException(String.format(UPDATE_START_TIME_ERROR_MSG, operator));
      }
    }

    void updateEndTime(long endTime, ComparisonExpression.Operator operator) {
      if (rightOperator == null) {
        rightOperator = operator;
        this.endTime = endTime;
      } else if (rightOperator == LESS_THAN) {
        if (operator == LESS_THAN) {
          this.endTime = Math.min(this.endTime, endTime);
        } else if (operator == LESS_THAN_OR_EQUAL) {
          if (endTime < this.endTime) {
            rightOperator = operator;
            this.endTime = endTime;
          }
        } else {
          throw new IllegalArgumentException(String.format(UPDATE_END_TIME_ERROR_MSG, operator));
        }
      } else if (rightOperator == LESS_THAN_OR_EQUAL) {
        if (operator == LESS_THAN) {
          if (endTime <= this.endTime) {
            rightOperator = operator;
            this.endTime = endTime;
          }
        } else if (operator == LESS_THAN_OR_EQUAL) {
          this.endTime = Math.min(this.endTime, endTime);
        } else {
          throw new IllegalArgumentException(String.format(UPDATE_START_TIME_ERROR_MSG, operator));
        }
      } else {
        throw new IllegalArgumentException(String.format(UPDATE_START_TIME_ERROR_MSG, operator));
      }
    }

    public long[] getTimeRange(
        long origin,
        int monthDuration,
        long nonMonthDuration,
        ZoneId zoneId,
        boolean timeZoneAware) {
      if (leftOperator == null || rightOperator == null) {
        throw new SemanticException(CAN_NOT_INFER_TIME_RANGE);
      }
      long[] result = new long[2];
      if (leftOperator == GREATER_THAN) {
        if (startTime == Long.MAX_VALUE) {
          throw new SemanticException(CAN_NOT_INFER_TIME_RANGE);
        }
        startTime++;
      }
      result[0] =
          dateBin(startTime, origin, monthDuration, nonMonthDuration, zoneId, timeZoneAware);
      if (rightOperator == LESS_THAN) {
        if (endTime == Long.MIN_VALUE) {
          throw new SemanticException(CAN_NOT_INFER_TIME_RANGE);
        }
        endTime--;
      }
      result[1] = dateBin(endTime, origin, monthDuration, nonMonthDuration, zoneId, timeZoneAware);

      return result;
    }
  }
}
