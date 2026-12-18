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

package org.apache.iotdb.db.queryengine.plan.relational.planner;

import org.apache.iotdb.calc.transformation.dag.util.CastFunctionUtils;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.plan.relational.analyzer.NodeRef;
import org.apache.iotdb.commons.queryengine.plan.relational.function.InterpretedFunctionInvoker;
import org.apache.iotdb.commons.queryengine.plan.relational.function.OperatorType;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ArithmeticBinaryExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ArithmeticUnaryExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BetweenPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BooleanLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Cast;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.CoalesceExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Extract;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FunctionCall;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IfExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InListExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IsNotNullPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IsNullPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Literal;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LogicalExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NotExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NullLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Row;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SearchedCaseExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SimpleCaseExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.WhenClause;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.plan.analyze.TypeProvider;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.queryengine.plan.relational.planner.ir.DeterminismEvaluator;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.AstVisitor;
import org.apache.iotdb.db.queryengine.plan.relational.type.TypeCoercion;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableMap;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.TypeEnum;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.apache.iotdb.calc.transformation.dag.column.unary.scalar.ExtractTransformer.constructEvaluateFunction;
import static org.apache.iotdb.calc.transformation.dag.util.CommonTransformUtils.compareLongToDouble;
import static org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ArithmeticUnaryExpression.Sign.MINUS;
import static org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ArithmeticUnaryExpression.Sign.PLUS;
import static org.apache.iotdb.commons.queryengine.plan.relational.type.TypeSignatureTranslator.toTypeSignature;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.ir.DeterminismEvaluator.isDeterministic;
import static org.apache.iotdb.db.queryengine.plan.relational.planner.ir.IrUtils.isEffectivelyLiteral;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkState;
import static org.apache.ratis.thirdparty.com.google.common.base.Predicates.instanceOf;
import static org.apache.ratis.thirdparty.com.google.common.base.Verify.verify;
import static org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList.toImmutableList;
import static org.apache.ratis.thirdparty.com.google.common.collect.Iterables.getOnlyElement;
import static org.apache.tsfile.read.common.type.DoubleType.DOUBLE;
import static org.apache.tsfile.read.common.type.FloatType.FLOAT;
import static org.apache.tsfile.read.common.type.IntType.INT32;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.apache.tsfile.read.common.type.TimestampType.TIMESTAMP;

public class IrExpressionInterpreter {

  private final Expression expression;
  private final PlannerContext plannerContext;
  private final Metadata metadata;
  private final LiteralInterpreter literalInterpreter;
  private final LiteralEncoder literalEncoder;
  private final SessionInfo session;
  private final Map<NodeRef<Expression>, Type> expressionTypes;
  private final InterpretedFunctionInvoker functionInvoker;
  private final TypeCoercion typeCoercion;

  private final IdentityHashMap<InListExpression, Set<?>> inListCache = new IdentityHashMap<>();

  public IrExpressionInterpreter(
      Expression expression,
      PlannerContext plannerContext,
      SessionInfo session,
      Map<NodeRef<Expression>, Type> expressionTypes) {
    this.expression =
        requireNonNull(expression, DataNodeQueryMessages.EXCEPTION_EXPRESSION_IS_NULL_16C079B5);
    this.plannerContext =
        requireNonNull(
            plannerContext, DataNodeQueryMessages.EXCEPTION_PLANNERCONTEXT_IS_NULL_B7C7DE50);
    this.metadata = plannerContext.getMetadata();
    this.literalInterpreter = new LiteralInterpreter(plannerContext, session);
    this.literalEncoder = new LiteralEncoder(plannerContext);
    this.session =
        requireNonNull(session, DataNodeQueryMessages.EXCEPTION_SESSION_IS_NULL_6CF0F47D);
    this.expressionTypes =
        ImmutableMap.copyOf(
            requireNonNull(
                expressionTypes, DataNodeQueryMessages.EXCEPTION_EXPRESSIONTYPES_IS_NULL_4107A4A2));
    verify(expressionTypes.containsKey(NodeRef.of(expression)));
    this.functionInvoker = new InterpretedFunctionInvoker();
    this.typeCoercion = new TypeCoercion(plannerContext.getTypeManager()::getType);
  }

  public static Object evaluateConstantExpression(
      Expression expression, PlannerContext plannerContext, SessionInfo session) {
    Map<NodeRef<Expression>, Type> types =
        new IrTypeAnalyzer(plannerContext).getTypes(session, TypeProvider.empty(), expression);
    return new IrExpressionInterpreter(expression, plannerContext, session, types).evaluate();
  }

  public Object evaluate() {
    Object result = new Visitor(false).processWithExceptionHandling(expression, null);
    verify(
        !(result instanceof Expression),
        DataNodeQueryMessages
            .EXCEPTION_EXPRESSION_INTERPRETER_RETURNED_AN_UNRESOLVED_EXPRESSION_5BCE9A51);
    return result;
  }

  public Object evaluate(SymbolResolver inputs) {
    Object result = new Visitor(false).processWithExceptionHandling(expression, inputs);
    verify(
        !(result instanceof Expression),
        DataNodeQueryMessages
            .EXCEPTION_EXPRESSION_INTERPRETER_RETURNED_AN_UNRESOLVED_EXPRESSION_5BCE9A51);
    return result;
  }

  public Object optimize(SymbolResolver inputs) {
    return new Visitor(true).processWithExceptionHandling(expression, inputs);
  }

  private class Visitor implements AstVisitor<Object, Object> {
    private final boolean optimize;

    private Visitor(boolean optimize) {
      this.optimize = optimize;
    }

    private Object processWithExceptionHandling(Expression expression, Object context) {
      if (expression == null) {
        return null;
      }

      try {
        return process(expression, context);
      } catch (SemanticException e) {
        if (optimize) {
          // Certain operations like 0 / 0 or likeExpression may throw exceptions.
          // When optimizing, do not throw the exception, but delay it until the expression is
          // actually executed.
          // This is to take advantage of the possibility that some other optimization removes the
          // erroneous
          // expression from the plan.
          return expression;
        }
        // Do not suppress exceptions during expression execution.
        throw e;
      }
    }

    @Override
    public Object visitSymbolReference(SymbolReference node, Object context) {
      return ((SymbolResolver) context).getValue(Symbol.from(node));
    }

    @Override
    public Object visitLiteral(Literal node, Object context) {
      return literalInterpreter.evaluate(node, type(node));
    }

    @Override
    public Object visitIsNullPredicate(IsNullPredicate node, Object context) {
      Object value = processWithExceptionHandling(node.getValue(), context);

      if (value instanceof Expression) {
        return new IsNullPredicate(toExpression(value, type(node.getValue())));
      }

      return value == null;
    }

    @Override
    public Object visitIsNotNullPredicate(IsNotNullPredicate node, Object context) {
      Object value = processWithExceptionHandling(node.getValue(), context);

      if (value instanceof Expression) {
        return new IsNotNullPredicate(toExpression(value, type(node.getValue())));
      }

      return value != null;
    }

    @Override
    public Object visitSearchedCaseExpression(SearchedCaseExpression node, Object context) {
      Object newDefault = null;
      boolean foundNewDefault = false;

      List<WhenClause> whenClauses = new ArrayList<>();
      for (WhenClause whenClause : node.getWhenClauses()) {
        Object whenOperand = processWithExceptionHandling(whenClause.getOperand(), context);

        if (whenOperand instanceof Expression) {
          // cannot fully evaluate, add updated whenClause
          whenClauses.add(
              new WhenClause(
                  toExpression(whenOperand, type(whenClause.getOperand())),
                  toExpression(
                      processWithExceptionHandling(whenClause.getResult(), context),
                      type(whenClause.getResult()))));
        } else if (Boolean.TRUE.equals(whenOperand)) {
          // condition is true, use this as default
          foundNewDefault = true;
          newDefault = processWithExceptionHandling(whenClause.getResult(), context);
          break;
        }
      }

      Object defaultResult;
      if (foundNewDefault) {
        defaultResult = newDefault;
      } else {
        defaultResult = processWithExceptionHandling(node.getDefaultValue().orElse(null), context);
      }

      if (whenClauses.isEmpty()) {
        return defaultResult;
      }

      Expression defaultExpression =
          (defaultResult == null) ? null : toExpression(defaultResult, type(node));
      return defaultExpression == null
          ? new SearchedCaseExpression(whenClauses)
          : new SearchedCaseExpression(whenClauses, defaultExpression);
    }

    @Override
    public Object visitIfExpression(IfExpression node, Object context) {
      Object condition = processWithExceptionHandling(node.getCondition(), context);

      if (condition instanceof Expression) {
        Object trueValue = processWithExceptionHandling(node.getTrueValue(), context);
        Object falseValue =
            processWithExceptionHandling(node.getFalseValue().orElse(null), context);
        return new IfExpression(
            toExpression(condition, type(node.getCondition())),
            toExpression(trueValue, type(node.getTrueValue())),
            (falseValue == null)
                ? null
                : toExpression(falseValue, type(node.getFalseValue().get())));
      }
      if (Boolean.TRUE.equals(condition)) {
        return processWithExceptionHandling(node.getTrueValue(), context);
      }
      return processWithExceptionHandling(node.getFalseValue().orElse(null), context);
    }

    @Override
    public Object visitSimpleCaseExpression(SimpleCaseExpression node, Object context) {
      Object operand = processWithExceptionHandling(node.getOperand(), context);
      Type operandType = type(node.getOperand());

      // if operand is null, return defaultValue
      if (operand == null) {
        return processWithExceptionHandling(node.getDefaultValue().orElse(null), context);
      }

      Object newDefault = null;
      boolean foundNewDefault = false;

      List<WhenClause> whenClauses = new ArrayList<>();
      for (WhenClause whenClause : node.getWhenClauses()) {
        Object whenOperand = processWithExceptionHandling(whenClause.getOperand(), context);

        if (whenOperand instanceof Expression || operand instanceof Expression) {
          // cannot fully evaluate, add updated whenClause
          whenClauses.add(
              new WhenClause(
                  toExpression(whenOperand, type(whenClause.getOperand())),
                  toExpression(
                      processWithExceptionHandling(whenClause.getResult(), context),
                      type(whenClause.getResult()))));
        } else if (whenOperand != null
            && isEqual(operand, operandType, whenOperand, type(whenClause.getOperand()))) {
          // condition is true, use this as default
          foundNewDefault = true;
          newDefault = processWithExceptionHandling(whenClause.getResult(), context);
          break;
        }
      }

      Object defaultResult;
      if (foundNewDefault) {
        defaultResult = newDefault;
      } else {
        defaultResult = processWithExceptionHandling(node.getDefaultValue().orElse(null), context);
      }

      if (whenClauses.isEmpty()) {
        return defaultResult;
      }

      Expression defaultExpression =
          (defaultResult == null) ? null : toExpression(defaultResult, type(node));
      return defaultExpression == null
          ? new SimpleCaseExpression(toExpression(operand, type(node.getOperand())), whenClauses)
          : new SimpleCaseExpression(
              toExpression(operand, type(node.getOperand())), whenClauses, defaultExpression);
    }

    private boolean isEqual(Object operand1, Type type1, Object operand2, Type type2) {
      return Boolean.TRUE.equals(
          invokeOperator(
              OperatorType.EQUAL,
              ImmutableList.of(type1, type2),
              ImmutableList.of(operand1, operand2)));
    }

    private Type type(Expression expression) {
      Type type = expressionTypes.get(NodeRef.of(expression));
      checkState(
          type != null,
          DataNodeQueryMessages.EXCEPTION_TYPE_NOT_FOUND_FOR_EXPRESSION_COLON_ARG_C26C9237,
          expression);
      return type;
    }

    @Override
    public Object visitCoalesceExpression(CoalesceExpression node, Object context) {
      List<Object> newOperands = processOperands(node, context);
      if (newOperands.isEmpty()) {
        return null;
      }
      if (newOperands.size() == 1) {
        return getOnlyElement(newOperands);
      }
      return new CoalesceExpression(
          newOperands.stream()
              .map(value -> toExpression(value, type(node)))
              .collect(toImmutableList()));
    }

    private List<Object> processOperands(CoalesceExpression node, Object context) {
      List<Object> newOperands = new ArrayList<>();
      Set<Expression> uniqueNewOperands = new HashSet<>();
      for (Expression operand : node.getOperands()) {
        Object value = processWithExceptionHandling(operand, context);
        if (value instanceof CoalesceExpression) {
          // The nested CoalesceExpression was recursively processed. It does not contain null.
          for (Expression nestedOperand : ((CoalesceExpression) value).getOperands()) {
            // Skip duplicates unless they are non-deterministic.
            if (!isDeterministic(nestedOperand) || uniqueNewOperands.add(nestedOperand)) {
              newOperands.add(nestedOperand);
            }
            // This operand can be evaluated to a non-null value. Remaining operands can be skipped.
            if (isEffectivelyLiteral(nestedOperand, plannerContext, session)) {
              verify(
                  !(nestedOperand instanceof NullLiteral)
                      && !(nestedOperand instanceof Cast
                          && ((Cast) nestedOperand).getExpression() instanceof NullLiteral),
                  DataNodeQueryMessages
                      .EXCEPTION_NULL_OPERAND_SHOULD_HAVE_BEEN_REMOVED_BY_RECURSIVE_COALESCE_PROCESSING_B6D4D443);
              return newOperands;
            }
          }
        } else if (value instanceof Expression) {
          Expression expr = (Expression) value;
          verify(
              !(value instanceof NullLiteral),
              DataNodeQueryMessages
                  .EXCEPTION_NULL_VALUE_IS_EXPECTED_TO_BE_REPRESENTED_AS_NULL_COMMA_NOT_NULLLITERAL_9B96D25A);
          // Skip duplicates unless they are non-deterministic.
          if (!isDeterministic(expr) || uniqueNewOperands.add(expr)) {
            newOperands.add(expr);
          }
        } else if (value != null) {
          // This operand can be evaluated to a non-null value. Remaining operands can be skipped.
          newOperands.add(value);
          return newOperands;
        }
      }
      return newOperands;
    }

    @Override
    public Object visitInPredicate(InPredicate node, Object context) {
      // Keep tuple membership intact for device lookup or row evaluation, even for a single key.
      if (optimize && node.getValue() instanceof Row) {
        return node;
      }
      Object value = processWithExceptionHandling(node.getValue(), context);

      InListExpression valueList = (InListExpression) node.getValueList();
      // `NULL IN ()` would be false, but InListExpression cannot be empty by construction
      if (value == null) {
        return null;
      }

      if (!(value instanceof Expression)) {
        Set<?> set = inListCache.get(valueList);

        // We use the presence of the node in the map to indicate that we've already done
        // the analysis below. If the value is null, it means that we can't apply the HashSet
        // optimization
        if (!inListCache.containsKey(valueList)) {
          if (valueList.getValues().stream().allMatch(Literal.class::isInstance)
              && valueList.getValues().stream().noneMatch(NullLiteral.class::isInstance)
              && valueList.getValues().stream()
                  .allMatch(item -> type(item).equals(type(node.getValue())))) {
            set =
                valueList.getValues().stream()
                    .map(expr -> processWithExceptionHandling(expr, context))
                    // INT32 literals and folded arithmetic may use different Java containers.
                    .map(item -> normalizeArithmeticValue(item, type(node.getValue())))
                    .collect(Collectors.toSet());
          }
          inListCache.put(valueList, set);
        }

        if (set != null) {
          return set.contains(normalizeArithmeticValue(value, type(node.getValue())));
        }
      }

      boolean hasUnresolvedValue = value instanceof Expression;
      boolean hasNullValue = false;
      boolean found = false;
      List<Object> values = new ArrayList<>(valueList.getValues().size());
      List<Type> types = new ArrayList<>(valueList.getValues().size());

      for (Expression expr : valueList.getValues()) {
        if (value instanceof Expression && expr instanceof Literal) {
          // skip interpreting of literal IN term since it cannot be compared
          // with unresolved "value" and it cannot be simplified further
          values.add(expr);
          types.add(type(expr));
          continue;
        }

        // Use process() instead of processWithExceptionHandling() for processing in-list items.
        // Do not handle exceptions thrown while processing a single in-list expression,
        // but fail the whole in-predicate evaluation.
        // According to in-predicate semantics, all in-list items must be successfully evaluated
        // before a check for the match is performed.
        Object inValue = process(expr, context);
        if (value instanceof Expression || inValue instanceof Expression) {
          hasUnresolvedValue = true;
          values.add(inValue);
          types.add(type(expr));
          continue;
        }

        if (inValue == null) {
          hasNullValue = true;
        } else {
          Boolean result =
              value instanceof Number && inValue instanceof Number
                  ? evaluateNumericComparison(
                      ComparisonExpression.Operator.EQUAL,
                      (Number) value,
                      type(node.getValue()),
                      (Number) inValue,
                      type(expr))
                  : value.equals(inValue);
          if (result == null) {
            hasNullValue = true;
          } else if (!found && result) {
            // in does not short-circuit so we must evaluate all value in the list
            found = true;
          }
        }
      }
      if (found) {
        return true;
      }

      if (hasUnresolvedValue) {
        Type type = type(node.getValue());
        List<Expression> expressionValues = toExpressions(values, types);
        List<Expression> simplifiedExpressionValues =
            Stream.concat(
                    expressionValues.stream()
                        .filter(DeterminismEvaluator::isDeterministic)
                        .distinct(),
                    expressionValues.stream().filter(expr -> !isDeterministic(expr)))
                .collect(toImmutableList());

        if (simplifiedExpressionValues.size() == 1) {
          return new ComparisonExpression(
              ComparisonExpression.Operator.EQUAL,
              toExpression(value, type),
              simplifiedExpressionValues.get(0));
        }

        return new InPredicate(
            toExpression(value, type), new InListExpression(simplifiedExpressionValues));
      }
      if (hasNullValue) {
        return null;
      }
      return false;
    }

    @Override
    public Object visitArithmeticUnary(ArithmeticUnaryExpression node, Object context) {
      Object value = processWithExceptionHandling(node.getValue(), context);
      if (value == null) {
        return null;
      }
      if (value instanceof Expression) {
        Expression valueExpression = toExpression(value, type(node.getValue()));
        switch (node.getSign()) {
          case PLUS:
            return valueExpression;
          case MINUS:
            if (valueExpression instanceof ArithmeticUnaryExpression
                && ((ArithmeticUnaryExpression) valueExpression).getSign().equals(MINUS)) {
              return ((ArithmeticUnaryExpression) valueExpression).getValue();
            }
            return new ArithmeticUnaryExpression(MINUS, valueExpression);
        }
      }

      if (node.getSign() == PLUS) {
        return normalizeArithmeticValue(value, type(node));
      } else {
        Type returnType = type(node);
        if (isSupportedArithmeticUnaryType(returnType)) {
          return evaluateArithmeticNegation(value, returnType);
        }
        return new ArithmeticUnaryExpression(MINUS, toExpression(value, type(node.getValue())));
      }
    }

    @Override
    public Object visitArithmeticBinary(ArithmeticBinaryExpression node, Object context) {
      Object left = processWithExceptionHandling(node.getLeft(), context);
      if (left == null) {
        return null;
      }
      Object right = processWithExceptionHandling(node.getRight(), context);
      if (right == null) {
        return null;
      }

      if (hasUnresolvedValue(left, right)) {
        return new ArithmeticBinaryExpression(
            node.getOperator(),
            toExpression(left, type(node.getLeft())),
            toExpression(right, type(node.getRight())));
      }

      Type leftType = type(node.getLeft());
      Type rightType = type(node.getRight());
      Type returnType = type(node);
      if (isSupportedArithmeticBinaryType(leftType)
          && isSupportedArithmeticBinaryType(rightType)
          && isSupportedArithmeticBinaryType(returnType)) {
        return evaluateArithmeticBinary(node.getOperator(), left, leftType, right, returnType);
      }

      return new ArithmeticBinaryExpression(
          node.getOperator(),
          toExpression(left, type(node.getLeft())),
          toExpression(right, type(node.getRight())));
    }

    @Override
    public Object visitComparisonExpression(ComparisonExpression node, Object context) {
      ComparisonExpression.Operator operator = node.getOperator();
      Expression left = node.getLeft();
      Expression right = node.getRight();

      if (operator == ComparisonExpression.Operator.IS_DISTINCT_FROM) {
        return processIsDistinctFrom(context, left, right);
      }
      // Interpret greater-than comparisons with operands swapped, but preserve the original
      // operator in unresolved results, as many optimizers depend on operators not flipping.
      if (node.getOperator() == ComparisonExpression.Operator.GREATER_THAN
          || node.getOperator() == ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL) {
        Object result = visitComparisonExpression(flipComparison(node), context);
        if (result instanceof ComparisonExpression) {
          return flipComparison((ComparisonExpression) result);
        }
        return result;
      }

      return processComparisonExpression(context, operator, left, right);
    }

    private Object processIsDistinctFrom(
        Object context, Expression leftExpression, Expression rightExpression) {
      Object left = processWithExceptionHandling(leftExpression, context);
      Object right = processWithExceptionHandling(rightExpression, context);

      if (left == null && right instanceof Expression) {
        return new IsNotNullPredicate((Expression) right);
      }

      if (right == null && left instanceof Expression) {
        return new IsNotNullPredicate((Expression) left);
      }

      if (left instanceof Expression || right instanceof Expression) {
        return new ComparisonExpression(
            ComparisonExpression.Operator.IS_DISTINCT_FROM,
            toExpression(left, type(leftExpression)),
            toExpression(right, type(rightExpression)));
      }

      return invokeOperator(
          OperatorType.valueOf(ComparisonExpression.Operator.IS_DISTINCT_FROM.name()),
          types(leftExpression, rightExpression),
          Arrays.asList(left, right));
    }

    private Object processComparisonExpression(
        Object context,
        ComparisonExpression.Operator operator,
        Expression leftExpression,
        Expression rightExpression) {
      Object left = processWithExceptionHandling(leftExpression, context);
      if (left == null) {
        return null;
      }

      Object right = processWithExceptionHandling(rightExpression, context);
      if (right == null) {
        return null;
      }

      if (left instanceof Expression || right instanceof Expression) {
        return new ComparisonExpression(
            operator,
            toExpression(left, type(leftExpression)),
            toExpression(right, type(rightExpression)));
      } else {
        if (left instanceof Number && right instanceof Number) {
          return evaluateNumericComparison(
              operator, (Number) left, type(leftExpression), (Number) right, type(rightExpression));
        }

        throw new IllegalArgumentException(
            DataNodeQueryMessages.BOTH_OBJECT_MUST_BE_TYPE_OF_NUMBER);
      }
    }

    // TODO define method contract or split into separate methods, as flip(EQUAL) is a negation,
    // while flip(LESS_THAN) is just flipping sides
    private ComparisonExpression flipComparison(ComparisonExpression comparisonExpression) {
      switch (comparisonExpression.getOperator()) {
        case EQUAL:
          return new ComparisonExpression(
              ComparisonExpression.Operator.NOT_EQUAL,
              comparisonExpression.getLeft(),
              comparisonExpression.getRight());
        case NOT_EQUAL:
          return new ComparisonExpression(
              ComparisonExpression.Operator.EQUAL,
              comparisonExpression.getLeft(),
              comparisonExpression.getRight());
        case LESS_THAN:
          return new ComparisonExpression(
              ComparisonExpression.Operator.GREATER_THAN,
              comparisonExpression.getRight(),
              comparisonExpression.getLeft());
        case LESS_THAN_OR_EQUAL:
          return new ComparisonExpression(
              ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL,
              comparisonExpression.getRight(),
              comparisonExpression.getLeft());
        case GREATER_THAN:
          return new ComparisonExpression(
              ComparisonExpression.Operator.LESS_THAN,
              comparisonExpression.getRight(),
              comparisonExpression.getLeft());
        case GREATER_THAN_OR_EQUAL:
          return new ComparisonExpression(
              ComparisonExpression.Operator.LESS_THAN_OR_EQUAL,
              comparisonExpression.getRight(),
              comparisonExpression.getLeft());
        default:
          throw new IllegalStateException(
              DataNodeQueryMessages.UNEXPECTED_VALUE + comparisonExpression.getOperator());
      }
    }

    @Override
    public Object visitBetweenPredicate(BetweenPredicate node, Object context) {
      Object value = processWithExceptionHandling(node.getValue(), context);
      if (value == null) {
        return null;
      }
      Object min = processWithExceptionHandling(node.getMin(), context);
      Object max = processWithExceptionHandling(node.getMax(), context);

      if (value instanceof Expression || min instanceof Expression || max instanceof Expression) {
        return new BetweenPredicate(
            toExpression(value, type(node.getValue())),
            toExpression(min, type(node.getMin())),
            toExpression(max, type(node.getMax())));
      } else {
        return new BetweenPredicate(
            toExpression(value, type(node.getValue())),
            toExpression(min, type(node.getMin())),
            toExpression(max, type(node.getMax())));
        // TODO use the following after we implement InterpretedFunctionInvoker
        //        Boolean greaterOrEqualToMin = null;
        //        if (min != null) {
        //          greaterOrEqualToMin =
        //              (Boolean) invokeOperator(OperatorType.LESS_THAN_OR_EQUAL,
        // types(node.getMin(), node.getValue()),
        //                  ImmutableList.of(min, value));
        //        }
        //        Boolean lessThanOrEqualToMax = null;
        //        if (max != null) {
        //          lessThanOrEqualToMax =
        //              (Boolean) invokeOperator(OperatorType.LESS_THAN_OR_EQUAL,
        // types(node.getValue(), node.getMax()),
        //                  ImmutableList.of(value, max));
        //        }
        //
        //        if (greaterOrEqualToMin == null) {
        //          return Objects.equals(lessThanOrEqualToMax, Boolean.FALSE) ? false : null;
        //        }
        //        if (lessThanOrEqualToMax == null) {
        //          return Objects.equals(greaterOrEqualToMin, Boolean.FALSE) ? false : null;
        //        }
        //        return greaterOrEqualToMin && lessThanOrEqualToMax;
      }
    }

    @Override
    public Object visitNotExpression(NotExpression node, Object context) {
      Object value = processWithExceptionHandling(node.getValue(), context);
      if (value == null) {
        return null;
      }

      if (value instanceof Expression) {
        return new NotExpression(toExpression(value, type(node.getValue())));
      }

      return !(Boolean) value;
    }

    @Override
    public Object visitLogicalExpression(LogicalExpression node, Object context) {
      List<Object> terms = new ArrayList<>();
      List<Type> types = new ArrayList<>();

      for (Expression term : node.getTerms()) {
        Object processed = processWithExceptionHandling(term, context);

        switch (node.getOperator()) {
          case AND:
            if (Boolean.FALSE.equals(processed)) {
              return false;
            }
            if (!Boolean.TRUE.equals(processed)) {
              terms.add(processed);
              types.add(type(term));
            }
            break;
          case OR:
            if (Boolean.TRUE.equals(processed)) {
              return true;
            }
            if (!Boolean.FALSE.equals(processed)) {
              terms.add(processed);
              types.add(type(term));
            }
        }
      }

      if (terms.isEmpty()) {
        switch (node.getOperator()) {
          case AND:
            return true; // terms are true
          case OR:
            return false; // all terms are false
        }
      }

      if (terms.size() == 1) {
        return terms.get(0);
      }

      if (terms.stream().allMatch(Objects::isNull)) {
        return null;
      }

      ImmutableList.Builder<Expression> expressions = ImmutableList.builder();
      for (int i = 0; i < terms.size(); i++) {
        expressions.add(toExpression(terms.get(i), types.get(i)));
      }
      return new LogicalExpression(node.getOperator(), expressions.build());
    }

    @Override
    public Object visitBooleanLiteral(BooleanLiteral node, Object context) {
      return node.equals(BooleanLiteral.TRUE_LITERAL);
    }

    @Override
    public Object visitFunctionCall(FunctionCall node, Object context) {
      List<Type> argumentTypes = new ArrayList<>();
      List<Object> argumentValues = new ArrayList<>();
      for (Expression expr : node.getArguments()) {
        Object value = processWithExceptionHandling(expr, context);
        Type type = type(expr);
        argumentValues.add(value);
        argumentTypes.add(type);
      }

      if (optimize && hasUnresolvedValue(argumentValues)) {
        verify(!node.isDistinct(), DataNodeQueryMessages.EXCEPTION_DISTINCT_NOT_SUPPORTED_0E97D0BB);
        //        verify(node.getOrderBy().isEmpty(), "order by not supported");
        //        verify(node.getFilter().isEmpty(), "filter not supported");
        //        verify(node.getWindow().isEmpty(), "window not supported");
        return new FunctionCall(
            node.getName(),
            node.isDistinct(),
            node.getProcessingMode(),
            toExpressions(argumentValues, argumentTypes),
            node.getTimeZone());
      } else {
        return new FunctionCall(
            node.getName(),
            node.isDistinct(),
            node.getProcessingMode(),
            toExpressions(argumentValues, argumentTypes),
            node.getTimeZone());

        // TODO use the following after we implement InterpretedFunctionInvoker
        //        return
        // functionInvoker.invoke(TableBuiltinScalarFunction.valueOf(node.getName().getSuffix()),
        // session, argumentTypes, argumentValues);
      }
    }

    @Override
    public Object visitCast(Cast node, Object context) {
      Object value = processWithExceptionHandling(node.getExpression(), context);
      Type targetType = plannerContext.getTypeManager().getType(toTypeSignature(node.getType()));
      Type sourceType = type(node.getExpression());
      if (value instanceof Expression) {
        if (targetType.equals(sourceType)) {
          return value;
        }

        return new Cast((Expression) value, node.getType(), node.isSafe());
      }

      if (value == null) {
        return null;
      }

      try {
        return CastFunctionUtils.cast(value, sourceType, targetType, session);
      } catch (RuntimeException e) {
        if (node.isSafe()) {
          return null;
        }
        throw e;
      }
    }

    @Override
    public Object visitExtract(Extract node, Object context) {
      Object value = processWithExceptionHandling(node.getExpression(), context);
      if (value == null) {
        return null;
      }

      // if is Extract from constant, the constant must be INT64 type, so it will be Long after the
      // process
      if (value instanceof Long) {
        ZoneId zoneId = node.getTimeZone().orElseGet(session::getZoneId);
        return constructEvaluateFunction(node.getField(), zoneId).apply((Long) value);
      }

      checkState(
          value instanceof Expression,
          DataNodeQueryMessages.EXCEPTION_VALUE_REACH_HERE_MUST_BE_EXPRESSION_C7CA1971);
      return new Extract((Expression) value, node.getField(), node.getTimeZone());
    }

    @Override
    public Object visitExpression(Expression node, Object context) {
      throw new SemanticException(
          DataNodeQueryMessages.NOT_YET_IMPLEMENTED + node.getClass().getName());
    }

    private List<Type> types(Expression... expressions) {
      return Stream.of(expressions)
          .map(NodeRef::of)
          .map(expressionTypes::get)
          .collect(toImmutableList());
    }

    private List<Type> types(List<Expression> expressions) {
      return expressions.stream()
          .map(NodeRef::of)
          .map(expressionTypes::get)
          .collect(toImmutableList());
    }

    private boolean hasUnresolvedValue(Object... values) {
      return hasUnresolvedValue(ImmutableList.copyOf(values));
    }

    private boolean hasUnresolvedValue(List<Object> values) {
      return values.stream().anyMatch(instanceOf(Expression.class));
    }

    private boolean isSupportedArithmeticBinaryType(Type type) {
      return type.equals(INT32) || type.equals(INT64) || type.equals(FLOAT) || type.equals(DOUBLE);
    }

    private boolean isSupportedArithmeticUnaryType(Type type) {
      return isSupportedArithmeticBinaryType(type) || type.equals(TIMESTAMP);
    }

    private Object evaluateArithmeticNegation(Object value, Type returnType) {
      if (returnType.equals(INT32)) {
        int intValue = toInt(value);
        if (intValue == Integer.MIN_VALUE) {
          throw new SemanticException(
              String.format(
                  DataNodeQueryMessages.EXCEPTION_THE_ARG_IS_OUT_OF_RANGE_OF_INT_F8E58471,
                  intValue));
        }
        return -intValue;
      }
      if (returnType.equals(INT64) || returnType.equals(TIMESTAMP)) {
        long longValue = toLong(value);
        if (longValue == Long.MIN_VALUE) {
          throw new SemanticException(
              String.format(
                  DataNodeQueryMessages.EXCEPTION_THE_ARG_IS_OUT_OF_RANGE_OF_LONG_9B1C872A,
                  longValue));
        }
        return -longValue;
      }
      if (returnType.equals(FLOAT)) {
        return -toFloat(value);
      }
      if (returnType.equals(DOUBLE)) {
        return -toDouble(value);
      }
      throw new SemanticException(DataNodeQueryMessages.UNKNOWN_TYPE_2 + returnType);
    }

    private Object evaluateArithmeticBinary(
        ArithmeticBinaryExpression.Operator operator,
        Object left,
        Type leftType,
        Object right,
        Type returnType) {
      if (returnType.equals(INT32)) {
        return evaluateIntArithmetic(operator, toInt(left), toInt(right));
      }
      if (returnType.equals(INT64)) {
        return evaluateLongArithmetic(operator, toLong(left), leftType, toLong(right));
      }
      if (returnType.equals(FLOAT)) {
        return evaluateFloatArithmetic(operator, toFloat(left), toFloat(right));
      }
      if (returnType.equals(DOUBLE)) {
        return evaluateDoubleArithmetic(operator, toDouble(left), toDouble(right));
      }
      throw new SemanticException(DataNodeQueryMessages.UNKNOWN_TYPE_2 + returnType);
    }

    private int evaluateIntArithmetic(
        ArithmeticBinaryExpression.Operator operator, int left, int right) {
      try {
        return switch (operator) {
          case ADD -> Math.addExact(left, right);
          case SUBTRACT -> Math.subtractExact(left, right);
          case MULTIPLY -> Math.multiplyExact(left, right);
          case DIVIDE -> {
            if (left == Integer.MIN_VALUE && right == -1) {
              throw new SemanticException(
                  String.format(
                      DataNodeQueryMessages.EXCEPTION_INT_OVERFLOW_ARG_ARG_BB287017, left, right));
            }
            yield left / right;
          }
          case MODULUS -> left % right;
        };
      } catch (ArithmeticException e) {
        throw new SemanticException(e.getMessage());
      }
    }

    private long evaluateLongArithmetic(
        ArithmeticBinaryExpression.Operator operator, long left, Type leftType, long right) {
      try {
        return switch (operator) {
          case ADD -> Math.addExact(left, right);
          case SUBTRACT -> Math.subtractExact(left, right);
          case MULTIPLY -> Math.multiplyExact(left, right);
          case DIVIDE -> {
            if ((leftType.equals(INT32) && left == Integer.MIN_VALUE && right == -1)
                || (leftType.equals(INT64) && left == Long.MIN_VALUE && right == -1)) {
              throw new SemanticException(
                  String.format(
                      DataNodeQueryMessages.EXCEPTION_LONG_OVERFLOW_ARG_ARG_46CC95E2, left, right));
            }
            yield left / right;
          }
          case MODULUS -> left % right;
        };
      } catch (ArithmeticException e) {
        throw new SemanticException(e.getMessage());
      }
    }

    private float evaluateFloatArithmetic(
        ArithmeticBinaryExpression.Operator operator, float left, float right) {
      return switch (operator) {
        case ADD -> left + right;
        case SUBTRACT -> left - right;
        case MULTIPLY -> left * right;
        case DIVIDE -> left / right;
        case MODULUS -> left % right;
      };
    }

    private double evaluateDoubleArithmetic(
        ArithmeticBinaryExpression.Operator operator, double left, double right) {
      return switch (operator) {
        case ADD -> left + right;
        case SUBTRACT -> left - right;
        case MULTIPLY -> left * right;
        case DIVIDE -> left / right;
        case MODULUS -> left % right;
      };
    }

    private Object normalizeArithmeticValue(Object value, Type type) {
      if (type.equals(INT32)) {
        return toInt(value);
      }
      if (type.equals(INT64) || type.equals(TIMESTAMP)) {
        return toLong(value);
      }
      if (type.equals(FLOAT)) {
        return toFloat(value);
      }
      if (type.equals(DOUBLE)) {
        return toDouble(value);
      }
      return value;
    }

    /**
     * The comparison mode is chosen from the analyzed SQL types, not the Java classes of the
     * values: an INT32 literal is still interpreted as a Java Long. This keeps constant folding in
     * line with CompareBinaryColumnTransformer for the same operand types.
     */
    private Boolean evaluateNumericComparison(
        ComparisonExpression.Operator operator,
        Number left,
        Type leftType,
        Number right,
        Type rightType) {
      if (Double.isNaN(left.doubleValue()) || Double.isNaN(right.doubleValue())) {
        return false;
      }
      boolean leftIsFloatingPoint = isFloatingPoint(leftType);
      boolean rightIsFloatingPoint = isFloatingPoint(rightType);
      int comparison;
      // A double cannot hold every INT64/TIMESTAMP value (Long.MAX_VALUE rounds up to 2^63), so
      // compare those with a floating-point value exactly.
      if (isWideInteger(leftType) && rightIsFloatingPoint) {
        comparison = compareLongToDouble(left.longValue(), right.doubleValue());
      } else if (leftIsFloatingPoint && isWideInteger(rightType)) {
        comparison = -compareLongToDouble(right.longValue(), left.doubleValue());
      } else if (leftIsFloatingPoint || rightIsFloatingPoint) {
        comparison = Double.compare(left.doubleValue(), right.doubleValue());
      } else {
        comparison = Long.compare(left.longValue(), right.longValue());
      }
      switch (operator) {
        case LESS_THAN:
          return comparison < 0;
        case LESS_THAN_OR_EQUAL:
          return comparison <= 0;
        case EQUAL:
          return comparison == 0;
        case NOT_EQUAL:
          return comparison != 0;
        default:
          throw new UnsupportedOperationException(
              DataNodeQueryMessages.UNSUPPORTED_EXPRESSION + operator);
      }
    }

    private boolean isFloatingPoint(Type type) {
      return type.getTypeEnum() == TypeEnum.FLOAT || type.getTypeEnum() == TypeEnum.DOUBLE;
    }

    private boolean isWideInteger(Type type) {
      return type.getTypeEnum() == TypeEnum.INT64 || type.getTypeEnum() == TypeEnum.TIMESTAMP;
    }

    private int toInt(Object value) {
      return ((Number) value).intValue();
    }

    private long toLong(Object value) {
      return ((Number) value).longValue();
    }

    private float toFloat(Object value) {
      return ((Number) value).floatValue();
    }

    private double toDouble(Object value) {
      return ((Number) value).doubleValue();
    }

    private Object invokeOperator(
        OperatorType operatorType,
        List<? extends Type> argumentTypes,
        List<Object> argumentValues) {
      return functionInvoker.invoke(operatorType, session, argumentTypes, argumentValues);
    }

    private Expression toExpression(Object base, Type type) {
      return literalEncoder.toExpression(base, type);
    }

    private List<Expression> toExpressions(List<Object> values, List<Type> types) {
      return literalEncoder.toExpressions(values, types);
    }
  }
}
