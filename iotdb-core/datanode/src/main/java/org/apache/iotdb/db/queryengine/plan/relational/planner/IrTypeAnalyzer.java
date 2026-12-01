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

import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.plan.relational.analyzer.NodeRef;
import org.apache.iotdb.commons.queryengine.plan.relational.function.OperatorType;
import org.apache.iotdb.commons.queryengine.plan.relational.planner.Symbol;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ArithmeticBinaryExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ArithmeticUnaryExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BetweenPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BinaryLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BooleanLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Cast;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.CoalesceExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.ComparisonExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.CurrentDatabase;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.CurrentUser;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.DoubleLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Extract;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FloatLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FunctionCall;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.GenericLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IfExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InListExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.InPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IsNotNullPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.IsNullPredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LikePredicate;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LogicalExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Node;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NotExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NullIfExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NullLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Row;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SearchedCaseExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SimpleCaseExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.StringLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SymbolReference;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.TimeDurationLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.WhenClause;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.plan.analyze.TypeProvider;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.OperatorNotFoundException;
import org.apache.iotdb.db.queryengine.plan.relational.security.AccessControl;
import org.apache.iotdb.db.queryengine.plan.relational.security.AllowAllAccessControl;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.AstVisitor;
import org.apache.iotdb.db.queryengine.plan.relational.type.TypeCoercionUtils;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableMap;
import org.apache.ratis.thirdparty.com.google.common.collect.LinkedHashMultimap;
import org.apache.tsfile.read.common.type.BlobType;
import org.apache.tsfile.read.common.type.DateType;
import org.apache.tsfile.read.common.type.RowType;
import org.apache.tsfile.read.common.type.StringType;
import org.apache.tsfile.read.common.type.TimestampType;
import org.apache.tsfile.read.common.type.Type;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static java.util.Objects.requireNonNull;
import static org.apache.iotdb.commons.queryengine.plan.relational.type.TypeSignatureTranslator.toTypeSignature;
import static org.apache.iotdb.commons.queryengine.utils.TimestampPrecisionUtils.currPrecision;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;
import static org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList.toImmutableList;
import static org.apache.tsfile.read.common.type.BooleanType.BOOLEAN;
import static org.apache.tsfile.read.common.type.DoubleType.DOUBLE;
import static org.apache.tsfile.read.common.type.FloatType.FLOAT;
import static org.apache.tsfile.read.common.type.IntType.INT32;
import static org.apache.tsfile.read.common.type.LongType.INT64;
import static org.apache.tsfile.read.common.type.UnknownType.UNKNOWN;

public class IrTypeAnalyzer {

  private final PlannerContext plannerContext;

  public IrTypeAnalyzer(PlannerContext plannerContext) {
    this.plannerContext =
        requireNonNull(
            plannerContext, DataNodeQueryMessages.EXCEPTION_PLANNERCONTEXT_IS_NULL_B7C7DE50);
  }

  public Map<NodeRef<Expression>, Type> getTypes(
      SessionInfo session, TypeProvider inputTypes, Iterable<Expression> expressions) {
    Visitor visitor = new Visitor(plannerContext, session, inputTypes);

    for (Expression expression : expressions) {
      visitor.process(expression, new Context(ImmutableMap.of()));
    }

    return visitor.getTypes();
  }

  public Map<NodeRef<Expression>, Type> getTypes(
      SessionInfo session, TypeProvider inputTypes, Expression expression) {
    return getTypes(session, inputTypes, ImmutableList.of(expression));
  }

  public Type getType(SessionInfo session, TypeProvider inputTypes, Expression expression) {
    return getTypes(session, inputTypes, expression).get(NodeRef.of(expression));
  }

  private static class Visitor implements AstVisitor<Type, Context> {
    private static final AccessControl ALLOW_ALL_ACCESS_CONTROL = new AllowAllAccessControl();

    private final PlannerContext plannerContext;
    private final SessionInfo session;
    private final TypeProvider symbolTypes;

    private final Map<NodeRef<Expression>, Type> expressionTypes = new LinkedHashMap<>();

    public Visitor(PlannerContext plannerContext, SessionInfo session, TypeProvider symbolTypes) {
      this.plannerContext =
          requireNonNull(
              plannerContext, DataNodeQueryMessages.EXCEPTION_PLANNERCONTEXT_IS_NULL_B7C7DE50);
      this.session =
          requireNonNull(session, DataNodeQueryMessages.EXCEPTION_SESSION_IS_NULL_6CF0F47D);
      this.symbolTypes =
          requireNonNull(symbolTypes, DataNodeQueryMessages.EXCEPTION_SYMBOLTYPES_IS_NULL_DD16EA83);
    }

    public Map<NodeRef<Expression>, Type> getTypes() {
      return expressionTypes;
    }

    private Type setExpressionType(Expression expression, Type type) {
      requireNonNull(
          expression, DataNodeQueryMessages.EXCEPTION_EXPRESSION_CANNOT_BE_NULL_EFF1A99C);
      requireNonNull(type, DataNodeQueryMessages.EXCEPTION_TYPE_CANNOT_BE_NULL_97A0A8D3);

      expressionTypes.put(NodeRef.of(expression), type);
      return type;
    }

    @Override
    public Type process(Node node, Context context) {
      if (node instanceof Expression) {
        // don't double process a node
        Type type = expressionTypes.get(NodeRef.of(((Expression) node)));
        if (type != null) {
          return type;
        }
      }
      return AstVisitor.super.process(node, context);
    }

    @Override
    public Type visitSymbolReference(SymbolReference node, Context context) {
      Symbol symbol = Symbol.from(node);
      Type type = context.getArgumentTypes().get(symbol);
      if (type == null) {
        type = symbolTypes.getTableModelType(symbol);
      }
      checkArgument(
          type != null,
          DataNodeQueryMessages.EXCEPTION_NO_TYPE_FOR_COLON_ARG_9E34AD76,
          node.getName());
      return setExpressionType(node, type);
    }

    @Override
    public Type visitNotExpression(NotExpression node, Context context) {
      process(node.getValue(), context);
      return setExpressionType(node, BOOLEAN);
    }

    @Override
    public Type visitLogicalExpression(LogicalExpression node, Context context) {
      node.getTerms().forEach(term -> process(term, context));
      return setExpressionType(node, BOOLEAN);
    }

    @Override
    public Type visitComparisonExpression(ComparisonExpression node, Context context) {
      process(node.getLeft(), context);
      process(node.getRight(), context);
      return setExpressionType(node, BOOLEAN);
    }

    @Override
    public Type visitIsNullPredicate(IsNullPredicate node, Context context) {
      process(node.getValue(), context);
      return setExpressionType(node, BOOLEAN);
    }

    @Override
    public Type visitIsNotNullPredicate(IsNotNullPredicate node, Context context) {
      process(node.getValue(), context);
      return setExpressionType(node, BOOLEAN);
    }

    @Override
    public Type visitNullIfExpression(NullIfExpression node, Context context) {
      Type firstType = process(node.getFirst(), context);
      Type ignored = process(node.getSecond(), context);

      // TODO:
      //    NULLIF(v1, v2) = IF(v1 = v2, v1)
      //    In order to compare v1 and v2, they need to have the same (coerced) type, but
      //    the result of NULLIF should be the same as v1. It's currently not possible
      //    to represent this in the IR, so we allow the types to be different for now and
      //    rely on the execution layer to insert the necessary casts.

      return setExpressionType(node, firstType);
    }

    @Override
    public Type visitIfExpression(IfExpression node, Context context) {
      Type conditionType = process(node.getCondition(), context);
      checkArgument(
          conditionType.equals(BOOLEAN),
          DataNodeQueryMessages.EXCEPTION_CONDITION_MUST_BE_BOOLEAN_COLON_ARG_806C2960,
          conditionType);

      Type trueType = process(node.getTrueValue(), context);
      if (node.getFalseValue().isPresent()) {
        Type falseType = process(node.getFalseValue().get(), context);
        checkArgument(
            trueType.equals(falseType),
            DataNodeQueryMessages.EXCEPTION_TYPES_MUST_BE_EQUAL_COLON_ARG_VS_ARG_098424AD,
            trueType,
            falseType);
      }

      return setExpressionType(node, trueType);
    }

    @Override
    public Type visitSearchedCaseExpression(SearchedCaseExpression node, Context context) {
      for (WhenClause whenClause : node.getWhenClauses()) {
        coerceType(
            context,
            whenClause.getOperand(),
            BOOLEAN,
            (actualType) ->
                String.format(
                    DataNodeQueryMessages
                        .EXCEPTION_WHEN_CLAUSE_OPERAND_MUST_BE_BOOLEAN_ARG_16BDCAFD,
                    actualType));
      }

      List<Expression> expressions = new ArrayList<>();
      for (WhenClause whenClause : node.getWhenClauses()) {
        expressions.add(whenClause.getResult());
      }
      node.getDefaultValue().ifPresent(expressions::add);

      Type type =
          coerceToSingleType(
              context,
              expressions,
              DataNodeQueryMessages
                  .EXCEPTION_ALL_RESULT_TYPES_AND_DEFAULT_RESULT_TYPE_MUST_BE_THE_SAME_E84986E8);
      setExpressionType(node, type);

      for (WhenClause whenClause : node.getWhenClauses()) {
        Type whenClauseType = process(whenClause.getResult(), context);
        setExpressionType(whenClause, whenClauseType);
      }

      return type;
    }

    @Override
    public Type visitSimpleCaseExpression(SimpleCaseExpression node, Context context) {
      Type operandType = process(node.getOperand(), context);

      LinkedHashSet<Type> resultTypes =
          node.getWhenClauses().stream()
              .map(
                  clause -> {
                    Type clauseOperandType = process(clause.getOperand(), context);
                    if (!clauseOperandType.equals(operandType)) {
                      throw new SemanticException(
                          String.format(
                              DataNodeQueryMessages
                                  .WHEN_CLAUSE_OPERAND_TYPE_MUST_MATCH_CASE_OPERAND_TYPE_S_VS_S,
                              clauseOperandType,
                              operandType));
                    }
                    return setExpressionType(clause, process(clause.getResult(), context));
                  })
              .collect(Collectors.toCollection(LinkedHashSet::new));

      if (resultTypes.size() != 1) {
        throw new SemanticException(
            String.format(DataNodeQueryMessages.ALL_RESULT_TYPES_MUST_BE_THE_SAME_S, resultTypes));
      }

      Type resultType = resultTypes.iterator().next();
      node.getDefaultValue()
          .ifPresent(
              defaultValue -> {
                Type defaultType = process(defaultValue, context);
                if (!defaultType.equals(resultType)) {
                  throw new SemanticException(
                      String.format(
                          DataNodeQueryMessages
                              .DEFAULT_RESULT_TYPE_MUST_BE_THE_SAME_AS_WHEN_RESULT_TYPES_S_VS_S,
                          defaultType,
                          resultType));
                }
              });

      return setExpressionType(node, resultType);
    }

    @Override
    public Type visitCoalesceExpression(CoalesceExpression node, Context context) {
      LinkedHashSet<Type> types =
          node.getOperands().stream()
              .map(operand -> process(operand, context))
              .collect(Collectors.toCollection(LinkedHashSet::new));

      if (types.size() != 1) {
        throw new SemanticException(
            String.format(DataNodeQueryMessages.ALL_OPERANDS_MUST_HAVE_THE_SAME_TYPE_S, types));
      }
      return setExpressionType(node, types.iterator().next());
    }

    @Override
    public Type visitArithmeticUnary(ArithmeticUnaryExpression node, Context context) {
      return setExpressionType(node, process(node.getValue(), context));
    }

    @Override
    public Type visitExtract(Extract node, Context context) {
      process(node.getExpression(), context);
      return setExpressionType(node, INT64);
    }

    @Override
    public Type visitArithmeticBinary(ArithmeticBinaryExpression node, Context context) {
      ImmutableList.Builder<Type> argumentTypes = ImmutableList.builder();
      argumentTypes.add(process(node.getLeft(), context));
      argumentTypes.add(process(node.getRight(), context));

      try {
        return setExpressionType(
            node,
            plannerContext
                .getMetadata()
                .getOperatorReturnType(
                    OperatorType.valueOf(node.getOperator().name()), argumentTypes.build()));
      } catch (OperatorNotFoundException e) {
        throw new SemanticException(e.getMessage());
      }
    }

    @Override
    public Type visitStringLiteral(StringLiteral node, Context context) {
      return setExpressionType(node, StringType.STRING);
    }

    @Override
    public Type visitBinaryLiteral(BinaryLiteral node, Context context) {
      return setExpressionType(node, BlobType.BLOB);
    }

    @Override
    public Type visitLongLiteral(LongLiteral node, Context context) {
      if (node.getParsedValue() >= Integer.MIN_VALUE
          && node.getParsedValue() <= Integer.MAX_VALUE) {
        return setExpressionType(node, INT32);
      }
      // keep the original type
      return setExpressionType(node, INT64);
    }

    @Override
    public Type visitDoubleLiteral(DoubleLiteral node, Context context) {
      return setExpressionType(node, DOUBLE);
    }

    @Override
    public Type visitFloatLiteral(FloatLiteral node, Context context) {
      return setExpressionType(node, FLOAT);
    }

    @Override
    public Type visitBooleanLiteral(BooleanLiteral node, Context context) {
      return setExpressionType(node, BOOLEAN);
    }

    @Override
    public Type visitGenericLiteral(GenericLiteral node, Context context) {
      Type type;
      if (DateType.DATE.getTypeEnum().name().equals(node.getType())) {
        type = DateType.DATE;
      } else if (TimestampType.TIMESTAMP.getTypeEnum().name().equals(node.getType())) {
        type = TimestampType.TIMESTAMP;
      } else if (INT64.getTypeEnum().name().equals(node.getType())) {
        type = INT64;
      } else {
        throw new SemanticException(
            DataNodeQueryMessages.UNSUPPORTED_TYPE_IN_GENERICLITERAL + node.getType());
      }
      return setExpressionType(node, type);
    }

    @Override
    public Type visitNullLiteral(NullLiteral node, Context context) {
      return setExpressionType(node, UNKNOWN);
    }

    @Override
    public Type visitTimeDurationLiteral(TimeDurationLiteral node, Context context) {
      long value = node.getValue().getTotalDuration(currPrecision);

      if (value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE) {
        return setExpressionType(node, INT32);
      }
      // keep the original type
      return setExpressionType(node, INT64);
    }

    @Override
    public Type visitFunctionCall(FunctionCall node, Context context) {
      // Function should already be resolved in IR
      List<Type> argumentTypes = new ArrayList<>(node.getArguments().size());
      for (int i = 0; i < node.getArguments().size(); i++) {
        Expression argument = node.getArguments().get(i);
        argumentTypes.add(process(argument, context));
      }

      return setExpressionType(
          node,
          plannerContext
              .getMetadata()
              .getFunctionReturnType(node.getName().getSuffix(), argumentTypes));
    }

    @Override
    public Type visitBetweenPredicate(BetweenPredicate node, Context context) {
      process(node.getValue(), context);
      process(node.getMin(), context);
      process(node.getMax(), context);

      return setExpressionType(node, BOOLEAN);
    }

    @Override
    public Type visitCast(Cast node, Context context) {
      process(node.getExpression(), context);
      return setExpressionType(
          node, plannerContext.getTypeManager().getType(toTypeSignature(node.getType())));
    }

    @Override
    public Type visitInPredicate(InPredicate node, Context context) {
      Expression value = node.getValue();
      InListExpression valueList = (InListExpression) node.getValueList();

      Type type = process(value, context);
      for (Expression item : valueList.getValues()) {
        process(item, context);
      }

      setExpressionType(valueList, type);

      return setExpressionType(node, BOOLEAN);
    }

    @Override
    public Type visitRow(Row node, Context context) {
      List<Type> types =
          node.getItems().stream().map(child -> process(child, context)).collect(toImmutableList());

      return setExpressionType(node, RowType.anonymous(types));
    }

    @Override
    public Type visitLikePredicate(LikePredicate node, Context context) {
      process(node.getValue(), context);
      process(node.getPattern(), context);
      node.getEscape().ifPresent(e -> process(e, context));
      return setExpressionType(node, BOOLEAN);
    }

    @Override
    public Type visitCurrentDatabase(final CurrentDatabase node, final Context context) {
      return setExpressionType(node, StringType.STRING);
    }

    @Override
    public Type visitCurrentUser(final CurrentUser node, final Context context) {
      return setExpressionType(node, StringType.STRING);
    }

    @Override
    public Type visitExpression(Expression node, Context context) {
      throw new UnsupportedOperationException(
          String.format(
              DataNodeQueryMessages.QUERY_EXCEPTION_NOT_A_VALID_IR_EXPRESSION_S_03C41ADD,
              node.getClass().getName()));
    }

    @Override
    public Type visitNode(Node node, Context context) {
      throw new UnsupportedOperationException(
          String.format(
              DataNodeQueryMessages.QUERY_EXCEPTION_NOT_A_VALID_IR_EXPRESSION_S_03C41ADD,
              node.getClass().getName()));
    }

    // Only allow INT32 -> INT64 coercion to suppress some related bugs for now
    private void coerceType(
        Context context, Expression expression, Type expectedType, Function<Type, String> message) {
      Type actualType = process(expression, context);
      coerceType(expression, actualType, expectedType, message);
    }

    private Type coerceToSingleType(
        Context context, List<Expression> expressions, String description) {
      LinkedHashMultimap<Type, NodeRef<Expression>> typeExpressions = LinkedHashMultimap.create();

      for (Expression expression : expressions) {
        Type type = process(expression, context);
        typeExpressions.put(type, NodeRef.of(expression));
      }
      Set<Type> types = typeExpressions.keySet();
      Iterator<Type> iterator = types.iterator();
      Type superType = iterator.next();
      if (types.size() == 1) {
        return superType;
      }
      while (iterator.hasNext()) {
        Type current = iterator.next();
        if (TypeCoercionUtils.canCoerceTo(current, superType)) {
          continue;
        }
        // Report the pair being compared as-is: superType must not be overwritten before the
        // message is built, otherwise an INT32-widenable pair such as (INT32, INT64) is reported
        // as "INT64 vs INT64".
        throw new SemanticException(
            String.format(description + DataNodeQueryMessages.COLON_S_VS_S, superType, current));
      }
      for (Type type : types) {
        Set<NodeRef<Expression>> nodeRefs = typeExpressions.get(type);
        if (type.equals(superType)) {
          continue;
        }
        if (!TypeCoercionUtils.canCoerceTo(type, superType)) {
          throw new SemanticException(
              DataNodeQueryMessages.CANNOT_COERCE_TYPE
                  + type
                  + DataNodeQueryMessages.TO
                  + superType);
        }
        addOrReplaceExpressionType(nodeRefs, superType);
      }
      return superType;
    }

    private void coerceType(
        Expression expression,
        Type actualType,
        Type expectedType,
        Function<Type, String> errorMsg) {
      if (!TypeCoercionUtils.canCoerceTo(actualType, expectedType)) {
        throw new SemanticException(errorMsg.apply(actualType));
      }
      setExpressionType(expression, actualType);
    }

    private void addOrReplaceExpressionType(
        Collection<NodeRef<Expression>> expressions, Type superType) {
      expressions.forEach(expression -> expressionTypes.put(expression, superType));
    }
  }

  private static class Context {
    private final Map<Symbol, Type> argumentTypes;

    public Context(Map<Symbol, Type> argumentTypes) {
      this.argumentTypes = argumentTypes;
    }

    public Map<Symbol, Type> getArgumentTypes() {
      return argumentTypes;
    }
  }
}
