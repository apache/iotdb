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

package org.apache.iotdb.db.queryengine.plan.relational.analyzer;

import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.AliasedRelation;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.CommonQueryAstVisitor;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Extract;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FrameBound;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FunctionCall;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Join;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.MeasureDefinition;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Node;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.OrderBy;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.PatternRecognitionRelation;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Query;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.QuerySpecification;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Relation;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SortItem;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SubqueryExpression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.TableFunctionArgument;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.TableFunctionInvocation;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.TableFunctionTableArgument;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.VariableDefinition;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.WindowDefinition;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.WindowFrame;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.WindowSpecification;
import org.apache.iotdb.commons.udf.builtin.relational.TableBuiltinScalarFunction;

import java.time.ZoneId;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;

/**
 * Records the effective time zone of a query layer for the time zone sensitive expressions recorded
 * in {@link Analysis}. The AST itself stays immutable: the recorded time zones are injected into
 * new expression nodes when the logical plan is constructed. Subqueries are not traversed because
 * they have already been bound to the time zones of their inner layers.
 */
public class TimeZoneBinderVisitor
    implements CommonQueryAstVisitor<Void, TimeZoneBinderVisitor.BindContext> {

  // Only these functions interpret timestamps with the time zone of the query layer. Recording a
  // zone on every FunctionCall would put it into expression equality, serialization and CSE keys,
  // and keep timezone-independent calls from comparing equal across layers with different TZ().
  private static final Set<String> TIME_ZONE_SENSITIVE_FUNCTIONS =
      Set.of(
          TableBuiltinScalarFunction.DATE_BIN.getFunctionName(),
          TableBuiltinScalarFunction.FORMAT.getFunctionName());

  public void bindQuerySpecification(QuerySpecification querySpecification, Analysis analysis) {
    Optional<ZoneId> timeZone = analysis.getTz(querySpecification);
    if (!timeZone.isPresent()) {
      return;
    }
    BindContext context = new BindContext(timeZone.get(), analysis);
    List<Analysis.SelectExpression> selectExpressions =
        analysis.getSelectExpressions(querySpecification);
    if (selectExpressions != null) {
      for (Analysis.SelectExpression selectExpression : selectExpressions) {
        process(selectExpression.getExpression(), context);
      }
    }
    Expression where = analysis.getWhere(querySpecification);
    if (where != null) {
      process(where, context);
    }
    Expression having = analysis.getHaving(querySpecification);
    if (having != null) {
      process(having, context);
    }
    Analysis.GroupingSetAnalysis groupingSets = analysis.getGroupingSets(querySpecification);
    if (groupingSets != null) {
      for (Expression expression : groupingSets.getOriginalExpressions()) {
        process(expression, context);
      }
    }
    List<Expression> orderByExpressions = analysis.getOrderByExpressions(querySpecification);
    if (orderByExpressions != null) {
      for (Expression expression : orderByExpressions) {
        process(expression, context);
      }
    }
    FunctionCall gapFill = analysis.getGapFill(querySpecification);
    if (gapFill != null) {
      process(gapFill, context);
    }
    // named window definitions are planned from these expressions as well
    for (WindowDefinition windowDefinition : querySpecification.getWindows()) {
      WindowSpecification window = windowDefinition.getWindow();
      window.getPartitionBy().forEach(expression -> process(expression, context));
      window.getOrderBy().ifPresent(orderBy -> bindOrderBy(orderBy, context));
      if (window.getFrame().isPresent()) {
        WindowFrame frame = window.getFrame().get();
        frame.getStart().getValue().ifPresent(expression -> process(expression, context));
        frame
            .getEnd()
            .flatMap(FrameBound::getValue)
            .ifPresent(expression -> process(expression, context));
      }
    }
    // FROM relations belong to this layer; the relations may contain subqueries of inner layers,
    // which have already been bound to their own time zones.
    querySpecification.getFrom().ifPresent(from -> bindRelation(from, context));
  }

  public void bindQuery(Query query, Analysis analysis) {
    Optional<ZoneId> timeZone = analysis.getTz(query);
    if (timeZone.isEmpty()) {
      return;
    }
    BindContext context = new BindContext(timeZone.get(), analysis);
    List<Expression> orderByExpressions = analysis.getOrderByExpressions(query);
    if (orderByExpressions != null) {
      for (Expression expression : orderByExpressions) {
        process(expression, context);
      }
    }
  }

  private void bindRelation(Relation relation, BindContext context) {
    if (relation instanceof AliasedRelation) {
      bindRelation(((AliasedRelation) relation).getRelation(), context);
    } else if (relation instanceof Join) {
      Join join = (Join) relation;
      Expression criteria = context.analysis.getJoinCriteria(join);
      if (criteria != null) {
        process(criteria, context);
      }
      bindRelation(join.getLeft(), context);
      bindRelation(join.getRight(), context);
    } else if (relation instanceof PatternRecognitionRelation) {
      bindPatternRecognition((PatternRecognitionRelation) relation, context);
    } else if (relation instanceof TableFunctionInvocation) {
      bindTableFunction((TableFunctionInvocation) relation, context);
    }
  }

  // PARTITION BY, ORDER BY, MEASURES and DEFINE are planned from these expressions
  private void bindPatternRecognition(PatternRecognitionRelation relation, BindContext context) {
    relation.getPartitionBy().forEach(expression -> process(expression, context));
    relation.getOrderBy().ifPresent(orderBy -> bindOrderBy(orderBy, context));
    for (MeasureDefinition measure : relation.getMeasures()) {
      process(measure.getExpression(), context);
    }
    for (VariableDefinition variableDefinition : relation.getVariableDefinitions()) {
      process(variableDefinition.getExpression(), context);
    }
    bindRelation(relation.getInput(), context);
  }

  // the PARTITION BY and ORDER BY of a table argument are planned from these expressions
  private void bindTableFunction(TableFunctionInvocation invocation, BindContext context) {
    for (TableFunctionArgument argument : invocation.getArguments()) {
      if (!(argument.getValue() instanceof TableFunctionTableArgument)) {
        continue;
      }
      TableFunctionTableArgument tableArgument = (TableFunctionTableArgument) argument.getValue();
      tableArgument
          .getPartitionBy()
          .ifPresent(expressions -> expressions.forEach(e -> process(e, context)));
      tableArgument.getOrderBy().ifPresent(orderBy -> bindOrderBy(orderBy, context));
      bindRelation(tableArgument.getTable(), context);
    }
  }

  private void bindOrderBy(OrderBy orderBy, BindContext context) {
    for (SortItem sortItem : orderBy.getSortItems()) {
      process(sortItem.getSortKey(), context);
    }
  }

  @Override
  public Void visitFunctionCall(FunctionCall node, BindContext context) {
    if (TIME_ZONE_SENSITIVE_FUNCTIONS.contains(
        node.getName().getSuffix().toLowerCase(Locale.ENGLISH))) {
      context.analysis.setExpressionTimeZone(node, context.zoneId);
    }
    return bindChildren(node, context);
  }

  @Override
  public Void visitExtract(Extract node, BindContext context) {
    context.analysis.setExpressionTimeZone(node, context.zoneId);
    return bindChildren(node, context);
  }

  @Override
  public Void visitSubqueryExpression(SubqueryExpression node, BindContext context) {
    // The subquery belongs to an inner layer and has already been bound to its own time zone.
    return null;
  }

  @Override
  public Void visitNode(Node node, BindContext context) {
    return bindChildren(node, context);
  }

  private Void bindChildren(Node node, BindContext context) {
    // Children are not always Expressions: an inline OVER (...) specification is a
    // WindowSpecification and CASE WHEN conditions live in WhenClause nodes, so every child is
    // visited. Subqueries are stopped in visitSubqueryExpression.
    for (Node child : node.getChildren()) {
      process(child, context);
    }
    return null;
  }

  public static final class BindContext {
    private final ZoneId zoneId;
    private final Analysis analysis;

    private BindContext(ZoneId zoneId, Analysis analysis) {
      this.zoneId = zoneId;
      this.analysis = analysis;
    }
  }
}
