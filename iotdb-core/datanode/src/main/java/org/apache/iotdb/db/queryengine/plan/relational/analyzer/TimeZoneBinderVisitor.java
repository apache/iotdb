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
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FunctionCall;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Join;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Node;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Query;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.QuerySpecification;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Relation;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SubqueryExpression;

import java.time.ZoneId;
import java.util.List;
import java.util.Optional;

/**
 * Records the effective time zone of a query layer for the time zone sensitive expressions recorded
 * in {@link Analysis}. The AST itself stays immutable: the recorded time zones are injected into
 * new expression nodes when the logical plan is constructed. Subqueries are not traversed because
 * they have already been bound to the time zones of their inner layers.
 */
public class TimeZoneBinderVisitor
    implements CommonQueryAstVisitor<Void, TimeZoneBinderVisitor.BindContext> {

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
    // JOIN criteria belong to this layer; the join relations may contain subqueries of inner
    // layers, which have already been bound to their own time zones.
    querySpecification.getFrom().ifPresent(from -> bindJoinCriteria(from, context));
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

  private void bindJoinCriteria(Relation relation, BindContext context) {
    if (relation instanceof AliasedRelation) {
      bindJoinCriteria(((AliasedRelation) relation).getRelation(), context);
    } else if (relation instanceof Join) {
      Join join = (Join) relation;
      Expression criteria = context.analysis.getJoinCriteria(join);
      if (criteria != null) {
        process(criteria, context);
      }
      bindJoinCriteria(join.getLeft(), context);
      bindJoinCriteria(join.getRight(), context);
    }
  }

  @Override
  public Void visitFunctionCall(FunctionCall node, BindContext context) {
    context.analysis.setExpressionTimeZone(node, context.zoneId);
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
    for (Node child : node.getChildren()) {
      if (child instanceof Expression) {
        process(child, context);
      }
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
