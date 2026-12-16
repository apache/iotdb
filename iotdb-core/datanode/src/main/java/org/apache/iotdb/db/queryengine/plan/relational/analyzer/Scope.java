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

import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.AllColumns;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Expression;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Identifier;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.QualifiedName;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Table;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.WithQuery;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableMap;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Predicate;

import static java.util.Objects.requireNonNull;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.ExpressionTreeUtils.asQualifiedName;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.Scope.BasisType.FIELD;
import static org.apache.iotdb.db.queryengine.plan.relational.analyzer.Scope.BasisType.TABLE;
import static org.apache.ratis.thirdparty.com.google.common.base.MoreObjects.toStringHelper;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;
import static org.apache.ratis.thirdparty.com.google.common.collect.Iterables.getOnlyElement;

public class Scope {

  private final Optional<Scope> parent;
  private final boolean queryBoundary;
  private final RelationId relationId;
  private final RelationType relation;
  private final Map<String, WithQuery> namedQueries;

  // Tables to access for the current relation. For CTE materialization and constant folding
  // subqueries, non-materialized CTEs in tables must be identified, and their definitions
  // attached to the subquery context.
  private List<Identifier> tables;

  public static Scope create() {
    return builder().build();
  }

  public static Builder builder() {
    return new Builder();
  }

  private Scope(
      Optional<Scope> parent,
      boolean queryBoundary,
      RelationId relationId,
      RelationType relation,
      Map<String, WithQuery> namedQueries,
      List<Identifier> tables) {
    this.parent = requireNonNull(parent, DataNodeQueryMessages.EXCEPTION_PARENT_IS_NULL_ED81BAD8);
    this.relationId =
        requireNonNull(relationId, DataNodeQueryMessages.EXCEPTION_RELATIONID_IS_NULL_C4683108);
    this.queryBoundary = queryBoundary;
    this.relation =
        requireNonNull(relation, DataNodeQueryMessages.EXCEPTION_RELATION_IS_NULL_890596ED);
    this.namedQueries =
        ImmutableMap.copyOf(
            requireNonNull(
                namedQueries, DataNodeQueryMessages.EXCEPTION_NAMEDQUERIES_IS_NULL_AFDE9A4A));
    this.tables =
        new ArrayList<>(
            requireNonNull(tables, DataNodeQueryMessages.EXCEPTION_TABLES_IS_NULL_2012309E));
  }

  public void addTable(Table table) {
    tables.add(new Identifier(table.getName().getSuffix()));
  }

  public void setTables(List<Identifier> tables) {
    this.tables = tables;
  }

  public List<Identifier> getTables() {
    return tables;
  }

  public Scope withRelationType(RelationType relationType) {
    return new Scope(parent, queryBoundary, relationId, relationType, namedQueries, tables);
  }

  public Scope getQueryBoundaryScope() {
    Scope scope = this;
    Optional<Scope> localParent = scope.getLocalParent();
    while (localParent.isPresent()) {
      scope = localParent.get();
      localParent = scope.getLocalParent();
    }
    return scope;
  }

  public Optional<Scope> getOuterQueryParent() {
    Scope scope = this;
    while (scope.parent.isPresent()) {
      if (scope.queryBoundary) {
        return scope.parent;
      }
      scope = scope.parent.get();
    }

    return Optional.empty();
  }

  public boolean hasOuterParent(Scope parent) {
    return getOuterQueryParent()
        .map(scope -> scope.isLocalScope(parent) || scope.hasOuterParent(parent))
        .orElse(false);
  }

  public Optional<Scope> getLocalParent() {
    if (!queryBoundary) {
      return parent;
    }

    return Optional.empty();
  }

  public int getLocalScopeFieldCount() {
    int localParent = getLocalParent().map(Scope::getLocalScopeFieldCount).orElse(0);

    return localParent + getRelationType().getAllFieldCount();
  }

  public RelationId getRelationId() {
    return relationId;
  }

  public RelationType getRelationType() {
    return relation;
  }

  /**
   * Starting from this, finds the closest scope which satisfies given predicate, within the query
   * boundary.
   */
  private Optional<Scope> findLocally(Predicate<Scope> match) {
    Scope scope = this;

    do {
      if (match.test(scope)) {
        return Optional.of(scope);
      }

      Optional<Scope> localParent = scope.getLocalParent();
      if (!localParent.isPresent()) {
        break;
      }

      scope = localParent.get();
    } while (true);

    return Optional.empty();
  }

  /**
   * This method analyzes asterisked identifier chain in 'all fields reference', according to SQL
   * standard. The following rules are applied: 1. if the identifier chain's length is lower than 4,
   * it is attempted to resolve it as a table reference, either in the local scope or in outer
   * scope. 2. if the identifier chain's length is greater than 1, it is attempted to match the
   * chain's prefix of length 2 to a field of type Row, either in the local scope or in outer scope.
   * Any available match in the innermost scope is picked and the 'identifier chain basis' is
   * defined. If more than one basis is defined, it results in a failure (ambiguous identifier
   * chain).
   *
   * <p>NOTE: only ambiguity between table reference and field reference is currently detected. If
   * two or more tables in the same scope match the identifier chain, they are indistinguishable in
   * current Scope implementation, and such query results in returning fields from all of those
   * tables. If two or more fields in the same scope match the identifier chain, such query will
   * fail later during analysis.
   *
   * <p>NOTE: Although references to outer scope tables are found, referencing all fields from outer
   * scope tables is not yet supported.
   */
  public Optional<AsteriskedIdentifierChainBasis> resolveAsteriskedIdentifierChainBasis(
      QualifiedName identifierChain, AllColumns selectItem) {
    int length = identifierChain.getParts().size();

    Optional<Scope> scopeForTableReference = Optional.empty();
    Optional<Scope> scopeForFieldReference = Optional.empty();

    if (length <= 3) {
      scopeForTableReference =
          findLocally(
              scope ->
                  scope.getRelationType().getAllFields().stream()
                      .anyMatch(field -> field.matchesPrefix(Optional.of(identifierChain))));
    }

    if (length >= 2) {
      scopeForFieldReference =
          findLocally(
              scope ->
                  scope.getRelationType().getAllFields().stream()
                      .anyMatch(
                          field ->
                              field.matchesPrefix(
                                      Optional.of(
                                          QualifiedName.of(identifierChain.getParts().get(0))))
                                  && field.getName().isPresent()
                                  && field
                                      .getName()
                                      .get()
                                      .equals(identifierChain.getParts().get(1))));
    }

    if (scopeForTableReference.isPresent() && scopeForFieldReference.isPresent()) {
      throw new SemanticException(
          String.format(DataNodeQueryMessages.REFERENCE_IS_AMBIGUOUS, identifierChain));
    }

    if (scopeForTableReference.isPresent()) {
      return Optional.of(
          new AsteriskedIdentifierChainBasis(
              TABLE,
              scopeForTableReference,
              Optional.of(scopeForTableReference.get().getRelationType())));
    }

    if (scopeForFieldReference.isPresent()) {
      return Optional.of(
          new AsteriskedIdentifierChainBasis(FIELD, Optional.empty(), Optional.empty()));
    }

    return getOuterQueryParent()
        .flatMap(
            parent -> parent.resolveAsteriskedIdentifierChainBasis(identifierChain, selectItem));
  }

  // check if other is within the query boundary starting from this
  public boolean isLocalScope(Scope other) {
    return findLocally(scope -> scope.getRelationId().equals(other.getRelationId())).isPresent();
  }

  public ResolvedField resolveField(Expression expression, QualifiedName name) {
    return tryResolveField(expression, name)
        .orElseThrow(
            () ->
                new SemanticException(
                    new IoTDBException(
                        String.format(DataNodeQueryMessages.COLUMN_S_CANNOT_BE_RESOLVED, name),
                        TSStatusCode.COLUMN_NOT_EXISTS.getStatusCode())));
  }

  public Optional<ResolvedField> tryResolveField(Expression expression) {
    QualifiedName qualifiedName = asQualifiedName(expression);
    if (qualifiedName != null) {
      return tryResolveField(expression, qualifiedName);
    }
    return Optional.empty();
  }

  public Optional<ResolvedField> tryResolveField(Expression node, QualifiedName name) {
    return resolveField(node, name, true);
  }

  private Optional<ResolvedField> resolveField(Expression node, QualifiedName name, boolean local) {
    List<Field> matches = relation.resolveFields(name);
    if (matches.size() > 1) {
      throw new SemanticException(String.format(DataNodeQueryMessages.COLUMN_IS_AMBIGUOUS, name));
    }
    if (matches.size() == 1) {
      int parentFieldCount = getLocalParent().map(Scope::getLocalScopeFieldCount).orElse(0);

      Field field = getOnlyElement(matches);
      return Optional.of(asResolvedField(field, parentFieldCount, local));
    }
    if (isColumnReference(name, relation)) {
      return Optional.empty();
    }
    if (parent.isPresent()) {
      if (queryBoundary) {
        return parent.get().resolveField(node, name, false);
      }
      return parent.get().resolveField(node, name, local);
    }
    return Optional.empty();
  }

  public ResolvedField getField(int index) {
    int parentFieldCount = getLocalParent().map(Scope::getLocalScopeFieldCount).orElse(0);

    return asResolvedField(relation.getFieldByIndex(index), parentFieldCount, true);
  }

  private ResolvedField asResolvedField(Field field, int fieldIndexOffset, boolean local) {
    int relationFieldIndex = relation.indexOf(field);
    int hierarchyFieldIndex = relation.indexOf(field) + fieldIndexOffset;
    return new ResolvedField(this, field, hierarchyFieldIndex, relationFieldIndex, local);
  }

  public boolean isColumnReference(QualifiedName name) {
    Scope current = this;
    while (current != null) {
      if (isColumnReference(name, current.relation)) {
        return true;
      }
      current = current.parent.orElse(null);
    }

    return false;
  }

  private static boolean isColumnReference(QualifiedName name, RelationType relation) {
    while (name.getPrefix().isPresent()) {
      name = name.getPrefix().get();
      if (!relation.resolveFields(name).isEmpty()) {
        return true;
      }
    }
    return false;
  }

  /** Collect only at a discovery site, after preceding WITH definitions have been analyzed. */
  List<WithQuery> getVisibleWithQueries() {
    Map<String, WithQuery> visible = new LinkedHashMap<>();
    collectVisibleWithQueries(visible);
    return List.copyOf(visible.values());
  }

  private void collectVisibleWithQueries(Map<String, WithQuery> visible) {
    parent.ifPresent(scope -> scope.collectVisibleWithQueries(visible));
    namedQueries.forEach(
        (name, query) -> {
          // A shadowing declaration takes its position in the inner declaration order.
          visible.remove(name);
          visible.put(name, query);
        });
  }

  public Optional<WithQuery> getNamedQuery(String name) {
    if (namedQueries.containsKey(name)) {
      return Optional.of(namedQueries.get(name));
    }

    if (parent.isPresent()) {
      return parent.get().getNamedQuery(name);
    }

    return Optional.empty();
  }

  @Override
  public String toString() {
    return toStringHelper(this).addValue(relationId).toString();
  }

  public static final class Builder {
    private RelationId relationId = RelationId.anonymous();
    private RelationType relationType = new RelationType();
    private Map<String, WithQuery> namedQueries = ImmutableMap.of();
    private final List<Identifier> tables = new ArrayList<>();
    private Optional<Scope> parent = Optional.empty();
    private boolean queryBoundary;

    public Builder like(Scope other) {
      relationId = other.relationId;
      relationType = other.relation;
      if (!other.namedQueries.isEmpty()) {
        mutableNamedQueries().putAll(other.namedQueries);
      }
      tables.addAll(other.tables);
      parent = other.parent;
      queryBoundary = other.queryBoundary;
      return this;
    }

    public Builder withRelationType(RelationId relationId, RelationType relationType) {
      this.relationId =
          requireNonNull(relationId, DataNodeQueryMessages.EXCEPTION_RELATIONID_IS_NULL_C4683108);
      this.relationType =
          requireNonNull(
              relationType, DataNodeQueryMessages.EXCEPTION_RELATIONTYPE_IS_NULL_62DDF9C1);
      return this;
    }

    public Builder withParent(Scope parent) {
      checkArgument(
          !this.parent.isPresent(), DataNodeQueryMessages.EXCEPTION_PARENT_IS_ALREADY_SET_835DE0A5);
      this.parent = Optional.of(parent);
      return this;
    }

    public Builder withOuterQueryParent(Scope parent) {
      checkArgument(
          !this.parent.isPresent(), DataNodeQueryMessages.EXCEPTION_PARENT_IS_ALREADY_SET_835DE0A5);
      this.parent = Optional.of(parent);
      this.queryBoundary = true;
      return this;
    }

    public Builder withNamedQuery(String name, WithQuery withQuery) {
      checkArgument(
          !containsNamedQuery(name),
          DataNodeQueryMessages.EXCEPTION_QUERY_QUOTE_ARG_QUOTE_IS_ALREADY_ADDED_F3D47DBD,
          name);
      mutableNamedQueries().put(name, withQuery);
      return this;
    }

    private Map<String, WithQuery> mutableNamedQueries() {
      if (namedQueries.isEmpty()) {
        namedQueries = new LinkedHashMap<>();
      }
      return namedQueries;
    }

    public Builder withTables(List<Identifier> tables) {
      this.tables.addAll(tables);
      return this;
    }

    public boolean containsNamedQuery(String name) {
      return namedQueries.containsKey(name);
    }

    public Scope build() {
      return new Scope(parent, queryBoundary, relationId, relationType, namedQueries, tables);
    }
  }

  public static class AsteriskedIdentifierChainBasis {
    private final BasisType basisType;
    private final Optional<Scope> scope;
    private final Optional<RelationType> relationType;

    public AsteriskedIdentifierChainBasis(
        BasisType basisType, Optional<Scope> scope, Optional<RelationType> relationType) {
      this.basisType =
          requireNonNull(basisType, DataNodeQueryMessages.EXCEPTION_BASISTYPE_IS_NULL_33E4F842);
      this.scope = requireNonNull(scope, DataNodeQueryMessages.EXCEPTION_SCOPE_IS_NULL_4F364BA2);
      this.relationType =
          requireNonNull(
              relationType, DataNodeQueryMessages.EXCEPTION_RELATIONTYPE_IS_NULL_62DDF9C1);
      checkArgument(
          basisType == FIELD || scope.isPresent(),
          DataNodeQueryMessages.EXCEPTION_MISSING_SCOPE_D573869F);
      checkArgument(
          basisType == FIELD || relationType.isPresent(),
          DataNodeQueryMessages.EXCEPTION_MISSING_RELATIONTYPE_679D3CFA);
    }

    public BasisType getBasisType() {
      return basisType;
    }

    public Optional<Scope> getScope() {
      return scope;
    }

    public Optional<RelationType> getRelationType() {
      return relationType;
    }
  }

  enum BasisType {
    TABLE,
    FIELD
  }
}
