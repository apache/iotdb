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

package org.apache.iotdb.commons.queryengine.plan.relational.sql.ast;

import org.apache.iotdb.commons.i18n.QueryMessages;
import org.apache.iotdb.commons.queryengine.utils.cte.CteDataStore;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.tsfile.utils.RamUsageEstimator;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static java.util.Objects.requireNonNull;
import static org.apache.ratis.thirdparty.com.google.common.base.MoreObjects.toStringHelper;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;

public class Query extends Statement {

  private static final long INSTANCE_SIZE = RamUsageEstimator.shallowSizeOfInstance(Query.class);

  private final Optional<With> with;
  private final QueryBody queryBody;
  private final Optional<Fill> fill;
  private final Optional<OrderBy> orderBy;
  private final Optional<Offset> offset;
  private final Optional<Node> limit;
  private final Optional<Tz> tz;
  // whether this query needs materialization
  private boolean materialized = false;
  // whether this query has ever been executed
  private boolean isExecuted = false;
  // materialization has been executed successfully if cteDataStore is not null
  private CteDataStore cteDataStore = null;

  public Query(
      Optional<With> with,
      QueryBody queryBody,
      Optional<Fill> fill,
      Optional<OrderBy> orderBy,
      Optional<Offset> offset,
      Optional<Node> limit,
      Optional<Tz> tz) {
    this(null, with, queryBody, fill, orderBy, offset, limit, tz);
  }

  public Query(
      NodeLocation location,
      Optional<With> with,
      QueryBody queryBody,
      Optional<Fill> fill,
      Optional<OrderBy> orderBy,
      Optional<Offset> offset,
      Optional<Node> limit,
      Optional<Tz> tz) {
    super(location);
    requireNonNull(with, QueryMessages.EXCEPTION_WITH_IS_NULL_20C2A1AE);
    requireNonNull(queryBody, QueryMessages.EXCEPTION_QUERYBODY_IS_NULL_E3EB26CA);
    requireNonNull(fill, QueryMessages.EXCEPTION_FILL_IS_NULL_3548C13D);
    requireNonNull(orderBy, QueryMessages.EXCEPTION_ORDERBY_IS_NULL_AA2494DE);
    requireNonNull(offset, QueryMessages.EXCEPTION_OFFSET_IS_NULL_82BA6093);
    requireNonNull(limit, QueryMessages.EXCEPTION_LIMIT_IS_NULL_2EE9FA0F);
    requireNonNull(tz, QueryMessages.EXCEPTION_TZ_IS_NULL_EFBAEC33);
    checkArgument(
        !limit.isPresent() || limit.get() instanceof Limit,
        QueryMessages.EXCEPTION_LIMIT_MUST_BE_OPTIONAL_OF_EITHER_FETCHFIRST_OR_LIMIT_TYPE_0636CAA9);

    this.with = with;
    this.queryBody = queryBody;
    this.fill = fill;
    this.orderBy = orderBy;
    this.offset = offset;
    this.limit = limit;
    this.tz = tz;
  }

  public Optional<With> getWith() {
    return with;
  }

  public QueryBody getQueryBody() {
    return queryBody;
  }

  public Optional<Fill> getFill() {
    return fill;
  }

  public Optional<OrderBy> getOrderBy() {
    return orderBy;
  }

  public Optional<Offset> getOffset() {
    return offset;
  }

  public Optional<Node> getLimit() {
    return limit;
  }

  public Optional<Tz> getTz() {
    return tz;
  }

  public boolean isMaterialized() {
    return materialized;
  }

  public void setMaterialized(boolean materialized) {
    this.materialized = materialized;
  }

  public boolean isExecuted() {
    return isExecuted;
  }

  public void setExecuted(boolean executed) {
    isExecuted = executed;
  }

  public boolean isDone() {
    return cteDataStore != null;
  }

  public void setCteDataStore(CteDataStore cteDataStore) {
    this.cteDataStore = cteDataStore;
  }

  public CteDataStore getCteDataStore() {
    return this.cteDataStore;
  }

  @Override
  public <R, C> R accept(IAstVisitor<R, C> visitor, C context) {
    return ((CommonQueryAstVisitor<R, C>) visitor).visitQuery(this, context);
  }

  @Override
  public List<Node> getChildren() {
    ImmutableList.Builder<Node> nodes = ImmutableList.builder();
    with.ifPresent(nodes::add);
    nodes.add(queryBody);
    fill.ifPresent(nodes::add);
    orderBy.ifPresent(nodes::add);
    offset.ifPresent(nodes::add);
    limit.ifPresent(nodes::add);
    tz.ifPresent(nodes::add);
    return nodes.build();
  }

  @Override
  public String toString() {
    return toStringHelper(this)
        .add("with", with.orElse(null))
        .add("queryBody", queryBody)
        .add("orderBy", fill.orElse(null))
        .add("orderBy", orderBy)
        .add("offset", offset.orElse(null))
        .add("limit", limit.orElse(null))
        .add("tz", tz.orElse(null))
        .omitNullValues()
        .toString();
  }

  @Override
  public boolean equals(Object obj) {
    if (this == obj) {
      return true;
    }
    if ((obj == null) || (getClass() != obj.getClass())) {
      return false;
    }
    Query o = (Query) obj;
    return Objects.equals(with, o.with)
        && Objects.equals(queryBody, o.queryBody)
        && Objects.equals(fill, o.fill)
        && Objects.equals(orderBy, o.orderBy)
        && Objects.equals(offset, o.offset)
        && Objects.equals(limit, o.limit)
        && Objects.equals(tz, o.tz);
  }

  @Override
  public int hashCode() {
    return Objects.hash(with, queryBody, fill, orderBy, offset, limit, tz);
  }

  @Override
  public boolean shallowEquals(Node other) {
    return sameClass(this, other);
  }

  @Override
  public long ramBytesUsed() {
    long size = INSTANCE_SIZE;
    size += AstMemoryEstimationHelper.getEstimatedSizeOfNodeLocation(getLocationInternal());
    size += AstMemoryEstimationHelper.getEstimatedSizeOfAccountableObject(queryBody);
    size += 6 * AstMemoryEstimationHelper.OPTIONAL_INSTANCE_SIZE;
    size += AstMemoryEstimationHelper.getEstimatedSizeOfAccountableObject(with.orElse(null));
    size += AstMemoryEstimationHelper.getEstimatedSizeOfAccountableObject(fill.orElse(null));
    size += AstMemoryEstimationHelper.getEstimatedSizeOfAccountableObject(orderBy.orElse(null));
    size += AstMemoryEstimationHelper.getEstimatedSizeOfAccountableObject(offset.orElse(null));
    size += AstMemoryEstimationHelper.getEstimatedSizeOfAccountableObject(limit.orElse(null));
    size += AstMemoryEstimationHelper.getEstimatedSizeOfAccountableObject(tz.orElse(null));
    return size;
  }
}
