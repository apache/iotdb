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

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.tsfile.utils.RamUsageEstimator;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;

import static java.util.Objects.requireNonNull;

/** NULLIF(V1,V2): CASE WHEN V1=V2 THEN NULL ELSE V1 END */
public class NullIfExpression extends Expression {
  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(NullIfExpression.class);

  private final Expression first;
  private final Expression second;

  public NullIfExpression(Expression first, Expression second) {
    super(null);
    this.first = requireNonNull(first, QueryMessages.EXCEPTION_FIRST_IS_NULL_DC679129);
    this.second = requireNonNull(second, QueryMessages.EXCEPTION_SECOND_IS_NULL_989FAA15);
  }

  public NullIfExpression(NodeLocation location, Expression first, Expression second) {
    super(requireNonNull(location, QueryMessages.EXCEPTION_LOCATION_IS_NULL_F134D388));
    this.first = requireNonNull(first, QueryMessages.EXCEPTION_FIRST_IS_NULL_DC679129);
    this.second = requireNonNull(second, QueryMessages.EXCEPTION_SECOND_IS_NULL_989FAA15);
  }

  public NullIfExpression(ByteBuffer byteBuffer) {
    this(Expression.deserialize(byteBuffer), Expression.deserialize(byteBuffer));
  }

  @Override
  public TableExpressionType getExpressionType() {
    return TableExpressionType.NULL_IF;
  }

  @Override
  protected void serialize(ByteBuffer byteBuffer) {
    Expression.serialize(first, byteBuffer);
    Expression.serialize(second, byteBuffer);
  }

  @Override
  protected void serialize(DataOutputStream stream) throws IOException {
    Expression.serialize(first, stream);
    Expression.serialize(second, stream);
  }

  public Expression getFirst() {
    return first;
  }

  public Expression getSecond() {
    return second;
  }

  @Override
  public <R, C> R accept(IAstVisitor<R, C> visitor, C context) {
    return ((CommonQueryAstVisitor<R, C>) visitor).visitNullIfExpression(this, context);
  }

  @Override
  public List<Node> getChildren() {
    return ImmutableList.of(first, second);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }

    NullIfExpression that = (NullIfExpression) o;
    return Objects.equals(first, that.first) && Objects.equals(second, that.second);
  }

  @Override
  public int hashCode() {
    return Objects.hash(first, second);
  }

  @Override
  public boolean shallowEquals(Node other) {
    return sameClass(this, other);
  }

  @Override
  public long ramBytesUsed() {
    long size = INSTANCE_SIZE;
    size += AstMemoryEstimationHelper.getEstimatedSizeOfNodeLocation(getLocationInternal());
    size += AstMemoryEstimationHelper.getEstimatedSizeOfAccountableObject(first);
    size += AstMemoryEstimationHelper.getEstimatedSizeOfAccountableObject(second);
    return size;
  }
}
