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
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.ZoneId;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

public class Extract extends Expression {

  private static final long INSTANCE_SIZE = RamUsageEstimator.shallowSizeOfInstance(Extract.class);

  private final Expression expression;
  private final Field field;
  // The effective time zone of the query layer this expression belongs to; bound by the planner.
  // Empty means the session time zone applies.
  private final Optional<ZoneId> timeZone;

  public enum Field {
    YEAR,
    QUARTER,
    MONTH,
    WEEK,
    DAY,
    DAY_OF_MONTH,
    DAY_OF_WEEK,
    DOW,
    DAY_OF_YEAR,
    DOY,
    HOUR,
    MINUTE,
    SECOND,
    MS,
    US,
    NS
  }

  public Extract(Expression expression, Field field) {
    this(null, expression, field, Optional.empty());
  }

  public Extract(Expression expression, Field field, Optional<ZoneId> timeZone) {
    this(null, expression, field, timeZone);
  }

  public Extract(NodeLocation location, Expression expression, Field field) {
    this(location, expression, field, Optional.empty());
  }

  public Extract(
      NodeLocation location, Expression expression, Field field, Optional<ZoneId> timeZone) {
    super(location);
    requireNonNull(expression, QueryMessages.EXCEPTION_EXPRESSION_IS_NULL_16C079B5);
    requireNonNull(field, QueryMessages.EXCEPTION_FIELD_IS_NULL_80E8CE23);

    this.expression = expression;
    this.field = field;
    this.timeZone = requireNonNull(timeZone, QueryMessages.EXCEPTION_TZ_IS_NULL_EFBAEC33);
  }

  public Extract(ByteBuffer byteBuffer) {
    super(null);
    expression = deserialize(byteBuffer);
    field = Field.values()[ReadWriteIOUtils.readInt(byteBuffer)];
    timeZone =
        ReadWriteIOUtils.readBool(byteBuffer)
            ? Optional.of(ZoneId.of(ReadWriteIOUtils.readString(byteBuffer)))
            : Optional.empty();
  }

  @Override
  protected void serialize(ByteBuffer byteBuffer) {
    serialize(expression, byteBuffer);
    ReadWriteIOUtils.write(field.ordinal(), byteBuffer);
    if (timeZone.isPresent()) {
      ReadWriteIOUtils.write(true, byteBuffer);
      ReadWriteIOUtils.write(timeZone.get().getId(), byteBuffer);
    } else {
      ReadWriteIOUtils.write(false, byteBuffer);
    }
  }

  @Override
  protected void serialize(DataOutputStream stream) throws IOException {
    serialize(expression, stream);
    ReadWriteIOUtils.write(field.ordinal(), stream);
    if (timeZone.isPresent()) {
      ReadWriteIOUtils.write(true, stream);
      ReadWriteIOUtils.write(timeZone.get().getId(), stream);
    } else {
      ReadWriteIOUtils.write(false, stream);
    }
  }

  @Override
  public TableExpressionType getExpressionType() {
    return TableExpressionType.EXTRACT;
  }

  public Expression getExpression() {
    return expression;
  }

  public Field getField() {
    return field;
  }

  public Optional<ZoneId> getTimeZone() {
    return timeZone;
  }

  @Override
  public <R, C> R accept(IAstVisitor<R, C> visitor, C context) {
    return ((CommonQueryAstVisitor<R, C>) visitor).visitExtract(this, context);
  }

  @Override
  public List<Node> getChildren() {
    return ImmutableList.of(expression);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }

    Extract that = (Extract) o;
    return Objects.equals(expression, that.expression)
        && (field == that.field)
        && Objects.equals(timeZone, that.timeZone);
  }

  @Override
  public int hashCode() {
    return Objects.hash(expression, field, timeZone);
  }

  @Override
  public boolean shallowEquals(Node other) {
    if (!sameClass(this, other)) {
      return false;
    }

    Extract otherExtract = (Extract) other;
    return field.equals(otherExtract.field) && Objects.equals(timeZone, otherExtract.timeZone);
  }

  @Override
  public long ramBytesUsed() {
    return INSTANCE_SIZE
        + AstMemoryEstimationHelper.getEstimatedSizeOfNodeLocation(getLocationInternal())
        + AstMemoryEstimationHelper.getEstimatedSizeOfAccountableObject(expression)
        + (timeZone.isPresent() ? RamUsageEstimator.sizeOf(timeZone.get().getId()) : 0L);
  }
}
