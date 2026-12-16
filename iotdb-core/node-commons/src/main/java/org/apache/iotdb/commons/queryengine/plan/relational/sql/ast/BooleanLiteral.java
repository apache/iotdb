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

import org.apache.tsfile.utils.RamUsageEstimator;
import org.apache.tsfile.utils.ReadWriteIOUtils;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Objects;

import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static org.apache.ratis.thirdparty.com.google.common.base.Preconditions.checkArgument;

public class BooleanLiteral extends Literal {

  private static final long INSTANCE_SIZE =
      RamUsageEstimator.shallowSizeOfInstance(BooleanLiteral.class);

  public static final BooleanLiteral TRUE_LITERAL = new BooleanLiteral("true");
  public static final BooleanLiteral FALSE_LITERAL = new BooleanLiteral("false");

  private final boolean value;

  public BooleanLiteral(String value) {
    super(null);
    requireNonNull(value, QueryMessages.EXCEPTION_VALUE_IS_NULL_192F6BFF);
    checkArgument(
        value.toLowerCase(ENGLISH).equals("true") || value.toLowerCase(ENGLISH).equals("false"));

    this.value = value.toLowerCase(ENGLISH).equals("true");
  }

  public BooleanLiteral(NodeLocation location, String value) {
    super(requireNonNull(location, QueryMessages.EXCEPTION_LOCATION_IS_NULL_F134D388));
    requireNonNull(value, QueryMessages.EXCEPTION_VALUE_IS_NULL_192F6BFF);
    checkArgument(
        value.toLowerCase(ENGLISH).equals("true") || value.toLowerCase(ENGLISH).equals("false"));

    this.value = value.toLowerCase(ENGLISH).equals("true");
  }

  public boolean getValue() {
    return value;
  }

  @Override
  public <R, C> R accept(IAstVisitor<R, C> visitor, C context) {
    return ((CommonQueryAstVisitor<R, C>) visitor).visitBooleanLiteral(this, context);
  }

  @Override
  public int hashCode() {
    return Objects.hash(value);
  }

  @Override
  public boolean equals(Object obj) {
    if (this == obj) {
      return true;
    }
    if (obj == null || getClass() != obj.getClass()) {
      return false;
    }
    BooleanLiteral other = (BooleanLiteral) obj;
    return Objects.equals(this.value, other.value);
  }

  @Override
  public boolean shallowEquals(Node other) {
    if (!sameClass(this, other)) {
      return false;
    }

    return value == ((BooleanLiteral) other).value;
  }

  @Override
  public TableExpressionType getExpressionType() {
    return TableExpressionType.BOOLEAN_LITERAL;
  }

  @Override
  public void serialize(DataOutputStream stream) throws IOException {
    ReadWriteIOUtils.write(this.value, stream);
  }

  public BooleanLiteral(ByteBuffer byteBuffer) {
    super(null);
    this.value = ReadWriteIOUtils.readBool(byteBuffer);
  }

  @Override
  public Object getTsValue() {
    return value;
  }

  @Override
  public String getLiteralTypeName() {
    return "BOOLEAN";
  }

  @Override
  public long ramBytesUsed() {
    return INSTANCE_SIZE
        + AstMemoryEstimationHelper.getEstimatedSizeOfNodeLocation(getLocationInternal());
  }
}
