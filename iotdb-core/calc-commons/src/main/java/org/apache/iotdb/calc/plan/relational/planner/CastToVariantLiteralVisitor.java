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

package org.apache.iotdb.calc.plan.relational.planner;

import org.apache.iotdb.calc.i18n.CalcMessages;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BinaryLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.BooleanLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.CommonQueryAstVisitor;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.DoubleLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FloatLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.GenericLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Literal;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NullLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.StringLiteral;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.TsPrimitiveType;

import java.nio.charset.Charset;

// return NULL, if we cannot parse literal to a variant value
public class CastToVariantLiteralVisitor implements CommonQueryAstVisitor<TsPrimitiveType, Void> {

  private final Charset charset;

  public CastToVariantLiteralVisitor(Charset charset) {
    this.charset = charset;
  }

  @Override
  public TsPrimitiveType visitLiteral(Literal node, Void context) {
    throw new UnsupportedOperationException(CalcMessages.UNHANDLED_LITERAL_TYPE + node);
  }

  @Override
  public TsPrimitiveType visitBooleanLiteral(BooleanLiteral node, Void context) {
    return new TsPrimitiveType.TsBoolean(node.getValue());
  }

  @Override
  public TsPrimitiveType visitLongLiteral(LongLiteral node, Void context) {
    return new TsPrimitiveType.TsLong(node.getParsedValue());
  }

  @Override
  public TsPrimitiveType visitDoubleLiteral(DoubleLiteral node, Void context) {
    return new TsPrimitiveType.TsDouble(node.getValue());
  }

  @Override
  public TsPrimitiveType visitFloatLiteral(FloatLiteral node, Void context) {
    return new TsPrimitiveType.TsFloat(node.getValue());
  }

  @Override
  public TsPrimitiveType visitStringLiteral(StringLiteral node, Void context) {
    return new TsPrimitiveType.TsBinary(new Binary(node.getValue(), charset), TSDataType.TEXT);
  }

  @Override
  public TsPrimitiveType visitBinaryLiteral(BinaryLiteral node, Void context) {
    // A hex blob literal keeps its raw bytes as a BLOB variant value.
    return new TsPrimitiveType.TsBinary(new Binary(node.getValue()), TSDataType.BLOB);
  }

  @Override
  public TsPrimitiveType visitGenericLiteral(GenericLiteral node, Void context) {
    return new TsPrimitiveType.TsBinary(new Binary(node.getValue(), charset), TSDataType.TEXT);
  }

  @Override
  public TsPrimitiveType visitNullLiteral(NullLiteral node, Void context) {
    return null;
  }
}
