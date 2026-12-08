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

package org.apache.iotdb.calc.execution.operator.process;

import org.apache.iotdb.calc.execution.relational.ColumnTransformerBuilder;
import org.apache.iotdb.calc.i18n.CalcMessages;
import org.apache.iotdb.calc.transformation.dag.column.ColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.column.multi.InMultiColumnTransformer;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.DoubleLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.FloatLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.GenericLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Literal;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.LongLiteral;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.NullLiteral;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.tsfile.read.common.type.FloatType;
import org.apache.tsfile.read.common.type.IntType;
import org.apache.tsfile.read.common.type.LongType;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class ColumnTransformerBuilderTest {

  private static final List<ColumnTransformer> NO_VALUE_TRANSFORMERS = ImmutableList.of();

  @Test
  public void testInTransformerWithMatchingLiteralTypes() {
    // INT64 value accepts INT32 literals; FLOAT value accepts FLOAT literals.
    assertNotNull(
        ColumnTransformerBuilder.constructInColumnTransformerForTest(
            LongType.INT64,
            NO_VALUE_TRANSFORMERS,
            ImmutableList.of(new LongLiteral("1"), new LongLiteral("2147483648"))));
    assertNotNull(
        ColumnTransformerBuilder.constructInColumnTransformerForTest(
            FloatType.FLOAT, NO_VALUE_TRANSFORMERS, ImmutableList.of(new FloatLiteral("1.5"))));
  }

  @Test
  public void testInTransformerWithNullLiteral() {
    // A NULL member cannot match any row, so it is kept out of the converted constants instead
    // of failing the whole conversion.
    InMultiColumnTransformer transformer =
        ColumnTransformerBuilder.constructInColumnTransformerForTest(
            IntType.INT32,
            NO_VALUE_TRANSFORMERS,
            ImmutableList.<Literal>of(new LongLiteral("20"), new NullLiteral()));
    assertNotNull(transformer);
    // An IN list made of NULL only is still convertible, it just never matches.
    assertNotNull(
        ColumnTransformerBuilder.constructInColumnTransformerForTest(
            LongType.INT64, NO_VALUE_TRANSFORMERS, ImmutableList.of(new NullLiteral())));
  }

  @Test
  public void testInTransformerMismatchReportsSpecificConversion() {
    // A FLOAT value column with INT literals throws ClassCastException inside the IN
    // transformer; the builder must convert it into a semantic error naming the specific
    // conversion instead of leaking the raw cast failure.
    Throwable e =
        assertThrows(
            SemanticException.class,
            () ->
                ColumnTransformerBuilder.constructInColumnTransformerForTest(
                    FloatType.FLOAT,
                    NO_VALUE_TRANSFORMERS,
                    ImmutableList.of(new LongLiteral("18"), new LongLiteral("27"))));
    // The raw ClassCastException must be converted into a semantic error (701), so that it is
    // reported as a user-facing query error instead of an internal failure.
    assertTrue(e instanceof SemanticException);
    assertEquals(
        TSStatusCode.SEMANTIC_ERROR.getStatusCode(), ((SemanticException) e).getErrorCode());
    assertEquals(
        String.format(CalcMessages.IN_LIST_LITERAL_CANNOT_BE_CONVERTED_TO_TYPE, "INT32", "FLOAT"),
        e.getMessage());
  }

  @Test
  public void testInTransformerMismatchReportsFirstFailingLiteral() {
    // The reported literal type is the first one the transformer cannot convert, in list order.
    Throwable e =
        assertThrows(
            SemanticException.class,
            () ->
                ColumnTransformerBuilder.constructInColumnTransformerForTest(
                    IntType.INT32,
                    NO_VALUE_TRANSFORMERS,
                    ImmutableList.<Literal>of(
                        new DoubleLiteral("1.5"), new GenericLiteral("DATE", "2024-08-01"))));
    assertTrue(e instanceof SemanticException);
    assertEquals(
        TSStatusCode.SEMANTIC_ERROR.getStatusCode(), ((SemanticException) e).getErrorCode());
    assertEquals(
        String.format(CalcMessages.IN_LIST_LITERAL_CANNOT_BE_CONVERTED_TO_TYPE, "DOUBLE", "INT32"),
        e.getMessage());
  }

  @Test
  public void testInTransformerMismatchReportsGenericLiteralType() {
    // A GenericLiteral reports its own type name (here DATE) when it is the failing item.
    Throwable e =
        assertThrows(
            SemanticException.class,
            () ->
                ColumnTransformerBuilder.constructInColumnTransformerForTest(
                    IntType.INT32,
                    NO_VALUE_TRANSFORMERS,
                    ImmutableList.<Literal>of(new GenericLiteral("DATE", "2024-08-01"))));
    assertEquals(
        String.format(CalcMessages.IN_LIST_LITERAL_CANNOT_BE_CONVERTED_TO_TYPE, "DATE", "INT32"),
        e.getMessage());
  }
}
