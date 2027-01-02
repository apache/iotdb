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

package org.apache.iotdb.calc.transformation.dag.column.multi;

import org.apache.iotdb.calc.transformation.dag.column.ColumnTransformer;
import org.apache.iotdb.calc.transformation.dag.column.leaf.IdentityColumnTransformer;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.column.TimeColumn;
import org.apache.tsfile.read.common.type.DoubleType;
import org.apache.tsfile.read.common.type.FloatType;
import org.apache.tsfile.read.common.type.IntType;
import org.apache.tsfile.read.common.type.LongType;
import org.apache.tsfile.read.common.type.TimestampType;
import org.apache.tsfile.read.common.type.Type;
import org.junit.Test;

import java.util.List;
import java.util.Set;

import static org.junit.Assert.assertEquals;

/** Integer IN whose dynamic candidate has another numeric type must not narrow the candidate. */
public class InMultiColumnTransformerMixedTypeTest {

  @Test
  public void testInt32WithInt64Candidate() {
    // (int) 4294967326L == 30
    assertInt32In(
        LongType.INT64,
        new Object[] {30, 30, -1, Integer.MIN_VALUE, 30},
        new Object[] {4294967326L, 30L, 4294967295L, 2147483648L, null},
        false,
        true,
        false,
        false,
        null);
  }

  @Test
  public void testInt32WithDoubleCandidate() {
    assertInt32In(
        DoubleType.DOUBLE,
        new Object[] {29, 29, -29, Integer.MAX_VALUE, Integer.MAX_VALUE, 0, 0, Integer.MAX_VALUE},
        new Object[] {
          29.5, 29.0, -29.5, 2147483648.0, 2147483647.0, Double.NaN, -0.0, Double.POSITIVE_INFINITY
        },
        false,
        true,
        false,
        false,
        true,
        false,
        true,
        false);
  }

  @Test
  public void testInt32WithFloatCandidate() {
    // 16777217 is not representable as a float, its nearest float is 16777216
    assertInt32In(
        FloatType.FLOAT,
        new Object[] {29, 29, 16777217, 16777216, 0},
        new Object[] {29.5f, 29.0f, 16777216f, 16777216f, Float.NaN},
        false,
        true,
        false,
        true,
        false);
  }

  @Test
  public void testInt64WithDoubleCandidate() {
    // 2^63 saturates to Long.MAX_VALUE, and 2^53 + 1 is not representable as a double
    assertInt64In(
        LongType.INT64,
        DoubleType.DOUBLE,
        new Object[] {
          29L, 29L, Long.MAX_VALUE, Long.MIN_VALUE, Long.MIN_VALUE, 9007199254740993L, 0L
        },
        new Object[] {29.5, 29.0, 0x1p63, -0x1p63, Double.NEGATIVE_INFINITY, 0x1p53, Double.NaN},
        false,
        true,
        false,
        true,
        false,
        false,
        false);
  }

  @Test
  public void testInt64WithFloatCandidate() {
    assertInt64In(
        LongType.INT64,
        FloatType.FLOAT,
        new Object[] {29L, 29L, Long.MAX_VALUE, Long.MIN_VALUE},
        new Object[] {29.5f, 29.0f, 0x1p63f, -0x1p63f},
        false,
        true,
        false,
        true);
  }

  @Test
  public void testInt64AndTimestampKeepFullPrecision() {
    Object[] input = {9007199254740993L, Long.MAX_VALUE};
    Object[] candidate = {9007199254740992L, Long.MAX_VALUE};
    assertInt64In(LongType.INT64, LongType.INT64, input, candidate, false, true);
    assertInt64In(TimestampType.TIMESTAMP, LongType.INT64, input, candidate, false, true);
    assertInt64In(LongType.INT64, TimestampType.TIMESTAMP, input, candidate, false, true);
  }

  @Test
  public void testInt64WithInt32Candidate() {
    assertInt64In(
        LongType.INT64,
        IntType.INT32,
        new Object[] {30L, 4294967326L},
        new Object[] {30, 30},
        true,
        false);
  }

  private static void assertInt32In(
      Type candidateType, Object[] input, Object[] candidate, Boolean... expected) {
    List<ColumnTransformer> children = children(IntType.INT32, candidateType);
    assertResult(
        new InInt32MultiColumnTransformer(Set.of(), children),
        children,
        column(IntType.INT32, input),
        column(candidateType, candidate),
        expected);
  }

  private static void assertInt64In(
      Type inputType, Type candidateType, Object[] input, Object[] candidate, Boolean... expected) {
    List<ColumnTransformer> children = children(inputType, candidateType);
    assertResult(
        new InInt64MultiColumnTransformer(Set.of(), children),
        children,
        column(inputType, input),
        column(candidateType, candidate),
        expected);
  }

  private static List<ColumnTransformer> children(Type inputType, Type candidateType) {
    return List.of(
        new IdentityColumnTransformer(inputType, 0),
        new IdentityColumnTransformer(candidateType, 1));
  }

  private static void assertResult(
      InMultiColumnTransformer in,
      List<ColumnTransformer> children,
      Column input,
      Column candidate,
      Boolean... expected) {
    int size = input.getPositionCount();
    TsBlock block = new TsBlock(new TimeColumn(size, new long[size]), input, candidate);
    in.addReferenceCount();
    for (ColumnTransformer child : children) {
      child.addReferenceCount();
      ((IdentityColumnTransformer) child).initFromTsBlock(block);
    }
    in.tryEvaluate();
    Column actual = in.getColumn();
    assertEquals(expected.length, actual.getPositionCount());
    for (int i = 0; i < expected.length; i++) {
      assertEquals("row " + i, expected[i], actual.isNull(i) ? null : actual.getBoolean(i));
    }
  }

  private static Column column(Type type, Object... values) {
    ColumnBuilder builder = type.createColumnBuilder(values.length);
    for (Object value : values) {
      if (value == null) {
        builder.appendNull();
      } else {
        builder.writeObject(value);
      }
    }
    return builder.build();
  }
}
