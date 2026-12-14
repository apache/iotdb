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

import org.apache.iotdb.calc.transformation.dag.column.leaf.IdentityColumnTransformer;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.read.common.type.BooleanType;
import org.apache.tsfile.read.common.type.StringType;
import org.apache.tsfile.utils.Binary;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class RowInColumnTransformerTest {
  @Test
  public void testNullableRowsAndSelection() {
    Binary a = new Binary(new byte[] {1});
    Binary b = new Binary(new byte[] {2});
    Binary c = new Binary(new byte[] {3});
    RowInColumnTransformer in =
        new RowInColumnTransformer(
            List.of(
                new IdentityColumnTransformer(StringType.STRING, 0),
                new IdentityColumnTransformer(StringType.STRING, 1)),
            List.of(Arrays.asList(a, null), List.of(a, b), List.of(b, c)));
    List<Column> columns = List.of(column(a, a, b, null, c, b), column(b, c, b, c, null, c));
    for (boolean masked : List.of(false, true)) {
      ColumnBuilder out = BooleanType.BOOLEAN.createColumnBuilder(6);
      if (masked) {
        in.doTransform(columns, out, 6, new boolean[] {true, true, true, true, true, false});
      } else {
        in.doTransform(columns, out, 6);
      }
      Column result = out.build();
      assertEquals(6, result.getPositionCount());
      assertTrue(result.getBoolean(0)); // An exact match wins over UNKNOWN.
      assertTrue(result.isNull(1));
      assertFalse(result.isNull(2));
      assertFalse(result.getBoolean(2));
      assertTrue(result.isNull(3));
      assertFalse(result.isNull(4)); // A known mismatch rules out every candidate.
      assertFalse(result.getBoolean(4));
      assertEquals(masked, result.isNull(5));
      if (!masked) {
        assertTrue(result.getBoolean(5));
      }
    }
  }

  private static Column column(Binary... values) {
    ColumnBuilder builder = StringType.STRING.createColumnBuilder(values.length);
    for (Binary value : values) {
      if (value == null) {
        builder.appendNull();
      } else {
        builder.writeBinary(value);
      }
    }
    return builder.build();
  }
}
