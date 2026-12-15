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

package org.apache.iotdb.db.queryengine.plan.relational.planner;

import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.PivotRelation;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.SingleColumn;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.StringLiteral;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.protocol.session.InternalClientSession;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.Field;
import org.apache.iotdb.db.queryengine.plan.relational.analyzer.RelationType;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.TsBlock;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.read.common.type.StringType;
import org.apache.tsfile.utils.Binary;
import org.junit.Test;

import java.time.ZoneId;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class CoordinatorPivotInputPreparerTest {
  @Test
  public void testExplicitGroupByDiscoveryProjectsReferencedColumns() {
    PivotRelation pivot =
        parsePivot("PIVOT table1 ON CAST(tag1 AS STRING) USING COUNT(s1) GROUP BY tag2");
    RelationType input =
        new RelationType(
            Field.newUnqualified("tag1", StringType.STRING, TsTableColumnCategory.TAG),
            Field.newUnqualified("tag2", StringType.STRING, TsTableColumnCategory.TAG),
            Field.newUnqualified("unused", StringType.STRING, TsTableColumnCategory.FIELD),
            Field.newUnqualified("s1", StringType.STRING, TsTableColumnCategory.FIELD));
    List<?> items =
        CoordinatorPivotInputPreparer.buildDiscoverySelectItems(pivot, List.of(0, 1, 3), input);
    assertEquals(4, items.size());
    assertEquals("s1", ((SingleColumn) items.get(2)).getExpression().toString());
    assertSame(
        pivot.getOnItems().get(0).expression(), ((SingleColumn) items.get(3)).getExpression());
  }

  @Test
  public void testFloatingPointDiscovery() {
    TsBlockBuilder builder = new TsBlockBuilder(List.of(TSDataType.FLOAT, TSDataType.DOUBLE));
    for (double value :
        new double[] {-0.0, 0.0, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY}) {
      builder.getTimeColumnBuilder().writeLong(0);
      builder.getColumnBuilder(0).writeFloat((float) value);
      builder.getColumnBuilder(1).writeDouble(value);
      builder.declarePosition();
    }
    TsBlock block = builder.build();
    for (int i = 0; i < 2; i++) {
      TSDataType type = i == 0 ? TSDataType.FLOAT : TSDataType.DOUBLE;
      assertEquals(
          CoordinatorPivotInputPreparer.valueOf(block.getColumn(i), 0, type).alias(),
          CoordinatorPivotInputPreparer.valueOf(block.getColumn(i), 1, type).alias());
      for (int row = 2; row < 5; row++) {
        PivotRelation.Value special =
            CoordinatorPivotInputPreparer.valueOf(block.getColumn(i), row, type);
        assertEquals(
            List.of("NaN", "Infinity", "-Infinity").get(row - 2),
            ((StringLiteral) special.expression()).getValue());
      }
    }
  }

  private PivotRelation parsePivot(String sql) {
    return (PivotRelation)
        ((org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Query)
                new SqlParser()
                    .createStatement(
                        sql,
                        ZoneId.systemDefault(),
                        new InternalClientSession("pivot-projection-test")))
            .getQueryBody();
  }

  @Test
  public void testDiscoveredValuesPreserveTypedLiteralsAndNames() {
    TsBlockBuilder builder = new TsBlockBuilder(List.of(TSDataType.STRING, TSDataType.INT32));
    builder.getTimeColumnBuilder().writeLong(0);
    builder.getColumnBuilder(0).writeBinary(new Binary("north", TSFileConfig.STRING_CHARSET));
    builder.getColumnBuilder(1).writeInt(20261028);
    builder.declarePosition();
    TsBlock block = builder.build();
    PivotRelation.Value text =
        CoordinatorPivotInputPreparer.valueOf(block.getColumn(0), 0, TSDataType.STRING);
    assertEquals("north", text.alias().orElseThrow().getValue());
    assertTrue(text.expression() instanceof StringLiteral);
    TsBlockBuilder emptyBuilder = new TsBlockBuilder(List.of(TSDataType.STRING));
    emptyBuilder.getTimeColumnBuilder().writeLong(0);
    emptyBuilder.getColumnBuilder(0).writeBinary(new Binary("", TSFileConfig.STRING_CHARSET));
    emptyBuilder.declarePosition();
    PivotRelation.Value empty =
        CoordinatorPivotInputPreparer.valueOf(
            emptyBuilder.build().getColumn(0), 0, TSDataType.STRING);
    assertFalse(empty.alias().isPresent());
    assertEquals("", ((StringLiteral) empty.expression()).getValue());
    PivotRelation.Value date =
        CoordinatorPivotInputPreparer.valueOf(block.getColumn(1), 0, TSDataType.DATE);
    assertTrue(date.expression() instanceof StringLiteral);
    assertEquals("2026-10-28", date.alias().orElseThrow().getValue());
  }
}
