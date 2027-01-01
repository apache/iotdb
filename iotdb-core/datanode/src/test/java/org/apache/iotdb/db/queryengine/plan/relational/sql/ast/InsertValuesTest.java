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

package org.apache.iotdb.db.queryengine.plan.relational.sql.ast;

import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.queryengine.common.SessionInfo;
import org.apache.iotdb.commons.queryengine.common.SqlDialect;
import org.apache.iotdb.commons.queryengine.plan.relational.type.InternalTypeManager;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.TsTableInternalRPCUtil;
import org.apache.iotdb.commons.schema.table.column.AttributeColumnSchema;
import org.apache.iotdb.commons.schema.table.column.FieldColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TagColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TimeColumnSchema;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.protocol.session.InternalClientSession;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.ITableDeviceSchemaValidation;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.TableMetadataImpl;
import org.apache.iotdb.db.queryengine.plan.relational.planner.PlannerContext;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowStatement;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertRowsStatement;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableMap;
import org.apache.tsfile.enums.TSDataType;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.time.ZoneId;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class InsertValuesTest {
  private static final String DATABASE = "insert_values_test";
  private static final String TABLE = "values_table";
  private static final ZoneId ZONE = ZoneId.of("UTC");
  private final PlannerContext plannerContext =
      new PlannerContext(new TableMetadataImpl(), new InternalTypeManager());
  private final SessionInfo session = new SessionInfo(0, "root", ZONE, DATABASE, SqlDialect.TABLE);

  @Before
  public void setUp() {
    TsTable table = new TsTable(TABLE);
    table.addColumnSchema(new TimeColumnSchema("time", TSDataType.TIMESTAMP));
    table.addColumnSchema(new TagColumnSchema("device_id", TSDataType.STRING));
    table.addColumnSchema(new FieldColumnSchema("value", TSDataType.INT32));
    cacheTable(table);
  }

  @After
  public void tearDown() {
    DataNodeTableCache.getInstance().invalid(DATABASE);
  }

  @Test
  public void testMaterializeIsIdempotentAndTracksMemory() {
    for (String columns : new String[] {" (time, device_id, value)", ""}) {
      InsertValues insert = parse(columns + " VALUES (1 + 1, 'd1', 2 + 3)");
      long beforeMaterializeSize = insert.ramBytesUsed();
      assertTrue(beforeMaterializeSize > 0);
      assertEquals(DATABASE, insert.getDatabase());
      assertTrue(insert.getInnerTreeStatement().getInsertRowStatementList().isEmpty());

      insert.materialize(plannerContext, session);
      InsertRowsStatement statement = insert.getInnerTreeStatement();
      InsertRowStatement row = statement.getInsertRowStatementList().get(0);
      assertEquals(DATABASE, row.getDatabaseName().get());
      assertEquals(2, row.getTime());
      assertArrayEquals(new String[] {"device_id", "value"}, row.getMeasurements());
      assertEquals(5, ((Number) row.getValues()[1]).intValue());
      assertTrue(insert.ramBytesUsed() > beforeMaterializeSize);

      insert.materialize(plannerContext, session);
      assertSame(statement, insert.getInnerTreeStatement());
    }
  }

  private void cacheVariantTable() {
    cacheTable(
        new TsTable(
            TABLE,
            ImmutableList.of(
                new TimeColumnSchema("time", TSDataType.TIMESTAMP),
                new TagColumnSchema("device_id", TSDataType.STRING),
                new FieldColumnSchema("value", TSDataType.VARIANT))));
  }

  @Test
  public void testVariantInputTypesBeforeDeviceValidation() {
    cacheVariantTable();
    for (String columns : new String[] {" (time, device_id, value)", ""}) {
      InsertValues insert =
          parse(
              columns
                  + " VALUES (1,'a',100), (2,'b',1.0), (3,'c','100'),"
                  + " (4,'d',CAST(1.0 AS FLOAT)), (5,'e',2147483648), (6,'a',NULL)");
      insert.materialize(plannerContext, session);
      List<InsertRowStatement> rows = insert.getInnerTreeStatement().getInsertRowStatementList();
      TSDataType[] expected = {
        TSDataType.INT32,
        TSDataType.DOUBLE,
        TSDataType.STRING,
        TSDataType.FLOAT,
        TSDataType.INT64,
        null
      };
      assertEquals(expected.length, rows.size());
      for (int i = 0; i < expected.length; i++) {
        assertEquals(expected[i], rows.get(i).getDataTypes()[1]);
      }
      assertEquals(100, rows.get(0).getValues()[1]);
      assertEquals(1.0f, rows.get(3).getValues()[1]);
    }
  }

  @Test
  public void testVariantBindingUsesFirstNonNullValuePerDevice() {
    cacheVariantTable();
    InsertValues insert = parse(" VALUES (1,'a',NULL), (2,'b',1.0), (3,'a',7), (4,'b',8)");
    insert.materialize(plannerContext, session);
    insert.validateDeviceSchema(
        new TableMetadataImpl() {
          @Override
          public void validateDeviceSchema(
              ITableDeviceSchemaValidation request, MPPQueryContext context) {
            assertEquals(List.of("value"), request.getVariantColumnNameList());
            assertArrayEquals(new Object[] {"a"}, request.getDeviceIdList().get(0));
            assertArrayEquals(new Object[] {"b"}, request.getDeviceIdList().get(1));
            List<TSDataType[]> types = request.getVariantColumnTypeList();
            assertEquals(TSDataType.INT32, types.get(0)[0]);
            assertEquals(TSDataType.DOUBLE, types.get(1)[0]);
            // The first device already has an INT64 binding.
            request.setVariantColumnType(0, 0, TSDataType.INT64);
            request.validateVariantValues();
          }
        },
        null);

    List<InsertRowStatement> rows = insert.getInnerTreeStatement().getInsertRowStatementList();
    assertEquals(TSDataType.INT64, rows.get(0).getDataTypes()[1]);
    assertEquals(7L, rows.get(2).getValues()[1]);
    assertEquals(8.0, rows.get(3).getValues()[1]);
  }

  @Test
  public void testVariantRegistrationConflictIsNotRetried() {
    cacheVariantTable();
    InsertValues insert = parse(" VALUES (1,'a',1)");
    insert.materialize(plannerContext, session);
    IoTDBRuntimeException conflict =
        new IoTDBRuntimeException(
            "conflict", TSStatusCode.VARIANT_BINDING_CONFLICT.getStatusCode());
    var metadata =
        new TableMetadataImpl() {
          private int calls;

          @Override
          public void validateDeviceSchema(
              ITableDeviceSchemaValidation request, MPPQueryContext context) {
            calls++;
            request.validateVariantValues();
            throw conflict;
          }
        };
    assertSame(
        conflict,
        assertThrows(
            IoTDBRuntimeException.class, () -> insert.validateDeviceSchema(metadata, null)));
    assertEquals(1, metadata.calls);
  }

  @Test
  public void testExistingBindingTakesPrecedenceOverFirstLiteral() {
    cacheVariantTable();
    InsertValues insert = parse(" VALUES (1,'a',1), (2,'a',1.5)");
    insert.materialize(plannerContext, session);
    insert.validateDeviceSchema(
        new TableMetadataImpl() {
          @Override
          public void validateDeviceSchema(
              ITableDeviceSchemaValidation request, MPPQueryContext context) {
            TSDataType[] types = request.getVariantColumnTypeList().get(0);
            assertEquals(TSDataType.INT32, types[0]);
            request.setVariantColumnType(0, 0, TSDataType.DOUBLE);
            request.validateVariantValues();
          }
        },
        null);
    List<InsertRowStatement> rows = insert.getInnerTreeStatement().getInsertRowStatementList();
    assertEquals(1.0d, rows.get(0).getValues()[1]);
    assertEquals(1.5d, rows.get(1).getValues()[1]);
  }

  @Test
  public void testPartialInsertUsesExistingBindingForEveryValue() {
    cacheVariantTable();
    InsertValues insert = parse(" VALUES (1,'a','bad'), (2,'b','ok'), (3,'a',7), (4,'a',NULL)");
    insert.materialize(plannerContext, session);
    InsertRowsStatement statement = insert.getInnerTreeStatement();
    insert.validateDeviceSchema(
        new TableMetadataImpl() {
          @Override
          public void validateDeviceSchema(
              ITableDeviceSchemaValidation request, MPPQueryContext context) {
            List<TSDataType[]> types = request.getVariantColumnTypeList();
            assertEquals(TSDataType.STRING, types.get(0)[0]);
            request.setVariantColumnType(0, 0, TSDataType.INT64);
            request.validateVariantValues();
          }
        },
        null);
    List<InsertRowStatement> rows = statement.getInsertRowStatementList();
    assertEquals(List.of(1L, 2L, 3L, 4L), rows.stream().map(InsertRowStatement::getTime).toList());
    assertEquals(List.of("value"), rows.get(0).getFailedMeasurements());
    assertNull(rows.get(0).getValues()[1]);
    assertEquals(TSDataType.STRING, rows.get(1).getDataTypes()[1]);
    assertEquals(7L, rows.get(2).getValues()[1]);
    assertEquals(TSDataType.INT64, rows.get(3).getDataTypes()[1]);
    assertNull(rows.get(3).getValues()[1]);
  }

  @Test
  public void testPartialInsertKeepsOtherVariantFields() throws Exception {
    cacheTable(
        new TsTable(
            TABLE,
            ImmutableList.of(
                new TimeColumnSchema("time", TSDataType.TIMESTAMP),
                new TagColumnSchema("device_id", TSDataType.STRING),
                new FieldColumnSchema("v1", TSDataType.VARIANT),
                new FieldColumnSchema("v2", TSDataType.VARIANT))));
    InsertValues insert =
        parse(" VALUES (1,'a',1,2), (2,'a','bad',3), (3,'a',4,'bad'), (4,'a','bad','bad')");
    insert.materialize(plannerContext, session);
    insert.updateAfterSchemaValidation(null);
    insert.validateDeviceSchema(
        new TableMetadataImpl() {
          @Override
          public void validateDeviceSchema(
              ITableDeviceSchemaValidation request, MPPQueryContext context) {
            assertEquals(List.of("v1", "v2"), request.getVariantColumnNameList());
            request.setVariantColumnType(0, 1, TSDataType.DOUBLE);
            request.validateVariantValues();
          }
        },
        null);

    InsertRowsStatement statement = insert.getInnerTreeStatement();
    List<InsertRowStatement> rows = statement.getInsertRowStatementList();
    assertEquals(4, rows.size());
    assertEquals(4L, rows.get(3).getTime());
    assertNull(rows.get(3).getValues()[1]);
    assertNull(rows.get(3).getValues()[2]);
    assertEquals(4, statement.getFailedMeasurementNumber());
    assertEquals(List.of("v1"), rows.get(1).getFailedMeasurements());
    assertEquals(3.0d, rows.get(1).getValues()[2]);
    assertEquals(List.of("v2"), rows.get(2).getFailedMeasurements());
    assertEquals(4, rows.get(2).getValues()[1]);
  }

  @Test
  public void testAllVariantValuesFailAndStillUpdateAttributes() {
    cacheTable(
        new TsTable(
            TABLE,
            ImmutableList.of(
                new TimeColumnSchema("time", TSDataType.TIMESTAMP),
                new TagColumnSchema("device_id", TSDataType.STRING),
                new AttributeColumnSchema("site", TSDataType.STRING),
                new FieldColumnSchema("value", TSDataType.VARIANT))));
    InsertValues insert = parse(" VALUES (1,'a','west','bad'), (2,'a','east','bad')");
    insert.materialize(plannerContext, session);
    InsertRowsStatement statement = insert.getInnerTreeStatement();
    insert.validateDeviceSchema(
        new TableMetadataImpl() {
          @Override
          public void validateDeviceSchema(
              ITableDeviceSchemaValidation request, MPPQueryContext context) {
            request.setVariantColumnType(0, 0, TSDataType.INT32);
            request.validateVariantValues();
            assertEquals("east", request.getAttributeValueList().get(0)[0].toString());
            assertEquals(2, statement.getFailedMeasurementNumber());
          }
        },
        null);
    assertEquals(2, statement.getInsertRowStatementList().size());
    for (InsertRowStatement row : statement.getInsertRowStatementList()) {
      assertNull(row.getValues()[2]);
    }
  }

  @Test
  public void testFoldedRowsRetainUniformTargets() {
    for (String columns : new String[] {" (time, device_id, value)", ""}) {
      InsertValues insert = parse(columns + " VALUES (1 + 1, 'd1', 2 + 3), (2 + 1, 'd2', 3 + 4)");
      insert.materialize(plannerContext, session);
      InsertRowsStatement statement = insert.getInnerTreeStatement();
      assertTrue(statement.isUniformTargets());
      assertEquals(2, statement.getInsertRowStatementList().size());
      for (int i = 0; i < 2; i++) {
        InsertRowStatement row = statement.getInsertRowStatementList().get(i);
        assertEquals(i + 2, row.getTime());
        assertArrayEquals(new String[] {"device_id", "value"}, row.getMeasurements());
        assertEquals(i * 2 + 5, ((Number) row.getValues()[1]).intValue());
      }
    }
  }

  @Test
  public void testFoldedCustomTimeColumn() {
    cacheTable(
        new TsTable(
            TABLE,
            ImmutableList.of(
                new TagColumnSchema("device_id", TSDataType.STRING),
                new TimeColumnSchema("event_time", TSDataType.TIMESTAMP),
                new FieldColumnSchema("value", TSDataType.INT32))));
    for (String columns : new String[] {" (device_id, event_time, value)", ""}) {
      InsertValues insert = parse(columns + " VALUES ('d1', 10 + 5, 20 + 2)");
      insert.materialize(plannerContext, session);
      InsertRowStatement row = insert.getInnerTreeStatement().getInsertRowStatementList().get(0);
      assertEquals(15, row.getTime());
      assertEquals(22, ((Number) row.getValues()[1]).intValue());
    }
  }

  @Test
  public void testFoldedNumericInPredicates() {
    for (String columns : new String[] {" (time, device_id, value)", ""}) {
      for (String predicate :
          new String[] {"1 + 1 IN (2, 3)", "2 IN (1 + 1, 3)", "1 + 1 IN (2.0, 3.0)"}) {
        InsertValues insert = parse(columns + " VALUES (1, 'd1', if(" + predicate + ", 11, 22))");
        insert.materialize(plannerContext, session);
        InsertRowStatement row = insert.getInnerTreeStatement().getInsertRowStatementList().get(0);
        assertEquals(predicate, 11, ((Number) row.getValues()[1]).intValue());
      }
    }
  }

  @Test
  public void testFoldedNaNComparisons() {
    for (String columns : new String[] {" (time, device_id, value)", ""}) {
      for (String predicate :
          new String[] {
            "1.0 < (0.0 / 0.0)",
            "(0.0 / 0.0) >= 1.0",
            "(0.0 / 0.0) = (0.0 / 0.0)",
            "(0.0 / 0.0) <> 1.0"
          }) {
        InsertValues insert = parse(columns + " VALUES (1, 'd1', if(" + predicate + ", 11, 22))");
        insert.materialize(plannerContext, session);
        InsertRowStatement row = insert.getInnerTreeStatement().getInsertRowStatementList().get(0);
        assertEquals(predicate, 22, ((Number) row.getValues()[1]).intValue());
      }
    }
  }

  @Test
  public void testUnboundParametersRemainSemanticErrors() {
    for (String columns : new String[] {" (time, device_id, value)", ""}) {
      for (String values :
          new String[] {" (?, 'd1', 1)", " (1, 'd1', 1 + ?)", " (1, 'd1', 1), (?, 'd2', 2)"}) {
        InsertValues insert = parse(columns + " VALUES" + values);
        SemanticException exception =
            assertThrows(
                SemanticException.class, () -> insert.materialize(plannerContext, session));
        assertTrue(exception.getMessage().startsWith(DataNodeQueryMessages.UNSUPPORTED_EXPRESSION));
        assertTrue(insert.getInnerTreeStatement().getInsertRowStatementList().isEmpty());
      }
    }
  }

  private InsertValues parse(String suffix) {
    return (InsertValues)
        new SqlParser()
            .createStatement(
                "INSERT INTO " + DATABASE + "." + TABLE + suffix,
                ZONE,
                new InternalClientSession("insert_values_test"));
  }

  private void cacheTable(TsTable table) {
    DataNodeTableCache.getInstance()
        .init(
            TsTableInternalRPCUtil.serializeTableInitializationInfo(
                ImmutableMap.of(DATABASE, ImmutableList.of(table)), ImmutableMap.of()));
  }
}
