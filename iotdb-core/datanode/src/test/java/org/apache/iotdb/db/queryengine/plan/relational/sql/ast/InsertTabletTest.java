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
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.plan.analyze.Analysis;
import org.apache.iotdb.db.queryengine.plan.analyze.AnalyzeUtils;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.ITableDeviceSchemaValidation;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.TableMetadataImpl;
import org.apache.iotdb.db.queryengine.plan.statement.crud.InsertTabletStatement;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.VariantArray;
import org.apache.tsfile.write.record.Tablet;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class InsertTabletTest {

  @Test
  public void testWithNull() {
    InsertTabletStatement innerStmt = new InsertTabletStatement();
    innerStmt.setDevicePath(new PartialPath("table1", false));
    innerStmt.setTimes(new long[] {1, 2, 3, 4});
    innerStmt.setRowCount(4);
    innerStmt.setMeasurements(
        new String[] {"deviceId_1", "deviceId_2", "attr1", "attr2", "measurement"});
    innerStmt.setColumnCategories(
        new TsTableColumnCategory[] {
          TsTableColumnCategory.TAG, TsTableColumnCategory.TAG,
          TsTableColumnCategory.ATTRIBUTE, TsTableColumnCategory.ATTRIBUTE,
          TsTableColumnCategory.FIELD
        });
    innerStmt.setDataTypes(
        new TSDataType[] {
          TSDataType.STRING,
          TSDataType.STRING,
          TSDataType.STRING,
          TSDataType.STRING,
          TSDataType.STRING
        });
    innerStmt.setColumns(
        new Object[] {
          new Binary[] {
            new Binary("id1_1", StandardCharsets.UTF_8),
            Binary.EMPTY_VALUE,
            new Binary("id3_1", StandardCharsets.UTF_8),
            Binary.EMPTY_VALUE,
          },
          new Binary[] {
            new Binary("id1_2", StandardCharsets.UTF_8),
            new Binary("id2_2", StandardCharsets.UTF_8),
            Binary.EMPTY_VALUE,
            Binary.EMPTY_VALUE,
          },
          new Binary[] {
            new Binary("attr1_1", StandardCharsets.UTF_8),
            new Binary("attr2_1", StandardCharsets.UTF_8),
            Binary.EMPTY_VALUE,
            Binary.EMPTY_VALUE,
          },
          new Binary[] {
            new Binary("attr1_2", StandardCharsets.UTF_8),
            Binary.EMPTY_VALUE,
            new Binary("attr3_2", StandardCharsets.UTF_8),
            Binary.EMPTY_VALUE,
          },
          new Binary[] {
            new Binary("m1", StandardCharsets.UTF_8),
            new Binary("m2", StandardCharsets.UTF_8),
            new Binary("m3", StandardCharsets.UTF_8),
            new Binary("m4", StandardCharsets.UTF_8)
          },
        });
    innerStmt.setBitMaps(
        new BitMap[] {
          new BitMap(4, new byte[] {1 << 1 | 1 << 3}),
          new BitMap(4, new byte[] {1 << 2 | 1 << 3}),
          new BitMap(4, new byte[] {1 << 2 | 1 << 3}),
          new BitMap(4, new byte[] {1 << 1 | 1 << 3}),
          new BitMap(4, new byte[] {0x00}),
        });

    InsertTablet insertTablet = new InsertTablet(innerStmt, null);
    assertEquals(Arrays.asList("attr1", "attr2"), insertTablet.getAttributeColumnNameList());
    List<Object[]> attributeValueList = insertTablet.getAttributeValueList();
    assertEquals(4, attributeValueList.size());
    assertArrayEquals(
        new Object[] {
          new Binary("attr1_1", StandardCharsets.UTF_8),
          new Binary("attr1_2", StandardCharsets.UTF_8)
        },
        attributeValueList.get(0));
    assertArrayEquals(
        new Object[] {new Binary("attr2_1", StandardCharsets.UTF_8), null},
        attributeValueList.get(1));
    assertArrayEquals(
        new Object[] {null, new Binary("attr3_2", StandardCharsets.UTF_8)},
        attributeValueList.get(2));
    assertArrayEquals(new Object[] {null, null}, attributeValueList.get(3));

    List<Object[]> deviceIdList = insertTablet.getDeviceIdList();
    assertEquals(4, deviceIdList.size());
    assertArrayEquals(new Object[] {"id1_1", "id1_2"}, deviceIdList.get(0));
    // notice: trailing nulls are removed
    assertArrayEquals(new Object[] {null, "id2_2"}, deviceIdList.get(1));
    assertArrayEquals(new Object[] {"id3_1"}, deviceIdList.get(2));
    assertArrayEquals(new Object[] {}, deviceIdList.get(3));
  }

  @Test
  public void testDuplicateDeviceUsesLastNonNullAttributeValue() {
    InsertTabletStatement innerStmt = new InsertTabletStatement();
    innerStmt.setDevicePath(new PartialPath("table1", false));
    innerStmt.setTimes(new long[] {1, 2, 3, 4});
    innerStmt.setRowCount(4);
    innerStmt.setMeasurements(new String[] {"deviceId", "attr1", "attr2", "measurement"});
    innerStmt.setColumnCategories(
        new TsTableColumnCategory[] {
          TsTableColumnCategory.TAG,
          TsTableColumnCategory.ATTRIBUTE,
          TsTableColumnCategory.ATTRIBUTE,
          TsTableColumnCategory.FIELD
        });
    innerStmt.setDataTypes(
        new TSDataType[] {
          TSDataType.STRING, TSDataType.STRING, TSDataType.STRING, TSDataType.STRING
        });
    innerStmt.setColumns(
        new Object[] {
          new Binary[] {
            new Binary("d1", StandardCharsets.UTF_8),
            new Binary("d1", StandardCharsets.UTF_8),
            new Binary("d1", StandardCharsets.UTF_8),
            new Binary("d1", StandardCharsets.UTF_8)
          },
          new Binary[] {
            new Binary("attr1_1", StandardCharsets.UTF_8),
            Binary.EMPTY_VALUE,
            new Binary("attr1_3", StandardCharsets.UTF_8),
            Binary.EMPTY_VALUE
          },
          new Binary[] {
            new Binary("attr2_1", StandardCharsets.UTF_8),
            new Binary("attr2_2", StandardCharsets.UTF_8),
            Binary.EMPTY_VALUE,
            Binary.EMPTY_VALUE
          },
          new Binary[] {
            new Binary("m1", StandardCharsets.UTF_8),
            new Binary("m2", StandardCharsets.UTF_8),
            new Binary("m3", StandardCharsets.UTF_8),
            new Binary("m4", StandardCharsets.UTF_8)
          },
        });
    innerStmt.setBitMaps(
        new BitMap[] {
          new BitMap(4, new byte[] {0x00}),
          new BitMap(4, new byte[] {1 << 1 | 1 << 3}),
          new BitMap(4, new byte[] {1 << 2 | 1 << 3}),
          new BitMap(4, new byte[] {0x00}),
        });

    InsertTablet insertTablet = new InsertTablet(innerStmt, null);
    assertEquals(Arrays.asList("attr1", "attr2"), insertTablet.getAttributeColumnNameList());
    List<Object[]> attributeValueList = insertTablet.getAttributeValueList();
    assertEquals(1, attributeValueList.size());
    assertArrayEquals(
        new Object[] {
          new Binary("attr1_3", StandardCharsets.UTF_8),
          new Binary("attr2_2", StandardCharsets.UTF_8)
        },
        attributeValueList.get(0));

    List<Object[]> deviceIdList = insertTablet.getDeviceIdList();
    assertEquals(1, deviceIdList.size());
    assertArrayEquals(new Object[] {"d1"}, deviceIdList.get(0));
  }

  @Test
  public void testBoundTypeAppliesOnlyToSelectedDeviceAndColumn() throws Exception {
    Tablet tablet =
        new Tablet(
            "t",
            List.of("d", "v", "w"),
            List.of(TSDataType.STRING, TSDataType.VARIANT, TSDataType.VARIANT),
            List.of(ColumnCategory.TAG, ColumnCategory.FIELD, ColumnCategory.FIELD));
    for (int i = 0; i < 3; i++) {
      tablet.addTimestamp(i, i + 1);
      tablet.addValue("d", i, i == 1 ? "b" : "a");
      tablet.addValue(i, "v", TSDataType.INT32, i);
    }
    tablet.addValue(0, "w", TSDataType.INT32, 7);
    tablet.addValue(1, "w", TSDataType.STRING, "ok");
    tablet.addValue(2, "w", TSDataType.STRING, "bad");
    InsertTabletStatement statement = new InsertTabletStatement(tablet, true, "db");
    InsertTablet insert = new InsertTablet(statement, null);
    insert.validateDeviceSchema(
        new TableMetadataImpl() {
          @Override
          public void validateDeviceSchema(
              ITableDeviceSchemaValidation request, MPPQueryContext context) {
            assertEquals(List.of("v", "w"), request.getVariantColumnNameList());
            assertArrayEquals(
                new TSDataType[] {TSDataType.INT32, TSDataType.INT32},
                request.getVariantColumnTypeList().get(0));
            request.setVariantColumnType(0, 1, TSDataType.INT64);
            request.validateVariantValues();
          }
        },
        null);
    VariantArray w = (VariantArray) statement.getColumns()[2];
    assertEquals(7L, w.getObject(0));
    assertEquals(TSDataType.STRING, w.getValueType(1));
    assertTrue(statement.isNull(2, 2));
    assertTrue(w.isVacant(2));
    assertFalse(statement.isNull(2, 1));
    assertEquals(3, statement.getRowCount());
    assertEquals(1, statement.getVariantFailures().size());
    assertEquals("w", statement.getVariantFailures().iterator().next().getLeft());
  }

  @Test
  public void testVariantRegistrationConflictIsNotRetried() throws Exception {
    Tablet tablet =
        new Tablet(
            "t",
            List.of("d", "v"),
            List.of(TSDataType.STRING, TSDataType.VARIANT),
            List.of(ColumnCategory.TAG, ColumnCategory.FIELD));
    tablet.addTimestamp(0, 1);
    tablet.addValue("d", 0, "a");
    tablet.addValue(0, "v", TSDataType.INT32, 1);
    InsertTablet insert = new InsertTablet(new InsertTabletStatement(tablet, true, "db"), null);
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
  public void testAllVariantRowsConflictBecomeNullAndContinueAnalysis() throws Exception {
    Tablet tablet =
        new Tablet(
            "t",
            List.of("d", "v"),
            List.of(TSDataType.STRING, TSDataType.VARIANT),
            List.of(ColumnCategory.TAG, ColumnCategory.FIELD));
    for (int i = 0; i < 2; i++) {
      tablet.addTimestamp(i, i + 1);
      tablet.addValue("d", i, i == 0 ? "a" : "b");
      tablet.addValue(i, "v", TSDataType.STRING, "bad");
    }
    InsertTabletStatement statement = new InsertTabletStatement(tablet, true, "db");
    InsertTablet insert = new InsertTablet(statement, null);
    Analysis analysis = new Analysis();
    AnalyzeUtils.validateSchema(
        analysis,
        statement,
        () ->
            insert.validateDeviceSchema(
                new TableMetadataImpl() {
                  @Override
                  public void validateDeviceSchema(
                      ITableDeviceSchemaValidation request, MPPQueryContext context) {
                    assertEquals(List.of("v"), request.getVariantColumnNameList());
                    request.setVariantColumnType(0, 0, TSDataType.INT32);
                    request.setVariantColumnType(1, 0, TSDataType.BOOLEAN);
                    request.validateVariantValues();
                  }
                },
                null));

    assertFalse(analysis.isFinishQueryAfterAnalyze());
    assertEquals(TSStatusCode.METADATA_ERROR.getStatusCode(), analysis.getFailStatus().getCode());
    String message = analysis.getFailStatus().getMessage();
    assertTrue(message, message.contains("t.a.v"));
    assertTrue(message, message.contains("t.b.v"));
    assertEquals(2, statement.getRowCount());
    assertArrayEquals(new long[] {1, 2}, Arrays.copyOf(statement.getTimes(), 2));
    VariantArray values = (VariantArray) statement.getColumns()[1];
    for (int row = 0; row < 2; row++) {
      assertTrue(statement.isNull(row, 1));
      assertTrue(values.isVacant(row));
    }
    assertEquals(2, statement.getVariantFailures().size());
  }

  @Test
  public void testFailedVariantFieldRetainsRowAndUpdatesAttributes() throws Exception {
    Tablet tablet =
        new Tablet(
            "t",
            List.of("d", "site", "v"),
            List.of(TSDataType.STRING, TSDataType.STRING, TSDataType.VARIANT),
            List.of(ColumnCategory.TAG, ColumnCategory.ATTRIBUTE, ColumnCategory.FIELD));
    for (int i = 0; i < 3; i++) {
      tablet.addTimestamp(i, i + 1);
      tablet.addValue("d", i, i == 2 ? "b" : "a");
      tablet.addValue("site", i, i == 1 ? "east" : "west");
    }
    tablet.addValue(0, "v", TSDataType.INT32, 1);
    tablet.addValue(1, "v", TSDataType.STRING, "invalid");
    tablet.addValue(2, "v", TSDataType.STRING, "valid");
    InsertTabletStatement statement = new InsertTabletStatement(tablet, true, "db");
    InsertTablet insert = new InsertTablet(statement, null);
    insert.validateDeviceSchema(
        new TableMetadataImpl() {
          @Override
          public void validateDeviceSchema(
              ITableDeviceSchemaValidation request, MPPQueryContext context) {
            request.validateVariantValues();
            assertEquals("east", request.getAttributeValueList().get(0)[0].toString());
          }
        },
        null);
    assertEquals(3, statement.getRowCount());
    assertArrayEquals(new long[] {1, 2, 3}, Arrays.copyOf(statement.getTimes(), 3));
    assertEquals("a", statement.getTableDeviceID(1).segment(1).toString());
    assertTrue(statement.isNull(1, 2));
    assertTrue(((VariantArray) statement.getColumns()[2]).isVacant(1));
    assertEquals("b", statement.getTableDeviceID(2).segment(1).toString());
    assertEquals("valid", ((VariantArray) statement.getColumns()[2]).getBinary(2).toString());
    assertEquals("east", insert.getAttributeValueList().get(0)[0].toString());
  }

  @Test
  public void testValidateAndBindInOnePass() throws Exception {
    Tablet tablet =
        new Tablet(
            "t",
            List.of("d", "v"),
            List.of(TSDataType.STRING, TSDataType.VARIANT),
            List.of(ColumnCategory.TAG, ColumnCategory.FIELD));
    for (int row = 0; row < 4; row++) {
      tablet.addTimestamp(row, row + 1);
      tablet.addValue("d", row, "a");
    }
    tablet.addValue(0, "v", TSDataType.INT32, 1);
    tablet.addValue(1, "v", TSDataType.INT64, 2L);
    tablet.addValue(3, "v", TSDataType.STRING, "invalid");
    var statement =
        new InsertTabletStatement(tablet, true, "db") {
          private int checkedCells;

          @Override
          public boolean isNull(int row, int col) {
            checkedCells++;
            return super.isNull(row, col);
          }
        };
    new InsertTablet(statement, null)
        .validateDeviceSchema(
            new TableMetadataImpl() {
              @Override
              public void validateDeviceSchema(
                  ITableDeviceSchemaValidation request, MPPQueryContext context) {
                request.setVariantColumnType(0, 0, TSDataType.DOUBLE);
                statement.checkedCells = 0;
                request.validateVariantValues();
                assertEquals(4, statement.checkedCells);
                VariantArray values = (VariantArray) statement.getColumns()[1];
                assertEquals(1.0d, values.getObject(0));
                assertEquals(2.0d, values.getObject(1));
                assertTrue(values.isVacant(3));
                assertEquals(4, statement.getRowCount());
              }
            },
            null);
    assertEquals(4, statement.checkedCells);
    assertEquals(4, statement.getRowCount());
    assertArrayEquals(new long[] {1, 2, 3, 4}, Arrays.copyOf(statement.getTimes(), 4));
    assertTrue(statement.isNull(2, 1));
    assertTrue(statement.isNull(3, 1));
    assertEquals(1, statement.getVariantFailures().size());
  }

  @Test
  public void testStrictVariantMismatchAbortsMetadataValidation() throws Exception {
    boolean partial = IoTDBDescriptor.getInstance().getConfig().isEnablePartialInsert();
    try {
      IoTDBDescriptor.getInstance().getConfig().setEnablePartialInsert(false);
      Tablet tablet =
          new Tablet(
              "t",
              List.of("d", "v"),
              List.of(TSDataType.STRING, TSDataType.VARIANT),
              List.of(ColumnCategory.TAG, ColumnCategory.FIELD));
      for (int row = 0; row < 2; row++) {
        tablet.addTimestamp(row, row + 1);
        tablet.addValue("d", row, "a");
      }
      tablet.addValue(0, "v", TSDataType.INT32, 1);
      tablet.addValue(1, "v", TSDataType.STRING, "invalid");
      var metadata =
          new TableMetadataImpl() {
            private boolean registered;

            @Override
            public void validateDeviceSchema(
                ITableDeviceSchemaValidation request, MPPQueryContext context) {
              request.setVariantColumnType(0, 0, TSDataType.DOUBLE);
              request.validateVariantValues();
              registered = true;
            }
          };
      InsertTablet insert = new InsertTablet(new InsertTabletStatement(tablet, true, "db"), null);
      SemanticException failure =
          assertThrows(SemanticException.class, () -> insert.validateDeviceSchema(metadata, null));
      assertEquals(TSStatusCode.DATA_TYPE_MISMATCH.getStatusCode(), failure.getErrorCode());
      assertFalse(metadata.registered);
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setEnablePartialInsert(partial);
    }
  }
}
