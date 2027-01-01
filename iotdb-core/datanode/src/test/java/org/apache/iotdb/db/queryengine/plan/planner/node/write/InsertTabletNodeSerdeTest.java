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

package org.apache.iotdb.db.queryengine.plan.planner.node.write;

import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeType;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnCategory;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalInsertTabletNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALByteBufferForTest;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.utils.VariantArray;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class InsertTabletNodeSerdeTest {

  @Test
  public void testSerializeAndDeserialize() throws IllegalPathException {
    InsertTabletNode insertTabletNode = getInsertTabletNode();

    ByteBuffer byteBuffer = ByteBuffer.allocate(10000);
    insertTabletNode.serialize(byteBuffer);
    byteBuffer.flip();

    Assert.assertEquals(PlanNodeType.INSERT_TABLET.getNodeType(), byteBuffer.getShort());

    Assert.assertEquals(insertTabletNode, InsertTabletNode.deserialize(byteBuffer));

    insertTabletNode = getInsertTabletNodeWithSchema();
    byteBuffer = ByteBuffer.allocate(10000);
    insertTabletNode.serialize(byteBuffer);
    byteBuffer.flip();

    Assert.assertEquals(PlanNodeType.INSERT_TABLET.getNodeType(), byteBuffer.getShort());

    Assert.assertEquals(insertTabletNode, InsertTabletNode.deserialize(byteBuffer));
  }

  @Test
  public void testSerializeAndDeserializeForWAL() throws IllegalPathException, IOException {
    InsertTabletNode insertTabletNode = getInsertTabletNodeWithSchema();
    insertTabletNode.setLastFragment(true);

    int serializedSize = insertTabletNode.serializedSize();

    byte[] bytes = new byte[serializedSize];
    WALByteBufferForTest walBuffer = new WALByteBufferForTest(ByteBuffer.wrap(bytes));

    insertTabletNode.serializeToWAL(walBuffer);
    Assert.assertFalse(walBuffer.getBuffer().hasRemaining());

    DataInputStream dataInputStream = new DataInputStream(new ByteArrayInputStream(bytes));

    Assert.assertEquals(PlanNodeType.INSERT_TABLET.getNodeType(), dataInputStream.readShort());

    InsertTabletNode tmpNode = InsertTabletNode.deserializeFromWAL(dataInputStream);
    tmpNode.setPlanNodeId(insertTabletNode.getPlanNodeId());

    tmpNode.setMeasurementSchemas(
        new MeasurementSchema[] {
          new MeasurementSchema("\u6e29\u5ea6", TSDataType.DOUBLE),
          new MeasurementSchema("\u6e7f\u5ea6", TSDataType.FLOAT),
          new MeasurementSchema("s3", TSDataType.INT64),
          new MeasurementSchema("s4", TSDataType.INT32),
          new MeasurementSchema("s5", TSDataType.BOOLEAN)
        });
    Assert.assertEquals(insertTabletNode, tmpNode);
    Assert.assertTrue(tmpNode.isLastFragment());
  }

  @Test
  public void testDeserializeLegacyWAL() throws IllegalPathException, IOException {
    InsertTabletNode insertTabletNode = getInsertTabletNodeWithSchema();
    insertTabletNode.setSearchIndex(123L);

    byte[] bytes = new byte[insertTabletNode.serializedSize()];
    WALByteBufferForTest walBuffer = new WALByteBufferForTest(ByteBuffer.wrap(bytes));
    insertTabletNode.serializeToWAL(walBuffer);

    ByteBuffer byteBuffer = ByteBuffer.wrap(bytes);
    Assert.assertEquals(PlanNodeType.INSERT_TABLET.getNodeType(), byteBuffer.getShort());
    Assert.assertEquals(123L, byteBuffer.getLong());

    DataInputStream dataInputStream = new DataInputStream(new ByteArrayInputStream(bytes));
    dataInputStream.readShort();

    InsertTabletNode tmpNode = InsertTabletNode.deserializeFromWAL(dataInputStream);
    tmpNode.setPlanNodeId(insertTabletNode.getPlanNodeId());
    tmpNode.setMeasurementSchemas(
        new MeasurementSchema[] {
          new MeasurementSchema("\u6e29\u5ea6", TSDataType.DOUBLE),
          new MeasurementSchema("\u6e7f\u5ea6", TSDataType.FLOAT),
          new MeasurementSchema("s3", TSDataType.INT64),
          new MeasurementSchema("s4", TSDataType.INT32),
          new MeasurementSchema("s5", TSDataType.BOOLEAN)
        });
    Assert.assertEquals(insertTabletNode, tmpNode);
    Assert.assertEquals(123L, tmpNode.getSearchIndex());
    Assert.assertFalse(tmpNode.isLastFragment());
  }

  @Test
  public void testSerializeAndDeserializeRelational() throws IllegalPathException {
    for (String tableName : new String[] {"table1", "ta`ble1", "root.table1"}) {
      RelationalInsertTabletNode insertTabletNode = getRelationalInsertTabletNode(tableName);

      ByteBuffer byteBuffer = ByteBuffer.allocate(10000);
      insertTabletNode.serialize(byteBuffer);
      byteBuffer.flip();

      Assert.assertEquals(
          PlanNodeType.RELATIONAL_INSERT_TABLET.getNodeType(), byteBuffer.getShort());

      Assert.assertEquals(insertTabletNode, RelationalInsertTabletNode.deserialize(byteBuffer));

      insertTabletNode = getRelationalInsertTabletNodeWithSchema(tableName);
      byteBuffer = ByteBuffer.allocate(10000);
      insertTabletNode.serialize(byteBuffer);
      byteBuffer.flip();

      Assert.assertEquals(
          PlanNodeType.RELATIONAL_INSERT_TABLET.getNodeType(), byteBuffer.getShort());

      Assert.assertEquals(insertTabletNode, RelationalInsertTabletNode.deserialize(byteBuffer));
    }
  }

  @Test
  public void testSerializeAndDeserializeForWALRelational() throws IOException {
    for (String tableName : new String[] {"table1", "ta`ble1", "root.table1"}) {
      RelationalInsertTabletNode insertTabletNode =
          getRelationalInsertTabletNodeWithSchema(tableName);
      insertTabletNode.setLastFragment(true);

      int serializedSize = insertTabletNode.serializedSize();

      byte[] bytes = new byte[serializedSize];
      WALByteBufferForTest walBuffer = new WALByteBufferForTest(ByteBuffer.wrap(bytes));

      insertTabletNode.serializeToWAL(walBuffer);
      Assert.assertFalse(walBuffer.getBuffer().hasRemaining());

      DataInputStream dataInputStream = new DataInputStream(new ByteArrayInputStream(bytes));

      Assert.assertEquals(
          PlanNodeType.RELATIONAL_INSERT_TABLET.getNodeType(), dataInputStream.readShort());

      RelationalInsertTabletNode tmpNode =
          RelationalInsertTabletNode.deserializeFromWAL(dataInputStream);
      tmpNode.setPlanNodeId(insertTabletNode.getPlanNodeId());

      tmpNode.setMeasurementSchemas(
          new MeasurementSchema[] {
            new MeasurementSchema("s1", TSDataType.DOUBLE),
            new MeasurementSchema("s2", TSDataType.FLOAT),
            new MeasurementSchema("s3", TSDataType.INT64),
            new MeasurementSchema("s4", TSDataType.INT32),
            new MeasurementSchema("s5", TSDataType.BOOLEAN)
          });
      Assert.assertEquals(insertTabletNode, tmpNode);
      Assert.assertTrue(tmpNode.isLastFragment());
    }
  }

  @Test
  public void testVariantWALRangesPreserveSourceRows() throws IOException {
    VariantArray values = new VariantArray(5);
    values.setInt(0, 100);
    values.setLong(1, 999L);
    values.setDouble(3, 36.5);
    values.setInt(4, 102);
    BitMap nulls = new BitMap(5);
    nulls.mark(2);
    Binary a = new Binary(new byte[] {'a'});
    Binary b = new Binary(new byte[] {'b'});
    Binary c = new Binary(new byte[] {'c'});
    RelationalInsertTabletNode node =
        new RelationalInsertTabletNode(
            new PlanNodeId("p"),
            new PartialPath("readings", false),
            true,
            new String[] {"device_id", "v"},
            new TSDataType[] {TSDataType.STRING, TSDataType.VARIANT},
            new MeasurementSchema[] {
              new MeasurementSchema("device_id", TSDataType.STRING),
              new MeasurementSchema("v", TSDataType.VARIANT)
            },
            new long[] {1, 2, 3, 4, 5},
            new BitMap[] {null, nulls},
            new Object[] {new Binary[] {a, c, b, b, a}, values},
            5,
            new TsTableColumnCategory[] {TsTableColumnCategory.TAG, TsTableColumnCategory.FIELD});
    for (List<int[]> ranges :
        List.of(List.of(new int[] {2, 5}), List.of(new int[] {0, 1}, new int[] {2, 5}))) {
      ByteBuffer bytes = ByteBuffer.allocate(node.serializedSize(ranges));
      node.serializeToWAL(new WALByteBufferForTest(bytes), ranges);
      Assert.assertFalse(bytes.hasRemaining());
      bytes.flip();
      Assert.assertEquals(PlanNodeType.RELATIONAL_INSERT_TABLET.getNodeType(), bytes.getShort());
      RelationalInsertTabletNode restored = RelationalInsertTabletNode.deserializeFromWAL(bytes);
      Assert.assertFalse(bytes.hasRemaining());
      VariantArray column = (VariantArray) restored.getColumns()[1];
      int dest = 0;
      for (int[] range : ranges) {
        for (int row = range[0]; row < range[1]; row++, dest++) {
          Assert.assertEquals(node.getTimes()[row], restored.getTimes()[dest]);
          Assert.assertEquals(node.getDeviceID(row), restored.getDeviceID(dest));
          Assert.assertEquals(nulls.isMarked(row), restored.getBitMaps()[1].isMarked(dest));
          Assert.assertEquals(nulls.isMarked(row), column.isVacant(dest));
          if (!nulls.isMarked(row)) {
            Assert.assertEquals(values.getValueType(row), column.getValueType(dest));
            Assert.assertEquals(values.getObject(row), column.getObject(dest));
          }
        }
      }
    }
  }

  @Test
  public void testDeserializeLegacyWALRelational() throws IOException {
    RelationalInsertTabletNode insertTabletNode = getRelationalInsertTabletNodeWithSchema("table1");
    insertTabletNode.setSearchIndex(123L);

    byte[] bytes = new byte[insertTabletNode.serializedSize()];
    WALByteBufferForTest walBuffer = new WALByteBufferForTest(ByteBuffer.wrap(bytes));
    insertTabletNode.serializeToWAL(walBuffer);

    ByteBuffer byteBuffer = ByteBuffer.wrap(bytes);
    Assert.assertEquals(PlanNodeType.RELATIONAL_INSERT_TABLET.getNodeType(), byteBuffer.getShort());
    Assert.assertEquals(123L, byteBuffer.getLong());

    DataInputStream dataInputStream = new DataInputStream(new ByteArrayInputStream(bytes));
    dataInputStream.readShort();

    RelationalInsertTabletNode tmpNode =
        RelationalInsertTabletNode.deserializeFromWAL(dataInputStream);
    tmpNode.setPlanNodeId(insertTabletNode.getPlanNodeId());
    tmpNode.setMeasurementSchemas(
        new MeasurementSchema[] {
          new MeasurementSchema("s1", TSDataType.DOUBLE),
          new MeasurementSchema("s2", TSDataType.FLOAT),
          new MeasurementSchema("s3", TSDataType.INT64),
          new MeasurementSchema("s4", TSDataType.INT32),
          new MeasurementSchema("s5", TSDataType.BOOLEAN)
        });
    Assert.assertEquals(insertTabletNode, tmpNode);
    Assert.assertEquals(123L, tmpNode.getSearchIndex());
    Assert.assertFalse(tmpNode.isLastFragment());
  }

  @Test
  public void testRelationalSerializedSizeWithFailedMeasurement() {
    RelationalInsertTabletNode insertTabletNode = getRelationalInsertTabletNodeWithSchema("table1");
    insertTabletNode.markFailedMeasurement(1);
    insertTabletNode.setFailedMeasurementNumber(1);

    ByteBuffer byteBuffer = ByteBuffer.allocate(insertTabletNode.serializedSize());
    insertTabletNode.serializeToWAL(new WALByteBufferForTest(byteBuffer));

    Assert.assertEquals(insertTabletNode.serializedSize(), byteBuffer.position());
  }

  @Test
  public void testSerializedSizeWithClearedMeasurementAndRetainedColumn()
      throws IllegalPathException {
    InsertTabletNode insertTabletNode = getInsertTabletNodeWithSchema();
    insertTabletNode.getMeasurements()[1] = null;
    insertTabletNode.getMeasurementSchemas()[1] = null;
    insertTabletNode.getDataTypes()[1] = null;

    ByteBuffer byteBuffer = ByteBuffer.allocate(insertTabletNode.serializedSize());
    insertTabletNode.serializeToWAL(new WALByteBufferForTest(byteBuffer));

    Assert.assertEquals(insertTabletNode.serializedSize(), byteBuffer.position());
  }

  @Test
  public void testSerializedSizeWithRetainedMeasurementAndNullColumn()
      throws IllegalPathException, IOException {
    InsertTabletNode insertTabletNode = getInsertTabletNodeWithSchema();
    insertTabletNode.getColumns()[1] = null;

    byte[] bytes = new byte[insertTabletNode.serializedSize()];
    WALByteBufferForTest walBuffer = new WALByteBufferForTest(ByteBuffer.wrap(bytes));
    insertTabletNode.serializeToWAL(walBuffer);
    Assert.assertFalse(walBuffer.getBuffer().hasRemaining());

    DataInputStream dataInputStream = new DataInputStream(new ByteArrayInputStream(bytes));
    Assert.assertEquals(PlanNodeType.INSERT_TABLET.getNodeType(), dataInputStream.readShort());

    InsertTabletNode tmpNode = InsertTabletNode.deserializeFromWAL(dataInputStream);
    Assert.assertArrayEquals(
        new String[] {"\u6e29\u5ea6", "s3", "s4", "s5"}, tmpNode.getMeasurements());
  }

  @Test
  public void testSerializeToWALWithoutMeasurementSchemas() throws Exception {
    InsertTabletNode insertTabletNode = getInsertTabletNode();

    byte[] bytes = new byte[insertTabletNode.serializedSize()];
    WALByteBufferForTest walBuffer = new WALByteBufferForTest(ByteBuffer.wrap(bytes));
    insertTabletNode.serializeToWAL(walBuffer);
    Assert.assertFalse(walBuffer.getBuffer().hasRemaining());

    DataInputStream dataInputStream = new DataInputStream(new ByteArrayInputStream(bytes));
    Assert.assertEquals(PlanNodeType.INSERT_TABLET.getNodeType(), dataInputStream.readShort());

    InsertTabletNode tmpNode = InsertTabletNode.deserializeFromWAL(dataInputStream);
    Assert.assertArrayEquals(new String[0], tmpNode.getMeasurements());
  }

  @Test
  public void testSerializeToWALWithShortBitMaps() throws Exception {
    InsertTabletNode insertTabletNode = getInsertTabletNodeWithSchema();
    BitMap bitMap = new BitMap(insertTabletNode.getRowCount());
    bitMap.mark(0);
    insertTabletNode.setBitMaps(new BitMap[] {bitMap});

    byte[] bytes = new byte[insertTabletNode.serializedSize()];
    WALByteBufferForTest walBuffer = new WALByteBufferForTest(ByteBuffer.wrap(bytes));
    insertTabletNode.serializeToWAL(walBuffer);
    Assert.assertFalse(walBuffer.getBuffer().hasRemaining());

    DataInputStream dataInputStream = new DataInputStream(new ByteArrayInputStream(bytes));
    Assert.assertEquals(PlanNodeType.INSERT_TABLET.getNodeType(), dataInputStream.readShort());

    InsertTabletNode tmpNode = InsertTabletNode.deserializeFromWAL(dataInputStream);
    Assert.assertArrayEquals(
        new String[] {"\u6e29\u5ea6", "\u6e7f\u5ea6", "s3", "s4", "s5"}, tmpNode.getMeasurements());
    Assert.assertNotNull(tmpNode.getBitMaps());
    Assert.assertTrue(tmpNode.getBitMaps()[0].isMarked(0));
  }

  @Test
  public void testRelationalSerializedSizeWithRetainedMeasurementAndNullColumn() {
    RelationalInsertTabletNode insertTabletNode = getRelationalInsertTabletNodeWithSchema("table1");
    insertTabletNode.getColumns()[1] = null;

    ByteBuffer byteBuffer = ByteBuffer.allocate(insertTabletNode.serializedSize());
    insertTabletNode.serializeToWAL(new WALByteBufferForTest(byteBuffer));

    Assert.assertEquals(insertTabletNode.serializedSize(), byteBuffer.position());
  }

  @Test
  public void testRelationalDeserializeFromWALSkipsRetainedMeasurementWithNullCategory()
      throws IOException {
    RelationalInsertTabletNode insertTabletNode = getRelationalInsertTabletNodeWithSchema("table1");
    insertTabletNode.getColumnCategories()[1] = null;

    byte[] bytes = new byte[insertTabletNode.serializedSize()];
    WALByteBufferForTest walBuffer = new WALByteBufferForTest(ByteBuffer.wrap(bytes));
    insertTabletNode.serializeToWAL(walBuffer);
    Assert.assertFalse(walBuffer.getBuffer().hasRemaining());

    DataInputStream dataInputStream = new DataInputStream(new ByteArrayInputStream(bytes));
    Assert.assertEquals(
        PlanNodeType.RELATIONAL_INSERT_TABLET.getNodeType(), dataInputStream.readShort());

    RelationalInsertTabletNode tmpNode =
        RelationalInsertTabletNode.deserializeFromWAL(dataInputStream);
    Assert.assertArrayEquals(new String[] {"s1", "s3", "s4", "s5"}, tmpNode.getMeasurements());
    Assert.assertArrayEquals(
        new TsTableColumnCategory[] {
          TsTableColumnCategory.TAG,
          TsTableColumnCategory.ATTRIBUTE,
          TsTableColumnCategory.TAG,
          TsTableColumnCategory.FIELD
        },
        tmpNode.getColumnCategories());
  }

  @Test
  public void testDeserializeFromWALWithMarkedFailedMeasurementOnly()
      throws IllegalPathException, IOException {
    InsertTabletNode insertTabletNode = getInsertTabletNodeWithSchema();
    insertTabletNode.markFailedMeasurement(1);

    byte[] bytes = new byte[insertTabletNode.serializedSize()];
    WALByteBufferForTest walBuffer = new WALByteBufferForTest(ByteBuffer.wrap(bytes));
    insertTabletNode.serializeToWAL(walBuffer);
    Assert.assertFalse(walBuffer.getBuffer().hasRemaining());

    DataInputStream dataInputStream = new DataInputStream(new ByteArrayInputStream(bytes));
    Assert.assertEquals(PlanNodeType.INSERT_TABLET.getNodeType(), dataInputStream.readShort());

    InsertTabletNode tmpNode = InsertTabletNode.deserializeFromWAL(dataInputStream);
    Assert.assertArrayEquals(
        new String[] {"\u6e29\u5ea6", "s3", "s4", "s5"}, tmpNode.getMeasurements());
  }

  @Test
  public void testInitTabletValuesWithAllTypes()
      throws NoSuchMethodException, InvocationTargetException, IllegalAccessException {
    InsertTabletNode insertTabletNode = new InsertTabletNode(new PlanNodeId("1"));
    Method initTabletValuesMethod =
        InsertTabletNode.class.getDeclaredMethod(
            "initTabletValues", int.class, int.class, TSDataType[].class);
    initTabletValuesMethod.setAccessible(true);

    TSDataType[] dataTypes = {
      TSDataType.TEXT, TSDataType.FLOAT, TSDataType.INT32,
      TSDataType.TIMESTAMP, TSDataType.DOUBLE, TSDataType.BOOLEAN
    };

    int columnSize = dataTypes.length;
    int rowSize = 5;

    Object[] values =
        (Object[]) initTabletValuesMethod.invoke(insertTabletNode, columnSize, rowSize, dataTypes);

    // Assert the result
    Assert.assertEquals(columnSize, values.length);

    // Validate each element in the values array
    Assert.assertEquals(Binary[].class, values[0].getClass());
    Assert.assertEquals(float[].class, values[1].getClass());
    Assert.assertEquals(int[].class, values[2].getClass());
    Assert.assertEquals(long[].class, values[3].getClass());
    Assert.assertEquals(double[].class, values[4].getClass());
    Assert.assertEquals(boolean[].class, values[5].getClass());
  }

  private InsertTabletNode getInsertTabletNode() throws IllegalPathException {
    long[] times = new long[] {110L, 111L, 112L, 113L};
    TSDataType[] dataTypes = new TSDataType[5];
    dataTypes[0] = TSDataType.DOUBLE;
    dataTypes[1] = TSDataType.FLOAT;
    dataTypes[2] = TSDataType.INT64;
    dataTypes[3] = TSDataType.INT32;
    dataTypes[4] = TSDataType.BOOLEAN;

    Object[] columns = new Object[5];
    columns[0] = new double[4];
    columns[1] = new float[4];
    columns[2] = new long[4];
    columns[3] = new int[4];
    columns[4] = new boolean[4];

    for (int r = 0; r < 4; r++) {
      ((double[]) columns[0])[r] = 1.0;
      ((float[]) columns[1])[r] = 2;
      ((long[]) columns[2])[r] = 10000;
      ((int[]) columns[3])[r] = 100;
      ((boolean[]) columns[4])[r] = false;
    }

    InsertTabletNode tabletNode =
        new InsertTabletNode(
            new PlanNodeId("plannode 1"),
            new PartialPath("root.isp.d1"),
            false,
            new String[] {"s1", "s2", "s3", "s4", "s5"},
            dataTypes,
            times,
            null,
            columns,
            times.length);

    return tabletNode;
  }

  private InsertTabletNode getInsertTabletNodeWithSchema() throws IllegalPathException {
    long[] times = new long[] {110L, 111L, 112L, 113L};
    TSDataType[] dataTypes = new TSDataType[5];
    dataTypes[0] = TSDataType.DOUBLE;
    dataTypes[1] = TSDataType.FLOAT;
    dataTypes[2] = TSDataType.INT64;
    dataTypes[3] = TSDataType.INT32;
    dataTypes[4] = TSDataType.BOOLEAN;

    Object[] columns = new Object[5];
    columns[0] = new double[4];
    columns[1] = new float[4];
    columns[2] = new long[4];
    columns[3] = new int[4];
    columns[4] = new boolean[4];

    for (int r = 0; r < 4; r++) {
      ((double[]) columns[0])[r] = 1.0;
      ((float[]) columns[1])[r] = 2;
      ((long[]) columns[2])[r] = 10000;
      ((int[]) columns[3])[r] = 100;
      ((boolean[]) columns[4])[r] = false;
    }

    InsertTabletNode insertTabletNode =
        new InsertTabletNode(
            new PlanNodeId("plannode 1"),
            new PartialPath("root.\u6570\u636e\u5e93.d1"),
            false,
            new String[] {"\u6e29\u5ea6", "\u6e7f\u5ea6", "s3", "s4", "s5"},
            dataTypes,
            times,
            null,
            columns,
            times.length);
    insertTabletNode.setMeasurementSchemas(
        new MeasurementSchema[] {
          new MeasurementSchema("\u6e29\u5ea6", TSDataType.DOUBLE),
          new MeasurementSchema("\u6e7f\u5ea6", TSDataType.FLOAT),
          new MeasurementSchema("s3", TSDataType.INT64),
          new MeasurementSchema("s4", TSDataType.INT32),
          new MeasurementSchema("s5", TSDataType.BOOLEAN)
        });

    return insertTabletNode;
  }

  private RelationalInsertTabletNode getRelationalInsertTabletNode(String tableName)
      throws IllegalPathException {
    long[] times = new long[] {110L, 111L, 112L, 113L};
    TSDataType[] dataTypes = new TSDataType[5];
    dataTypes[0] = TSDataType.DOUBLE;
    dataTypes[1] = TSDataType.FLOAT;
    dataTypes[2] = TSDataType.INT64;
    dataTypes[3] = TSDataType.INT32;
    dataTypes[4] = TSDataType.BOOLEAN;

    Object[] columns = new Object[5];
    columns[0] = new double[4];
    columns[1] = new float[4];
    columns[2] = new long[4];
    columns[3] = new int[4];
    columns[4] = new boolean[4];

    for (int r = 0; r < 4; r++) {
      ((double[]) columns[0])[r] = 1.0;
      ((float[]) columns[1])[r] = 2;
      ((long[]) columns[2])[r] = 10000;
      ((int[]) columns[3])[r] = 100;
      ((boolean[]) columns[4])[r] = false;
    }

    RelationalInsertTabletNode tabletNode =
        new RelationalInsertTabletNode(
            new PlanNodeId("plannode 1"),
            new PartialPath(tableName, false),
            false,
            new String[] {"s1", "s2", "s3", "s4", "s5"},
            dataTypes,
            times,
            null,
            columns,
            times.length,
            new TsTableColumnCategory[] {
              TsTableColumnCategory.TAG,
              TsTableColumnCategory.FIELD,
              TsTableColumnCategory.ATTRIBUTE,
              TsTableColumnCategory.TAG,
              TsTableColumnCategory.FIELD
            });

    return tabletNode;
  }

  private RelationalInsertTabletNode getRelationalInsertTabletNodeWithSchema(String tableName) {
    long[] times = new long[] {110L, 111L, 112L, 113L};
    TSDataType[] dataTypes = new TSDataType[5];
    dataTypes[0] = TSDataType.DOUBLE;
    dataTypes[1] = TSDataType.FLOAT;
    dataTypes[2] = TSDataType.INT64;
    dataTypes[3] = TSDataType.INT32;
    dataTypes[4] = TSDataType.BOOLEAN;

    Object[] columns = new Object[5];
    columns[0] = new double[4];
    columns[1] = new float[4];
    columns[2] = new long[4];
    columns[3] = new int[4];
    columns[4] = new boolean[4];

    for (int r = 0; r < 4; r++) {
      ((double[]) columns[0])[r] = 1.0;
      ((float[]) columns[1])[r] = 2;
      ((long[]) columns[2])[r] = 10000;
      ((int[]) columns[3])[r] = 100;
      ((boolean[]) columns[4])[r] = false;
    }

    RelationalInsertTabletNode insertTabletNode =
        new RelationalInsertTabletNode(
            new PlanNodeId("plannode 1"),
            new PartialPath(tableName, false),
            false,
            new String[] {"s1", "s2", "s3", "s4", "s5"},
            dataTypes,
            times,
            null,
            columns,
            times.length,
            new TsTableColumnCategory[] {
              TsTableColumnCategory.TAG,
              TsTableColumnCategory.FIELD,
              TsTableColumnCategory.ATTRIBUTE,
              TsTableColumnCategory.TAG,
              TsTableColumnCategory.FIELD
            });
    insertTabletNode.setMeasurementSchemas(
        new MeasurementSchema[] {
          new MeasurementSchema("s1", TSDataType.DOUBLE),
          new MeasurementSchema("s2", TSDataType.FLOAT),
          new MeasurementSchema("s3", TSDataType.INT64),
          new MeasurementSchema("s4", TSDataType.INT32),
          new MeasurementSchema("s5", TSDataType.BOOLEAN)
        });

    return insertTabletNode;
  }

  @Test
  public void testActiveRowsDetermineHashCode() throws IllegalPathException {
    TSDataType[] types = {
      TSDataType.INT32,
      TSDataType.INT64,
      TSDataType.FLOAT,
      TSDataType.DOUBLE,
      TSDataType.BOOLEAN,
      TSDataType.TEXT,
      TSDataType.STRING,
      TSDataType.BLOB,
      TSDataType.OBJECT,
      TSDataType.DATE,
      TSDataType.TIMESTAMP
    };
    Object[] left = {
      new int[] {1, 2},
      new long[] {1, 2},
      new float[] {Float.NaN, -0.0f, 2},
      new double[] {Double.NaN, -0.0, 2},
      new boolean[] {true, false},
      new Binary[] {new Binary(new byte[] {1}), null},
      new Binary[] {new Binary(new byte[] {1}), null},
      new Binary[] {new Binary(new byte[] {1}), null},
      new Binary[] {new Binary(new byte[] {1}), null},
      new int[] {20260909, 20260910},
      new long[] {1, 2}
    };
    Object[] right = {
      new int[] {1, 99, 0},
      new long[] {1, 99, 0},
      new float[] {Float.intBitsToFloat(0x7fc00001), 0.0f, 99},
      new double[] {Double.longBitsToDouble(0x7ff8000000000001L), 0.0, 99},
      new boolean[] {true, true, true},
      new Binary[] {new Binary(new byte[] {1})},
      new Binary[] {new Binary(new byte[] {1})},
      new Binary[] {new Binary(new byte[] {1})},
      new Binary[] {new Binary(new byte[] {1})},
      new int[] {20260909, 19990101},
      new long[] {1, 99, 0}
    };
    for (int i = 0; i < types.length; i++) {
      InsertTabletNode first = hashTestNode(types[i], left[i]);
      InsertTabletNode second = hashTestNode(types[i], right[i]);
      Assert.assertEquals(first, second);
      Assert.assertEquals(first.hashCode(), second.hashCode());
      Set<InsertTabletNode> nodes = new HashSet<>();
      nodes.add(first);
      Assert.assertTrue(nodes.contains(second));
    }
    Assert.assertNotEquals(
        hashTestNode(TSDataType.FLOAT, new float[] {-0.0f}),
        hashTestNode(TSDataType.FLOAT, new float[] {0.0f}));
  }

  @Test
  public void testVariantRowsDetermineHashCode() throws IllegalPathException {
    final VariantArray leftValues = new VariantArray(2);
    leftValues.setInt(0, 7);
    leftValues.setDouble(1, 2.5);

    final VariantArray rightValues = new VariantArray(4);
    rightValues.setInt(0, 7);
    rightValues.setDouble(1, 2.5);
    rightValues.setBoolean(2, true);

    final InsertTabletNode left = hashTestNode(TSDataType.VARIANT, leftValues, 2);
    final InsertTabletNode right = hashTestNode(TSDataType.VARIANT, rightValues, 2);
    Assert.assertEquals(left, right);
    Assert.assertEquals(left.hashCode(), right.hashCode());

    final Set<InsertTabletNode> nodes = new HashSet<>();
    nodes.add(left);
    Assert.assertTrue(nodes.contains(right));
  }

  private InsertTabletNode hashTestNode(TSDataType type, Object values)
      throws IllegalPathException {
    return hashTestNode(type, values, 1);
  }

  private InsertTabletNode hashTestNode(TSDataType type, Object values, int rowCount)
      throws IllegalPathException {
    return new InsertTabletNode(
        new PlanNodeId("hash"),
        new PartialPath("root.sg.d"),
        false,
        new String[] {"s"},
        new TSDataType[] {type},
        rowCount == 1 ? new long[] {1} : new long[] {1, 2},
        null,
        new Object[] {values},
        rowCount);
  }
}
