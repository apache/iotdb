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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.rpc;

import org.apache.tsfile.block.column.Column;
import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.block.column.RunLengthEncodedColumn;
import org.apache.tsfile.read.common.block.column.VariantColumnBuilder;
import org.apache.tsfile.read.common.type.Type;
import org.apache.tsfile.read.common.type.UnknownType;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BytesUtils;
import org.apache.tsfile.utils.DateUtils;
import org.apache.tsfile.utils.TsPrimitiveType;
import org.apache.tsfile.write.UnSupportedDataTypeException;
import org.junit.Assert;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.time.ZoneId;
import java.util.Arrays;

public class IoTDBJDBCDataSetTest {

  @Test
  public void testInitializeValueBuffersUsesDataTypeInterfaces() {
    byte[][] buffers =
        IoTDBJDBCDataSet.initializeValueBuffers(
            Arrays.asList(
                TSDataType.BOOLEAN,
                TSDataType.INT32,
                TSDataType.INT64,
                TSDataType.FLOAT,
                TSDataType.DOUBLE,
                TSDataType.DATE,
                TSDataType.TIMESTAMP,
                TSDataType.TEXT,
                TSDataType.STRING,
                TSDataType.BLOB,
                TSDataType.OBJECT));

    Assert.assertEquals(Byte.BYTES, buffers[0].length);
    Assert.assertEquals(Integer.BYTES, buffers[1].length);
    Assert.assertEquals(Long.BYTES, buffers[2].length);
    Assert.assertEquals(Float.BYTES, buffers[3].length);
    Assert.assertEquals(Double.BYTES, buffers[4].length);
    Assert.assertEquals(Integer.BYTES, buffers[5].length);
    Assert.assertEquals(Long.BYTES, buffers[6].length);
    Assert.assertNull(buffers[7]);
    Assert.assertNull(buffers[8]);
    Assert.assertNull(buffers[9]);
    Assert.assertNull(buffers[10]);
  }

  @Test
  public void testInitializeValueBuffersRejectsInternalTypes() {
    assertUnsupported(TSDataType.UNKNOWN);
    assertUnsupported(TSDataType.VECTOR);
  }

  @Test
  public void testJdbcValueReadersUseTypeServices() {
    Assert.assertEquals(
        "42",
        TypeServices.JDBC_STRING_READER_SERVICE
            .call(Type.fromTsDataType(TSDataType.INT32))
            .apply(BytesUtils.intToBytes(42)));
    Assert.assertEquals(
        42,
        TypeServices.JDBC_OBJECT_READER_SERVICE
            .call(Type.fromTsDataType(TSDataType.INT32))
            .apply(BytesUtils.intToBytes(42)));

    byte[] binary = new byte[] {1, 2, 3};
    Assert.assertEquals(
        new Binary(binary),
        TypeServices.JDBC_OBJECT_READER_SERVICE
            .call(Type.fromTsDataType(TSDataType.BLOB))
            .apply(binary));

    Assert.assertNull(
        TypeServices.JDBC_STRING_READER_SERVICE.call(UnknownType.UNKNOWN).apply(new byte[0]));
    Assert.assertNull(
        TypeServices.JDBC_OBJECT_READER_SERVICE.call(UnknownType.UNKNOWN).apply(new byte[0]));
  }

  @Test
  public void testRpcValueReadersUseTypeServices() {
    Type intType = Type.fromTsDataType(TSDataType.INT32);
    Column intColumn = intType.createColumnBuilder(1).writeInt(42).build();
    Assert.assertEquals(42, readRpcObject(intType, intColumn, 1_000));
    Assert.assertEquals("42", readRpcString(intType, intColumn));

    Type textType = Type.fromTsDataType(TSDataType.TEXT);
    Column textColumn =
        textType
            .createColumnBuilder(1)
            .writeBinary(new Binary("text", TSFileConfig.STRING_CHARSET))
            .build();
    Assert.assertEquals("text", readRpcObject(textType, textColumn, 1_000));
    Assert.assertEquals("text", readRpcString(textType, textColumn));

    Type timestampType = Type.fromTsDataType(TSDataType.TIMESTAMP);
    Column timestampColumn = timestampType.createColumnBuilder(1).writeLong(1_234_567).build();
    Assert.assertEquals(
        RpcUtils.convertToTimestamp(1_234_567, 1_000_000),
        readRpcObject(timestampType, timestampColumn, 1_000_000));
    Assert.assertEquals("1234567", readRpcString(timestampType, timestampColumn));

    Type dateType = Type.fromTsDataType(TSDataType.DATE);
    Column dateColumn = dateType.createColumnBuilder(1).writeInt(20240801).build();
    Assert.assertEquals(DateUtils.formatDate(20240801), readRpcObject(dateType, dateColumn, 1_000));
    Assert.assertEquals(DateUtils.formatDate(20240801), readRpcString(dateType, dateColumn));

    byte[] blob = new byte[] {1, 2, 3};
    Type blobType = Type.fromTsDataType(TSDataType.BLOB);
    Column blobColumn = blobType.createColumnBuilder(1).writeBinary(new Binary(blob)).build();
    Assert.assertEquals(
        BytesUtils.parseBlobByteArrayToString(blob), readRpcObject(blobType, blobColumn, 1_000));
    Assert.assertEquals(
        BytesUtils.parseBlobByteArrayToString(blob), readRpcString(blobType, blobColumn));

    byte[] object = ByteBuffer.allocate(16).putLong(0).putLong(42).array();
    Type objectType = Type.fromTsDataType(TSDataType.OBJECT);
    Column objectColumn = objectType.createColumnBuilder(1).writeBinary(new Binary(object)).build();
    Assert.assertEquals(
        BytesUtils.parseObjectByteArrayToString(object),
        readRpcObject(objectType, objectColumn, 1_000));
    Assert.assertEquals(
        BytesUtils.parseObjectByteArrayToString(object), readRpcString(objectType, objectColumn));

    Type variantType = Type.fromTsDataType(TSDataType.VARIANT);
    Column variantColumn =
        variantType
            .createColumnBuilder(1)
            .writeTsPrimitiveType(TsPrimitiveType.getByType(TSDataType.INT32, 42))
            .build();
    Assert.assertEquals(
        TsPrimitiveType.getByType(TSDataType.INT32, 42),
        readRpcObject(variantType, variantColumn, 1_000));
    Assert.assertEquals("42", readRpcString(variantType, variantColumn));

    Column doubleVariantColumn =
        variantType
            .createColumnBuilder(1)
            .writeTsPrimitiveType(TsPrimitiveType.getByType(TSDataType.DOUBLE, 2.5))
            .build();
    Assert.assertEquals("2.5", readRpcString(variantType, doubleVariantColumn));

    Column textVariantColumn =
        variantType
            .createColumnBuilder(1)
            .writeTsPrimitiveType(
                TsPrimitiveType.getByType(
                    TSDataType.TEXT, new Binary("variant", TSFileConfig.STRING_CHARSET)))
            .build();
    Assert.assertEquals("variant", readRpcString(variantType, textVariantColumn));

    Column blobVariantColumn =
        variantType
            .createColumnBuilder(1)
            .writeTsPrimitiveType(
                TsPrimitiveType.getByType(TSDataType.BLOB, new Binary(new byte[] {1, 2, 3})))
            .build();
    Assert.assertEquals(
        BytesUtils.parseBlobByteArrayToString(new byte[] {1, 2, 3}),
        readRpcString(variantType, blobVariantColumn));

    Assert.assertNull(
        TypeServices.RPC_OBJECT_READER_SERVICE
            .call(UnknownType.UNKNOWN)
            .read(UnknownType.UNKNOWN, null, 0, 1_000));
    Assert.assertNull(
        TypeServices.RPC_STRING_READER_SERVICE
            .call(UnknownType.UNKNOWN)
            .read(UnknownType.UNKNOWN, null, 0, "long", "ms", ZoneId.of("UTC")));
  }

  @Test
  public void testRpcVariantReadersDispatchToRowType() {
    // rows: INT32 8, TEXT 'abcdefgh', INT64 42, DOUBLE 1.5, TIMESTAMP 1234567, DATE 20240801
    VariantColumnBuilder builder = new VariantColumnBuilder(null, 6);
    builder.writeInt(8);
    builder.writeBinary(TSDataType.TEXT, new Binary("abcdefgh", TSFileConfig.STRING_CHARSET));
    builder.writeLong(42L);
    builder.writeDouble(1.5);
    builder.writeLong(TSDataType.TIMESTAMP, 1_234_567L);
    builder.writeInt(TSDataType.DATE, 20240801);
    Column variant = builder.build();
    Type variantType = Type.fromTsDataType(TSDataType.VARIANT);

    // INT32 row returns the raw typed value, not a decoded OBJECT file reference
    Assert.assertEquals(
        TsPrimitiveType.getByType(TSDataType.INT32, 8),
        readRpcObjectAt(variantType, variant, 0, 1_000));
    Assert.assertEquals("8", readRpcStringAt(variantType, variant, 0));
    // TEXT row returns the raw typed value, not parsed as an OBJECT header
    Assert.assertEquals(
        TsPrimitiveType.getByType(
            TSDataType.TEXT, new Binary("abcdefgh", TSFileConfig.STRING_CHARSET)),
        readRpcObjectAt(variantType, variant, 1, 1_000));
    Assert.assertEquals("abcdefgh", readRpcStringAt(variantType, variant, 1));
    Assert.assertEquals(
        TsPrimitiveType.getByType(TSDataType.INT64, 42L),
        readRpcObjectAt(variantType, variant, 2, 1_000));
    Assert.assertEquals("42", readRpcStringAt(variantType, variant, 2));
    Assert.assertEquals(
        TsPrimitiveType.getByType(TSDataType.DOUBLE, 1.5),
        readRpcObjectAt(variantType, variant, 3, 1_000));
    Assert.assertEquals("1.5", readRpcStringAt(variantType, variant, 3));
    Assert.assertEquals(
        TsPrimitiveType.getByType(TSDataType.TIMESTAMP, 1_234_567L),
        readRpcObjectAt(variantType, variant, 4, 1_000_000));
    Assert.assertEquals(
        TsPrimitiveType.getByType(TSDataType.DATE, 20240801),
        readRpcObjectAt(variantType, variant, 5, 1_000));
    Assert.assertEquals(DateUtils.formatDate(20240801), readRpcStringAt(variantType, variant, 5));
  }

  @Test
  public void testRpcVariantReadersSupportRleWrappedColumn() {
    // FILL METHOD CONSTANT produces a RunLengthEncodedColumn wrapping a single-row VariantColumn
    Column single = new VariantColumnBuilder(null, 1).writeInt(8).build();
    Column wrapped = new RunLengthEncodedColumn(single, 3);
    Type variantType = Type.fromTsDataType(TSDataType.VARIANT);

    Assert.assertEquals(
        TsPrimitiveType.getByType(TSDataType.INT32, 8),
        readRpcObjectAt(variantType, wrapped, 2, 1_000));
    Assert.assertEquals("8", readRpcStringAt(variantType, wrapped, 2));
  }

  private static Object readRpcObjectAt(Type type, Column column, int position, int timeFactor) {
    return TypeServices.RPC_OBJECT_READER_SERVICE
        .call(type)
        .read(type, column, position, timeFactor);
  }

  private static String readRpcStringAt(Type type, Column column, int position) {
    return TypeServices.RPC_STRING_READER_SERVICE
        .call(type)
        .read(type, column, position, "long", "ms", ZoneId.of("UTC"));
  }

  private static Object readRpcObject(Type type, Column column, int timeFactor) {
    return TypeServices.RPC_OBJECT_READER_SERVICE.call(type).read(type, column, 0, timeFactor);
  }

  private static String readRpcString(Type type, Column column) {
    return TypeServices.RPC_STRING_READER_SERVICE
        .call(type)
        .read(type, column, 0, "long", "ms", ZoneId.of("UTC"));
  }

  private static void assertUnsupported(TSDataType dataType) {
    UnSupportedDataTypeException exception =
        Assert.assertThrows(
            UnSupportedDataTypeException.class,
            () -> IoTDBJDBCDataSet.initializeValueBuffers(Arrays.asList(dataType)));
    Assert.assertTrue(
        exception
            .getMessage()
            .endsWith(String.format(IoTDBJDBCDataSet.DATA_TYPE_NOT_SUPPORTED, dataType)));
  }
}
