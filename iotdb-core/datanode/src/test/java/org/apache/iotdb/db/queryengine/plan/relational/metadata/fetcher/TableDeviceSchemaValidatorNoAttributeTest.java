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

package org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.queryengine.plan.relational.sql.ast.Statement;
import org.apache.iotdb.commons.schema.column.ColumnHeader;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.column.FieldColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TagColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TimeColumnSchema;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.common.header.DatasetHeader;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.execution.ExecutionResult;
import org.apache.iotdb.db.queryengine.plan.execution.IQueryExecution;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.ITableDeviceSchemaValidation;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.Metadata;
import org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.cache.TableDeviceSchemaCache;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.CreateOrUpdateDevice;
import org.apache.iotdb.db.queryengine.plan.relational.sql.ast.FetchDevice;
import org.apache.iotdb.db.queryengine.plan.relational.sql.parser.SqlParser;
import org.apache.iotdb.db.schemaengine.table.DataNodeTableCache;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.common.block.TsBlockBuilder;
import org.apache.tsfile.utils.Binary;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.apache.iotdb.db.queryengine.plan.relational.metadata.fetcher.TableDeviceSchemaFetcher.convertTagValuesToDeviceID;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;

@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@RunWith(PowerMockRunner.class)
@PrepareForTest({Coordinator.class, SessionManager.class})
public class TableDeviceSchemaValidatorNoAttributeTest {

  private static final String DATABASE = "schema_validator_no_attribute_test";
  private static final String TABLE = "devices";
  private static int previousDataNodeId;

  @BeforeClass
  public static void setUp() {
    previousDataNodeId = IoTDBDescriptor.getInstance().getConfig().getDataNodeId();
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(0);
  }

  @AfterClass
  public static void tearDown() {
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(previousDataNodeId);
  }

  // Fetch only existing devices and create only devices absent from the fetched schema.
  @Test
  public void testColdDevicesFetchBeforeCreatingMissingDevices() throws Exception {
    mockStatic(Coordinator.class);
    mockStatic(SessionManager.class);

    final Coordinator coordinator = mock(Coordinator.class);
    when(Coordinator.getInstance()).thenReturn(coordinator);
    final SessionManager sessionManager = mock(SessionManager.class);
    when(SessionManager.getInstance()).thenReturn(sessionManager);
    Mockito.when(sessionManager.getCurrSession()).thenReturn(null);
    Mockito.when(sessionManager.requestQueryId()).thenReturn(1L);
    Mockito.when(sessionManager.getSessionInfo(any())).thenReturn(null);
    final IQueryExecution queryExecution = mock(IQueryExecution.class);
    Mockito.when(coordinator.getQueryExecution(1L)).thenReturn(queryExecution);
    Mockito.when(queryExecution.hasNextResult()).thenReturn(true, false);
    Mockito.when(queryExecution.getDatasetHeader())
        .thenReturn(
            new DatasetHeader(
                Collections.singletonList(new ColumnHeader("tag", TSDataType.STRING)), true));
    final TsBlockBuilder tsBlockBuilder =
        new TsBlockBuilder(Collections.singletonList(TSDataType.STRING));
    tsBlockBuilder.getTimeColumnBuilder().writeLong(1L);
    tsBlockBuilder
        .getColumnBuilder(0)
        .writeBinary(new Binary("device_0", TSFileConfig.STRING_CHARSET));
    tsBlockBuilder.declarePosition();
    Mockito.when(queryExecution.getBatchResult()).thenReturn(Optional.of(tsBlockBuilder.build()));
    Mockito.when(
            coordinator.executeForTableModel(
                any(Statement.class),
                any(SqlParser.class),
                isNull(),
                anyLong(),
                isNull(),
                anyString(),
                any(Metadata.class),
                anyLong(),
                anyBoolean(),
                anyBoolean()))
        .thenReturn(
            new ExecutionResult(
                new QueryId("schema_validator_no_attribute_test"),
                new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode())));

    final TsTable table = new TsTable(TABLE);
    table.addColumnSchema(new TagColumnSchema("tag", TSDataType.STRING));
    table.addColumnSchema(new TimeColumnSchema("time", TSDataType.INT64));
    table.addColumnSchema(
        new FieldColumnSchema("value", TSDataType.INT32, TSEncoding.RLE, CompressionType.GZIP));
    DataNodeTableCache.getInstance().preUpdateTable(DATABASE, table, null);
    DataNodeTableCache.getInstance().commitUpdateTable(DATABASE, TABLE, null, null);

    final List<Object[]> deviceIds =
        Arrays.asList(new String[] {"device_0"}, new String[] {"device_1"});
    final ITableDeviceSchemaValidation schemaValidation =
        new ITableDeviceSchemaValidation() {
          @Override
          public String getDatabase() {
            return DATABASE;
          }

          @Override
          public String getTableName() {
            return TABLE;
          }

          @Override
          public List<Object[]> getDeviceIdList() {
            return deviceIds;
          }

          @Override
          public List<String> getAttributeColumnNameList() {
            return Collections.emptyList();
          }

          @Override
          public List<Object[]> getAttributeValueList() {
            return Arrays.asList(new Object[0], new Object[0]);
          }
        };

    try {
      TableDeviceSchemaValidator.getInstance().validateDeviceSchema(schemaValidation, null);
      TableDeviceSchemaValidator.getInstance().validateDeviceSchema(schemaValidation, null);

      final IDeviceID existingDevice = convertTagValuesToDeviceID(TABLE, new String[] {"device_0"});
      final IDeviceID missingDevice = convertTagValuesToDeviceID(TABLE, new String[] {"device_1"});
      Assert.assertEquals(
          Collections.emptyMap(),
          TableDeviceSchemaCache.getInstance().getDeviceAttribute(DATABASE, existingDevice, false));
      Assert.assertEquals(
          Collections.emptyMap(),
          TableDeviceSchemaCache.getInstance().getDeviceAttribute(DATABASE, missingDevice, false));
      final ArgumentCaptor<Statement> statementCaptor = ArgumentCaptor.forClass(Statement.class);
      verify(coordinator, times(2))
          .executeForTableModel(
              statementCaptor.capture(),
              any(SqlParser.class),
              isNull(),
              anyLong(),
              isNull(),
              anyString(),
              any(Metadata.class),
              anyLong(),
              anyBoolean(),
              anyBoolean());
      Assert.assertTrue(statementCaptor.getAllValues().get(0) instanceof FetchDevice);
      Assert.assertTrue(statementCaptor.getAllValues().get(1) instanceof CreateOrUpdateDevice);
      final List<Object[]> fetchedDeviceIds =
          ((FetchDevice) statementCaptor.getAllValues().get(0)).getDeviceIdList();
      Assert.assertEquals(2, fetchedDeviceIds.size());
      Assert.assertArrayEquals(new String[] {"device_0"}, fetchedDeviceIds.get(0));
      Assert.assertArrayEquals(new String[] {"device_1"}, fetchedDeviceIds.get(1));
      Assert.assertArrayEquals(
          new String[] {"device_1"},
          ((CreateOrUpdateDevice) statementCaptor.getAllValues().get(1)).getDeviceIdList().get(0));
    } finally {
      TableDeviceSchemaCache.getInstance().invalidateAll();
      DataNodeTableCache.getInstance().invalid(DATABASE);
    }
  }
}
