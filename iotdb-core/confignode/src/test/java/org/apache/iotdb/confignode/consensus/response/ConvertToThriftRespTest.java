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

package org.apache.iotdb.confignode.consensus.response;

import org.apache.iotdb.common.rpc.thrift.FunctionType;
import org.apache.iotdb.common.rpc.thrift.Model;
import org.apache.iotdb.common.rpc.thrift.TDataNodeLocation;
import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.schema.table.TsTable;
import org.apache.iotdb.commons.schema.table.TsTableInternalRPCUtil;
import org.apache.iotdb.commons.schema.table.column.FieldColumnSchema;
import org.apache.iotdb.commons.schema.table.column.TsTableColumnSchema;
import org.apache.iotdb.commons.trigger.TriggerInformation;
import org.apache.iotdb.commons.udf.UDFInformation;
import org.apache.iotdb.commons.udf.UDFType;
import org.apache.iotdb.confignode.consensus.response.function.FunctionTableResp;
import org.apache.iotdb.confignode.consensus.response.table.DescTableResp;
import org.apache.iotdb.confignode.consensus.response.trigger.TransferringTriggersResp;
import org.apache.iotdb.confignode.consensus.response.trigger.TriggerLocationResp;
import org.apache.iotdb.confignode.consensus.response.trigger.TriggerTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TDescTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetLocationForTriggerResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetTriggerTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TGetUDFTableResp;
import org.apache.iotdb.confignode.rpc.thrift.TTriggerState;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.trigger.api.enums.FailureStrategy;
import org.apache.iotdb.trigger.api.enums.TriggerEvent;

import org.apache.ratis.thirdparty.com.google.common.collect.ImmutableList;
import org.apache.tsfile.enums.TSDataType;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class ConvertToThriftRespTest {
  @Test
  public void convertFunctionRespTest() throws IOException {
    FunctionTableResp functionTableResp =
        new FunctionTableResp(
            new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
            ImmutableList.of(
                new UDFInformation(
                    "test1",
                    "test1",
                    UDFType.of(Model.TREE, FunctionType.NONE, true),
                    true,
                    "test1.jar",
                    "12345"),
                new UDFInformation(
                    "test2",
                    "test2",
                    UDFType.of(Model.TREE, FunctionType.NONE, true),
                    true,
                    "test2.jar",
                    "12342")));
    TGetUDFTableResp tGetUDFTableResp = functionTableResp.convertToThriftResponse();
    Assert.assertEquals(functionTableResp.getStatus(), tGetUDFTableResp.status);
    Assert.assertEquals(
        functionTableResp.getUdfInformation().get(0),
        UDFInformation.deserialize(tGetUDFTableResp.allUDFInformation.get(0)));
    Assert.assertEquals(
        functionTableResp.getUdfInformation().get(1),
        UDFInformation.deserialize(tGetUDFTableResp.allUDFInformation.get(1)));
  }

  @Test
  public void convertTriggerRespTest() throws IOException, IllegalPathException {
    TransferringTriggersResp transferringTriggersResp =
        new TransferringTriggersResp(ImmutableList.of("123", "234"));
    Assert.assertEquals(
        ImmutableList.of("123", "234"), transferringTriggersResp.getTransferringTriggers());

    TriggerLocationResp triggerLocationResp =
        new TriggerLocationResp(
            new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
            new TDataNodeLocation(
                10000,
                new TEndPoint("127.0.0.1", 6600),
                new TEndPoint("127.0.0.1", 7700),
                new TEndPoint("127.0.0.1", 8800),
                new TEndPoint("127.0.0.1", 9900),
                new TEndPoint("127.0.0.1", 11000)));
    TGetLocationForTriggerResp tGetLocationForTriggerResp =
        triggerLocationResp.convertToThriftResponse();
    Assert.assertEquals(triggerLocationResp.getStatus(), tGetLocationForTriggerResp.status);
    Assert.assertEquals(
        triggerLocationResp.getDataNodeLocation(), tGetLocationForTriggerResp.dataNodeLocation);

    TriggerTableResp triggerTableResp =
        new TriggerTableResp(
            new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
            ImmutableList.of(
                new TriggerInformation(
                    new PartialPath("root.test.**"),
                    "test1",
                    "test1.class",
                    true,
                    "test1.jar",
                    null,
                    TriggerEvent.AFTER_INSERT,
                    TTriggerState.INACTIVE,
                    false,
                    null,
                    FailureStrategy.OPTIMISTIC,
                    "testMD5test")));
    TGetTriggerTableResp tGetTriggerTableResp = triggerTableResp.convertToThriftResponse();
    Assert.assertEquals(triggerTableResp.getStatus(), tGetTriggerTableResp.status);
    Assert.assertEquals(
        triggerTableResp.getAllTriggerInformation().get(0),
        TriggerInformation.deserialize(tGetTriggerTableResp.allTriggerInformation.get(0)));
  }

  @Test
  public void convertJarRespTest() throws IOException {
    FunctionTableResp functionTableResp =
        new FunctionTableResp(
            new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
            ImmutableList.of(
                new UDFInformation(
                    "test1",
                    "test1",
                    UDFType.of(Model.TREE, FunctionType.NONE, true),
                    true,
                    "test1.jar",
                    "12345"),
                new UDFInformation(
                    "test2",
                    "test2",
                    UDFType.of(Model.TREE, FunctionType.NONE, true),
                    true,
                    "test2.jar",
                    "12342")));
    TGetUDFTableResp tGetUDFTableResp = functionTableResp.convertToThriftResponse();
    Assert.assertEquals(functionTableResp.getStatus(), tGetUDFTableResp.status);
    Assert.assertEquals(
        functionTableResp.getUdfInformation().get(0),
        UDFInformation.deserialize(tGetUDFTableResp.allUDFInformation.get(0)));
    Assert.assertEquals(
        functionTableResp.getUdfInformation().get(1),
        UDFInformation.deserialize(tGetUDFTableResp.allUDFInformation.get(1)));
  }

  @Test
  public void convertDescTableRespSnapshotsMutableSchema() {
    final TsTable table = new TsTable("table");
    table.addColumnSchema(new FieldColumnSchema("field", TSDataType.INT32));
    final Set<String> preDeletedColumns = new HashSet<>();
    preDeletedColumns.add("field");
    final Map<String, TSDataType> preAlteredColumns = new HashMap<>();
    preAlteredColumns.put("field", TSDataType.DOUBLE);

    final DescTableResp descTableResp =
        new DescTableResp(
            new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
            table,
            preDeletedColumns,
            preAlteredColumns);

    table.removeColumnSchema("field");
    preDeletedColumns.clear();
    preAlteredColumns.clear();

    final TDescTableResp thriftResp = descTableResp.convertToTDescTableResp();
    final TsTable tableSnapshot =
        TsTableInternalRPCUtil.deserializeSingleTsTable(thriftResp.getTableInfo());
    Assert.assertEquals(TSDataType.INT32, tableSnapshot.getColumnSchema("field").getDataType());
    Assert.assertEquals(Collections.singleton("field"), thriftResp.getPreDeletedColumns());
    Assert.assertEquals(
        Byte.valueOf(TSDataType.DOUBLE.serialize()),
        thriftResp.getPreAlteredColumns().get("field"));
  }

  @Test
  public void convertDescTableRespWaitsForConcurrentSchemaMutation() throws Exception {
    final CountDownLatch copyStarted = new CountDownLatch(1);
    final CountDownLatch continueCopy = new CountDownLatch(1);
    final CountDownLatch mutationStarted = new CountDownLatch(1);
    final AtomicReference<Thread> mutationThread = new AtomicReference<>();
    final TsTable table = new TsTable("table");
    table.addColumnSchema(new BlockingFieldColumnSchema(copyStarted, continueCopy));
    final ExecutorService executor = Executors.newFixedThreadPool(2);

    try {
      final Future<DescTableResp> responseFuture =
          executor.submit(
              () ->
                  new DescTableResp(
                      new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()),
                      table,
                      null,
                      null));
      Assert.assertTrue(copyStarted.await(5, TimeUnit.SECONDS));

      final Future<?> mutationFuture =
          executor.submit(
              () -> {
                mutationThread.set(Thread.currentThread());
                mutationStarted.countDown();
                table.removeColumnSchema("field");
              });
      Assert.assertTrue(mutationStarted.await(5, TimeUnit.SECONDS));
      final long mutationWaitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (!mutationFuture.isDone()
          && mutationThread.get().getState() != Thread.State.WAITING
          && System.nanoTime() < mutationWaitDeadline) {
        Thread.yield();
      }
      Assert.assertFalse(mutationFuture.isDone());
      Assert.assertEquals(Thread.State.WAITING, mutationThread.get().getState());

      continueCopy.countDown();
      final TDescTableResp thriftResp =
          responseFuture.get(5, TimeUnit.SECONDS).convertToTDescTableResp();
      mutationFuture.get(5, TimeUnit.SECONDS);

      final TsTable tableSnapshot =
          TsTableInternalRPCUtil.deserializeSingleTsTable(thriftResp.getTableInfo());
      Assert.assertNotNull(tableSnapshot.getColumnSchema("field"));
      Assert.assertNull(table.getColumnSchema("field"));
    } finally {
      continueCopy.countDown();
      executor.shutdownNow();
    }
  }

  private static class BlockingFieldColumnSchema extends FieldColumnSchema {
    private final CountDownLatch copyStarted;
    private final CountDownLatch continueCopy;

    private BlockingFieldColumnSchema(
        final CountDownLatch copyStarted, final CountDownLatch continueCopy) {
      super("field", TSDataType.INT32);
      this.copyStarted = copyStarted;
      this.continueCopy = continueCopy;
    }

    @Override
    public TsTableColumnSchema copy() {
      copyStarted.countDown();
      try {
        if (!continueCopy.await(5, TimeUnit.SECONDS)) {
          throw new IllegalStateException("Timed out waiting to finish the schema copy");
        }
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
      return super.copy();
    }
  }
}
