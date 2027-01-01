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

package org.apache.iotdb.db.consensus.statemachine.dataregion;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.db.exception.BatchProcessException;
import org.apache.iotdb.db.exception.runtime.TableLostRuntimeException;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.DeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertMultiTabletsNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowsNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowsOfOneDeviceNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalDeleteDataNode;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.rpc.TSStatusCode;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.tsfile.enums.TSDataType;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.ArgumentMatchers.any;

public class DataExecutionVisitorTest {

  private final Logger logger = (Logger) LoggerFactory.getLogger(DataExecutionVisitor.class);
  private ListAppender<ILoggingEvent> appender;

  @Before
  public void setUp() {
    appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
  }

  @After
  public void tearDown() {
    logger.detachAppender(appender);
    appender.stop();
  }

  @Test
  public void testInsertRowsSemanticFailureDoesNotLogStackTrace() throws Exception {
    assertInsertRowsFailureWithoutStackTrace(new SemanticException("injected write failure"));
  }

  @Test
  public void testInsertRowsTableLostFailureDoesNotLogStackTrace() throws Exception {
    assertInsertRowsFailureWithoutStackTrace(
        new TableLostRuntimeException("test_db", "test_table"));
  }

  @Test
  public void testInsertRowsRetryClearsPreviousDiskFullResult() throws Exception {
    final DataRegion dataRegion = Mockito.mock(DataRegion.class);
    final InsertRowNode insertRowNode =
        new InsertRowNode(
            new PlanNodeId("retry-write"),
            new PartialPath("root.sg.device"),
            false,
            new String[] {"s1"},
            new TSDataType[] {TSDataType.INT64},
            1L,
            new Object[] {1L},
            false);
    final InsertRowsNode insertRowsNode =
        new InsertRowsNode(
            new PlanNodeId("retry-write"),
            Collections.singletonList(0),
            Collections.singletonList(insertRowNode));
    final InsertRowNode nextEntry =
        new InsertRowNode(
            new PlanNodeId("next-entry"),
            new PartialPath("root.sg.device"),
            false,
            new String[] {"s1"},
            new TSDataType[] {TSDataType.INT64},
            2L,
            new Object[] {2L},
            false);
    final AtomicInteger attempts = new AtomicInteger();
    final List<String> appliedEntries = new ArrayList<>();
    Mockito.doAnswer(
            invocation -> {
              if (attempts.getAndIncrement() == 0) {
                insertRowsNode
                    .getResults()
                    .put(
                        0,
                        new TSStatus(TSStatusCode.DISK_SPACE_INSUFFICIENT.getStatusCode())
                            .setMessage("injected disk full"));
                throw new BatchProcessException("injected disk full");
              }
              Assert.assertTrue(insertRowsNode.getResults().isEmpty());
              appliedEntries.add("batch");
              return null;
            })
        .when(dataRegion)
        .insert(insertRowsNode);
    Mockito.doAnswer(
            invocation -> {
              appliedEntries.add("next");
              return null;
            })
        .when(dataRegion)
        .insert(nextEntry);

    final DataExecutionVisitor visitor = new DataExecutionVisitor();
    final TSStatus failedStatus = visitor.visitInsertRows(insertRowsNode, dataRegion);
    Assert.assertEquals(
        TSStatusCode.DISK_SPACE_INSUFFICIENT.getStatusCode(), failedStatus.getCode());

    final TSStatus recoveredStatus = visitor.visitInsertRows(insertRowsNode, dataRegion);
    Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), recoveredStatus.getCode());
    Assert.assertEquals(2, attempts.get());

    final TSStatus nextEntryStatus = visitor.visitInsertRow(nextEntry, dataRegion);
    Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), nextEntryStatus.getCode());
    Assert.assertEquals(Arrays.asList("batch", "next"), appliedEntries);
  }

  @Test
  public void testInsertRowsPrefersDiskFullOverNonRetryableFailure() throws Exception {
    final DataRegion dataRegion = Mockito.mock(DataRegion.class);
    final InsertRowsNode insertRowsNode =
        new InsertRowsNode(
            new PlanNodeId("mixed-failure"),
            Arrays.asList(0, 1),
            Arrays.asList(createInsertRow("first-row", 1L), createInsertRow("second-row", 2L)));
    Mockito.doAnswer(
            invocation -> {
              insertRowsNode
                  .getResults()
                  .put(0, new TSStatus(TSStatusCode.OUT_OF_TTL.getStatusCode()));
              insertRowsNode
                  .getResults()
                  .put(1, new TSStatus(TSStatusCode.DISK_SPACE_INSUFFICIENT.getStatusCode()));
              throw new BatchProcessException("injected mixed batch failure");
            })
        .when(dataRegion)
        .insert(insertRowsNode);

    final TSStatus status = new DataExecutionVisitor().visitInsertRows(insertRowsNode, dataRegion);

    Assert.assertEquals(TSStatusCode.DISK_SPACE_INSUFFICIENT.getStatusCode(), status.getCode());
  }

  @Test
  public void testInsertMultiTabletsRetryClearsPreviousDiskFullResult() throws Exception {
    final DataRegion dataRegion = Mockito.mock(DataRegion.class);
    final InsertMultiTabletsNode insertMultiTabletsNode =
        new InsertMultiTabletsNode(
            new PlanNodeId("retry-tablets"),
            Collections.singletonList(0),
            Collections.singletonList(createInsertTablet("retry-tablet", 1L)));
    final AtomicInteger attempts = new AtomicInteger();
    Mockito.doAnswer(
            invocation -> {
              if (attempts.getAndIncrement() == 0) {
                insertMultiTabletsNode
                    .getResults()
                    .put(
                        0,
                        new TSStatus(TSStatusCode.DISK_SPACE_INSUFFICIENT.getStatusCode())
                            .setMessage("injected disk full"));
                throw new BatchProcessException("injected disk full");
              }
              Assert.assertTrue(insertMultiTabletsNode.getResults().isEmpty());
              return null;
            })
        .when(dataRegion)
        .insertTablets(insertMultiTabletsNode);

    final DataExecutionVisitor visitor = new DataExecutionVisitor();
    final TSStatus failedStatus =
        visitor.visitInsertMultiTablets(insertMultiTabletsNode, dataRegion);
    Assert.assertEquals(
        TSStatusCode.DISK_SPACE_INSUFFICIENT.getStatusCode(), failedStatus.getCode());

    final TSStatus recoveredStatus =
        visitor.visitInsertMultiTablets(insertMultiTabletsNode, dataRegion);
    Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), recoveredStatus.getCode());
    Assert.assertEquals(2, attempts.get());
  }

  @Test
  public void testInsertRowsOfOneDeviceRetryClearsPreviousDiskFullResult() throws Exception {
    final DataRegion dataRegion = Mockito.mock(DataRegion.class);
    final InsertRowsOfOneDeviceNode insertRowsOfOneDeviceNode =
        new InsertRowsOfOneDeviceNode(
            new PlanNodeId("retry-rows-one-device"),
            Collections.singletonList(0),
            Collections.singletonList(createInsertRow("retry-row", 1L)));
    final AtomicInteger attempts = new AtomicInteger();
    Mockito.doAnswer(
            invocation -> {
              if (attempts.getAndIncrement() == 0) {
                insertRowsOfOneDeviceNode
                    .getResults()
                    .put(
                        0,
                        new TSStatus(TSStatusCode.DISK_SPACE_INSUFFICIENT.getStatusCode())
                            .setMessage("injected disk full"));
                throw new BatchProcessException("injected disk full");
              }
              Assert.assertTrue(insertRowsOfOneDeviceNode.getResults().isEmpty());
              return null;
            })
        .when(dataRegion)
        .insert(insertRowsOfOneDeviceNode);

    final DataExecutionVisitor visitor = new DataExecutionVisitor();
    final TSStatus failedStatus =
        visitor.visitInsertRowsOfOneDevice(insertRowsOfOneDeviceNode, dataRegion);
    Assert.assertEquals(
        TSStatusCode.DISK_SPACE_INSUFFICIENT.getStatusCode(), failedStatus.getCode());

    final TSStatus recoveredStatus =
        visitor.visitInsertRowsOfOneDevice(insertRowsOfOneDeviceNode, dataRegion);
    Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), recoveredStatus.getCode());
    Assert.assertEquals(2, attempts.get());
  }

  private static InsertRowNode createInsertRow(String planNodeId, long time)
      throws IllegalPathException {
    return new InsertRowNode(
        new PlanNodeId(planNodeId),
        new PartialPath("root.sg.device"),
        false,
        new String[] {"s1"},
        new TSDataType[] {TSDataType.INT64},
        time,
        new Object[] {time},
        false);
  }

  private static InsertTabletNode createInsertTablet(String planNodeId, long time)
      throws IllegalPathException {
    return new InsertTabletNode(
        new PlanNodeId(planNodeId),
        new PartialPath("root.sg.device"),
        false,
        new String[] {"s1"},
        new TSDataType[] {TSDataType.INT64},
        new long[] {time},
        null,
        new Object[] {new long[] {time}},
        1);
  }

  @Test
  public void testInsertRowSemanticFailureReturnsStatus() throws Exception {
    assertInsertRowFailureReturnsStatus(new SemanticException("injected write failure"));
  }

  @Test
  public void testInsertRowTableLostFailureReturnsStatus() throws Exception {
    assertInsertRowFailureReturnsStatus(new TableLostRuntimeException("test_db", "test_table"));
  }

  @Test
  public void testInsertTabletSemanticFailureReturnsStatus() throws Exception {
    assertInsertTabletFailureReturnsStatus(new SemanticException("injected write failure"));
  }

  @Test
  public void testInsertTabletTableLostFailureReturnsStatus() throws Exception {
    assertInsertTabletFailureReturnsStatus(new TableLostRuntimeException("test_db", "test_table"));
  }

  @Test
  public void testInsertMultiTabletsSemanticFailureReturnsStatus() throws Exception {
    assertInsertMultiTabletsFailureReturnsStatus(new SemanticException("injected write failure"));
  }

  @Test
  public void testInsertMultiTabletsTableLostFailureReturnsStatus() throws Exception {
    assertInsertMultiTabletsFailureReturnsStatus(
        new TableLostRuntimeException("test_db", "test_table"));
  }

  @Test
  public void testInsertRowsOfOneDeviceSemanticFailureReturnsStatus() throws Exception {
    assertInsertRowsOfOneDeviceFailureReturnsStatus(
        new SemanticException("injected write failure"));
  }

  @Test
  public void testInsertRowsOfOneDeviceTableLostFailureReturnsStatus() throws Exception {
    assertInsertRowsOfOneDeviceFailureReturnsStatus(
        new TableLostRuntimeException("test_db", "test_table"));
  }

  private void assertInsertRowFailureReturnsStatus(final IoTDBRuntimeException failure)
      throws Exception {
    final DataRegion dataRegion = Mockito.mock(DataRegion.class);
    Mockito.doThrow(failure).when(dataRegion).insert(any(InsertRowNode.class));
    final InsertRowNode insertRowNode =
        new InsertRowNode(
            new PlanNodeId("write-log-test"),
            new PartialPath("root.sg.device"),
            false,
            new String[] {"s1"},
            new TSDataType[] {TSDataType.INT64},
            1L,
            new Object[] {1L},
            false);

    final TSStatus status = new DataExecutionVisitor().visitInsertRow(insertRowNode, dataRegion);

    Assert.assertEquals(failure.getErrorCode(), status.getCode());
    Assert.assertEquals(failure.getMessage(), status.getMessage());
  }

  private void assertInsertTabletFailureReturnsStatus(final IoTDBRuntimeException failure)
      throws Exception {
    final DataRegion dataRegion = Mockito.mock(DataRegion.class);
    Mockito.doThrow(failure).when(dataRegion).insertTablet(any(InsertTabletNode.class));
    final InsertTabletNode insertTabletNode = new InsertTabletNode(new PlanNodeId("tablet-test"));

    final TSStatus status =
        new DataExecutionVisitor().visitInsertTablet(insertTabletNode, dataRegion);

    Assert.assertEquals(failure.getErrorCode(), status.getCode());
    Assert.assertEquals(failure.getMessage(), status.getMessage());
  }

  private void assertInsertMultiTabletsFailureReturnsStatus(final IoTDBRuntimeException failure)
      throws Exception {
    final DataRegion dataRegion = Mockito.mock(DataRegion.class);
    Mockito.doThrow(failure).when(dataRegion).insertTablets(any(InsertMultiTabletsNode.class));
    final InsertMultiTabletsNode insertMultiTabletsNode =
        new InsertMultiTabletsNode(new PlanNodeId("multi-tablets-test"));

    final TSStatus status =
        new DataExecutionVisitor().visitInsertMultiTablets(insertMultiTabletsNode, dataRegion);

    Assert.assertEquals(failure.getErrorCode(), status.getCode());
    Assert.assertEquals(failure.getMessage(), status.getMessage());
  }

  private void assertInsertRowsOfOneDeviceFailureReturnsStatus(final IoTDBRuntimeException failure)
      throws Exception {
    final DataRegion dataRegion = Mockito.mock(DataRegion.class);
    Mockito.doThrow(failure).when(dataRegion).insert(any(InsertRowsOfOneDeviceNode.class));
    final InsertRowsOfOneDeviceNode insertRowsOfOneDeviceNode =
        new InsertRowsOfOneDeviceNode(new PlanNodeId("rows-one-device-test"));

    final TSStatus status =
        new DataExecutionVisitor()
            .visitInsertRowsOfOneDevice(insertRowsOfOneDeviceNode, dataRegion);

    Assert.assertEquals(failure.getErrorCode(), status.getCode());
    Assert.assertEquals(failure.getMessage(), status.getMessage());
  }

  private void assertInsertRowsFailureWithoutStackTrace(final IoTDBRuntimeException failure)
      throws Exception {
    final DataRegion dataRegion = Mockito.mock(DataRegion.class);
    Mockito.doThrow(failure).when(dataRegion).insert(any(InsertRowsNode.class));

    final InsertRowNode insertRowNode =
        new InsertRowNode(
            new PlanNodeId("write-log-test"),
            new PartialPath("root.sg.device"),
            false,
            new String[] {"s1"},
            new TSDataType[] {TSDataType.INT64},
            1L,
            new Object[] {1L},
            false);
    final InsertRowsNode insertRowsNode =
        new InsertRowsNode(
            new PlanNodeId("write-log-test"),
            Collections.singletonList(0),
            Collections.singletonList(insertRowNode));

    final TSStatus status = new DataExecutionVisitor().visitInsertRows(insertRowsNode, dataRegion);

    Assert.assertEquals(failure.getErrorCode(), status.getCode());
    Assert.assertEquals(failure.getMessage(), status.getMessage());
    Assert.assertEquals(1, appender.list.size());
    Assert.assertTrue(appender.list.get(0).getFormattedMessage().contains(failure.getMessage()));
    Assert.assertNull(appender.list.get(0).getThrowableProxy());
  }

  @Test
  public void testTreeDeleteFailureReturnsMessage() throws Exception {
    final DataRegion dataRegion = Mockito.mock(DataRegion.class);
    Mockito.when(dataRegion.getDatabaseName()).thenReturn("root.sg");
    final DeleteDataNode node = createDeleteDataNode("root.sg.device.s1");
    final IOException failure = new IOException("injected tree delete failure");
    Mockito.doThrow(failure)
        .when(dataRegion)
        .deleteByDevice(any(MeasurementPath.class), any(), any());

    final TSStatus status = new DataExecutionVisitor().visitDeleteData(node, dataRegion);

    Assert.assertEquals(TSStatusCode.WRITE_PROCESS_ERROR.getStatusCode(), status.getCode());
    Assert.assertEquals(failure.getMessage(), status.getMessage());
    Assert.assertEquals(1, appender.list.size());
    Assert.assertNotNull(appender.list.get(0).getThrowableProxy());
    Assert.assertEquals(
        failure.getClass().getName(), appender.list.get(0).getThrowableProxy().getClassName());
    Mockito.verify(dataRegion).writeUnlock();
  }

  @Test
  public void testTreeDeleteIllegalPathDoesNotLogStackTrace() throws Exception {
    final DataRegion dataRegion = Mockito.mock(DataRegion.class);
    Mockito.when(dataRegion.getDatabaseName()).thenReturn("root..sg");
    final DeleteDataNode node = createDeleteDataNode("root.sg.device.s1");
    final IllegalPathException failure = new IllegalPathException("root..sg.**");

    final TSStatus status = new DataExecutionVisitor().visitDeleteData(node, dataRegion);

    Assert.assertEquals(TSStatusCode.WRITE_PROCESS_ERROR.getStatusCode(), status.getCode());
    Assert.assertEquals(failure.getMessage(), status.getMessage());
    Assert.assertEquals(1, appender.list.size());
    Assert.assertTrue(appender.list.get(0).getFormattedMessage().contains(failure.getMessage()));
    Assert.assertNull(appender.list.get(0).getThrowableProxy());
    Mockito.verify(dataRegion).writeUnlock();
    Mockito.verify(dataRegion, Mockito.never())
        .deleteByDevice(any(MeasurementPath.class), any(), any());
  }

  @Test
  public void testDirectTreeDeleteFailureReturnsMessage() throws Exception {
    final DataRegion dataRegion = Mockito.mock(DataRegion.class);
    Mockito.when(dataRegion.getDatabaseName()).thenReturn("root.sg");
    final DeleteDataNode node = createDeleteDataNode("root.sg.**");
    final IOException failure = new IOException("injected direct delete failure");
    Mockito.doThrow(failure)
        .when(dataRegion)
        .deleteDataDirectly(any(MeasurementPath.class), any(), any());

    final TSStatus status = new DataExecutionVisitor().visitDeleteData(node, dataRegion);

    Assert.assertEquals(TSStatusCode.WRITE_PROCESS_ERROR.getStatusCode(), status.getCode());
    Assert.assertEquals(failure.getMessage(), status.getMessage());
    Mockito.verify(dataRegion).writeUnlock();
  }

  @Test
  public void testTableDeleteFailureReturnsMessage() throws Exception {
    final DataRegion dataRegion = Mockito.mock(DataRegion.class);
    final RelationalDeleteDataNode node =
        new RelationalDeleteDataNode(
            new PlanNodeId("delete-error-test"), Collections.emptyList(), "test_db");
    final IOException failure = new IOException("injected table delete failure");
    Mockito.doThrow(failure).when(dataRegion).deleteByTable(node);

    final TSStatus status = new DataExecutionVisitor().visitDeleteData(node, dataRegion);

    Assert.assertEquals(TSStatusCode.WRITE_PROCESS_ERROR.getStatusCode(), status.getCode());
    Assert.assertEquals(failure.getMessage(), status.getMessage());
  }

  private DeleteDataNode createDeleteDataNode(final String path) throws IllegalPathException {
    return new DeleteDataNode(
        new PlanNodeId("delete-error-test"),
        Collections.singletonList(new MeasurementPath(path)),
        Long.MIN_VALUE,
        Long.MAX_VALUE);
  }
}
