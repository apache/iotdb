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

package org.apache.iotdb.db.queryengine.execution.operator.process.function;

import org.apache.iotdb.calc.execution.operator.Operator;
import org.apache.iotdb.calc.execution.operator.process.function.TableFunctionOperator;
import org.apache.iotdb.commons.queryengine.plan.relational.function.AsyncTableFunctionDataProcessor;
import org.apache.iotdb.udf.api.IoTDBLocal;
import org.apache.iotdb.udf.api.relational.access.Record;
import org.apache.iotdb.udf.api.relational.table.processor.TableFunctionDataProcessor;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.ListenableFuture;
import org.apache.ratis.thirdparty.com.google.common.util.concurrent.SettableFuture;
import org.apache.tsfile.block.column.ColumnBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

public class TableFunctionAsyncFinishTest {
  private static final long QUERY_DEADLINE_MILLIS = 1234567L;
  private final IoTDBLocal local = mock(IoTDBLocal.class);

  private static class Processor implements AsyncTableFunctionDataProcessor {
    final SettableFuture<Void> future = SettableFuture.create();
    int submissions;
    boolean destroyed;
    long deadlineMillis;

    @Override
    public void process(Record record, List<ColumnBuilder> builders, ColumnBuilder index) {}

    @Override
    public void setQueryDeadline(long deadlineMillis) {
      this.deadlineMillis = deadlineMillis;
    }

    @Override
    public ListenableFuture<?> finishAsync(List<ColumnBuilder> builders, ColumnBuilder index) {
      submissions++;
      return future;
    }

    @Override
    public void beforeDestroy() {
      destroyed = true;
    }
  }

  private TableFunctionOperator operator(TableFunctionDataProcessor processor) throws Exception {
    TableFunctionOperator operator =
        new TableFunctionOperator(
            null,
            null,
            mock(Operator.class),
            Collections.emptyList(),
            Collections.singletonList(TSDataType.DOUBLE),
            1,
            Collections.emptyList(),
            Collections.emptyList(),
            false,
            Collections.emptyList(),
            false,
            local,
            QUERY_DEADLINE_MILLIS);
    Field field = TableFunctionOperator.class.getDeclaredField("processor");
    field.setAccessible(true);
    field.set(operator, processor);
    return operator;
  }

  private boolean finish(TableFunctionOperator operator) throws Exception {
    Method method =
        TableFunctionOperator.class.getDeclaredMethod(
            "finishProcessor", List.class, ColumnBuilder.class);
    method.setAccessible(true);
    return (boolean) method.invoke(operator, Collections.emptyList(), null);
  }

  @Test
  public void pendingFinishReleasesWorkerAndSubmitsOnlyOnce() throws Exception {
    Processor processor = new Processor();
    TableFunctionOperator operator = operator(processor);
    assertFalse(finish(operator));
    assertSame(processor.future, operator.isBlocked());
    assertEquals(QUERY_DEADLINE_MILLIS, processor.deadlineMillis);
    assertFalse(finish(operator));
    assertEquals(1, processor.submissions);
    processor.future.set(null);
    assertTrue(finish(operator));
  }

  @Test
  public void finishFailureReachesQuery() throws Exception {
    Processor processor = new Processor();
    TableFunctionOperator operator = operator(processor);
    assertFalse(finish(operator));
    processor.future.setException(new IllegalArgumentException("invalid model input"));
    try {
      finish(operator);
      fail("Expected query failure");
    } catch (InvocationTargetException e) {
      assertTrue(e.getCause() instanceof ExecutionException);
      assertEquals("invalid model input", e.getCause().getCause().getMessage());
    }
  }

  @Test
  public void closeCancelsPendingFinishAndDestroysProcessor() throws Exception {
    Processor processor = new Processor();
    TableFunctionOperator operator = operator(processor);
    assertFalse(finish(operator));
    operator.close();
    assertTrue(processor.future.isCancelled());
    assertTrue(processor.destroyed);
    verify(local).close();
  }

  @Test
  public void existingSynchronousProcessorIsUnchanged() throws Exception {
    int[] finishes = {0};
    TableFunctionDataProcessor processor =
        new TableFunctionDataProcessor() {
          public void process(Record record, List<ColumnBuilder> builders, ColumnBuilder index) {}

          @Override
          public void finish(
              List<ColumnBuilder> builders, ColumnBuilder index, IoTDBLocal context) {
            assertSame(local, context);
            finishes[0]++;
          }
        };
    assertTrue(finish(operator(processor)));
    assertEquals(1, finishes[0]);
  }
}
