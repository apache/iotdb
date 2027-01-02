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
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iotdb.db.queryengine.plan.execution.config.sys;

import org.apache.iotdb.db.queryengine.plan.execution.config.ConfigTaskResult;
import org.apache.iotdb.db.queryengine.plan.execution.config.IConfigTask;
import org.apache.iotdb.db.queryengine.plan.execution.config.TreeConfigTaskVisitor;
import org.apache.iotdb.db.queryengine.plan.execution.config.executor.IConfigTaskExecutor;
import org.apache.iotdb.db.queryengine.plan.statement.sys.ShowDeleteTimeSeriesProgressStatement;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.SettableFuture;
import org.junit.Test;

import static org.junit.Assert.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ShowDeleteTimeSeriesProgressTaskTest {

  @Test
  public void testDefaultConstructorPassesNoProcedureId() throws Exception {
    final IConfigTaskExecutor executor = mock(IConfigTaskExecutor.class);
    final SettableFuture<ConfigTaskResult> future = SettableFuture.create();
    when(executor.showDeleteTimeSeriesProgress((Long) null)).thenReturn(future);

    assertSame(future, new ShowDeleteTimeSeriesProgressTask().execute(executor));

    verify(executor).showDeleteTimeSeriesProgress((Long) null);
  }

  @Test
  public void testTreeConfigTaskVisitorPassesProcedureId() throws Exception {
    final IConfigTaskExecutor executor = mock(IConfigTaskExecutor.class);
    final SettableFuture<ConfigTaskResult> future = SettableFuture.create();
    when(executor.showDeleteTimeSeriesProgress(42L)).thenReturn(future);
    final ShowDeleteTimeSeriesProgressStatement statement =
        new ShowDeleteTimeSeriesProgressStatement();
    statement.setProcedureId(42L);

    final IConfigTask task =
        new TreeConfigTaskVisitor().visitShowDeleteTimeSeriesProgress(statement, null);

    assertSame(future, task.execute(executor));

    verify(executor).showDeleteTimeSeriesProgress(42L);
  }
}
