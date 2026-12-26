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

package org.apache.iotdb.confignode.manager;

import org.apache.iotdb.confignode.persistence.ProcedureInfo;
import org.apache.iotdb.confignode.procedure.Procedure;
import org.apache.iotdb.confignode.procedure.ProcedureExecutor;
import org.apache.iotdb.confignode.procedure.entity.NoopProcedure;
import org.apache.iotdb.confignode.procedure.env.ConfigNodeProcedureEnv;

import org.junit.Test;

import java.util.function.Predicate;

import static org.junit.Assert.assertFalse;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ProcedureManagerRetentionTest {

  private static class RetainingProcedureManager extends ProcedureManager {
    private final Predicate<Procedure<?>> predicate;

    private RetainingProcedureManager(
        final ConfigManager configManager,
        final ProcedureInfo procedureInfo,
        final Predicate<Procedure<?>> predicate) {
      super(configManager, procedureInfo);
      this.predicate = predicate;
    }

    @Override
    protected Predicate<Procedure<?>> getCompletedProcedureRetentionPredicate() {
      return predicate;
    }
  }

  @Test
  public void defaultRetentionPredicateNeverRetainsACompletedProcedure() {
    final ProcedureManager procedureManager =
        new ProcedureManager(mock(ConfigManager.class), mock(ProcedureInfo.class));

    assertFalse(
        procedureManager.getCompletedProcedureRetentionPredicate().test(new NoopProcedure()));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void subclassRetentionPredicateIsPassedWhenCleanerRestarts() {
    final Predicate<Procedure<?>> predicate = procedure -> procedure.getProcId() == 7L;
    final RetainingProcedureManager procedureManager =
        new RetainingProcedureManager(
            mock(ConfigManager.class), mock(ProcedureInfo.class), predicate);
    final ProcedureExecutor<ConfigNodeProcedureEnv> executor = mock(ProcedureExecutor.class);
    when(executor.isRunning()).thenReturn(true);
    procedureManager.setExecutor(executor);

    procedureManager.updateCompletedProcedureCleaner();

    verify(executor).restartCompletedCleaner(anyLong(), anyLong(), same(predicate));
  }
}
