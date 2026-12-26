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

package org.apache.iotdb.confignode.procedure;

import org.apache.iotdb.commons.utils.TestOnly;
import org.apache.iotdb.confignode.i18n.ProcedureMessages;
import org.apache.iotdb.confignode.procedure.store.IProcedureStore;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/** Internal cleaner that removes the completed procedure results after a TTL. */
public class CompletedProcedureRecycler<Env> extends InternalProcedure<Env> {
  private static final Logger LOG = LoggerFactory.getLogger(CompletedProcedureRecycler.class);
  private static final int DEFAULT_BATCH_SIZE = 8;
  private final long evictTTLInMs;
  private final Map<Long, CompletedProcedureContainer<Env>> completed;
  private final IProcedureStore<Env> store;
  private final Predicate<Procedure<?>> retainPredicate;

  public CompletedProcedureRecycler(
      IProcedureStore<Env> store,
      Map<Long, CompletedProcedureContainer<Env>> completedMap,
      long cleanTimeInterval,
      long evictTTL) {
    this(store, completedMap, cleanTimeInterval, evictTTL, procedure -> false);
  }

  /**
   * @param retainPredicate invoked on the cleaner thread for each expired completed procedure;
   *     returning {@code true} retains the procedure and skips eviction for this round. Must be
   *     thread-safe and must not throw.
   */
  public CompletedProcedureRecycler(
      IProcedureStore<Env> store,
      Map<Long, CompletedProcedureContainer<Env>> completedMap,
      long cleanTimeInterval,
      long evictTTL,
      Predicate<Procedure<?>> retainPredicate) {
    super(TimeUnit.SECONDS.toMillis(cleanTimeInterval));
    this.completed = completedMap;
    this.store = store;
    this.retainPredicate = retainPredicate;
    // evictTTL is configured in seconds, but isExpired compares it against a
    // System.currentTimeMillis() delta, so it must be converted to milliseconds here.
    this.evictTTLInMs = TimeUnit.SECONDS.toMillis(evictTTL);
  }

  @TestOnly
  long getEvictTTLInMs() {
    return evictTTLInMs;
  }

  @Override
  protected void periodicExecute(final Env env) {
    if (completed.isEmpty()) {
      if (LOG.isTraceEnabled()) {
        LOG.trace(ProcedureMessages.LOG_NO_COMPLETED_PROCEDURES_CLEANUP_50434D91);
      }
      return;
    }

    final long[] batchIds = new long[DEFAULT_BATCH_SIZE];
    int batchCount = 0;

    final long now = System.currentTimeMillis();
    final Iterator<Map.Entry<Long, CompletedProcedureContainer<Env>>> it =
        completed.entrySet().iterator();
    while (it.hasNext() && store.isRunning()) {
      final Map.Entry<Long, CompletedProcedureContainer<Env>> entry = it.next();
      final CompletedProcedureContainer<Env> retainer = entry.getValue();
      final Procedure<?> proc = retainer.getProcedure();
      if (retainer.isExpired(now, evictTTLInMs) && !retainPredicate.test(proc)) {
        if (proc instanceof ProcedureWithPendingCleanup) {
          final ProcedureWithPendingCleanup cleanup = (ProcedureWithPendingCleanup) proc;
          if (cleanup.hasPendingCleanup()) {
            cleanup.retryPendingCleanup();
            if (cleanup.hasPendingCleanup()) {
              continue;
            }
          }
        }
        // Failed procedures aren't persisted in WAL.
        batchIds[batchCount++] = entry.getKey();
        if (batchCount == batchIds.length) {
          try {
            store.delete(batchIds, 0, batchCount);
          } catch (Exception e) {
            LOG.error(
                ProcedureMessages.LOG_ERROR_DELETING_COMPLETED_PROCEDURES_ARG_1A3A185E, proc, e);
            // Do not remove from the completed map. Even this procedure may be restored
            // unexpectedly in another new CN leader, we do not need to do anything else since
            // procedures are idempotent.
            continue;
          } finally {
            batchCount = 0;
          }
        }
        it.remove();
        LOG.trace(ProcedureMessages.LOG_EVICT_COMPLETED_ARG_A968A070, proc);
      }
    }
    if (batchCount > 0) {
      try {
        store.delete(batchIds, 0, batchCount);
      } catch (Exception e) {
        // Even this procedure may be restored unexpectedly in another new CN leader, we do not need
        // to do anything else since procedures are idempotent.
        LOG.error(
            ProcedureMessages.LOG_ERROR_DELETING_COMPLETED_PROCEDURES_ARG_1A3A185E, batchIds, e);
      }
    }
  }
}
