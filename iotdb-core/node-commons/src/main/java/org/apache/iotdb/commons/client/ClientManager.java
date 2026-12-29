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

package org.apache.iotdb.commons.client;

import org.apache.iotdb.commons.client.exception.BorrowNullClientManagerException;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.client.factory.AsyncThriftClientFactory;
import org.apache.iotdb.commons.i18n.ClientMessages;
import org.apache.iotdb.commons.utils.TestOnly;

import org.apache.commons.pool2.impl.GenericKeyedObjectPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.function.Function;

public class ClientManager<K, V> implements IClientManager<K, V> {

  private static final Logger LOGGER = LoggerFactory.getLogger(ClientManager.class);

  private final GenericKeyedObjectPool<K, V> pool;

  protected ClientManager(IClientPoolFactory<K, V> factory) {
    pool = factory.createClientPool(this);
  }

  @TestOnly
  public GenericKeyedObjectPool<K, V> getPool() {
    return pool;
  }

  @Override
  public V borrowClient(K node) throws ClientManagerException {
    return borrowClientWithTimeout(node, Long.MAX_VALUE);
  }

  /**
   * Borrows a client for {@code node}. The {@code maxWaitMs} timeout applies only to each wait on
   * the idle queue and is capped by the pool's wait limit, if configured. A non-positive value
   * disables waiting on the idle queue.
   *
   * <p>The total borrow time can be longer. Before the timed poll, Commons Pool may wait for
   * another thread to finish creating a client for the same node, even when {@code maxWaitMs} is
   * zero. Connection setup and socket reads use their configured timeouts.
   */
  public V borrowClientWithTimeout(K node, long maxWaitMs) throws ClientManagerException {
    if (node == null) {
      throw new BorrowNullClientManagerException();
    }
    try {
      if (maxWaitMs == Long.MAX_VALUE) {
        return pool.borrowObject(node);
      }
      maxWaitMs = Math.max(0L, maxWaitMs);
      long poolWaitMs = pool.getMaxWaitDuration().toMillis();
      return pool.borrowObject(node, poolWaitMs < 0 ? maxWaitMs : Math.min(poolWaitMs, maxWaitMs));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new ClientManagerException(e);
    } catch (Exception e) {
      throw new ClientManagerException(e);
    }
  }

  /** Invalidates one borrowed client without affecting the other connections to the node. */
  public void invalidateClient(K node, V client) throws Exception {
    pool.invalidateObject(node, client);
  }

  /**
   * return a client V for node K to the {@link ClientManager}.
   *
   * <p>Note: We do not define this interface in {@link IClientManager} to make you aware that the
   * return of a client is automatic whenever a particular client is used.
   */
  public void returnClient(K node, V client) {
    if (node != null) {
      try {
        pool.returnObject(node, client);
      } catch (Exception e) {
        LOGGER.warn(ClientMessages.RETURN_CLIENT_TO_POOL_FAILED, client, node, e);
      }
    } else if (client instanceof ThriftClient) {
      ((ThriftClient) client).invalidateAll();
      LOGGER.warn(
          ClientMessages.LOG_RETURN_CLIENT_ARG_POOL_FAILED_BECAUSE_NODE_NULL_81511014
              + ClientMessages.LOG_MAY_CAUSE_RESOURCE_LEAK_PLEASE_CHECK_YOUR_CODE_DD730191,
          client);
    }
  }

  /**
   * return a client V for node K to the {@link ClientManager}, and ignore some exception
   *
   * <p>Note: We do not define this interface in {@link IClientManager} to make you aware that the
   * return of a client is automatic whenever a particular client is used.
   */
  public void returnClient(K node, V client, Function<Exception, Boolean> ignoreError) {
    if (node != null) {
      try {
        pool.returnObject(node, client);
      } catch (Exception e) {
        if (!Boolean.TRUE.equals(ignoreError.apply(e))) {
          LOGGER.warn(ClientMessages.RETURN_CLIENT_TO_POOL_FAILED, client, node, e);
        }
      }
    } else if (client instanceof ThriftClient) {
      ((ThriftClient) client).invalidateAll();
      LOGGER.warn(
          ClientMessages.LOG_RETURN_CLIENT_ARG_POOL_FAILED_BECAUSE_NODE_NULL_81511014
              + ClientMessages.LOG_MAY_CAUSE_RESOURCE_LEAK_PLEASE_CHECK_YOUR_CODE_DD730191,
          client);
    }
  }

  @Override
  public void clear(K node) {
    Optional.ofNullable(node)
        .ifPresent(
            x -> {
              try {
                pool.clear(node);
              } catch (Exception e) {
                LOGGER.warn(ClientMessages.CLEAR_CLIENT_POOL_FAILED, node, e);
              }
            });
  }

  @Override
  public void clearAll() {
    pool.clear();
  }

  @Override
  public void close() {
    try {
      pool.close();
      // we need to release tManagers for AsyncThriftClientFactory
      if (pool.getFactory() instanceof AsyncThriftClientFactory) {
        ((AsyncThriftClientFactory<K, V>) pool.getFactory()).close();
      }
    } finally {
      try {
        ClientManagerMetrics.getInstance().unregisterClientManager(pool);
      } catch (RuntimeException e) {
        LOGGER.warn(
            ClientMessages
                .LOG_FAILED_TO_UNREGISTER_CLIENT_POOL_METRICS_WHILE_CLOSING_CLIENT_MANAGER_101A9751,
            e);
      }
    }
  }
}
