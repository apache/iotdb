/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.rest.protocol.filter;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.db.auth.LoginLockManager;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;

import static org.apache.iotdb.rest.protocol.filter.AuthorizationFilter.authenticate;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class AuthorizationFilterTest {
  private static final long USER_ID = 42L;
  private static final String IP = "192.0.2.1";

  private static final TSStatus SUCCESS = new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
  private static final TSStatus FAILURE =
      new TSStatus(TSStatusCode.WRONG_LOGIN_PASSWORD.getStatusCode());
  private static final TSStatus LOCKED =
      new TSStatus(TSStatusCode.USER_LOGIN_LOCKED.getStatusCode());

  @Test
  public void testBackendFailureRetainsStatusAndCountsLikeSession() {
    LoginLockManager locks = new LoginLockManager(1, 10, 1);
    TSStatus error =
        new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode())
            .setMessage("backend unavailable");
    assertSame(error, authenticate(USER_ID, IP, locks, () -> error));
    assertTrue(locks.checkLock(USER_ID, IP));
  }

  @Test
  public void testSharedLoginLock() {
    LoginLockManager locks = new LoginLockManager(2, 10, 1);
    locks.recordFailure(USER_ID, IP);
    assertEquals(SUCCESS, authenticate(USER_ID, IP, locks, () -> SUCCESS));
    assertEquals(FAILURE, authenticate(USER_ID, IP, locks, () -> FAILURE));
    assertFalse(locks.checkLock(USER_ID, IP));

    locks.recordFailure(USER_ID, IP);
    assertTrue(locks.checkLock(USER_ID, IP));
    assertEquals(
        LOCKED,
        authenticate(
            USER_ID,
            IP,
            locks,
            () -> {
              throw new AssertionError("Locked requests must not check credentials");
            }));
    assertEquals(SUCCESS, authenticate(USER_ID, "192.0.2.2", locks, () -> SUCCESS));
    assertTrue(locks.checkLock(USER_ID, IP));
    locks.unlock(USER_ID, IP);
    assertEquals(SUCCESS, authenticate(USER_ID, IP, locks, () -> SUCCESS));
  }

  @Test
  public void testUserLockAcrossAddresses() {
    LoginLockManager locks = new LoginLockManager(-1, 1, 1);
    assertEquals(FAILURE, authenticate(USER_ID, IP, locks, () -> FAILURE));
    assertEquals(LOCKED, authenticate(USER_ID, "192.0.2.2", locks, () -> SUCCESS));
  }

  @Test
  public void testDisabledLoginLock() {
    LoginLockManager locks = new LoginLockManager(-1, -1, 1);
    assertEquals(FAILURE, authenticate(USER_ID, IP, locks, () -> FAILURE));
    assertEquals(SUCCESS, authenticate(USER_ID, IP, locks, () -> SUCCESS));
  }

  @Test
  public void testUnknownUserDoesNotAccumulateFailures() {
    LoginLockManager locks = new LoginLockManager(1, 1, 1);
    assertEquals(FAILURE, authenticate(-1, IP, locks, () -> FAILURE));
    assertFalse(locks.checkLock(-1, IP));
  }
}
