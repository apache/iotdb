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

import org.apache.iotdb.commons.audit.AbstractAuditLogger;
import org.apache.iotdb.commons.audit.AuditEventType;
import org.apache.iotdb.commons.audit.AuditLogOperation;
import org.apache.iotdb.commons.audit.IAuditEntity;
import org.apache.iotdb.db.auth.LoginLockManager;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;

import java.util.function.Supplier;

import static org.apache.iotdb.rest.protocol.filter.AuthorizationFilter.authenticate;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class AuthorizationFilterTest {
  private static final long USER_ID = 42L;
  private static final String IP = "192.0.2.1";

  @Test
  public void testLoginAudit() {
    assertLoginAudit(USER_ID, TSStatusCode.SUCCESS_STATUS, true);
    assertLoginAudit(USER_ID, TSStatusCode.WRONG_LOGIN_PASSWORD, false);
    assertLoginAudit(USER_ID, TSStatusCode.USER_LOGIN_LOCKED, false);
    assertLoginAudit(-1L, TSStatusCode.WRONG_LOGIN_PASSWORD, false);
  }

  private static void assertLoginAudit(long userId, TSStatusCode status, boolean success) {
    RecordingAuditLogger logger = new RecordingAuditLogger();
    AuthorizationFilter.auditLogin(logger, userId, "restuser", IP, status);
    assertEquals(1, logger.count);
    assertEquals(userId, logger.event.getUserId());
    assertEquals("restuser", logger.event.getUsername());
    assertEquals(IP, logger.event.getCliHostname());
    assertEquals(AuditEventType.LOGIN, logger.event.getAuditEventType());
    assertEquals(AuditLogOperation.CONTROL, logger.event.getAuditLogOperation());
    assertEquals(success, logger.event.getResult());
    assertTrue(logger.message.contains("REST"));
    assertTrue(logger.message.contains(Integer.toString(status.getStatusCode())));
    assertTrue(logger.message.contains(status.name()));
  }

  private static class RecordingAuditLogger extends AbstractAuditLogger {
    private int count;
    private IAuditEntity event;
    private String message;

    @Override
    public void log(IAuditEntity fields, Supplier<String> log) {
      count++;
      event = fields;
      message = log.get();
    }
  }

  @Test
  public void testSharedLoginLock() {
    LoginLockManager locks = new LoginLockManager(2, 10, 1);
    locks.recordFailure(USER_ID, IP);
    assertEquals(TSStatusCode.SUCCESS_STATUS, authenticate(USER_ID, IP, locks, () -> true));
    assertEquals(TSStatusCode.WRONG_LOGIN_PASSWORD, authenticate(USER_ID, IP, locks, () -> false));
    assertFalse(locks.checkLock(USER_ID, IP));

    locks.recordFailure(USER_ID, IP);
    assertTrue(locks.checkLock(USER_ID, IP));
    assertEquals(
        TSStatusCode.USER_LOGIN_LOCKED,
        authenticate(
            USER_ID,
            IP,
            locks,
            () -> {
              throw new AssertionError("Locked requests must not check credentials");
            }));
    assertEquals(
        TSStatusCode.SUCCESS_STATUS, authenticate(USER_ID, "192.0.2.2", locks, () -> true));
    assertTrue(locks.checkLock(USER_ID, IP));
    locks.unlock(USER_ID, IP);
    assertEquals(TSStatusCode.SUCCESS_STATUS, authenticate(USER_ID, IP, locks, () -> true));
  }

  @Test
  public void testUserLockAcrossAddresses() {
    LoginLockManager locks = new LoginLockManager(-1, 1, 1);
    assertEquals(TSStatusCode.WRONG_LOGIN_PASSWORD, authenticate(USER_ID, IP, locks, () -> false));
    assertEquals(
        TSStatusCode.USER_LOGIN_LOCKED, authenticate(USER_ID, "192.0.2.2", locks, () -> true));
  }

  @Test
  public void testDisabledLoginLock() {
    LoginLockManager locks = new LoginLockManager(-1, -1, 1);
    assertEquals(TSStatusCode.WRONG_LOGIN_PASSWORD, authenticate(USER_ID, IP, locks, () -> false));
    assertEquals(TSStatusCode.SUCCESS_STATUS, authenticate(USER_ID, IP, locks, () -> true));
  }

  @Test
  public void testUnknownUserDoesNotAccumulateFailures() {
    LoginLockManager locks = new LoginLockManager(1, 1, 1);
    assertEquals(TSStatusCode.WRONG_LOGIN_PASSWORD, authenticate(-1, IP, locks, () -> false));
    assertFalse(locks.checkLock(-1, IP));
  }
}
