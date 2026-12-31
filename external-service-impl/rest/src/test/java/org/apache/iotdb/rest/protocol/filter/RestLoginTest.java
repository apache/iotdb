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
import org.apache.iotdb.commons.audit.AbstractAuditLogger;
import org.apache.iotdb.commons.audit.AuditEventType;
import org.apache.iotdb.commons.audit.AuditLogOperation;
import org.apache.iotdb.commons.audit.IAuditEntity;
import org.apache.iotdb.commons.auth.entity.User;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.exception.MetadataLeaseFencedException;
import org.apache.iotdb.commons.exception.MetadataLeaseFencedException.LeaseFencedRetryPolicy;
import org.apache.iotdb.commons.utils.AuthUtils;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.auth.LoginLockManager;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.protocol.session.ClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.db.queryengine.plan.relational.security.AccessControl;
import org.apache.iotdb.db.schemaengine.lease.MetadataLeaseManager;
import org.apache.iotdb.rest.protocol.model.ExecutionStatus;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Test;
import org.junit.runner.JUnitCore;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Base64;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.apache.iotdb.rpc.TSStatusCode.EXECUTE_STATEMENT_ERROR;
import static org.apache.iotdb.rpc.TSStatusCode.SUCCESS_STATUS;
import static org.apache.iotdb.rpc.TSStatusCode.USER_LOGIN_LOCKED;
import static org.apache.iotdb.rpc.TSStatusCode.WRONG_LOGIN_PASSWORD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class RestLoginTest {
  private static final long USER_ID = 42L;
  private static final String USERNAME = "restcheck";
  private static final String PASSWORD = "Test!Lock2026";
  private static final InetAddress ADDRESS = InetAddress.getLoopbackAddress();

  @Test
  public void testRestAndSessionLogin() throws Exception {
    // The shared lock manager reads its thresholds only once. Isolate it from other tests.
    ProcessBuilder builder =
        new ProcessBuilder(
            Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
            JUnitCore.class.getName(),
            LoginScenario.class.getName());
    builder
        .environment()
        .put(
            "CLASSPATH",
            System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")));
    Path output = Files.createTempFile("rest-login-", ".log");
    try {
      Process process = builder.redirectErrorStream(true).redirectOutput(output.toFile()).start();
      try {
        assertTrue("Login check timed out", process.waitFor(60, TimeUnit.SECONDS));
        assertEquals(Files.readString(output), 0, process.exitValue());
      } finally {
        if (process.isAlive()) {
          process.destroyForcibly().waitFor();
        }
      }
    } finally {
      Files.deleteIfExists(output);
    }
  }

  public static class LoginScenario {
    @Test
    public void verifySharedLoginPolicy() throws Exception {
      IoTDBDescriptor.getInstance().getConfig().setFailedLoginAttempts(2);
      AuthorityChecker.getAuthorityFetcher()
          .getAuthorCache()
          .putUserCache(USERNAME, new User(USERNAME, AuthUtils.encryptPassword(PASSWORD), USER_ID));

      assertSession("wrong", WRONG_LOGIN_PASSWORD);
      assertRest(PASSWORD, SUCCESS_STATUS, SUCCESS_STATUS);
      assertRest("wrong", WRONG_LOGIN_PASSWORD, WRONG_LOGIN_PASSWORD);
      assertSession("wrong", WRONG_LOGIN_PASSWORD);
      assertRest(PASSWORD, USER_LOGIN_LOCKED, USER_LOGIN_LOCKED);
      assertSession(PASSWORD, USER_LOGIN_LOCKED);
      LoginLockManager.getInstance().unlock(USER_ID, null);
      assertRest(PASSWORD, SUCCESS_STATUS, SUCCESS_STATUS);

      AuthorityChecker.getAuthorityFetcher()
          .getAuthorCache()
          .putUserCache(USERNAME, new User(USERNAME, AuthUtils.encryptPassword(PASSWORD), -1L));
      assertRest("wrong", WRONG_LOGIN_PASSWORD, WRONG_LOGIN_PASSWORD, -1L);
      AuthorityChecker.getAuthorityFetcher()
          .getAuthorCache()
          .putUserCache(USERNAME, new User(USERNAME, AuthUtils.encryptPassword(PASSWORD), USER_ID));

      verifyFencedLoginAudit();

      AuthorityChecker.setAccessControl(
          proxy(
              AccessControl.class,
              (p, method, arguments) ->
                  new TSStatus(EXECUTE_STATEMENT_ERROR.getStatusCode())
                      .setMessage("backend unavailable")));
      assertRest(PASSWORD, WRONG_LOGIN_PASSWORD, EXECUTE_STATEMENT_ERROR);
      assertSession(PASSWORD, EXECUTE_STATEMENT_ERROR);
      assertRest(PASSWORD, USER_LOGIN_LOCKED, USER_LOGIN_LOCKED);
    }
  }

  private static void verifyFencedLoginAudit() throws Exception {
    MetadataLeaseManager lease = MetadataLeaseManager.getInstance();
    try {
      lease.recoveryLeaseForTest(false);
      Method checkLeaseStatus = MetadataLeaseManager.class.getDeclaredMethod("checkLeaseStatus");
      checkLeaseStatus.setAccessible(true);
      checkLeaseStatus.invoke(lease);
      assertTrue(lease.isFenced());
      assertFencedLogin(-1L);
    } finally {
      lease.recoveryLeaseForTest(true);
    }

    MetadataLeaseFencedException failure =
        new MetadataLeaseFencedException(
            "lease fenced during credential check", LeaseFencedRetryPolicy.RETRY_UNTIL_SUCCESS);
    AccessControl original = AuthorityChecker.getAccessControl();
    try {
      AuthorityChecker.setAccessControl(
          proxy(
              AccessControl.class,
              (p, method, args) -> {
                throw failure;
              }));
      assertSame(failure, assertFencedLogin(USER_ID));
      RuntimeException auditFailure = new IllegalStateException("audit sink unavailable");
      RecordingAuditLogger failingLogger =
          new RecordingAuditLogger() {
            @Override
            public void log(IAuditEntity fields, Supplier<String> log) {
              super.log(fields, log);
              throw auditFailure;
            }
          };
      assertSame(failure, assertFencedLogin(USER_ID, failingLogger));
      assertSame(auditFailure, failure.getSuppressed()[0]);
      assertFalse(LoginLockManager.getInstance().checkLock(USER_ID, ADDRESS.getHostAddress()));
    } finally {
      AuthorityChecker.setAccessControl(original);
    }
  }

  private static MetadataLeaseFencedException assertFencedLogin(long userId) throws Exception {
    return assertFencedLogin(userId, new RecordingAuditLogger());
  }

  private static MetadataLeaseFencedException assertFencedLogin(
      long userId, RecordingAuditLogger logger) throws Exception {
    AuthorizationFilter filter = newFilter(logger);
    AtomicReference<Response> aborted = new AtomicReference<>();
    AtomicReference<Object> securityContext = new AtomicReference<>();
    String header = authorizationHeader(PASSWORD);
    ContainerRequestContext request = newRequest(header, aborted, securityContext);
    MetadataLeaseFencedException failure =
        assertThrows(MetadataLeaseFencedException.class, () -> filter.filter(request));
    assertNull(aborted.get());
    assertNull(securityContext.get());
    assertEquals(
        TSStatusCode.METADATA_LEASE_FENCED_RETRY_REQUIRED.getStatusCode(), failure.getErrorCode());
    assertAudit(
        logger, userId, TSStatusCode.METADATA_LEASE_FENCED_RETRY_REQUIRED, PASSWORD, header);
    assertFalse(logger.message.contains(failure.getMessage()));
    return failure;
  }

  private static void assertSession(String password, TSStatusCode expected) throws Exception {
    try (Socket socket =
        new Socket() {
          @Override
          public InetAddress getInetAddress() {
            return ADDRESS;
          }
        }) {
      TSStatus status =
          SessionManager.getInstance()
              .login(
                  new ClientSession(socket),
                  USERNAME,
                  password,
                  "UTC",
                  SessionManager.CURRENT_RPC_VERSION,
                  IoTDBConstant.ClientVersion.V_1_0);
      assertEquals(expected.getStatusCode(), status.getCode());
    }
  }

  private static void assertRest(String password, TSStatusCode expected, TSStatusCode audited)
      throws Exception {
    assertRest(password, expected, audited, USER_ID);
  }

  private static void assertRest(
      String password, TSStatusCode expected, TSStatusCode audited, long userId) throws Exception {
    RecordingAuditLogger logger = new RecordingAuditLogger();
    AuthorizationFilter filter = newFilter(logger);
    String header = authorizationHeader(password);
    AtomicReference<Response> aborted = new AtomicReference<>();
    AtomicReference<Object> securityContext = new AtomicReference<>();
    ContainerRequestContext request = newRequest(header, aborted, securityContext);
    try {
      filter.filter(request);
      if (expected == SUCCESS_STATUS) {
        assertNull(aborted.get());
        assertNotNull(securityContext.get());
      } else {
        assertNull(securityContext.get());
        Response response = aborted.get();
        assertEquals(401, response.getStatus());
        ExecutionStatus status = (ExecutionStatus) response.getEntity();
        assertEquals(expected.getStatusCode(), status.getCode().intValue());
        assertEquals(expected.name(), status.getMessage());
      }
    } finally {
      filter.filter(request, null);
    }
    assertAudit(logger, userId, audited, password, header);
  }

  private static AuthorizationFilter newFilter(RecordingAuditLogger logger) {
    return new AuthorizationFilter(
        logger, proxy(HttpServletRequest.class, (p, method, args) -> ADDRESS.getHostAddress()));
  }

  private static String authorizationHeader(String password) {
    return "Basic "
        + Base64.getEncoder()
            .encodeToString((USERNAME + ":" + password).getBytes(StandardCharsets.UTF_8));
  }

  private static ContainerRequestContext newRequest(
      String header, AtomicReference<Response> aborted, AtomicReference<Object> securityContext) {
    return proxy(
        ContainerRequestContext.class,
        (p, method, args) -> {
          switch (method.getName()) {
            case "getUriInfo":
              return proxy(UriInfo.class, (uri, getter, params) -> "rest/v2/query");
            case "getMethod":
              return "POST";
            case "getHeaderString":
              return "authorization".equals(args[0]) ? header : null;
            case "abortWith":
              aborted.set((Response) args[0]);
              return null;
            case "setSecurityContext":
              securityContext.set(args[0]);
              return null;
            default:
              throw new AssertionError(method);
          }
        });
  }

  private static void assertAudit(
      RecordingAuditLogger logger,
      long userId,
      TSStatusCode audited,
      String password,
      String header) {
    assertEquals(1, logger.count);
    assertEquals(userId, logger.event.getUserId());
    assertEquals(USERNAME, logger.event.getUsername());
    assertEquals(ADDRESS.getHostAddress(), logger.event.getCliHostname());
    assertEquals(AuditEventType.LOGIN, logger.event.getAuditEventType());
    assertEquals(AuditLogOperation.CONTROL, logger.event.getAuditLogOperation());
    assertEquals(audited == SUCCESS_STATUS, logger.event.getResult());
    assertTrue(logger.message.contains("REST"));
    assertTrue(logger.message.contains(Integer.toString(audited.getStatusCode())));
    assertTrue(logger.message.contains(audited.name()));
    assertFalse(logger.message.contains(password));
    assertFalse(logger.message.contains(header));
  }

  private static <T> T proxy(Class<T> type, InvocationHandler handler) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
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
}
