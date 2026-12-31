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
import org.apache.iotdb.commons.audit.AuditLogFields;
import org.apache.iotdb.commons.audit.AuditLogOperation;
import org.apache.iotdb.commons.auth.AuthException;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.db.audit.DNAuditLogger;
import org.apache.iotdb.db.auth.AuthorityChecker;
import org.apache.iotdb.db.auth.LoginLockManager;
import org.apache.iotdb.db.conf.rest.IoTDBRestServiceConfig;
import org.apache.iotdb.db.conf.rest.IoTDBRestServiceDescriptor;
import org.apache.iotdb.db.protocol.session.RestClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.rest.i18n.RestMessages;
import org.apache.iotdb.rest.protocol.model.ExecutionStatus;
import org.apache.iotdb.rpc.TSStatusCode;

import jakarta.servlet.annotation.WebFilter;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerRequestFilter;
import jakarta.ws.rs.container.ContainerResponseContext;
import jakarta.ws.rs.container.ContainerResponseFilter;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;
import jakarta.ws.rs.ext.Provider;

import java.io.IOException;
import java.time.DateTimeException;
import java.time.ZoneId;
import java.util.Base64;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Supplier;

@WebFilter("/*")
@Provider
public class AuthorizationFilter implements ContainerRequestFilter, ContainerResponseFilter {

  IoTDBRestServiceConfig config = IoTDBRestServiceDescriptor.getInstance().getConfig();

  private static final SessionManager SESSION_MANAGER = SessionManager.getInstance();

  @Context private HttpServletRequest servletRequest;

  private final AbstractAuditLogger auditLogger;

  public AuthorizationFilter() throws AuthException {
    this(DNAuditLogger.getInstance(), null);
  }

  AuthorizationFilter(AbstractAuditLogger auditLogger, HttpServletRequest servletRequest) {
    this.auditLogger = auditLogger;
    this.servletRequest = servletRequest;
  }

  @Override
  public void filter(ContainerRequestContext containerRequestContext) throws IOException {
    String requestPath = containerRequestContext.getUriInfo().getPath();

    if ("OPTIONS".equals(containerRequestContext.getMethod()) || "ping".equals(requestPath)) {
      return;
    } else if (isOpenApiPath(requestPath)) {
      if (config.isEnableSwagger()) {
        return;
      }
      Response resp =
          Response.status(Status.NOT_FOUND).type(MediaType.APPLICATION_JSON).entity("").build();
      containerRequestContext.abortWith(resp);
      return;
    }

    String authorizationHeader = containerRequestContext.getHeaderString("authorization");
    if (authorizationHeader == null) {
      Response resp =
          Response.status(Status.UNAUTHORIZED)
              .type(MediaType.APPLICATION_JSON)
              .entity(
                  new ExecutionStatus()
                      .code(TSStatusCode.INIT_AUTH_ERROR.getStatusCode())
                      .message(TSStatusCode.INIT_AUTH_ERROR.name()))
              .build();
      containerRequestContext.abortWith(resp);
      return;
    }
    String clientAddress = servletRequest == null ? "" : servletRequest.getRemoteAddr();
    User user = checkLogin(containerRequestContext, authorizationHeader, clientAddress);
    if (user == null) {
      return;
    }

    ZoneId zoneId = resolveTimeZone(containerRequestContext);
    if (zoneId == null) {
      return;
    }

    String sessionid = UUID.randomUUID().toString();
    if (SESSION_MANAGER.getCurrSession() == null) {
      RestClientSession restClientSession =
          new RestClientSession(sessionid, servletRequest == null ? sessionid : clientAddress);
      restClientSession.setUsername(user.getUsername());
      SESSION_MANAGER.registerSession(restClientSession);
      SESSION_MANAGER.supplySession(
          SESSION_MANAGER.getCurrSession(),
          user.getUserId(),
          user.getUsername(),
          zoneId,
          IoTDBConstant.ClientVersion.V_1_0);
    }
    BasicSecurityContext basicSecurityContext =
        new BasicSecurityContext(
            user, IoTDBRestServiceDescriptor.getInstance().getConfig().isEnableHttps());
    containerRequestContext.setSecurityContext(basicSecurityContext);
  }

  private User checkLogin(
      ContainerRequestContext containerRequestContext,
      String authorizationHeader,
      String clientAddress) {

    byte[] decodedBytes = Base64.getDecoder().decode(authorizationHeader.replace("Basic ", ""));
    String decoded = new String(decodedBytes);

    // todo: support special chars in username and password
    String[] split = decoded.split(":");
    if (split.length != 2) {
      Response resp =
          Response.status(Status.BAD_REQUEST)
              .type(MediaType.APPLICATION_JSON)
              .entity(
                  new ExecutionStatus()
                      .code(TSStatusCode.ILLEGAL_PARAMETER.getStatusCode())
                      .message(
                          RestMessages.EXCEPTION_ILLEGAL_FORMAT_OF_AUTHORIZATION_HEADER_D34F8A26))
              .build();
      containerRequestContext.abortWith(resp);
      return null;
    }

    User user = new User();
    user.setUsername(split[0]);
    user.setPassword(split[1]);
    final TSStatus status;
    try {
      user.setUserId(AuthorityChecker.getUserId(split[0]).orElse(-1L));
      status =
          authenticate(
              user.getUserId(),
              clientAddress,
              LoginLockManager.getInstance(),
              () -> AuthorityChecker.checkUser(user.getUsername(), user.getPassword()));
    } catch (IoTDBRuntimeException failure) {
      // User lookup can fail before the user ID is known. Preserve the original retry policy.
      try {
        auditLogin(user.getUserId(), user.getUsername(), clientAddress, failure.getErrorCode());
      } catch (RuntimeException auditFailure) {
        if (auditFailure != failure) {
          failure.addSuppressed(auditFailure);
        }
      }
      throw failure;
    }
    auditLogin(user.getUserId(), user.getUsername(), clientAddress, status.getCode());
    if (status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      // Keep backend diagnostics internal and preserve the REST authentication contract.
      TSStatusCode publicStatus =
          status.getCode() == TSStatusCode.USER_LOGIN_LOCKED.getStatusCode()
              ? TSStatusCode.USER_LOGIN_LOCKED
              : TSStatusCode.WRONG_LOGIN_PASSWORD;
      Response resp =
          Response.status(Status.UNAUTHORIZED)
              .type(MediaType.APPLICATION_JSON)
              .entity(
                  new ExecutionStatus()
                      .code(publicStatus.getStatusCode())
                      .message(publicStatus.name()))
              .build();
      containerRequestContext.abortWith(resp);
      return null;
    }
    return user;
  }

  private void auditLogin(long userId, String username, String clientAddress, int code) {
    auditLogger.log(
        new AuditLogFields(
            userId,
            username,
            clientAddress,
            AuditEventType.LOGIN,
            AuditLogOperation.CONTROL,
            code == TSStatusCode.SUCCESS_STATUS.getStatusCode()),
        () -> {
          TSStatusCode status = TSStatusCode.representOf(code);
          return String.format(
              RestMessages.LOG_REST_LOGIN_FOR_USER_ARG_ID_ARG_RETURNED_ARG_ARG_0016B875,
              username,
              userId,
              code,
              status == null ? "?" : status.name());
        });
  }

  static TSStatus authenticate(
      long userId,
      String clientAddress,
      LoginLockManager locks,
      Supplier<TSStatus> checkCredentials) {
    // Unknown users share the sentinel ID and must not share a failure counter.
    if (userId == -1) {
      return checkCredentials.get();
    }
    if (locks.checkLock(userId, clientAddress)) {
      return new TSStatus(TSStatusCode.USER_LOGIN_LOCKED.getStatusCode());
    }
    TSStatus status = checkCredentials.get();
    if (status.getCode() == TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
      locks.clearFailure(userId, clientAddress);
    } else {
      // Match SessionManager.login: every unsuccessful check for a known user counts.
      locks.recordFailure(userId, clientAddress);
    }
    return status;
  }

  /**
   * Resolves the Time-Zone header from the request.
   *
   * @param requestContext the incoming HTTP request
   * @return the resolved ZoneId, or {@code null} if the header is invalid (the request is aborted)
   */
  private ZoneId resolveTimeZone(ContainerRequestContext requestContext) {
    String timeZoneHeader = requestContext.getHeaderString("Time-Zone");
    if (timeZoneHeader == null) {
      return ZoneId.systemDefault();
    }
    timeZoneHeader = timeZoneHeader.trim();
    if (timeZoneHeader.isEmpty()) {
      return ZoneId.systemDefault();
    }
    try {
      return ZoneId.of(timeZoneHeader);
    } catch (DateTimeException e) {
      Response resp =
          Response.status(Status.BAD_REQUEST)
              .type(MediaType.APPLICATION_JSON)
              .entity(
                  new ExecutionStatus()
                      .code(TSStatusCode.ILLEGAL_PARAMETER.getStatusCode())
                      .message(
                          String.format(
                              RestMessages.EXCEPTION_INVALID_TIME_ZONE_ARG_43D4C03A,
                              Objects.toString(timeZoneHeader))))
              .build();
      requestContext.abortWith(resp);
      return null;
    }
  }

  @Override
  public void filter(
      ContainerRequestContext requestContext, ContainerResponseContext responseContext)
      throws IOException {
    if (SESSION_MANAGER.getCurrSession() != null
        && SESSION_MANAGER.getSessionInfo(SESSION_MANAGER.getCurrSession()) != null) {
      SESSION_MANAGER.removeCurrSession();
    }
  }

  private boolean isOpenApiPath(String requestPath) {
    return "openapi".equals(requestPath)
        || "openapi.json".equals(requestPath)
        || "openapi.yaml".equals(requestPath);
  }
}
