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

package org.apache.iotdb.db.auth;

import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.auth.entity.ModelType;
import org.apache.iotdb.commons.auth.entity.PathPrivilege;
import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.commons.auth.entity.Role;
import org.apache.iotdb.commons.auth.entity.User;
import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.common.SqlDialect;
import org.apache.iotdb.commons.utils.AuthUtils;
import org.apache.iotdb.confignode.rpc.thrift.TLoginReq;
import org.apache.iotdb.confignode.rpc.thrift.TPermissionInfoResp;
import org.apache.iotdb.confignode.rpc.thrift.TUserResp;
import org.apache.iotdb.db.auth.IAuthorityFetcher.UserLookupResult;
import org.apache.iotdb.db.protocol.session.InternalClientSession;
import org.apache.iotdb.db.protocol.session.SessionManager;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.thrift.TException;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class AuthorizerManagerTest {

  ClusterAuthorityFetcher authorityFetcher = new ClusterAuthorityFetcher(new BasicAuthorityCache());

  @Test
  public void testLookupUserDistinguishesMissingUserFromUnavailableConfigNode() throws Exception {
    final ClusterAuthorityFetcher fetcher = Mockito.spy(authorityFetcher);
    final TSStatus missingUser = new TSStatus(TSStatusCode.USER_NOT_EXIST.getStatusCode());
    final TPermissionInfoResp response = new TPermissionInfoResp();
    response.setStatus(missingUser);
    Mockito.doReturn(response).when(fetcher).fetchUserFromConfigNode("missing_user");
    Mockito.doThrow(new TException()).when(fetcher).fetchUserFromConfigNode("existing_user");

    final UserLookupResult missing = fetcher.lookupUser("missing_user");
    Assert.assertNull(missing.user());
    Assert.assertSame(missingUser, missing.status());

    final UserLookupResult unavailable = fetcher.lookupUser("existing_user");
    Assert.assertNull(unavailable.user());
    Assert.assertEquals(
        TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode(), unavailable.status().getCode());
  }

  @Test
  public void testLoginFallbackVerifiesReturnedUserRecord() throws Exception {
    final String username = "fallback_user";
    final String password = "FallbackPassword!123";
    final long userId = User.INTERNAL_USER_END_ID + 1;
    final ClusterAuthorityFetcher fetcher = Mockito.spy(authorityFetcher);
    fetcher.setAcceptCache(false);
    Mockito.doThrow(new TException()).when(fetcher).fetchUserFromConfigNode(username);
    final TPermissionInfoResp response = new TPermissionInfoResp();
    response.setStatus(new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode()));
    response.setUserInfo(
        new User(username, AuthUtils.encryptPassword(password), userId).getUserInfo(ModelType.ALL));
    Mockito.doReturn(response).when(fetcher).loginFromConfigNode(Mockito.any(TLoginReq.class));

    final UserLookupResult verified = fetcher.lookupUserForLogin(username, password, false);
    Assert.assertEquals(TSStatusCode.SUCCESS_STATUS.getStatusCode(), verified.status().getCode());
    Assert.assertEquals(userId, verified.user().getUserId());

    final UserLookupResult rejected =
        fetcher.lookupUserForLogin(username, "DifferentPassword!123", false);
    Assert.assertEquals(
        TSStatusCode.WRONG_LOGIN_PASSWORD.getStatusCode(), rejected.status().getCode());
    Assert.assertNull(rejected.user());

    final TSStatus unavailable = new TSStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR.getStatusCode());
    response.setStatus(unavailable);
    Assert.assertSame(unavailable, fetcher.lookupUserForLogin(username, password, false).status());
  }

  @Test
  public void loginUsesTheSameUserRecordForCredentialsAndSessionId() {
    final String username = "login_user";
    final String password = "TestPassword!123";
    final long userId = User.INTERNAL_USER_END_ID + 1;
    final User loginUser =
        Mockito.spy(new User(username, AuthUtils.encryptPassword(password), userId));
    final User refreshedUser =
        new User(username, AuthUtils.encryptPassword("RefreshedPassword!123"), userId + 1);
    final IAuthorCache cache = AuthorityChecker.getAuthorityFetcher().getAuthorCache();
    cache.putUserCache(username, loginUser);
    Mockito.doAnswer(
            invocation -> {
              cache.putUserCache(username, refreshedUser);
              return userId;
            })
        .when(loginUser)
        .getUserId();

    final SessionManager sessionManager = SessionManager.getInstance();
    final InternalClientSession session = new InternalClientSession(username);
    Assert.assertTrue(sessionManager.registerSession(session));
    try {
      Assert.assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          sessionManager
              .login(
                  session,
                  username,
                  password,
                  ZoneOffset.UTC.getId(),
                  SessionManager.CURRENT_RPC_VERSION,
                  IoTDBConstant.ClientVersion.V_1_0,
                  SqlDialect.TREE)
              .getCode());
      Assert.assertEquals(userId, session.getUserId());
      Assert.assertSame(refreshedUser, cache.getUserCache(username));
    } finally {
      sessionManager.removeCurrSession();
      cache.invalidateCache(username, null);
    }
  }

  @Test
  public void permissionCacheTest() throws IllegalPathException {
    User user = new User();
    Role role1 = new Role();
    Role role2 = new Role();
    Set<String> roleSet = new HashSet<>();
    Set<PrivilegeType> privilegesIds = new HashSet<>();
    Set<PrivilegeType> sysPriIds = new HashSet<>();
    PathPrivilege privilege = new PathPrivilege(new PartialPath("root.ln"));
    List<PathPrivilege> privilegeList = new ArrayList<>();
    privilegesIds.add(PrivilegeType.READ_DATA);
    sysPriIds.add(PrivilegeType.MAINTAIN);

    privilege.setPrivileges(privilegesIds);
    privilegeList.add(privilege);

    role1.setName("role1");
    role1.setPrivilegeList(privilegeList);

    role2.setName("role2");
    role2.setPrivilegeList(new ArrayList<>());

    roleSet.add("role1");
    roleSet.add("role2");

    user.setName("user");
    user.setPassword("password123456");
    user.setPrivilegeList(privilegeList);
    user.setSysPrivilegeSet(sysPriIds);
    user.setRoleSet(roleSet);
    user.grantDBPrivilege("test", PrivilegeType.ALTER, false);
    user.grantTBPrivilege("test", "table", PrivilegeType.SELECT, true);
    user.grantDBPrivilege("test2", PrivilegeType.SELECT, true);
    user.grantAnyScopePrivilege(PrivilegeType.ALTER, false);
    user.grantAnyScopePrivilege(PrivilegeType.SELECT, true);

    TPermissionInfoResp result = new TPermissionInfoResp();
    result.setUserInfo(user.getUserInfo(ModelType.ALL));
    result.setRoleInfo(new HashMap<>());

    // User authentication permission without role
    authorityFetcher
        .getAuthorCache()
        .putUserCache(user.getName(), authorityFetcher.cacheUser(result));
    User user1 = authorityFetcher.getAuthorCache().getUserCache(user.getName());
    assert user1 != null;
    Assert.assertEquals(user, user1);

    // Authenticate users with roles
    authorityFetcher.getAuthorCache().invalidateCache(user.getName(), "");
    result = new TPermissionInfoResp();
    result.setUserInfo(user.getUserInfo(ModelType.ALL));
    result.putToRoleInfo(role1.getName(), role1.getRoleInfo(ModelType.ALL));
    result.putToRoleInfo(role2.getName(), role2.getRoleInfo(ModelType.ALL));

    // Permission information for roles owned by users
    authorityFetcher
        .getAuthorCache()
        .putUserCache(user.getName(), authorityFetcher.cacheUser(result));
    Role role3 = authorityFetcher.getAuthorCache().getRoleCache(role1.getName());
    Assert.assertEquals(role1, role3);

    authorityFetcher.getAuthorCache().invalidateCache(user1.getName(), "");

    user1 = authorityFetcher.getAuthorCache().getUserCache(user.getName());
    role1 = authorityFetcher.getAuthorCache().getRoleCache(role1.getName());

    Assert.assertNull(user1);
    Assert.assertNull(role1);
  }

  @Test
  public void grantOptTest() throws IllegalPathException {
    User user = new User("user1", "123456");
    Role role = new Role("role1");

    user.grantSysPrivilege(PrivilegeType.MANAGE_DATABASE, false);
    user.grantSysPrivilege(PrivilegeType.USE_PIPE, true);

    user.grantPathPrivilege(new PartialPath("root.d1.**"), PrivilegeType.READ_DATA, false);
    user.grantPathPrivilege(new PartialPath("root.d1.**"), PrivilegeType.WRITE_SCHEMA, true);

    user.grantDBPrivilege("database", PrivilegeType.SELECT, false);
    user.grantDBPrivilege("database", PrivilegeType.ALTER, true);
    user.grantTBPrivilege("database", "table", PrivilegeType.DELETE, true);
    user.grantAnyScopePrivilege(PrivilegeType.ALTER, true);

    role.grantSysPrivilege(PrivilegeType.USE_UDF, false);
    role.grantSysPrivilege(PrivilegeType.USE_CQ, true);
    role.grantSysPrivilegeGrantOption(PrivilegeType.USE_CQ);
    role.grantPathPrivilege(new PartialPath("root.t.**"), PrivilegeType.READ_DATA, true);
    role.grantDBPrivilege("database", PrivilegeType.INSERT, true);

    // user's priv:
    // 1. MANAGE_DATABASE
    // 2. USE_PIPE with grant option
    // 3. READ_DATA root.d1.**
    // 4. WRITE_SCHEMA root.d1.** with grant option
    // 5. SELECT on database, ALTER on database with grant option
    // 6. DELETE on database.table with grant option
    // 7. ALTER on any with grant option

    // role's priv:
    // 1. USE_UDF
    // 2. USE_CQ with grant option
    // 3. READ_DATA root.t.** with grant option
    // 4. INSERT on database with grant option
    user.addRole("role1");

    TPermissionInfoResp result = new TPermissionInfoResp();
    TUserResp tUserResp = user.getUserInfo(ModelType.ALL);
    result.setUserInfo(tUserResp);
    result.putToRoleInfo(role.getName(), role.getRoleInfo(ModelType.ALL));

    authorityFetcher
        .getAuthorCache()
        .putUserCache(user.getName(), authorityFetcher.cacheUser(result));

    Assert.assertEquals(user, authorityFetcher.getAuthorCache().getUserCache(user.getName()));
    Assert.assertEquals(role, authorityFetcher.getAuthorCache().getRoleCache(role.getName()));

    // for system priv. we have USE_PIPE grant option.
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        authorityFetcher.checkUserSysPrivilegesGrantOpt("user1", PrivilegeType.USE_PIPE).getCode());
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        authorityFetcher
            .checkUserSysPrivilegesGrantOpt("user1", PrivilegeType.MANAGE_USER)
            .getCode());

    // for path priv. we have write_schema on root.d1.** with grant option.
    // require root.d1.** with write_schema, return true
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        authorityFetcher
            .checkUserPathPrivilegesGrantOpt(
                "user1",
                Collections.singletonList(new PartialPath("root.d1.**")),
                PrivilegeType.WRITE_SCHEMA)
            .getCode());
    // require root.** with write_schema, return false
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        authorityFetcher
            .checkUserPathPrivilegesGrantOpt(
                "user1",
                Collections.singletonList(new PartialPath("root.**")),
                PrivilegeType.WRITE_SCHEMA)
            .getCode());
    // require root.d1.d2 with write_schema, return true
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        authorityFetcher
            .checkUserPathPrivilegesGrantOpt(
                "user1",
                Collections.singletonList(new PartialPath("root.d1.d2")),
                PrivilegeType.WRITE_SCHEMA)
            .getCode());

    // require root.d1.d2 with read_schema, return false
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        authorityFetcher
            .checkUserPathPrivilegesGrantOpt(
                "user1",
                Collections.singletonList(new PartialPath("root.d1.d2")),
                PrivilegeType.READ_SCHEMA)
            .getCode());

    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        authorityFetcher
            .checkUserDBPrivilegesGrantOpt("user1", "database", PrivilegeType.ALTER)
            .getCode());

    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        authorityFetcher
            .checkUserTBPrivilegesGrantOpt("user1", "database", "table", PrivilegeType.INSERT)
            .getCode());

    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        authorityFetcher
            .checkUserTBPrivilegesGrantOpt("user1", "database", "table", PrivilegeType.SELECT)
            .getCode());
    // role test
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        authorityFetcher
            .checkUserPathPrivilegesGrantOpt(
                "user1",
                Collections.singletonList(new PartialPath("root.t.**")),
                PrivilegeType.READ_DATA)
            .getCode());

    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        authorityFetcher
            .checkUserPathPrivilegesGrantOpt(
                "user1",
                Collections.singletonList(new PartialPath("root.t.t1")),
                PrivilegeType.READ_DATA)
            .getCode());
    Assert.assertEquals(
        TSStatusCode.NO_PERMISSION.getStatusCode(),
        authorityFetcher
            .checkUserSysPrivilegesGrantOpt("user1", PrivilegeType.USE_TRIGGER)
            .getCode());
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        authorityFetcher.checkUserSysPrivilegesGrantOpt("user1", PrivilegeType.USE_CQ).getCode());
  }
}
