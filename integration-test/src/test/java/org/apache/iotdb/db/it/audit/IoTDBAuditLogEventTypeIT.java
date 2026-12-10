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

package org.apache.iotdb.db.it.audit;

import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.audit.AuditEventType;
import org.apache.iotdb.commons.audit.AuditLogOperation;
import org.apache.iotdb.commons.auth.entity.PrivilegeType;
import org.apache.iotdb.commons.client.ClientPoolFactory;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;
import org.apache.iotdb.it.env.EnvFactory;
import org.apache.iotdb.it.env.cluster.node.DataNodeWrapper;
import org.apache.iotdb.it.framework.IoTDBTestRunner;
import org.apache.iotdb.itbase.category.LocalStandaloneIT;
import org.apache.iotdb.mpp.rpc.thrift.TAuditLogReq;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

/**
 * Verifies the audit event type contract at the internal RPC boundary of a real DataNode: built-in
 * event type names keep being accepted, and extension-defined names are accepted and recorded as-is
 * instead of being rejected.
 */
@RunWith(IoTDBTestRunner.class)
@Category({LocalStandaloneIT.class})
public class IoTDBAuditLogEventTypeIT {

  private static final String EXTENSION_EVENT_TYPE_NAME = "CUSTOM_EXTENSION_EVENT";

  @Before
  public void setUp() {
    EnvFactory.getEnv().initClusterEnvironment(1, 1);
  }

  @After
  public void tearDown() {
    EnvFactory.getEnv().cleanClusterEnvironment();
  }

  @Test
  public void testWriteAuditLogAcceptsBuiltInEventTypeName() throws Exception {
    assertAuditLogAccepted(AuditEventType.MODIFY_PASSWD.getName());
  }

  @Test
  public void testWriteAuditLogAcceptsExtensionDefinedEventTypeName() throws Exception {
    // The name is resolved back to an event type instance on the receiving node; unknown names
    // must keep flowing through the audit pipeline instead of being rejected.
    final String resolvedEventTypeName =
        AuditEventType.resolve(EXTENSION_EVENT_TYPE_NAME).getName();
    Assert.assertEquals(EXTENSION_EVENT_TYPE_NAME, resolvedEventTypeName);

    assertAuditLogAccepted(resolvedEventTypeName);
  }

  private void assertAuditLogAccepted(String eventTypeName) throws Exception {
    final IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> clientManager =
        new IClientManager.Factory<TEndPoint, SyncDataNodeInternalServiceClient>()
            .createClientManager(
                new ClientPoolFactory.SyncDataNodeInternalServiceClientPoolFactory());
    try {
      for (DataNodeWrapper dataNode : EnvFactory.getEnv().getDataNodeWrapperList()) {
        try (SyncDataNodeInternalServiceClient client =
            clientManager.borrowClient(
                new TEndPoint(dataNode.getInternalAddress(), dataNode.getInternalPort()))) {
          final TSStatus status = client.writeAuditLog(buildAuditLogRequest(eventTypeName));
          Assert.assertEquals(
              status.toString(), TSStatusCode.SUCCESS_STATUS.getStatusCode(), status.getCode());
        }
      }
    } finally {
      clientManager.close();
    }
  }

  private static TAuditLogReq buildAuditLogRequest(String eventTypeName) {
    return new TAuditLogReq()
        .setUserId(0)
        .setUsername("root")
        .setCliHostname("127.0.0.1")
        .setAuditEventType(eventTypeName)
        .setOperationType(AuditLogOperation.CONTROL.toString())
        .setPrivilegeType(PrivilegeType.SECURITY.toString())
        .setResult(true)
        .setDatabase("")
        .setSqlString("")
        .setLog("audit event type contract test")
        .setCnId(0);
  }
}
