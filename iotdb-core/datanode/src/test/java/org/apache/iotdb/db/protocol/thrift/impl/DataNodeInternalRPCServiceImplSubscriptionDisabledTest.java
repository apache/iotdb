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

package org.apache.iotdb.db.protocol.thrift.impl;

import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.service.DataNode.DataNodeContext;
import org.apache.iotdb.mpp.rpc.thrift.TPullCommitProgressResp;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

public class DataNodeInternalRPCServiceImplSubscriptionDisabledTest {

  @BeforeClass
  public static void setUp() {
    IoTDBDescriptor.getInstance().getConfig().setDataNodeId(0);
  }

  @Test
  public void testSubscriptionRuntimeRPCsAreNoOpWhenSubscriptionIsDisabled() {
    final String originalConsensus =
        IoTDBDescriptor.getInstance().getConfig().getDataRegionConsensusProtocolClass();
    try {
      IoTDBDescriptor.getInstance()
          .getConfig()
          .setDataRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS);
      final DataNodeInternalRPCServiceImpl service =
          new DataNodeInternalRPCServiceImpl(Mockito.mock(DataNodeContext.class));

      final TPullCommitProgressResp pullResp = service.pullCommitProgress(null);
      Assert.assertEquals(
          TSStatusCode.UNSUPPORTED_OPERATION.getStatusCode(), pullResp.getStatus().getCode());
      Assert.assertTrue(pullResp.isSetCommitRegionProgress());
      Assert.assertTrue(pullResp.getCommitRegionProgress().isEmpty());
      Assert.assertEquals(
          TSStatusCode.UNSUPPORTED_OPERATION.getStatusCode(),
          service.syncSubscriptionProgress(null).getCode());
      Assert.assertEquals(
          TSStatusCode.UNSUPPORTED_OPERATION.getStatusCode(),
          service.pushSubscriptionRuntime(null).getCode());
    } finally {
      IoTDBDescriptor.getInstance()
          .getConfig()
          .setDataRegionConsensusProtocolClass(originalConsensus);
    }
  }
}
