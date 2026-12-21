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

package org.apache.iotdb.commons.concurrent;

import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class ThreadModuleMappingTest {

  @Test
  public void testIoTConsensusV2Threads() {
    for (ThreadName thread :
        new ThreadName[] {
          ThreadName.IOT_CONSENSUS_V2_RPC_SERVICE,
          ThreadName.IOT_CONSENSUS_V2_RPC_PROCESSOR,
          ThreadName.ASYNC_DATANODE_IOT_CONSENSUS_V2_CLIENT_POOL,
          ThreadName.IOT_CONSENSUS_V2_DELETION_SERIALIZE,
          ThreadName.IOT_CONSENSUS_V2_TSFILE_WRITER_CHECKER,
          ThreadName.IOT_CONSENSUS_V2_BACKGROUND_TASK_EXECUTOR,
          ThreadName.IOT_CONSENSUS_V2_EXECUTOR_POOL
        }) {
      assertEquals(
          thread.getName(),
          ThreadModule.IOT_CONSENSUS_V2,
          ThreadName.getModuleTheThreadBelongs(thread.getName() + "-1"));
    }
  }

  @Test
  public void testModuleMappingsRemainAligned() {
    assertEquals(
        ThreadModule.IOT_CONSENSUS,
        ThreadName.getModuleTheThreadBelongs(ThreadName.IOT_CONSENSUS_RPC_SERVICE.getName()));
    assertEquals(
        ThreadModule.RATIS_CONSENSUS, ThreadName.getModuleTheThreadBelongs("1-server-thread"));
    assertEquals(
        ThreadModule.METRICS,
        ThreadName.getModuleTheThreadBelongs(
            ThreadName.PROMETHEUS_REPORTER_SNAPSHOT_UPDATER.getName()));
    assertEquals(
        ThreadModule.RPC,
        ThreadName.getModuleTheThreadBelongs(ThreadName.CONFIGNODE_RPC_SERVICE.getName()));
    assertEquals(
        ThreadModule.OTHER,
        ThreadName.getModuleTheThreadBelongs(ThreadName.ACTIVE_LOAD_TSFILE_LOADER.getName()));
  }
}
