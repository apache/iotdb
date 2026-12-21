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
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.junit.Assert.assertEquals;

@RunWith(Parameterized.class)
public class ThreadModuleMappingTest {

  @Parameterized.Parameters(name = "{0}")
  public static ThreadName[] threadNames() {
    return ThreadName.values();
  }

  private final ThreadName pool;
  private final String name;
  private final String workerName;

  public ThreadModuleMappingTest(ThreadName pool) {
    this.pool = pool;
    this.name =
        switch (pool) {
          case RAFT_SERVER_PROXY_EXECUTOR -> "42-impl-thread";
          case RAFT_SERVER_EXECUTOR -> "42-server-thread";
          case RAFT_SERVER_CLIENT_EXECUTOR -> "42-client-thread";
          case UNKNOWN -> "unregistered-server-thread";
          default -> pool.getName();
        };
    this.workerName = "pool-1-IoTDB-" + name + "-2";
  }

  @Test
  public void testThreadPoolAttribution() {
    assertEquals(pool, ThreadName.getThreadPoolTheThreadBelongs(name));
    assertEquals(pool, ThreadName.getThreadPoolTheThreadBelongs(workerName));
  }

  @Test
  public void testModuleAttribution() {
    ThreadModule module = expectedModule(pool);
    assertEquals(module, ThreadName.getModuleTheThreadBelongs(name));
    assertEquals(module, ThreadName.getModuleTheThreadBelongs(workerName));
  }

  // Keep the expected assignments independent of the production mapping and exhaustive.
  private static ThreadModule expectedModule(ThreadName pool) {
    return switch (pool) {
      case QUERY_WORKER,
          QUERY_SENTINEL,
          TIMED_QUERY_SQL_COUNT,
          FRAGMENT_INSTANCE_MANAGEMENT,
          FRAGMENT_INSTANCE_NOTIFICATION,
          FRAGMENT_INSTANCE_DISPATCH,
          DRIVER_TASK_SCHEDULER_NOTIFICATION,
          EXPIRED_QUERIES_INFO_CLEAR,
          CQ_SCHEDULER ->
          ThreadModule.QUERY;
      case MPP_COORDINATOR_SCHEDULED_EXECUTOR,
          MPP_DATA_EXCHANGE_TASK_EXECUTOR,
          ASYNC_DATANODE_CLIENT_POOL,
          MPP_DATA_EXCHANGE_RPC_SERVICE,
          MPP_DATA_EXCHANGE_RPC_PROCESSOR,
          MPP_COORDINATOR_EXECUTOR_POOL,
          DATANODE_INTERNAL_RPC_SERVICE,
          DATANODE_INTERNAL_RPC_PROCESSOR,
          ASYNC_DATANODE_MPP_DATA_EXCHANGE_CLIENT_POOL ->
          ThreadModule.MPP;
      case COMPACTION_WORKER, COMPACTION_SUB_TASK, COMPACTION_SCHEDULE -> ThreadModule.COMPACTION;
      case WAL_SERIALIZE, WAL_SYNC, WAL_DELETE, WAL_RECOVER, TSFILE_RECOVER -> ThreadModule.WAL;
      case FLUSH,
          FLUSH_SUB_TASK,
          FLUSH_TASK_SUBMIT,
          TIMED_FLUSH_SEQ_MEMTABLE,
          TIMED_FLUSH_UNSEQ_MEMTABLE ->
          ThreadModule.FLUSH;
      case SCHEMA_REGION_RELEASE_PROCESSOR,
          SCHEMA_REGION_RECOVER_TASK,
          SCHEMA_FORCE_MLOG,
          PBTREE_RELEASE_MONITOR,
          PBTREE_FLUSH_MONITOR,
          PBTREE_WORKER_POOL,
          GENERAL_REGION_ATTRIBUTE_SECURITY_SERVICE,
          SCHEMA_PARALLEL_POOL ->
          ThreadModule.SCHEMA_ENGINE;
      case CLIENT_RPC_SERVICE, CLIENT_RPC_PROCESSOR -> ThreadModule.CLIENT_SERVICE;
      case IOT_CONSENSUS_RPC_SERVICE,
          IOT_CONSENSUS_RPC_PROCESSOR,
          ASYNC_DATANODE_IOT_CONSENSUS_CLIENT_POOL,
          LOG_DISPATCHER,
          IOT_CONSENSUS_BACKGROUND_TASK_EXECUTOR ->
          ThreadModule.IOT_CONSENSUS;
      case IOT_CONSENSUS_V2_RPC_SERVICE,
          IOT_CONSENSUS_V2_RPC_PROCESSOR,
          ASYNC_DATANODE_IOT_CONSENSUS_V2_CLIENT_POOL,
          IOT_CONSENSUS_V2_DELETION_SERIALIZE,
          IOT_CONSENSUS_V2_TSFILE_WRITER_CHECKER,
          IOT_CONSENSUS_V2_BACKGROUND_TASK_EXECUTOR,
          IOT_CONSENSUS_V2_EXECUTOR_POOL ->
          ThreadModule.IOT_CONSENSUS_V2;
      case RAFT_SERVER_PROXY_EXECUTOR,
          RAFT_SERVER_EXECUTOR,
          RAFT_SERVER_CLIENT_EXECUTOR,
          SEGMENT_RAFT_WORKER,
          STATE_MACHINE_UPDATER,
          FOLLOWER_STATE,
          LEADER_STATE_IMPL_PROCESSOR,
          LEADER_ELECTION,
          LOG_APPENDER,
          EVENT_PROCESSOR,
          RATIS_BG_DISK_GUARDIAN,
          GRPC_DEFAULT_BOSS_ELG,
          GRPC_DEFAULT_EXECUTOR,
          GPRC_DEFAULT_WORKER_ELG,
          GROUP_MANAGEMENT ->
          ThreadModule.RATIS_CONSENSUS;
      case PIPE_SOURCE_DISRUPTOR,
          PIPE_PROCESSOR_EXECUTOR_POOL,
          PIPE_SINK_EXECUTOR_POOL,
          PIPE_CONFIGNODE_EXECUTOR_POOL,
          PIPE_SUBTASK_CALLBACK_EXECUTOR_POOL,
          PIPE_TSFILE_ASYNC_SEND_POOL,
          PIPE_RUNTIME_META_SYNCER,
          PIPE_RUNTIME_HEARTBEAT,
          PIPE_RUNTIME_PROCEDURE_SUBMITTER,
          PIPE_RUNTIME_PERIODICAL_JOB_EXECUTOR,
          PIPE_RUNTIME_PERIODICAL_PHANTOM_REFERENCE_CLEANER,
          PIPE_ASYNC_SINK_CLIENT_POOL,
          PIPE_RECEIVER_AIR_GAP_AGENT,
          PIPE_AIR_GAP_RECEIVER,
          PIPE_PARALLEL_EXECUTION_POOL,
          PIPE_TERMINATE_EXECUTION_POOL,
          LOAD_DATATYPE_CONVERT_POOL,
          SUBSCRIPTION_EXECUTOR_POOL,
          SUBSCRIPTION_CONSENSUS_PREFETCH_EXECUTOR_POOL,
          SUBSCRIPTION_CONSENSUS_PREFETCH_SCHEDULER,
          SUBSCRIPTION_CONSENSUS_PROGRESS_QUERY_POOL,
          SUBSCRIPTION_CONSENSUS_PROGRESS_BROADCASTER,
          SUBSCRIPTION_RUNTIME_META_SYNCER,
          WINDOW_EVALUATION_SERVICE,
          STATEFUL_TRIGGER_INFORMATION_UPDATER,
          MEMORY_PERIODICAL_JOB_EXECUTOR ->
          ThreadModule.COMPUTE;
      case JVM_PAUSE_MONITOR,
          JVM_GC_STATISTICS_MONITOR,
          PARALLEL_GC,
          G1_GC,
          G1_MAIN_MARKER,
          G1_CONC,
          G1_REFINE,
          G1_YOUNG_REMSET_SAMPLING,
          COMPILE,
          VM_PERIODIC_TASK,
          VM_THREAD,
          REFERENCE_HANDLER,
          FINALIZER,
          SIGNAL_DISPATCHER,
          DESTROY_JVM,
          COMMON_CLEANER ->
          ThreadModule.JVM;
      case SYSTEM_SCHEDULE_METRICS,
          RESOURCE_CONTROL_DISK_STATISTIC,
          PROMETHEUS_REPORTER_SNAPSHOT_UPDATER,
          PROMETHEUS_REACTOR_HTTP_EPOLL,
          PROMETHEUS_REACTOR_HTTP_NIO,
          PROMETHEUS_BOUNDED_ELASTIC ->
          ThreadModule.METRICS;
      case CONFIGNODE_RPC_SERVICE, CONFIGNODE_RPC_PROCESSOR, ASYNC_CONFIGNODE_CLIENT_POOL ->
          ThreadModule.RPC;
      case CONFIG_NODE_SIMPLE_CONSENSUS_WAL_FLUSH -> ThreadModule.WRITE;
      case CONFIG_NODE_HEART_BEAT_SERVICE,
          CONFIG_NODE_TOPOLOGY_SERVICE,
          ASYNC_CONFIGNODE_HEARTBEAT_CLIENT_POOL,
          ASYNC_DATANODE_HEARTBEAT_CLIENT_POOL ->
          ThreadModule.HEARTBEAT;
      case CONFIG_NODE_LOAD_STATISTIC, CONFIG_NODE_EVENT_SERVICE, CONFIG_NODE_LOAD_PUBLISHER ->
          ThreadModule.LOAD_BALANCE;
      case CONFIG_NODE_REGION_MAINTAINER -> ThreadModule.REGION_MANAGEMENT;
      case CONFIG_NODE_RECOVER, CONFIG_NODE_LEADER_SERVICES_TRANSITION -> ThreadModule.RECOVER;
      case CONFIG_NODE_PROCEDURE_WORKER,
          CONFIG_NODE_TIMEOUT_EXECUTOR,
          CONFIG_NODE_WORKER_THREAD_MONITOR,
          CONFIG_NODE_RETRY_FAILED_TASK,
          RELOAD_TABLE_METADATA_CACHE,
          CHECK_DN_LEASE_STATUS ->
          ThreadModule.PROCEDURE;
      case ACTIVE_LOAD_TSFILE_LOADER,
          ACTIVE_LOAD_DIR_SCANNER,
          ACTIVE_LOAD_METRICS_COLLECTOR,
          SETTLE,
          INFLUXDB_RPC_SERVICE,
          INFLUXDB_RPC_PROCESSOR,
          STORAGE_ENGINE_CACHED_POOL,
          DATANODE_SHUTDOWN_HOOK,
          DATANODE_TOPOLOGY_PROBING,
          UPGRADE_TASK,
          REGION_MIGRATE,
          STORAGE_ENGINE_RECOVER_TRIGGER,
          FILE_TIME_INDEX_RECORD,
          TABLE_SIZE_INDEX_RECORD,
          FIND_EARLIEST_TIME_SLOT_PARALLEL_POOL,
          DATA_PARTITION_RECOVER_PARALLEL_POOL ->
          ThreadModule.OTHER;
      case LOG_BACK -> ThreadModule.LOG_BACK;
      case UNKNOWN -> ThreadModule.UNKNOWN;
    };
  }
}
