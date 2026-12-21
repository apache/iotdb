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

import org.apache.iotdb.commons.i18n.CommonMessages;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Comparator;
import java.util.regex.Pattern;

public enum ThreadName {
  // -------------------------- QueryThread --------------------------
  QUERY_WORKER("Query-Worker-Thread", ThreadModule.QUERY),
  QUERY_SENTINEL("Query-Sentinel-Thread", ThreadModule.QUERY),
  TIMED_QUERY_SQL_COUNT("Timed-Query-SQL-Count", ThreadModule.QUERY),
  FRAGMENT_INSTANCE_MANAGEMENT("Fragment-Instance-Management", ThreadModule.QUERY),
  FRAGMENT_INSTANCE_NOTIFICATION("Fragment-Instance-Notification", ThreadModule.QUERY),
  FRAGMENT_INSTANCE_DISPATCH("Fragment-Instance-Dispatch", ThreadModule.QUERY),
  DRIVER_TASK_SCHEDULER_NOTIFICATION("Driver-Task-Scheduler-Notification", ThreadModule.QUERY),
  EXPIRED_QUERIES_INFO_CLEAR("Expired-Queries-Info-Clear", ThreadModule.QUERY),
  // -------------------------- MPP --------------------------
  MPP_COORDINATOR_SCHEDULED_EXECUTOR("MPP-Coordinator-Scheduled-Executor", ThreadModule.MPP),
  MPP_DATA_EXCHANGE_TASK_EXECUTOR("MPP-Data-Exchange-Task-Executors", ThreadModule.MPP),
  ASYNC_DATANODE_CLIENT_POOL("AsyncDataNodeInternalServiceClientPool", ThreadModule.MPP),
  MPP_DATA_EXCHANGE_RPC_SERVICE("MPPDataExchangeRPC-Service", ThreadModule.MPP),
  MPP_DATA_EXCHANGE_RPC_PROCESSOR("MPPDataExchangeRPC-Processor", ThreadModule.MPP),
  MPP_COORDINATOR_EXECUTOR_POOL("MPP-Coordinator-Executor", ThreadModule.MPP),
  DATANODE_INTERNAL_RPC_SERVICE("DataNodeInternalRPC-Service", ThreadModule.MPP),
  DATANODE_INTERNAL_RPC_PROCESSOR("DataNodeInternalRPC-Processor", ThreadModule.MPP),
  ASYNC_DATANODE_MPP_DATA_EXCHANGE_CLIENT_POOL(
      "AsyncDataNodeMPPDataExchangeServiceClientPool", ThreadModule.MPP),
  // -------------------------- Compaction --------------------------
  COMPACTION_WORKER("Compaction-Worker", ThreadModule.COMPACTION),
  COMPACTION_SUB_TASK("Compaction-Sub-Task", ThreadModule.COMPACTION),
  COMPACTION_SCHEDULE("Compaction-Schedule", ThreadModule.COMPACTION),
  // -------------------------- Wal --------------------------
  WAL_SERIALIZE("WAL-Serialize", ThreadModule.WAL),
  WAL_SYNC("WAL-Sync", ThreadModule.WAL),
  WAL_DELETE("WAL-Delete", ThreadModule.WAL),
  WAL_RECOVER("WAL-Recover", ThreadModule.WAL),
  TSFILE_RECOVER("TsFile-Recover", ThreadModule.WAL),
  // -------------------------- Flush --------------------------
  FLUSH("Flush", ThreadModule.FLUSH),
  FLUSH_SUB_TASK("Flush-SubTask", ThreadModule.FLUSH),
  FLUSH_TASK_SUBMIT("FlushTask-Submit-Pool", ThreadModule.FLUSH),
  TIMED_FLUSH_SEQ_MEMTABLE("Timed-Flush-Seq-Memtable", ThreadModule.FLUSH),
  TIMED_FLUSH_UNSEQ_MEMTABLE("Timed-Flush-Unseq-Memtable", ThreadModule.FLUSH),
  // -------------------------- SchemaEngine --------------------------
  SCHEMA_REGION_RELEASE_PROCESSOR(
      "SchemaRegion-Release-Task-Processor", ThreadModule.SCHEMA_ENGINE),
  SCHEMA_REGION_RECOVER_TASK("SchemaRegion-Recover-Task", ThreadModule.SCHEMA_ENGINE),
  SCHEMA_FORCE_MLOG("SchemaEngine-TimedForceMLog-Thread", ThreadModule.SCHEMA_ENGINE),
  PBTREE_RELEASE_MONITOR("PBTree-Release-Task-Monitor", ThreadModule.SCHEMA_ENGINE),
  PBTREE_FLUSH_MONITOR("PBTree-Flush-Monitor", ThreadModule.SCHEMA_ENGINE),
  PBTREE_WORKER_POOL("PBTree-Worker-Pool", ThreadModule.SCHEMA_ENGINE),
  GENERAL_REGION_ATTRIBUTE_SECURITY_SERVICE(
      "General-Region-Attribute-Security-Service", ThreadModule.SCHEMA_ENGINE),
  SCHEMA_PARALLEL_POOL("Schema-Parallel-Pool", ThreadModule.SCHEMA_ENGINE),

  // -------------------------- ClientService --------------------------
  CLIENT_RPC_SERVICE("ClientRPC-Service", ThreadModule.CLIENT_SERVICE),
  CLIENT_RPC_PROCESSOR("ClientRPC-Processor", ThreadModule.CLIENT_SERVICE),
  // -------------------------- ConfigNode-RPC --------------------------
  CONFIGNODE_RPC_SERVICE("ConfigNodeRPC-Service", ThreadModule.RPC),
  CONFIGNODE_RPC_PROCESSOR("ConfigNodeRPC-Processor", ThreadModule.RPC),
  ASYNC_CONFIGNODE_CLIENT_POOL("AsyncConfigNodeIServiceClientPool", ThreadModule.RPC),
  // -------------------------- ConfigNode-Query --------------------------
  CQ_SCHEDULER("CQ-Scheduler", ThreadModule.QUERY),
  // -------------------------- ConfigNode-Write --------------------------
  CONFIG_NODE_SIMPLE_CONSENSUS_WAL_FLUSH(
      "ConfigNode-Simple-Consensus-WAL-Flush-Thread", ThreadModule.WRITE),
  // -------------------------- ConfigNode-Heartbeat --------------------------
  CONFIG_NODE_HEART_BEAT_SERVICE("Cluster-Heartbeat-Service", ThreadModule.HEARTBEAT),
  CONFIG_NODE_TOPOLOGY_SERVICE("Topology-Service", ThreadModule.HEARTBEAT),
  ASYNC_CONFIGNODE_HEARTBEAT_CLIENT_POOL(
      "AsyncConfigNodeHeartbeatServiceClientPool", ThreadModule.HEARTBEAT),
  ASYNC_DATANODE_HEARTBEAT_CLIENT_POOL(
      "AsyncDataNodeHeartbeatServiceClientPool", ThreadModule.HEARTBEAT),
  // -------------------------- ConfigNode-LoadBalance --------------------------
  CONFIG_NODE_LOAD_STATISTIC("Cluster-LoadStatistics-Service", ThreadModule.LOAD_BALANCE),
  CONFIG_NODE_EVENT_SERVICE("Cluster-Event-Service", ThreadModule.LOAD_BALANCE),
  CONFIG_NODE_LOAD_PUBLISHER("Cluster-LoadStatistics-Publisher", ThreadModule.LOAD_BALANCE),
  // -------------------------- ConfigNode-RegionManagement --------------------------
  CONFIG_NODE_REGION_MAINTAINER("IoTDB-Region-Maintainer", ThreadModule.REGION_MANAGEMENT),
  // -------------------------- ConfigNode-Recover --------------------------
  CONFIG_NODE_RECOVER("ConfigNode-Manager-Recovery", ThreadModule.RECOVER),
  CONFIG_NODE_LEADER_SERVICES_TRANSITION(
      "ConfigNode-Leader-Services-Transition", ThreadModule.RECOVER),
  // -------------------------- ConfigNode-Procedure ------------------------
  // TODO: Use Thread Pool to manage the procedure thread @Potato
  CONFIG_NODE_PROCEDURE_WORKER("ProcedureWorkerGroup", ThreadModule.PROCEDURE),
  CONFIG_NODE_TIMEOUT_EXECUTOR("ProcedureTimeoutExecutor", ThreadModule.PROCEDURE),
  CONFIG_NODE_WORKER_THREAD_MONITOR("ProcedureWorkerThreadMonitor", ThreadModule.PROCEDURE),
  CONFIG_NODE_RETRY_FAILED_TASK("Cluster-RetryFailedTasks-Service", ThreadModule.PROCEDURE),
  RELOAD_TABLE_METADATA_CACHE("Reload-Table-Metadata-Cache", ThreadModule.PROCEDURE),
  CHECK_DN_LEASE_STATUS("Check-DN-Lease-Status", ThreadModule.PROCEDURE),
  // -------------------------- IoTConsensusV2 --------------------------
  IOT_CONSENSUS_V2_RPC_SERVICE("IoTConsensusV2RPC-Service", ThreadModule.IOT_CONSENSUS_V2),
  IOT_CONSENSUS_V2_RPC_PROCESSOR("IoTConsensusV2RPC-Processor", ThreadModule.IOT_CONSENSUS_V2),
  ASYNC_DATANODE_IOT_CONSENSUS_V2_CLIENT_POOL(
      "AsyncDataNodeIoTConsensusV2ServiceClientPool", ThreadModule.IOT_CONSENSUS_V2),
  IOT_CONSENSUS_V2_DELETION_SERIALIZE("DAL-Serialize", ThreadModule.IOT_CONSENSUS_V2),
  IOT_CONSENSUS_V2_TSFILE_WRITER_CHECKER(
      "IoTConsensusV2-TsFileWriter-Checker", ThreadModule.IOT_CONSENSUS_V2),
  IOT_CONSENSUS_V2_BACKGROUND_TASK_EXECUTOR(
      "IoTConsensusV2BackgroundTaskExecutor", ThreadModule.IOT_CONSENSUS_V2),

  // -------------------------- IoTConsensus --------------------------
  IOT_CONSENSUS_RPC_SERVICE("IoTConsensusRPC-Service", ThreadModule.IOT_CONSENSUS),
  IOT_CONSENSUS_RPC_PROCESSOR("IoTConsensusRPC-Processor", ThreadModule.IOT_CONSENSUS),
  ASYNC_DATANODE_IOT_CONSENSUS_CLIENT_POOL(
      "AsyncDataNodeIoTConsensusServiceClientPool", ThreadModule.IOT_CONSENSUS),
  LOG_DISPATCHER("LogDispatcher", ThreadModule.IOT_CONSENSUS),
  IOT_CONSENSUS_BACKGROUND_TASK_EXECUTOR(
      "IoTConsensusBackgroundTaskExecutor", ThreadModule.IOT_CONSENSUS),
  // -------------------------- Ratis --------------------------
  // NOTICE: The thread name of ratis cannot be edited here!
  // We list the thread name here just for distinguishing what module the thread belongs to.
  RAFT_SERVER_PROXY_EXECUTOR(Pattern.compile("\\d+-impl-thread"), ThreadModule.RATIS_CONSENSUS),
  RAFT_SERVER_EXECUTOR(Pattern.compile("\\d+-server-thread"), ThreadModule.RATIS_CONSENSUS),
  RAFT_SERVER_CLIENT_EXECUTOR(Pattern.compile("\\d+-client-thread"), ThreadModule.RATIS_CONSENSUS),
  SEGMENT_RAFT_WORKER("SegmentedRaftLogWorker", ThreadModule.RATIS_CONSENSUS),
  STATE_MACHINE_UPDATER("StateMachineUpdater", ThreadModule.RATIS_CONSENSUS),
  FOLLOWER_STATE("FollowerState", ThreadModule.RATIS_CONSENSUS),
  LEADER_STATE_IMPL_PROCESSOR("LeaderStateImpl", ThreadModule.RATIS_CONSENSUS),
  LEADER_ELECTION("LeaderElection", ThreadModule.RATIS_CONSENSUS),
  LOG_APPENDER("GrpcLogAppender", ThreadModule.RATIS_CONSENSUS),
  EVENT_PROCESSOR("EventProcessor", ThreadModule.RATIS_CONSENSUS),
  RATIS_BG_DISK_GUARDIAN("RatisBgDiskGuardian", ThreadModule.RATIS_CONSENSUS),
  GRPC_DEFAULT_BOSS_ELG("grpc-default-boss-ELG", ThreadModule.RATIS_CONSENSUS),
  GRPC_DEFAULT_EXECUTOR("grpc-default-executor", ThreadModule.RATIS_CONSENSUS),
  GPRC_DEFAULT_WORKER_ELG("grpc-default-worker-ELG", ThreadModule.RATIS_CONSENSUS),
  GROUP_MANAGEMENT("groupManagement", ThreadModule.RATIS_CONSENSUS),
  // -------------------------- Compute --------------------------
  PIPE_SOURCE_DISRUPTOR("Pipe-Source-Disruptor", ThreadModule.COMPUTE),
  PIPE_PROCESSOR_EXECUTOR_POOL("Pipe-Processor-Executor-Pool", ThreadModule.COMPUTE),
  PIPE_SINK_EXECUTOR_POOL("Pipe-Sink-Executor-Pool", ThreadModule.COMPUTE),
  IOT_CONSENSUS_V2_EXECUTOR_POOL("Pipe-Consensus-Executor-Pool", ThreadModule.IOT_CONSENSUS_V2),
  PIPE_CONFIGNODE_EXECUTOR_POOL("Pipe-ConfigNode-Executor-Pool", ThreadModule.COMPUTE),
  PIPE_SUBTASK_CALLBACK_EXECUTOR_POOL("Pipe-SubTask-Callback-Executor-Pool", ThreadModule.COMPUTE),
  PIPE_TSFILE_ASYNC_SEND_POOL("Pipe-TsFile-Async-Send-Pool", ThreadModule.COMPUTE),
  PIPE_RUNTIME_META_SYNCER("Pipe-Runtime-Meta-Syncer", ThreadModule.COMPUTE),
  PIPE_RUNTIME_HEARTBEAT("Pipe-Runtime-Heartbeat", ThreadModule.COMPUTE),
  PIPE_RUNTIME_PROCEDURE_SUBMITTER("Pipe-Runtime-Procedure-Submitter", ThreadModule.COMPUTE),
  PIPE_RUNTIME_PERIODICAL_JOB_EXECUTOR(
      "Pipe-Runtime-Periodical-Job-Executor", ThreadModule.COMPUTE),
  PIPE_RUNTIME_PERIODICAL_PHANTOM_REFERENCE_CLEANER(
      "Pipe-Runtime-Periodical-Phantom-Reference-Cleaner", ThreadModule.COMPUTE),
  PIPE_ASYNC_SINK_CLIENT_POOL("Pipe-Async-Sink-Client-Pool", ThreadModule.COMPUTE),
  PIPE_RECEIVER_AIR_GAP_AGENT("Pipe-Receiver-Air-Gap-Agent", ThreadModule.COMPUTE),
  PIPE_AIR_GAP_RECEIVER("Pipe-Air-Gap-Receiver", ThreadModule.COMPUTE),
  PIPE_PARALLEL_EXECUTION_POOL("Pipe-Parallel-Execution-Pool", ThreadModule.COMPUTE),
  PIPE_TERMINATE_EXECUTION_POOL("Pipe-Terminate-Execution-Pool", ThreadModule.COMPUTE),
  LOAD_DATATYPE_CONVERT_POOL("Load-Datatype-Convert-Pool", ThreadModule.COMPUTE),
  SUBSCRIPTION_EXECUTOR_POOL("Subscription-Executor-Pool", ThreadModule.COMPUTE),
  SUBSCRIPTION_CONSENSUS_PREFETCH_EXECUTOR_POOL(
      "Subscription-Consensus-Prefetch-Executor-Pool", ThreadModule.COMPUTE),
  SUBSCRIPTION_CONSENSUS_PREFETCH_SCHEDULER(
      "Subscription-Consensus-Prefetch-Scheduler", ThreadModule.COMPUTE),
  SUBSCRIPTION_CONSENSUS_PROGRESS_QUERY_POOL(
      "Subscription-Consensus-Progress-Query-Pool", ThreadModule.COMPUTE),
  SUBSCRIPTION_CONSENSUS_PROGRESS_BROADCASTER(
      "Subscription-Consensus-Progress-Broadcaster", ThreadModule.COMPUTE),
  SUBSCRIPTION_RUNTIME_META_SYNCER("Subscription-Runtime-Meta-Syncer", ThreadModule.COMPUTE),
  WINDOW_EVALUATION_SERVICE("WindowEvaluationTaskPoolManager", ThreadModule.COMPUTE),
  STATEFUL_TRIGGER_INFORMATION_UPDATER(
      "Stateful-Trigger-Information-Updater", ThreadModule.COMPUTE),
  MEMORY_PERIODICAL_JOB_EXECUTOR("Memory-Periodical-Job-Executor", ThreadModule.COMPUTE),
  // -------------------------- JVM --------------------------
  // NOTICE: The thread name of jvm cannot be edited here!
  // We list the thread name here just for distinguishing what module the thread belongs to.
  JVM_PAUSE_MONITOR("JvmPauseMonitor", ThreadModule.JVM),
  JVM_GC_STATISTICS_MONITOR("JVM-GC-Statistics-Monitor", ThreadModule.JVM),
  PARALLEL_GC("GC task thread", ThreadModule.JVM),
  G1_GC("GC Thread", ThreadModule.JVM),
  G1_MAIN_MARKER("G1 Main Marker", ThreadModule.JVM),
  G1_CONC("G1 Conc", ThreadModule.JVM),
  G1_REFINE("G1 Refine", ThreadModule.JVM),
  G1_YOUNG_REMSET_SAMPLING("G1 Young RemSet Sampling", ThreadModule.JVM),
  COMPILE("CompilerThread", ThreadModule.JVM),
  VM_PERIODIC_TASK("VM Periodic Task Thread", ThreadModule.JVM),
  VM_THREAD("VM Thread", ThreadModule.JVM),
  REFERENCE_HANDLER("Reference Handler", ThreadModule.JVM),
  FINALIZER("Finalizer", ThreadModule.JVM),
  SIGNAL_DISPATCHER("Signal Dispatcher", ThreadModule.JVM),
  DESTROY_JVM("DestroyJavaVM", ThreadModule.JVM),
  COMMON_CLEANER("Common-Cleaner", ThreadModule.JVM),
  // -------------------------- LogThread --------------------------
  LOG_BACK("logback", ThreadModule.LOG_BACK),
  // -------------------------- Metrics --------------------------
  SYSTEM_SCHEDULE_METRICS("SystemScheduleMetrics", ThreadModule.METRICS),
  RESOURCE_CONTROL_DISK_STATISTIC("ResourceControl-DataRegionDiskStatistics", ThreadModule.METRICS),
  PROMETHEUS_REPORTER_SNAPSHOT_UPDATER("PrometheusReporter-Snapshot-Updater", ThreadModule.METRICS),
  PROMETHEUS_REACTOR_HTTP_EPOLL("reactor-http-epoll", ThreadModule.METRICS),
  PROMETHEUS_REACTOR_HTTP_NIO("reactor-http-nio", ThreadModule.METRICS),
  PROMETHEUS_BOUNDED_ELASTIC("boundedElastic-evictor", ThreadModule.METRICS),
  // -------------------------- Other --------------------------
  ACTIVE_LOAD_TSFILE_LOADER("Active-Load-TsFile-Loader", ThreadModule.OTHER),
  ACTIVE_LOAD_DIR_SCANNER("Active-Load-Dir-Scanner", ThreadModule.OTHER),
  ACTIVE_LOAD_METRICS_COLLECTOR("Active-Load-Metrics-Collector", ThreadModule.OTHER),
  SETTLE("Settle", ThreadModule.OTHER),
  INFLUXDB_RPC_SERVICE("InfluxdbRPC-Service", ThreadModule.OTHER),
  INFLUXDB_RPC_PROCESSOR("InfluxdbRPC-Processor", ThreadModule.OTHER),
  STORAGE_ENGINE_CACHED_POOL("StorageEngine", ThreadModule.OTHER),
  DATANODE_SHUTDOWN_HOOK("DataNode-Shutdown-Hook", ThreadModule.OTHER),
  DATANODE_TOPOLOGY_PROBING("DataNode-Topology-Probing", ThreadModule.OTHER),
  UPGRADE_TASK("UpgradeThread", ThreadModule.OTHER),
  REGION_MIGRATE("Region-Migrate-Pool", ThreadModule.OTHER),
  STORAGE_ENGINE_RECOVER_TRIGGER("StorageEngine-RecoverTrigger", ThreadModule.OTHER),
  FILE_TIME_INDEX_RECORD("FileTimeIndexRecord", ThreadModule.OTHER),
  TABLE_SIZE_INDEX_RECORD("TableSizeIndexRecord", ThreadModule.OTHER),
  FIND_EARLIEST_TIME_SLOT_PARALLEL_POOL("FindEarliestTimeSlot-Parallel-Pool", ThreadModule.OTHER),
  DATA_PARTITION_RECOVER_PARALLEL_POOL("DataPartitionRecover-Parallel-Pool", ThreadModule.OTHER),

  // the unknown thread name is used for metrics
  UNKNOWN("UNKNOWN", ThreadModule.UNKNOWN);

  private static final Logger LOGGER = LoggerFactory.getLogger(ThreadName.class);

  // Match longer names (e.g. PBTree-Flush-Monitor) before their substrings (Flush).
  // Ratis patterns are fallbacks and UNKNOWN is only used when nothing matches.
  private static final ThreadName[] MATCH_ORDER =
      Arrays.stream(values())
          .filter(pool -> pool != UNKNOWN)
          .sorted(Comparator.comparingInt(ThreadName::literalLength).reversed())
          .toArray(ThreadName[]::new);

  private final String name;
  private final ThreadModule module;
  private final Pattern pattern;

  ThreadName(String name, ThreadModule module) {
    this.name = name;
    this.module = module;
    this.pattern = null;
  }

  ThreadName(Pattern pattern, ThreadModule module) {
    this.name = pattern.pattern();
    this.module = module;
    this.pattern = pattern;
  }

  public String getName() {
    return name;
  }

  private int literalLength() {
    return pattern == null ? name.length() : 0;
  }

  public static ThreadModule getModuleTheThreadBelongs(String givenThreadName) {
    return match(givenThreadName).module;
  }

  public static ThreadName getThreadPoolTheThreadBelongs(String givenThreadName) {
    ThreadName pool = match(givenThreadName);
    if (pool == UNKNOWN) {
      LOGGER.debug(CommonMessages.UNKNOWN_THREAD_NAME, givenThreadName);
    }
    return pool;
  }

  private static ThreadName match(String givenThreadName) {
    for (ThreadName pool : MATCH_ORDER) {
      if (pool.pattern == null
          ? givenThreadName.contains(pool.name)
          : pool.pattern.matcher(givenThreadName).find()) {
        return pool;
      }
    }
    return UNKNOWN;
  }
}
