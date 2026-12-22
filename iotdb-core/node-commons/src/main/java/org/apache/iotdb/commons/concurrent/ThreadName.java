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
import java.util.EnumMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

public enum ThreadName {
  // -------------------------- QueryThread --------------------------
  QUERY_WORKER("Query-Worker-Thread"),
  QUERY_SENTINEL("Query-Sentinel-Thread"),
  TIMED_QUERY_SQL_COUNT("Timed-Query-SQL-Count"),
  FRAGMENT_INSTANCE_MANAGEMENT("Fragment-Instance-Management"),
  FRAGMENT_INSTANCE_NOTIFICATION("Fragment-Instance-Notification"),
  FRAGMENT_INSTANCE_DISPATCH("Fragment-Instance-Dispatch"),
  DRIVER_TASK_SCHEDULER_NOTIFICATION("Driver-Task-Scheduler-Notification"),
  EXPIRED_QUERIES_INFO_CLEAR("Expired-Queries-Info-Clear"),
  // -------------------------- MPP --------------------------
  MPP_COORDINATOR_SCHEDULED_EXECUTOR("MPP-Coordinator-Scheduled-Executor"),
  MPP_DATA_EXCHANGE_TASK_EXECUTOR("MPP-Data-Exchange-Task-Executors"),
  ASYNC_DATANODE_CLIENT_POOL("AsyncDataNodeInternalServiceClientPool"),
  MPP_DATA_EXCHANGE_RPC_SERVICE("MPPDataExchangeRPC-Service"),
  MPP_DATA_EXCHANGE_RPC_PROCESSOR("MPPDataExchangeRPC-Processor"),
  MPP_COORDINATOR_EXECUTOR_POOL("MPP-Coordinator-Executor"),
  DATANODE_INTERNAL_RPC_SERVICE("DataNodeInternalRPC-Service"),
  DATANODE_INTERNAL_RPC_PROCESSOR("DataNodeInternalRPC-Processor"),
  ASYNC_DATANODE_MPP_DATA_EXCHANGE_CLIENT_POOL("AsyncDataNodeMPPDataExchangeServiceClientPool"),
  // -------------------------- Compaction --------------------------
  COMPACTION_WORKER("Compaction-Worker"),
  COMPACTION_SUB_TASK("Compaction-Sub-Task"),
  COMPACTION_SCHEDULE("Compaction-Schedule"),
  // -------------------------- Wal --------------------------
  WAL_SERIALIZE("WAL-Serialize"),
  WAL_SYNC("WAL-Sync"),
  WAL_DELETE("WAL-Delete"),
  WAL_RECOVER("WAL-Recover"),
  TSFILE_RECOVER("TsFile-Recover"),
  // -------------------------- Flush --------------------------
  FLUSH("Flush"),
  FLUSH_SUB_TASK("Flush-SubTask"),
  FLUSH_TASK_SUBMIT("FlushTask-Submit-Pool"),
  TIMED_FLUSH_SEQ_MEMTABLE("Timed-Flush-Seq-Memtable"),
  TIMED_FLUSH_UNSEQ_MEMTABLE("Timed-Flush-Unseq-Memtable"),
  // -------------------------- SchemaEngine --------------------------
  SCHEMA_REGION_RELEASE_PROCESSOR("SchemaRegion-Release-Task-Processor"),
  SCHEMA_REGION_RECOVER_TASK("SchemaRegion-Recover-Task"),
  SCHEMA_FORCE_MLOG("SchemaEngine-TimedForceMLog-Thread"),
  PBTREE_RELEASE_MONITOR("PBTree-Release-Task-Monitor"),
  PBTREE_FLUSH_MONITOR("PBTree-Flush-Monitor"),
  PBTREE_WORKER_POOL("PBTree-Worker-Pool"),
  GENERAL_REGION_ATTRIBUTE_SECURITY_SERVICE("General-Region-Attribute-Security-Service"),
  SCHEMA_PARALLEL_POOL("Schema-Parallel-Pool"),

  // -------------------------- ClientService --------------------------
  CLIENT_RPC_SERVICE("ClientRPC-Service"),
  CLIENT_RPC_PROCESSOR("ClientRPC-Processor"),
  // -------------------------- ConfigNode-RPC --------------------------
  CONFIGNODE_RPC_SERVICE("ConfigNodeRPC-Service"),
  CONFIGNODE_RPC_PROCESSOR("ConfigNodeRPC-Processor"),
  ASYNC_CONFIGNODE_CLIENT_POOL("AsyncConfigNodeIServiceClientPool"),
  // -------------------------- ConfigNode-Query --------------------------
  CQ_SCHEDULER("CQ-Scheduler"),
  // -------------------------- ConfigNode-Write --------------------------
  CONFIG_NODE_SIMPLE_CONSENSUS_WAL_FLUSH("ConfigNode-Simple-Consensus-WAL-Flush-Thread"),
  // -------------------------- ConfigNode-Heartbeat --------------------------
  CONFIG_NODE_HEART_BEAT_SERVICE("Cluster-Heartbeat-Service"),
  CONFIG_NODE_TOPOLOGY_SERVICE("Topology-Service"),
  ASYNC_CONFIGNODE_HEARTBEAT_CLIENT_POOL("AsyncConfigNodeHeartbeatServiceClientPool"),
  ASYNC_DATANODE_HEARTBEAT_CLIENT_POOL("AsyncDataNodeHeartbeatServiceClientPool"),
  // -------------------------- ConfigNode-LoadBalance --------------------------
  CONFIG_NODE_LOAD_STATISTIC("Cluster-LoadStatistics-Service"),
  CONFIG_NODE_EVENT_SERVICE("Cluster-Event-Service"),
  CONFIG_NODE_LOAD_PUBLISHER("Cluster-LoadStatistics-Publisher"),
  // -------------------------- ConfigNode-RegionManagement --------------------------
  CONFIG_NODE_REGION_MAINTAINER("IoTDB-Region-Maintainer"),
  // -------------------------- ConfigNode-Recover --------------------------
  CONFIG_NODE_RECOVER("ConfigNode-Manager-Recovery"),
  CONFIG_NODE_LEADER_SERVICES_TRANSITION("ConfigNode-Leader-Services-Transition"),
  // -------------------------- ConfigNode-Procedure ------------------------
  // TODO: Use Thread Pool to manage the procedure thread @Potato
  CONFIG_NODE_PROCEDURE_WORKER("ProcedureWorkerGroup"),
  CONFIG_NODE_TIMEOUT_EXECUTOR("ProcedureTimeoutExecutor"),
  CONFIG_NODE_WORKER_THREAD_MONITOR("ProcedureWorkerThreadMonitor"),
  CONFIG_NODE_RETRY_FAILED_TASK("Cluster-RetryFailedTasks-Service"),
  RELOAD_TABLE_METADATA_CACHE("Reload-Table-Metadata-Cache"),
  CHECK_DN_LEASE_STATUS("Check-DN-Lease-Status"),
  // -------------------------- IoTConsensusV2 --------------------------
  IOT_CONSENSUS_V2_RPC_SERVICE("IoTConsensusV2RPC-Service"),
  IOT_CONSENSUS_V2_RPC_PROCESSOR("IoTConsensusV2RPC-Processor"),
  ASYNC_DATANODE_IOT_CONSENSUS_V2_CLIENT_POOL("AsyncDataNodeIoTConsensusV2ServiceClientPool"),
  IOT_CONSENSUS_V2_DELETION_SERIALIZE("DAL-Serialize"),
  IOT_CONSENSUS_V2_TSFILE_WRITER_CHECKER("IoTConsensusV2-TsFileWriter-Checker"),
  IOT_CONSENSUS_V2_BACKGROUND_TASK_EXECUTOR("IoTConsensusV2BackgroundTaskExecutor"),

  // -------------------------- IoTConsensus --------------------------
  IOT_CONSENSUS_RPC_SERVICE("IoTConsensusRPC-Service"),
  IOT_CONSENSUS_RPC_PROCESSOR("IoTConsensusRPC-Processor"),
  ASYNC_DATANODE_IOT_CONSENSUS_CLIENT_POOL("AsyncDataNodeIoTConsensusServiceClientPool"),
  LOG_DISPATCHER("LogDispatcher"),
  IOT_CONSENSUS_BACKGROUND_TASK_EXECUTOR("IoTConsensusBackgroundTaskExecutor"),
  // -------------------------- Ratis --------------------------
  // NOTICE: The thread name of ratis cannot be edited here!
  // We list the thread name here just for distinguishing what module the thread belongs to.
  RAFT_SERVER_PROXY_EXECUTOR("\\d+-impl-thread"),
  RAFT_SERVER_EXECUTOR("\\d+-server-thread"),
  RAFT_SERVER_CLIENT_EXECUTOR("\\d+-client-thread"),
  SEGMENT_RAFT_WORKER("SegmentedRaftLogWorker"),
  STATE_MACHINE_UPDATER("StateMachineUpdater"),
  FOLLOWER_STATE("FollowerState"),
  LEADER_STATE_IMPL_PROCESSOR("LeaderStateImpl"),
  LEADER_ELECTION("LeaderElection"),
  LOG_APPENDER("GrpcLogAppender"),
  EVENT_PROCESSOR("EventProcessor"),
  RATIS_BG_DISK_GUARDIAN("RatisBgDiskGuardian"),
  GRPC_DEFAULT_BOSS_ELG("grpc-default-boss-ELG"),
  GRPC_DEFAULT_EXECUTOR("grpc-default-executor"),
  GPRC_DEFAULT_WORKER_ELG("grpc-default-worker-ELG"),
  GROUP_MANAGEMENT("groupManagement"),
  // -------------------------- Compute --------------------------
  PIPE_SOURCE_DISRUPTOR("Pipe-Source-Disruptor"),
  PIPE_PROCESSOR_EXECUTOR_POOL("Pipe-Processor-Executor-Pool"),
  PIPE_SINK_EXECUTOR_POOL("Pipe-Sink-Executor-Pool"),
  IOT_CONSENSUS_V2_EXECUTOR_POOL("Pipe-Consensus-Executor-Pool"),
  PIPE_CONFIGNODE_EXECUTOR_POOL("Pipe-ConfigNode-Executor-Pool"),
  PIPE_SUBTASK_CALLBACK_EXECUTOR_POOL("Pipe-SubTask-Callback-Executor-Pool"),
  PIPE_TSFILE_ASYNC_SEND_POOL("Pipe-TsFile-Async-Send-Pool"),
  PIPE_RUNTIME_META_SYNCER("Pipe-Runtime-Meta-Syncer"),
  PIPE_RUNTIME_HEARTBEAT("Pipe-Runtime-Heartbeat"),
  PIPE_RUNTIME_PROCEDURE_SUBMITTER("Pipe-Runtime-Procedure-Submitter"),
  PIPE_RUNTIME_PERIODICAL_JOB_EXECUTOR("Pipe-Runtime-Periodical-Job-Executor"),
  PIPE_RUNTIME_PERIODICAL_PHANTOM_REFERENCE_CLEANER(
      "Pipe-Runtime-Periodical-Phantom-Reference-Cleaner"),
  PIPE_ASYNC_SINK_CLIENT_POOL("Pipe-Async-Sink-Client-Pool"),
  PIPE_RECEIVER_AIR_GAP_AGENT("Pipe-Receiver-Air-Gap-Agent"),
  PIPE_AIR_GAP_RECEIVER("Pipe-Air-Gap-Receiver"),
  PIPE_PARALLEL_EXECUTION_POOL("Pipe-Parallel-Execution-Pool"),
  PIPE_TERMINATE_EXECUTION_POOL("Pipe-Terminate-Execution-Pool"),
  LOAD_DATATYPE_CONVERT_POOL("Load-Datatype-Convert-Pool"),
  SUBSCRIPTION_EXECUTOR_POOL("Subscription-Executor-Pool"),
  SUBSCRIPTION_CONSENSUS_PREFETCH_EXECUTOR_POOL("Subscription-Consensus-Prefetch-Executor-Pool"),
  SUBSCRIPTION_CONSENSUS_PREFETCH_SCHEDULER("Subscription-Consensus-Prefetch-Scheduler"),
  SUBSCRIPTION_CONSENSUS_PROGRESS_QUERY_POOL("Subscription-Consensus-Progress-Query-Pool"),
  SUBSCRIPTION_CONSENSUS_PROGRESS_BROADCASTER("Subscription-Consensus-Progress-Broadcaster"),
  SUBSCRIPTION_RUNTIME_META_SYNCER("Subscription-Runtime-Meta-Syncer"),
  WINDOW_EVALUATION_SERVICE("WindowEvaluationTaskPoolManager"),
  STATEFUL_TRIGGER_INFORMATION_UPDATER("Stateful-Trigger-Information-Updater"),
  MEMORY_PERIODICAL_JOB_EXECUTOR("Memory-Periodical-Job-Executor"),
  // -------------------------- JVM --------------------------
  // NOTICE: The thread name of jvm cannot be edited here!
  // We list the thread name here just for distinguishing what module the thread belongs to.
  JVM_PAUSE_MONITOR("JvmPauseMonitor"),
  JVM_GC_STATISTICS_MONITOR("JVM-GC-Statistics-Monitor"),
  PARALLEL_GC("GC task thread"),
  G1_GC("GC Thread"),
  G1_MAIN_MARKER("G1 Main Marker"),
  G1_CONC("G1 Conc"),
  G1_REFINE("G1 Refine"),
  G1_YOUNG_REMSET_SAMPLING("G1 Young RemSet Sampling"),
  COMPILE("CompilerThread"),
  VM_PERIODIC_TASK("VM Periodic Task Thread"),
  VM_THREAD("VM Thread"),
  REFERENCE_HANDLER("Reference Handler"),
  FINALIZER("Finalizer"),
  SIGNAL_DISPATCHER("Signal Dispatcher"),
  DESTROY_JVM("DestroyJavaVM"),
  COMMON_CLEANER("Common-Cleaner"),
  // -------------------------- LogThread --------------------------
  LOG_BACK("logback"),
  // -------------------------- Metrics --------------------------
  SYSTEM_SCHEDULE_METRICS("SystemScheduleMetrics"),
  RESOURCE_CONTROL_DISK_STATISTIC("ResourceControl-DataRegionDiskStatistics"),
  PROMETHEUS_REPORTER_SNAPSHOT_UPDATER("PrometheusReporter-Snapshot-Updater"),
  PROMETHEUS_REACTOR_HTTP_EPOLL("reactor-http-epoll"),
  PROMETHEUS_REACTOR_HTTP_NIO("reactor-http-nio"),
  PROMETHEUS_BOUNDED_ELASTIC("boundedElastic-evictor"),
  // -------------------------- Other --------------------------
  ACTIVE_LOAD_TSFILE_LOADER("Active-Load-TsFile-Loader"),
  ACTIVE_LOAD_DIR_SCANNER("Active-Load-Dir-Scanner"),
  ACTIVE_LOAD_METRICS_COLLECTOR("Active-Load-Metrics-Collector"),
  SETTLE("Settle"),
  INFLUXDB_RPC_SERVICE("InfluxdbRPC-Service"),
  INFLUXDB_RPC_PROCESSOR("InfluxdbRPC-Processor"),
  STORAGE_ENGINE_CACHED_POOL("StorageEngine"),
  DATANODE_SHUTDOWN_HOOK("DataNode-Shutdown-Hook"),
  DATANODE_TOPOLOGY_PROBING("DataNode-Topology-Probing"),
  UPGRADE_TASK("UpgradeThread"),
  REGION_MIGRATE("Region-Migrate-Pool"),
  STORAGE_ENGINE_RECOVER_TRIGGER("StorageEngine-RecoverTrigger"),
  FILE_TIME_INDEX_RECORD("FileTimeIndexRecord"),
  TABLE_SIZE_INDEX_RECORD("TableSizeIndexRecord"),
  FIND_EARLIEST_TIME_SLOT_PARALLEL_POOL("FindEarliestTimeSlot-Parallel-Pool"),
  DATA_PARTITION_RECOVER_PARALLEL_POOL("DataPartitionRecover-Parallel-Pool"),

  // the unknown thread name is used for metrics
  UNKNOWN("UNKNOWN");

  private static final Logger LOGGER = LoggerFactory.getLogger(ThreadName.class);
  private static final Set<ThreadName> queryThreadNames =
      new HashSet<>(
          Arrays.asList(
              QUERY_WORKER,
              QUERY_SENTINEL,
              TIMED_QUERY_SQL_COUNT,
              FRAGMENT_INSTANCE_MANAGEMENT,
              FRAGMENT_INSTANCE_NOTIFICATION,
              FRAGMENT_INSTANCE_DISPATCH,
              DRIVER_TASK_SCHEDULER_NOTIFICATION,
              EXPIRED_QUERIES_INFO_CLEAR));
  private static final Set<ThreadName> mppThreadNames =
      new HashSet<>(
          Arrays.asList(
              MPP_COORDINATOR_SCHEDULED_EXECUTOR,
              MPP_DATA_EXCHANGE_TASK_EXECUTOR,
              ASYNC_DATANODE_CLIENT_POOL,
              MPP_DATA_EXCHANGE_RPC_SERVICE,
              MPP_DATA_EXCHANGE_RPC_PROCESSOR,
              MPP_COORDINATOR_EXECUTOR_POOL,
              DATANODE_INTERNAL_RPC_SERVICE,
              DATANODE_INTERNAL_RPC_PROCESSOR,
              ASYNC_DATANODE_MPP_DATA_EXCHANGE_CLIENT_POOL));
  private static final Set<ThreadName> compactionThreadNames =
      new HashSet<>(Arrays.asList(COMPACTION_WORKER, COMPACTION_SUB_TASK, COMPACTION_SCHEDULE));

  private static final Set<ThreadName> walThreadNames =
      new HashSet<>(
          Arrays.asList(WAL_SERIALIZE, WAL_SYNC, WAL_DELETE, WAL_RECOVER, TSFILE_RECOVER));

  private static final Set<ThreadName> flushThreadNames =
      new HashSet<>(
          Arrays.asList(
              FLUSH,
              FLUSH_SUB_TASK,
              FLUSH_TASK_SUBMIT,
              TIMED_FLUSH_SEQ_MEMTABLE,
              TIMED_FLUSH_UNSEQ_MEMTABLE));
  private static final Set<ThreadName> schemaEngineThreadNames =
      new HashSet<>(
          Arrays.asList(
              SCHEMA_REGION_RELEASE_PROCESSOR,
              SCHEMA_REGION_RECOVER_TASK,
              PBTREE_RELEASE_MONITOR,
              SCHEMA_FORCE_MLOG,
              PBTREE_FLUSH_MONITOR,
              PBTREE_WORKER_POOL,
              GENERAL_REGION_ATTRIBUTE_SECURITY_SERVICE,
              SCHEMA_PARALLEL_POOL));

  private static final Set<ThreadName> clientServiceThreadNames =
      new HashSet<>(Arrays.asList(CLIENT_RPC_SERVICE, CLIENT_RPC_PROCESSOR));

  private static final Set<ThreadName> iotConsensusThreadNames =
      new HashSet<>(
          Arrays.asList(
              IOT_CONSENSUS_RPC_SERVICE,
              IOT_CONSENSUS_RPC_PROCESSOR,
              ASYNC_DATANODE_IOT_CONSENSUS_CLIENT_POOL,
              LOG_DISPATCHER,
              IOT_CONSENSUS_BACKGROUND_TASK_EXECUTOR));

  private static final Set<ThreadName> iotConsensusV2ThreadNames =
      new HashSet<>(
          Arrays.asList(
              IOT_CONSENSUS_V2_RPC_SERVICE,
              IOT_CONSENSUS_V2_RPC_PROCESSOR,
              ASYNC_DATANODE_IOT_CONSENSUS_V2_CLIENT_POOL,
              IOT_CONSENSUS_V2_DELETION_SERIALIZE,
              IOT_CONSENSUS_V2_TSFILE_WRITER_CHECKER,
              IOT_CONSENSUS_V2_BACKGROUND_TASK_EXECUTOR,
              IOT_CONSENSUS_V2_EXECUTOR_POOL));

  private static final Set<ThreadName> ratisThreadNames =
      new HashSet<>(
          Arrays.asList(
              RAFT_SERVER_PROXY_EXECUTOR,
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
              GPRC_DEFAULT_WORKER_ELG,
              GRPC_DEFAULT_EXECUTOR,
              GROUP_MANAGEMENT));
  private static final Set<ThreadName> computeThreadNames =
      new HashSet<>(
          Arrays.asList(
              PIPE_SOURCE_DISRUPTOR,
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
              MEMORY_PERIODICAL_JOB_EXECUTOR));

  private static final Set<ThreadName> jvmThreadNames =
      new HashSet<>(
          Arrays.asList(
              JVM_PAUSE_MONITOR,
              JVM_GC_STATISTICS_MONITOR,
              PARALLEL_GC,
              G1_GC,
              G1_MAIN_MARKER,
              G1_REFINE,
              G1_CONC,
              G1_YOUNG_REMSET_SAMPLING,
              COMPILE,
              VM_PERIODIC_TASK,
              VM_THREAD,
              REFERENCE_HANDLER,
              FINALIZER,
              SIGNAL_DISPATCHER,
              DESTROY_JVM,
              COMMON_CLEANER));
  private static final Set<ThreadName> configNodeRpcThreadNames =
      new HashSet<>(
          Arrays.asList(
              CONFIGNODE_RPC_SERVICE, CONFIGNODE_RPC_PROCESSOR, ASYNC_CONFIGNODE_CLIENT_POOL));

  private static final Set<ThreadName> configNodeQueryThreadNames =
      new HashSet<>(Arrays.asList(CQ_SCHEDULER));

  private static final Set<ThreadName> configNodeWriteThreadNames =
      new HashSet<>(Arrays.asList(CONFIG_NODE_SIMPLE_CONSENSUS_WAL_FLUSH));

  private static final Set<ThreadName> configNodeHeartbeatThreadNames =
      new HashSet<>(
          Arrays.asList(
              CONFIG_NODE_HEART_BEAT_SERVICE,
              CONFIG_NODE_TOPOLOGY_SERVICE,
              ASYNC_CONFIGNODE_HEARTBEAT_CLIENT_POOL,
              ASYNC_DATANODE_HEARTBEAT_CLIENT_POOL));

  private static final Set<ThreadName> configNodeLoadBalanceThreadNames =
      new HashSet<>(
          Arrays.asList(
              CONFIG_NODE_LOAD_STATISTIC, CONFIG_NODE_EVENT_SERVICE, CONFIG_NODE_LOAD_PUBLISHER));

  private static final Set<ThreadName> configNodeRegionManagementThreadNames =
      new HashSet<>(Arrays.asList(CONFIG_NODE_REGION_MAINTAINER));

  private static final Set<ThreadName> configNodeRecoverThreadNames =
      new HashSet<>(Arrays.asList(CONFIG_NODE_RECOVER, CONFIG_NODE_LEADER_SERVICES_TRANSITION));

  private static final Set<ThreadName> configNodeProcedureThreadNames =
      new HashSet<>(
          Arrays.asList(
              CONFIG_NODE_PROCEDURE_WORKER,
              CONFIG_NODE_WORKER_THREAD_MONITOR,
              CONFIG_NODE_TIMEOUT_EXECUTOR,
              CONFIG_NODE_RETRY_FAILED_TASK,
              RELOAD_TABLE_METADATA_CACHE,
              CHECK_DN_LEASE_STATUS));

  private static final Set<ThreadName> metricsThreadNames =
      new HashSet<>(
          Arrays.asList(
              SYSTEM_SCHEDULE_METRICS,
              RESOURCE_CONTROL_DISK_STATISTIC,
              PROMETHEUS_REPORTER_SNAPSHOT_UPDATER,
              PROMETHEUS_REACTOR_HTTP_EPOLL,
              PROMETHEUS_REACTOR_HTTP_NIO,
              PROMETHEUS_BOUNDED_ELASTIC));
  private static final Set<ThreadName> otherThreadNames =
      new HashSet<>(
          Arrays.asList(
              ACTIVE_LOAD_TSFILE_LOADER,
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
              DATA_PARTITION_RECOVER_PARALLEL_POOL));

  private static final Map<ThreadName, ThreadModule> THREAD_MODULES =
      new EnumMap<>(ThreadName.class);

  static {
    registerModule(queryThreadNames, ThreadModule.QUERY);
    registerModule(mppThreadNames, ThreadModule.MPP);
    registerModule(compactionThreadNames, ThreadModule.COMPACTION);
    registerModule(walThreadNames, ThreadModule.WAL);
    registerModule(flushThreadNames, ThreadModule.FLUSH);
    registerModule(schemaEngineThreadNames, ThreadModule.SCHEMA_ENGINE);
    registerModule(clientServiceThreadNames, ThreadModule.CLIENT_SERVICE);
    registerModule(iotConsensusThreadNames, ThreadModule.IOT_CONSENSUS);
    registerModule(iotConsensusV2ThreadNames, ThreadModule.IOT_CONSENSUS_V2);
    registerModule(ratisThreadNames, ThreadModule.RATIS_CONSENSUS);
    registerModule(computeThreadNames, ThreadModule.COMPUTE);
    registerModule(jvmThreadNames, ThreadModule.JVM);
    registerModule(metricsThreadNames, ThreadModule.METRICS);
    registerModule(configNodeRpcThreadNames, ThreadModule.RPC);
    registerModule(configNodeQueryThreadNames, ThreadModule.QUERY);
    registerModule(configNodeWriteThreadNames, ThreadModule.WRITE);
    registerModule(configNodeHeartbeatThreadNames, ThreadModule.HEARTBEAT);
    registerModule(configNodeLoadBalanceThreadNames, ThreadModule.LOAD_BALANCE);
    registerModule(configNodeRegionManagementThreadNames, ThreadModule.REGION_MANAGEMENT);
    registerModule(configNodeRecoverThreadNames, ThreadModule.RECOVER);
    registerModule(configNodeProcedureThreadNames, ThreadModule.PROCEDURE);
    registerModule(otherThreadNames, ThreadModule.OTHER);
    THREAD_MODULES.put(LOG_BACK, ThreadModule.LOG_BACK);
  }

  private static void registerModule(Set<ThreadName> pools, ThreadModule module) {
    pools.forEach(pool -> THREAD_MODULES.put(pool, module));
  }

  // Match longer names (e.g. PBTree-Flush-Monitor) before their substrings (Flush).
  // Ratis patterns are fallbacks and UNKNOWN is only used when nothing matches.
  private static final ThreadName[] MATCH_ORDER =
      Arrays.stream(values())
          .filter(pool -> pool != UNKNOWN)
          .sorted(Comparator.comparingInt(ThreadName::literalLength).reversed())
          .toArray(ThreadName[]::new);

  private final String name;
  private final Pattern pattern;

  ThreadName(String name) {
    this.name = name;
    this.pattern = name.contains("\\d") ? Pattern.compile(name) : null;
  }

  public String getName() {
    return name;
  }

  private int literalLength() {
    return pattern == null ? name.length() : 0;
  }

  public static ThreadModule getModuleTheThreadBelongs(String givenThreadName) {
    return THREAD_MODULES.getOrDefault(match(givenThreadName), ThreadModule.UNKNOWN);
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
