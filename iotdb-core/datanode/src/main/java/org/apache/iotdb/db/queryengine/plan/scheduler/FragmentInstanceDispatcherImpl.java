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

package org.apache.iotdb.db.queryengine.plan.scheduler;

import org.apache.iotdb.calc.metric.QueryExecutionMetricSet;
import org.apache.iotdb.common.rpc.thrift.TEndPoint;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.audit.UserDataTransferErrorCode;
import org.apache.iotdb.commons.client.IClientManager;
import org.apache.iotdb.commons.client.async.AsyncDataNodeInternalServiceClient;
import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.client.sync.SyncDataNodeInternalServiceClient;
import org.apache.iotdb.commons.conf.CommonConfig;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.consensus.ConsensusGroupId;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.service.metric.PerformanceOverviewMetrics;
import org.apache.iotdb.commons.utils.RetryUtils;
import org.apache.iotdb.consensus.exception.ConsensusGroupNotExistException;
import org.apache.iotdb.consensus.exception.RatisReadUnavailableException;
import org.apache.iotdb.db.audit.DataNodeUserDataTransferAuditor;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.exception.mpp.FragmentInstanceDispatchException;
import org.apache.iotdb.db.exception.query.KilledByOthersException;
import org.apache.iotdb.db.exception.query.QueryTimeoutRuntimeException;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.MPPQueryContext;
import org.apache.iotdb.db.queryengine.execution.executor.RegionExecutionResult;
import org.apache.iotdb.db.queryengine.execution.executor.RegionReadExecutor;
import org.apache.iotdb.db.queryengine.execution.executor.RegionWriteExecutor;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceManager;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.analyze.QueryType;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.db.queryengine.plan.planner.plan.SubPlan;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableSchemaQuerySuccessfulCallbackVisitor;
import org.apache.iotdb.db.queryengine.plan.relational.planner.node.schema.TableSchemaQueryWriteVisitor;
import org.apache.iotdb.db.utils.SetThreadName;
import org.apache.iotdb.mpp.rpc.thrift.TFragmentInstance;
import org.apache.iotdb.mpp.rpc.thrift.TPlanNode;
import org.apache.iotdb.mpp.rpc.thrift.TQueryAdmissionToken;
import org.apache.iotdb.mpp.rpc.thrift.TSendBatchPlanNodeReq;
import org.apache.iotdb.mpp.rpc.thrift.TSendFragmentInstanceReq;
import org.apache.iotdb.mpp.rpc.thrift.TSendFragmentInstanceResp;
import org.apache.iotdb.mpp.rpc.thrift.TSendSinglePlanNodeReq;
import org.apache.iotdb.mpp.rpc.thrift.TSendSinglePlanNodeResp;
import org.apache.iotdb.rpc.RpcUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.thrift.TApplicationException;
import org.apache.thrift.TException;
import org.apache.thrift.transport.TTransportException;
import org.apache.tsfile.external.commons.lang3.exception.ExceptionUtils;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.utils.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

import static org.apache.iotdb.calc.metric.QueryExecutionMetricSet.DISPATCH_READ;
import static org.apache.iotdb.db.utils.ErrorHandlingUtils.onThriftFrameOversizeException;
import static org.apache.ratis.thirdparty.com.google.common.util.concurrent.Futures.immediateFuture;

public class FragmentInstanceDispatcherImpl implements IFragInstanceDispatcher {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(FragmentInstanceDispatcherImpl.class);

  private static final CommonConfig COMMON_CONFIG = CommonDescriptor.getInstance().getConfig();
  private final QueryType type;
  private final MPPQueryContext queryContext;
  private final int queryAttemptId;
  private final long admissionWindowMs;
  private final LongSupplier ticker;
  private final Map<TEndPoint, CachedAdmission> admissionCache = new ConcurrentHashMap<>();
  // Protected by this, also used to serialize token publication against abort().
  private final Map<TEndPoint, TQueryAdmissionToken> issuedAdmissionTokens = new HashMap<>();
  private volatile boolean aborted;
  private final AtomicReference<LinkedBlockingQueue<Pair<SubPlan, Boolean>>> dispatchQueue =
      new AtomicReference<>();
  private final String localhostIpAddr;
  private final int localhostInternalPort;
  private final IClientManager<TEndPoint, SyncDataNodeInternalServiceClient>
      syncInternalServiceClientManager;
  private final IClientManager<TEndPoint, AsyncDataNodeInternalServiceClient>
      asyncInternalServiceClientManager;

  private static final QueryExecutionMetricSet QUERY_EXECUTION_METRIC_SET =
      QueryExecutionMetricSet.getInstance();
  private static final PerformanceOverviewMetrics PERFORMANCE_OVERVIEW_METRICS =
      PerformanceOverviewMetrics.getInstance();

  private static final String DISPATCH_FAILED = "[DispatchFailed]";

  private static final String UNEXPECTED_ERRORS =
      DataNodeQueryMessages.EXCEPTION_UNEXPECTED_ERRORS_E69A798F;

  private final long maxRetryDurationInNs;

  public FragmentInstanceDispatcherImpl(
      QueryType type,
      MPPQueryContext queryContext,
      IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> syncInternalServiceClientManager,
      IClientManager<TEndPoint, AsyncDataNodeInternalServiceClient>
          asyncInternalServiceClientManager) {
    this(
        type,
        queryContext,
        syncInternalServiceClientManager,
        asyncInternalServiceClientManager,
        System::nanoTime);
  }

  FragmentInstanceDispatcherImpl(
      QueryType type,
      MPPQueryContext queryContext,
      IClientManager<TEndPoint, SyncDataNodeInternalServiceClient> syncInternalServiceClientManager,
      IClientManager<TEndPoint, AsyncDataNodeInternalServiceClient>
          asyncInternalServiceClientManager,
      LongSupplier ticker) {
    this.type = type;
    this.queryContext = queryContext;
    this.queryAttemptId = queryContext.getQueryAttemptId();
    this.ticker = ticker;
    // Budget both the initial RPC and the supported reconnect retry. A zero socket timeout
    // still needs a finite token lifetime; actual query execution keeps its own timeout.
    this.admissionWindowMs =
        2L
            * (COMMON_CONFIG.getDnConnectionTimeoutInMS() > 0
                ? COMMON_CONFIG.getDnConnectionTimeoutInMS()
                : TimeUnit.MINUTES.toMillis(1));
    this.syncInternalServiceClientManager = syncInternalServiceClientManager;
    this.asyncInternalServiceClientManager = asyncInternalServiceClientManager;
    this.localhostIpAddr = IoTDBDescriptor.getInstance().getConfig().getInternalAddress();
    this.localhostInternalPort = IoTDBDescriptor.getInstance().getConfig().getInternalPort();
    this.maxRetryDurationInNs =
        COMMON_CONFIG.getRemoteWriteMaxRetryDurationInMs() > 0
            ? COMMON_CONFIG.getRemoteWriteMaxRetryDurationInMs() * 1_000_000L
            : 0;
  }

  @Override
  public Future<FragInstanceDispatchResult> dispatch(
      SubPlan root, List<FragmentInstance> instances) {
    if (isQuery()) {
      return instances.size() == 1 || root == null
          ? dispatchRead(instances)
          : topologicalParallelDispatchRead(root, instances);
    } else {
      return dispatchWrite(instances);
    }
  }

  private Future<FragInstanceDispatchResult> topologicalParallelDispatchRead(
      SubPlan root, List<FragmentInstance> instances) {
    long startTime = System.nanoTime();
    LinkedBlockingQueue<Pair<SubPlan, Boolean>> queue = new LinkedBlockingQueue<>();
    dispatchQueue.set(queue);
    List<Future<FragInstanceDispatchResult>> futures = new ArrayList<>(instances.size());
    queue.add(new Pair<>(root, true));
    try {
      while (!aborted && futures.size() < instances.size()) {
        Pair<SubPlan, Boolean> pair = queue.take();
        SubPlan next = pair.getLeft();
        boolean previousSuccess = pair.getRight();
        if (!previousSuccess) {
          break;
        }
        FragmentInstance fragmentInstance =
            instances.get(next.getPlanFragment().getIndexInFragmentInstanceList());
        futures.add(asyncDispatchOneInstance(next, fragmentInstance, queue));
      }
      FragInstanceDispatchResult failedResult = null;
      for (Future<FragInstanceDispatchResult> future : futures) {
        // Make sure all executing tasks are finished to avoid concurrency issues
        FragInstanceDispatchResult result = future.get();
        if (!result.isSuccessful() && failedResult == null) {
          failedResult = result;
        }
      }
      if (failedResult != null) {
        return immediateFuture(failedResult);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LOGGER.warn(DataNodeQueryMessages.INTERRUPTED_WHEN_DISPATCHING_READ_ASYNC, e);
      return immediateFuture(
          new FragInstanceDispatchResult(
              RpcUtils.getStatus(
                  TSStatusCode.INTERNAL_SERVER_ERROR,
                  String.format(
                      DataNodeQueryMessages.MESSAGE_INTERRUPTED_ERRORS_ARG_876F1B4B,
                      Objects.toString(e.getMessage())))));
    } catch (Throwable t) {
      LOGGER.warn(DISPATCH_FAILED, t);
      return immediateFuture(
          new FragInstanceDispatchResult(
              RpcUtils.getStatus(
                  TSStatusCode.INTERNAL_SERVER_ERROR, UNEXPECTED_ERRORS + t.getMessage())));
    } finally {
      dispatchQueue.set(null);
      long queryDispatchReadTime = System.nanoTime() - startTime;
      QUERY_EXECUTION_METRIC_SET.recordExecutionCost(DISPATCH_READ, queryDispatchReadTime);
      queryContext.recordDispatchCost(queryDispatchReadTime);
    }
    return immediateFuture(new FragInstanceDispatchResult(true));
  }

  private Future<FragInstanceDispatchResult> asyncDispatchOneInstance(
      SubPlan plan, FragmentInstance instance, LinkedBlockingQueue<Pair<SubPlan, Boolean>> queue) {
    return Coordinator.getInstance()
        .getDispatchExecutor()
        .submit(
            () -> {
              boolean success = false;
              try (SetThreadName threadName = new SetThreadName(instance.getId().getFullId())) {
                dispatchOneInstance(instance);
                success = true;
              } catch (FragmentInstanceDispatchException e) {
                return new FragInstanceDispatchResult(e.getFailureStatus());
              } catch (Throwable t) {
                LOGGER.warn(DISPATCH_FAILED, t);
                return new FragInstanceDispatchResult(
                    RpcUtils.getStatus(
                        TSStatusCode.INTERNAL_SERVER_ERROR, UNEXPECTED_ERRORS + t.getMessage()));
              } finally {
                if (!success) {
                  // In case of failure, only one notification needs to be sent to the outer layer.
                  // If the failure is not notified and the child FI is not sent, the outer loop
                  // won't be able to exit.
                  queue.add(new Pair<>(null, false));
                } else if (!aborted) {
                  for (SubPlan child : plan.getChildren()) {
                    queue.add(new Pair<>(child, true));
                  }
                }
                // friendly for gc, clear the plan node tree, for some queries select all devices,
                // it will release lots of memory
                if (!queryContext.isExplainAnalyze()) {
                  // EXPLAIN ANALYZE will use these instances, so we can't clear them
                  instance.getFragment().clearUselessField();
                } else {
                  // TypeProvider is not used in EXPLAIN ANALYZE, so we can clear it
                  instance.getFragment().clearTypeProvider();
                }
              }
              return new FragInstanceDispatchResult(true);
            });
  }

  private Future<FragInstanceDispatchResult> dispatchRead(List<FragmentInstance> instances) {
    long startTime = System.nanoTime();

    try {
      for (FragmentInstance instance : instances) {
        try (SetThreadName threadName = new SetThreadName(instance.getId().getFullId())) {
          dispatchOneInstance(instance);
        } catch (FragmentInstanceDispatchException e) {
          return immediateFuture(new FragInstanceDispatchResult(e.getFailureStatus()));
        } catch (Throwable t) {
          LOGGER.warn(DISPATCH_FAILED, t);
          return immediateFuture(
              new FragInstanceDispatchResult(
                  RpcUtils.getStatus(
                      TSStatusCode.INTERNAL_SERVER_ERROR, UNEXPECTED_ERRORS + t.getMessage())));
        } finally {
          // friendly for gc, clear the plan node tree, for some queries select all devices, it will
          // release lots of memory
          if (!queryContext.isExplainAnalyze()) {
            // EXPLAIN ANALYZE will use these instances, so we can't clear them
            instance.getFragment().clearUselessField();
          } else {
            // TypeProvider is not used in EXPLAIN ANALYZE, so we can clear it
            instance.getFragment().clearTypeProvider();
          }
        }
      }

      return immediateFuture(new FragInstanceDispatchResult(true));
    } finally {
      long queryDispatchReadTime = System.nanoTime() - startTime;
      QUERY_EXECUTION_METRIC_SET.recordExecutionCost(DISPATCH_READ, queryDispatchReadTime);
      queryContext.recordDispatchCost(queryDispatchReadTime);
    }
  }

  /** Entrypoint for dispatching write fragment instances. */
  private Future<FragInstanceDispatchResult> dispatchWrite(List<FragmentInstance> instances) {
    final List<TSStatus> dispatchFailures = new ArrayList<>();
    final List<TSStatus> successStatuses = new ArrayList<>();
    int replicaNum = 0;

    // 1. do not dispatch if the RegionReplicaSet is empty
    final List<FragmentInstance> shouldDispatch = new ArrayList<>();
    for (final FragmentInstance instance : instances) {
      if (instance.getHostDataNode() == null
          || Optional.ofNullable(instance.getRegionReplicaSet())
                  .map(TRegionReplicaSet::getDataNodeLocationsSize)
                  .orElse(0)
              == 0) {
        dispatchFailures.add(
            new TSStatus(TSStatusCode.PLAN_FAILED_NETWORK_PARTITION.getStatusCode()));
      } else {
        replicaNum =
            Math.max(replicaNum, instance.getRegionReplicaSet().getDataNodeLocationsSize());
        shouldDispatch.add(instance);
      }
    }

    try {
      shouldDispatch.forEach(instance -> instance.getFragment().clearUselessFieldsAfterRouting());

      // 2. try the dispatch
      final List<FailedFragmentInstanceWithStatus> failedInstances =
          dispatchWriteOnce(shouldDispatch, successStatuses);

      // 3. decide if we need retry (we may decide the retry condition instance-wise, if needed)
      Iterator<FailedFragmentInstanceWithStatus> iterator = failedInstances.iterator();
      while (iterator.hasNext()) {
        FailedFragmentInstanceWithStatus failedFragmentInstanceWithStatus = iterator.next();
        if (!RetryUtils.needRetryForWrite(
            failedFragmentInstanceWithStatus.getFailureStatus().getCode())) {
          dispatchFailures.add(failedFragmentInstanceWithStatus.getFailureStatus());
          iterator.remove();
        }
      }

      final boolean shouldRetry =
          !failedInstances.isEmpty() && maxRetryDurationInNs > 0 && replicaNum > 1;
      if (!shouldRetry) {
        failedInstances.forEach(fi -> dispatchFailures.add(fi.getFailureStatus()));
      } else {
        // 4. retry the instance on other replicas
        final List<FragmentInstance> retryInstances =
            failedInstances.stream()
                .map(FailedFragmentInstanceWithStatus::getInstance)
                .collect(Collectors.toList());
        // here we only retry over each replica once
        final List<FailedFragmentInstanceWithStatus> failedAfterRetry =
            dispatchRetryWrite(retryInstances, replicaNum, successStatuses);
        failedAfterRetry.forEach(fi -> dispatchFailures.add(fi.getFailureStatus()));
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LOGGER.error(DataNodeQueryMessages.INTERRUPTED_WHEN_DISPATCHING_WRITE_ASYNC, e);
      return immediateFuture(
          new FragInstanceDispatchResult(
              RpcUtils.getStatus(
                  TSStatusCode.INTERNAL_SERVER_ERROR,
                  String.format(
                      DataNodeQueryMessages.MESSAGE_INTERRUPTED_ERRORS_ARG_876F1B4B,
                      e.getMessage())),
              true));
    }

    if (dispatchFailures.isEmpty()) {
      return immediateFuture(new FragInstanceDispatchResult(true, successStatuses));
    }
    if (instances.size() == 1 || dispatchFailures.size() == 1) {
      return immediateFuture(new FragInstanceDispatchResult(dispatchFailures.get(0)));
    } else {
      List<TSStatus> failureStatusList = new ArrayList<>();
      for (TSStatus dataNodeFailure : dispatchFailures) {
        if (dataNodeFailure.getCode() == TSStatusCode.MULTIPLE_ERROR.getStatusCode()) {
          failureStatusList.addAll(dataNodeFailure.getSubStatus());
        } else {
          failureStatusList.add(dataNodeFailure);
        }
      }
      return immediateFuture(new FragInstanceDispatchResult(RpcUtils.getStatus(failureStatusList)));
    }
  }

  /**
   * Dispatch the given write instances once. It will dispatch the given instances locally or
   * remotely, give the host datanode.
   */
  private List<FailedFragmentInstanceWithStatus> dispatchWriteOnce(
      List<FragmentInstance> instances, List<TSStatus> successStatuses)
      throws InterruptedException {
    if (instances.isEmpty()) {
      return Collections.emptyList();
    }

    final List<FragmentInstance> localInstances = new ArrayList<>();
    final List<FragmentInstance> remoteInstances = new ArrayList<>();
    for (FragmentInstance instance : instances) {
      if (isDispatchedToLocal(instance.getHostDataNode().getInternalEndPoint())) {
        localInstances.add(instance);
      } else {
        remoteInstances.add(instance);
      }
    }

    final List<FailedFragmentInstanceWithStatus> failedFragmentInstanceWithStatuses =
        new ArrayList<>();

    // 1. async dispatch to remote
    final AsyncPlanNodeSender asyncPlanNodeSender =
        new AsyncPlanNodeSender(asyncInternalServiceClientManager, remoteInstances);
    asyncPlanNodeSender.sendAll();

    // 2. sync dispatch to local
    if (!localInstances.isEmpty()) {
      long localScheduleStartTime = System.nanoTime();
      for (FragmentInstance localInstance : localInstances) {
        try (SetThreadName ignored = new SetThreadName(localInstance.getId().getFullId())) {
          final TSStatus status = dispatchLocally(localInstance);
          if (status != null) {
            successStatuses.add(status);
          }
        } catch (FragmentInstanceDispatchException e) {
          failedFragmentInstanceWithStatuses.add(
              new FailedFragmentInstanceWithStatus(localInstance, e.getFailureStatus()));
        } catch (Throwable t) {
          LOGGER.warn(DISPATCH_FAILED, t);
          failedFragmentInstanceWithStatuses.add(
              new FailedFragmentInstanceWithStatus(
                  localInstance,
                  RpcUtils.getStatus(
                      TSStatusCode.INTERNAL_SERVER_ERROR, UNEXPECTED_ERRORS + t.getMessage())));
        }
      }
      PERFORMANCE_OVERVIEW_METRICS.recordScheduleLocalCost(
          System.nanoTime() - localScheduleStartTime);
    }

    // 3. wait for remote dispatch results
    asyncPlanNodeSender.waitUntilCompleted();

    // 4. collect remote dispatch results
    failedFragmentInstanceWithStatuses.addAll(asyncPlanNodeSender.getFailedInstancesWithStatuses());
    successStatuses.addAll(asyncPlanNodeSender.getSuccessStatuses());

    return failedFragmentInstanceWithStatuses;
  }

  private List<FailedFragmentInstanceWithStatus> dispatchRetryWrite(
      List<FragmentInstance> retriedInstances, int maxRetryAttempts, List<TSStatus> successStatuses)
      throws InterruptedException {
    Preconditions.checkArgument(maxRetryAttempts > 0);

    final long retryStartTime = System.nanoTime();
    int retryAttempt = 0;
    List<FragmentInstance> nextDispatch = new ArrayList<>(retriedInstances);
    List<FailedFragmentInstanceWithStatus> failedFragmentInstanceWithStatuses =
        Collections.emptyList();

    while (retryAttempt < maxRetryAttempts) {
      // 1. let's retry on next replica location
      nextDispatch.forEach(FragmentInstance::getNextRetriedHostDataNode);

      // 2. dispatch the instances
      failedFragmentInstanceWithStatuses = dispatchWriteOnce(nextDispatch, successStatuses);

      // 3. decide if to continue the retry
      final long waitMillis = getRetrySleepTime(retryAttempt);
      if (failedFragmentInstanceWithStatuses.isEmpty()
          || waitMillis + System.nanoTime() >= retryStartTime + maxRetryDurationInNs) {
        break;
      }

      // 4. sleep and do the next retry
      Thread.sleep(waitMillis);
      PERFORMANCE_OVERVIEW_METRICS.recordRemoteRetrySleepCost(waitMillis * 1_000_000L);
      retryAttempt++;
      nextDispatch =
          failedFragmentInstanceWithStatuses.stream()
              .map(FailedFragmentInstanceWithStatus::getInstance)
              .collect(Collectors.toList());
    }

    return failedFragmentInstanceWithStatuses;
  }

  private long getRetrySleepTime(int retryTimes) {
    return Math.min(
        (long) (TimeUnit.MILLISECONDS.toMillis(100) * Math.pow(2, retryTimes)),
        TimeUnit.SECONDS.toMillis(20));
  }

  private void dispatchOneInstance(FragmentInstance instance)
      throws FragmentInstanceDispatchException, TException {
    checkNotAborted();
    if (queryContext.getTimeOut() > 0) {
      instance.setQueryDeadlineFromTimeout(queryContext.getStartTime(), queryContext.getTimeOut());
    }
    remainingQueryTimeMs(instance);
    TEndPoint endPoint = instance.getHostDataNode().getInternalEndPoint();
    if (isDispatchedToLocal(endPoint)) {
      prepareAdmission(instance, endPoint, null);
      remainingQueryTimeMs(instance);
      dispatchLocally(instance);
    } else {
      dispatchRemote(instance, endPoint);
    }
  }

  private long remainingQueryTimeMs(FragmentInstance instance)
      throws FragmentInstanceDispatchException {
    long deadline = instance.getQueryDeadlineMs();
    if (deadline < 0 || deadline == Long.MAX_VALUE) {
      return deadline;
    }
    long now = System.currentTimeMillis();
    if (now >= deadline) {
      throw new FragmentInstanceDispatchException(
          RpcUtils.getStatus(
              TSStatusCode.QUERY_TIMEOUT,
              String.format(
                  QueryTimeoutRuntimeException.QUERY_TIMEOUT_EXCEPTION_MESSAGE,
                  queryContext.getStartTime(),
                  deadline,
                  now)));
    }
    return deadline - now;
  }

  private boolean isDispatchedToLocal(TEndPoint endPoint) {
    return this.localhostIpAddr.equals(endPoint.getIp()) && localhostInternalPort == endPoint.port;
  }

  private void dispatchRemoteHelper(final FragmentInstance instance, final TEndPoint endPoint)
      throws FragmentInstanceDispatchException,
          TException,
          ClientManagerException,
          RatisReadUnavailableException,
          ConsensusGroupNotExistException {
    final boolean containsUserData =
        (instance.getType() == QueryType.WRITE || instance.getType() == QueryType.OTHER)
            && AsyncPlanNodeSender.containsUserData(
                instance.getFragment().getPlanNodeTree(),
                instance.getSessionInfo() == null ? null : instance.getSessionInfo().getUserName());
    boolean transferAttemptRecorded = false;
    try (final SyncDataNodeInternalServiceClient client =
        syncInternalServiceClientManager.borrowClient(endPoint)) {
      switch (instance.getType()) {
        case READ:
          final TSendFragmentInstanceReq sendFragmentInstanceReq =
              new TSendFragmentInstanceReq(new TFragmentInstance(instance.serializeToByteBuffer()));
          prepareAdmission(instance, endPoint, client);
          if (instance.hasQueryAttempt()) {
            sendFragmentInstanceReq
                .setQueryAttemptId(instance.getQueryAttemptId())
                .setAdmissionToken(instance.getAdmissionToken());
          }
          if (instance.getExecutorType().isStorageExecutor()) {
            sendFragmentInstanceReq.setConsensusGroupId(
                instance.getRegionReplicaSet().getRegionId());
          }
          long remainingMs = remainingQueryTimeMs(instance);
          if (remainingMs >= 0) {
            sendFragmentInstanceReq.setRemainingQueryTimeMs(remainingMs);
          }
          final TSendFragmentInstanceResp sendFragmentInstanceResp =
              client.sendFragmentInstance(sendFragmentInstanceReq);
          if (!sendFragmentInstanceResp.accepted) {
            LOGGER.warn(sendFragmentInstanceResp.message);
            if (sendFragmentInstanceResp.isSetNeedRetry()
                && sendFragmentInstanceResp.isNeedRetry()
                && sendFragmentInstanceResp.status != null) {
              if (sendFragmentInstanceResp.status.getCode()
                  == TSStatusCode.RATIS_READ_UNAVAILABLE.getStatusCode()) {
                throw new RatisReadUnavailableException(sendFragmentInstanceResp.message);
              } else if (sendFragmentInstanceResp.status.getCode()
                  == TSStatusCode.CONSENSUS_GROUP_NOT_EXIST.getStatusCode()) {
                throw new ConsensusGroupNotExistException(sendFragmentInstanceResp.message);
              } else {
                throw new FragmentInstanceDispatchException(sendFragmentInstanceResp.status);
              }
            } else if (sendFragmentInstanceResp.status != null) {
              throw new FragmentInstanceDispatchException(sendFragmentInstanceResp.status);
            }
            throw new FragmentInstanceDispatchException(
                RpcUtils.getStatus(
                    TSStatusCode.EXECUTE_STATEMENT_ERROR, sendFragmentInstanceResp.message));
          } else if (Objects.nonNull(sendFragmentInstanceReq.getConsensusGroupId())) {
            // Assume the consensus group casting will not generate any exceptions
            new TableSchemaQuerySuccessfulCallbackVisitor()
                .processFragment(
                    instance,
                    ConsensusGroupId.Factory.createFromTConsensusGroupId(
                        sendFragmentInstanceReq.getConsensusGroupId()));
          }
          break;
        case WRITE:
        case OTHER:
          final TSendBatchPlanNodeReq sendPlanNodeReq =
              new TSendBatchPlanNodeReq(
                  Collections.singletonList(
                      new TSendSinglePlanNodeReq(
                          new TPlanNode(
                              instance.getFragment().getPlanNodeTree().serializeToByteBuffer()),
                          instance.getRegionReplicaSet().getRegionId())));
          final TSendSinglePlanNodeResp sendPlanNodeResp =
              client.sendBatchPlanNode(sendPlanNodeReq).getResponses().get(0);
          if (containsUserData) {
            final boolean success =
                sendPlanNodeResp.isAccepted()
                    && (!sendPlanNodeResp.isSetStatus()
                        || sendPlanNodeResp.getStatus().getCode()
                            == TSStatusCode.SUCCESS_STATUS.getStatusCode());
            DataNodeUserDataTransferAuditor.record(
                new TEndPoint(localhostIpAddr, localhostInternalPort),
                new TEndPoint(localhostIpAddr, localhostInternalPort),
                endPoint,
                success,
                success
                    ? null
                    : sendPlanNodeResp.isSetStatus()
                        ? String.valueOf(sendPlanNodeResp.getStatus().getCode())
                        : UserDataTransferErrorCode.REMOTE_REJECTED.name(),
                null);
            transferAttemptRecorded = true;
          }
          if (!sendPlanNodeResp.accepted) {
            if (sendPlanNodeResp.getStatus() == null) {
              throw new FragmentInstanceDispatchException(
                  RpcUtils.getStatus(
                      TSStatusCode.WRITE_PROCESS_ERROR, sendPlanNodeResp.getMessage()));
            } else {
              // DO NOT LOG READ_ONLY ERROR
              if (sendPlanNodeResp.getStatus().getCode()
                  != TSStatusCode.SYSTEM_READ_ONLY.getStatusCode()) {
                LOGGER.warn(
                    DataNodeQueryMessages
                        .DISPATCH_WRITE_FAILED_STATUS_ARG_CODE_ARG_MESSAGE_ARG_NODE_ARG,
                    sendPlanNodeResp.status,
                    TSStatusCode.representOf(sendPlanNodeResp.status.code),
                    sendPlanNodeResp.message,
                    endPoint);
              }
              throw new FragmentInstanceDispatchException(sendPlanNodeResp.getStatus());
            }
          } else {
            // some expected and accepted status except SUCCESS_STATUS need to be returned
            final TSStatus status = sendPlanNodeResp.getStatus();
            if (status != null && status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
              throw new FragmentInstanceDispatchException(status);
            }
          }
          break;
        default:
          throw new FragmentInstanceDispatchException(
              RpcUtils.getStatus(
                  TSStatusCode.EXECUTE_STATEMENT_ERROR,
                  String.format(DataNodeQueryMessages.UNKNOWN_READ_TYPE_FMT, instance.getType())));
      }
    } catch (ClientManagerException e) {
      if (!transferAttemptRecorded) {
        recordWriteTransferFailureIfNecessary(endPoint, containsUserData, e);
      }
      throw e;
    } catch (LegacyAdmissionException ignored) {
      // The resource scope has returned the invalidated connection. Capability negotiation
      // needs a fresh connection without consuming the FI's normal reconnect retry.
      dispatchRemoteHelper(instance, endPoint);
    } catch (TException e) {
      if (!transferAttemptRecorded) {
        recordWriteTransferFailureIfNecessary(endPoint, containsUserData, e);
      }
      Throwable rootCause = ExceptionUtils.getRootCause(e);
      if (rootCause instanceof TTransportException
          && ((TTransportException) rootCause).getType() == TTransportException.CORRUPTED_DATA) {
        // Don't set DISPATCH_ERROR status to avoid retry if dispatch failed because of thrift frame
        // is oversize
        throw new FragmentInstanceDispatchException(onThriftFrameOversizeException(rootCause));
      }
      throw e;
    }
  }

  private void recordWriteTransferFailureIfNecessary(
      TEndPoint endPoint, boolean containsUserData, Throwable error) {
    if (!containsUserData) {
      return;
    }
    final TEndPoint localEndPoint = new TEndPoint(localhostIpAddr, localhostInternalPort);
    DataNodeUserDataTransferAuditor.record(
        localEndPoint, localEndPoint, endPoint, false, null, error);
  }

  private void dispatchRemoteFailed(TEndPoint endPoint, Exception e)
      throws FragmentInstanceDispatchException {
    LOGGER.warn(
        DataNodeQueryMessages.CAN_T_EXECUTE_REQUEST_ON_NODE_ARG_IN_SECOND_TRY_ERROR_MSG_IS_ARG,
        endPoint,
        ExceptionUtils.getRootCause(e).toString());
    TSStatus status = new TSStatus();
    status.setCode(TSStatusCode.DISPATCH_ERROR.getStatusCode());
    status.setMessage(DataNodeQueryMessages.CANT_CONNECT_TO_NODE_PREFIX + endPoint);
    // If the DataNode cannot be connected, its endPoint will be put into black list
    // so that the following retry will avoid dispatching instance towards this DataNode.
    queryContext.addFailedEndPoint(endPoint);
    throw new FragmentInstanceDispatchException(status);
  }

  private void dispatchRemote(FragmentInstance instance, TEndPoint endPoint)
      throws FragmentInstanceDispatchException {

    try {
      dispatchRemoteHelper(instance, endPoint);
    } catch (ClientManagerException | TException | RatisReadUnavailableException e) {
      LOGGER.warn(
          DataNodeQueryMessages
              .CAN_T_EXECUTE_REQUEST_ON_NODE_ARG_ERROR_MSG_IS_ARG_AND_WE_TRY_TO_RECONNECT_THIS_NODE,
          endPoint,
          ExceptionUtils.getRootCause(e).toString());
      // If the query has already timed out, do not retry. Re-dispatching the same FragmentInstance
      // may cause it to be executed twice on the remote node (see the REPEATED_RPC_CALL handling in
      // FragmentInstanceManager), so we fail fast with a timeout status instead.
      remainingQueryTimeMs(instance);
      // we just retry once to clear stale connection for a restart node.
      checkNotAborted();
      try {
        dispatchRemoteHelper(instance, endPoint);
      } catch (ClientManagerException
          | TException
          | RatisReadUnavailableException
          | ConsensusGroupNotExistException e1) {
        dispatchRemoteFailed(endPoint, e1);
      }
    } catch (ConsensusGroupNotExistException e) {
      dispatchRemoteFailed(endPoint, e);
    }
  }

  /**
   * @return the success status if available, or null otherwise
   * @throws FragmentInstanceDispatchException if dispatch fails or a write returns a non-success
   *     status
   */
  private TSStatus dispatchLocally(final FragmentInstance instance)
      throws FragmentInstanceDispatchException {
    // deserialize ConsensusGroupId
    ConsensusGroupId groupId = null;
    if (instance.getExecutorType().isStorageExecutor()) {
      try {
        groupId =
            ConsensusGroupId.Factory.createFromTConsensusGroupId(
                instance.getRegionReplicaSet().getRegionId());
      } catch (final Throwable t) {
        LOGGER.warn(DataNodeQueryMessages.DESERIALIZE_CONSENSUSGROUPID_FAILED, t);
        throw new FragmentInstanceDispatchException(
            RpcUtils.getStatus(
                TSStatusCode.EXECUTE_STATEMENT_ERROR,
                String.format(
                    DataNodeQueryMessages.DESERIALIZE_CONSENSUSGROUPID_FAILED_WITH_REASON_FMT,
                    t.getMessage())));
      }
    }

    switch (instance.getType()) {
      case READ:
        RegionExecutionResult executionResult = null;
        if (Objects.nonNull(groupId)) {
          // For schema query, there may be a "write" before "read"
          // the result is not null iff the "write" has failed
          executionResult = new TableSchemaQueryWriteVisitor().processFragment(instance, groupId);
        }
        if (Objects.isNull(executionResult)) {
          final RegionReadExecutor readExecutor = new RegionReadExecutor();
          executionResult =
              groupId == null
                  ? readExecutor.execute(instance)
                  : readExecutor.execute(groupId, instance);
        }
        if (!executionResult.isAccepted()) {
          LOGGER.warn(executionResult.getMessage());
          if (executionResult.isReadNeedRetry()) {
            if (executionResult.getStatus() != null) {
              throw new FragmentInstanceDispatchException(executionResult.getStatus());
            }
            throw new FragmentInstanceDispatchException(
                RpcUtils.getStatus(TSStatusCode.DISPATCH_ERROR, executionResult.getMessage()));
          } else if (executionResult.getStatus() != null) {
            throw new FragmentInstanceDispatchException(executionResult.getStatus());
          } else {
            throw new FragmentInstanceDispatchException(
                RpcUtils.getStatus(
                    TSStatusCode.EXECUTE_STATEMENT_ERROR, executionResult.getMessage()));
          }
        } else if (Objects.nonNull(groupId)) {
          // Assume the consensus group casting will not generate any exceptions
          new TableSchemaQuerySuccessfulCallbackVisitor().processFragment(instance, groupId);
        }
        return null;
      case WRITE:
      case OTHER:
        final PlanNode planNode = instance.getFragment().getPlanNodeTree();
        final RegionWriteExecutor writeExecutor = new RegionWriteExecutor();
        final RegionExecutionResult writeResult = writeExecutor.execute(groupId, planNode);
        if (!writeResult.isAccepted()) {
          if (writeResult.getStatus() == null) {
            throw new FragmentInstanceDispatchException(
                RpcUtils.getStatus(TSStatusCode.EXECUTE_STATEMENT_ERROR, writeResult.getMessage()));
          } else {
            // DO NOT LOG READ_ONLY ERROR
            if (writeResult.getStatus().getCode()
                != TSStatusCode.SYSTEM_READ_ONLY.getStatusCode()) {
              LOGGER.warn(
                  DataNodeQueryMessages.WRITE_LOCALLY_FAILED_TSSTATUS_ARG_MESSAGE_ARG,
                  writeResult.getStatus(),
                  writeResult.getMessage());
            }
            throw new FragmentInstanceDispatchException(writeResult.getStatus());
          }
        } else {
          // Some expected and accepted status except SUCCESS_STATUS need to be returned
          final TSStatus status = writeResult.getStatus();
          if (status != null && status.getCode() != TSStatusCode.SUCCESS_STATUS.getStatusCode()) {
            throw new FragmentInstanceDispatchException(status);
          }
          return status;
        }
      default:
        throw new FragmentInstanceDispatchException(
            RpcUtils.getStatus(
                TSStatusCode.EXECUTE_STATEMENT_ERROR,
                String.format(DataNodeQueryMessages.UNKNOWN_READ_TYPE_FMT, instance.getType())));
    }
  }

  @Override
  public synchronized void abort() {
    aborted = true;
    LinkedBlockingQueue<Pair<SubPlan, Boolean>> queue = dispatchQueue.get();
    if (queue != null) {
      queue.add(new Pair<>(null, false));
    }
  }

  private void prepareAdmission(
      FragmentInstance instance, TEndPoint endPoint, SyncDataNodeInternalServiceClient client)
      throws FragmentInstanceDispatchException, TException {
    checkNotAborted();
    if (instance.hasQueryAttempt()) {
      // A resend must retain its old token, even after a socket timeout or a receiver restart.
      // Expired/old-incarnation tokens are retryable dispatch failures, not execution timeouts.
      return;
    }
    CachedAdmission cached =
        admissionCache.computeIfAbsent(endPoint, ignored -> new CachedAdmission());
    // Serialize token acquisition per destination, but never hold the abort/publication lock
    // across an RPC. Other FIs on this host reuse the token while it is conservatively valid.
    synchronized (cached) {
      checkNotAborted();
      if (cached.legacy) {
        return;
      }
      if (cached.token == null
          || ticker.getAsLong() - cached.requestStart
              >= TimeUnit.MILLISECONDS.toNanos(cached.token.getValidityMs())) {
        long requestStart = ticker.getAsLong();
        // A short query must not leave a fence for the full socket-timeout window. This is a
        // relative duration, so capping it does not compare coordinator and receiver clocks.
        long validityMs = Math.min(admissionWindowMs, Math.max(1, instance.getTimeOut()));
        try {
          cached.token =
              client == null
                  ? FragmentInstanceManager.getInstance().fetchQueryAdmissionToken(validityMs)
                  : client.fetchQueryAdmissionToken(validityMs);
          cached.requestStart = requestStart;
        } catch (TException e) {
          Throwable cause = ExceptionUtils.getRootCause(e);
          if (!(cause instanceof TApplicationException)
              || ((TApplicationException) cause).getType()
                  != TApplicationException.UNKNOWN_METHOD) {
            throw e;
          }
          // The client interceptor wraps application exceptions in TException. Mark this peer
          // as legacy, then let the caller replace the connection invalidated by that handler.
          checkNotAborted();
          cached.legacy = true;
          throw new LegacyAdmissionException(cause);
        }
      }
      synchronized (this) {
        checkNotAborted();
        instance.setQueryAttempt(queryAttemptId, cached.token);
        TQueryAdmissionToken previous = issuedAdmissionTokens.get(endPoint);
        if (previous == null
            || !previous.getIssuer().equals(cached.token.getIssuer())
            || cached.token.getDeadlineNanos() - previous.getDeadlineNanos() > 0) {
          issuedAdmissionTokens.put(endPoint, cached.token);
        }
      }
    }
  }

  public synchronized Map<TEndPoint, TQueryAdmissionToken> getIssuedAdmissionTokens() {
    Map<TEndPoint, TQueryAdmissionToken> snapshot = new HashMap<>();
    issuedAdmissionTokens.forEach((endPoint, token) -> snapshot.put(endPoint, token.deepCopy()));
    return snapshot;
  }

  /** Distinguishes capability negotiation from an error returned by the FI RPC itself. */
  private static class LegacyAdmissionException extends TException {
    private static final long serialVersionUID = 1L;

    private LegacyAdmissionException(Throwable cause) {
      super(cause);
    }
  }

  private static class CachedAdmission {
    private TQueryAdmissionToken token;
    private long requestStart;
    private boolean legacy;
  }

  private void checkNotAborted() throws FragmentInstanceDispatchException {
    if (aborted) {
      throw new FragmentInstanceDispatchException(
          RpcUtils.getStatus(TSStatusCode.QUERY_WAS_KILLED, KilledByOthersException.MESSAGE));
    }
  }

  private boolean isQuery() {
    return type == QueryType.READ || type == QueryType.READ_WRITE;
  }
}
