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

package org.apache.iotdb.db.queryengine.execution.fragment;

import org.apache.iotdb.calc.metric.QueryExecutionMetricSet;
import org.apache.iotdb.calc.utils.Duration;
import org.apache.iotdb.commons.concurrent.IoTDBThreadPoolFactory;
import org.apache.iotdb.commons.concurrent.ThreadName;
import org.apache.iotdb.commons.concurrent.threadpool.ScheduledExecutorUtil;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.conf.StandaloneMode;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.exception.QueryTimeoutException;
import org.apache.iotdb.commons.exception.SemanticException;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.common.FragmentInstanceId;
import org.apache.iotdb.db.queryengine.common.QueryAttemptId;
import org.apache.iotdb.db.queryengine.common.QueryId;
import org.apache.iotdb.db.queryengine.execution.driver.IDriver;
import org.apache.iotdb.db.queryengine.execution.exchange.MPPDataExchangeManager;
import org.apache.iotdb.db.queryengine.execution.exchange.MPPDataExchangeService;
import org.apache.iotdb.db.queryengine.execution.exchange.sink.ISink;
import org.apache.iotdb.db.queryengine.execution.schedule.DriverScheduler;
import org.apache.iotdb.db.queryengine.execution.schedule.IDriverScheduler;
import org.apache.iotdb.db.queryengine.execution.schedule.task.DriverTask;
import org.apache.iotdb.db.queryengine.metric.QueryRelatedResourceMetricSet;
import org.apache.iotdb.db.queryengine.plan.Coordinator;
import org.apache.iotdb.db.queryengine.plan.planner.LocalExecutionPlanner;
import org.apache.iotdb.db.queryengine.plan.planner.PipelineDriverFactory;
import org.apache.iotdb.db.queryengine.plan.planner.plan.FragmentInstance;
import org.apache.iotdb.db.schemaengine.schemaregion.ISchemaRegion;
import org.apache.iotdb.db.storageengine.dataregion.IDataRegionForQuery;
import org.apache.iotdb.db.utils.SetThreadName;
import org.apache.iotdb.mpp.rpc.thrift.TFetchFragmentInstanceStatisticsResp;
import org.apache.iotdb.mpp.rpc.thrift.TQueryAdmissionToken;
import org.apache.iotdb.rpc.TSStatusCode;
import org.apache.iotdb.udf.api.exception.UDFException;
import org.apache.iotdb.udf.api.exception.UDFTypeMismatchException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.apache.iotdb.calc.execution.schedule.queue.IndexedBlockingQueue.TOO_MANY_CONCURRENT_QUERIES_ERROR_MSG;
import static org.apache.iotdb.calc.metric.QueryExecutionMetricSet.LOCAL_EXECUTION_PLANNER;
import static org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext.createFragmentInstanceContext;
import static org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceExecution.createFragmentInstanceExecution;
import static org.apache.iotdb.rpc.TSStatusCode.TOO_MANY_CONCURRENT_QUERIES_ERROR;

@SuppressWarnings("squid:S6548")
public class FragmentInstanceManager {

  private static final Logger logger = LoggerFactory.getLogger(FragmentInstanceManager.class);

  protected final Map<FragmentInstanceId, FragmentInstanceContext> instanceContext;
  protected final Map<FragmentInstanceId, FragmentInstanceExecution> instanceExecution;
  protected final QueryAttemptRegistry queryAttempts = new QueryAttemptRegistry();
  private final LocalExecutionPlanner planner = LocalExecutionPlanner.getInstance();
  private final IDriverScheduler scheduler = DriverScheduler.getInstance();

  protected static final Duration DEFAULT_INFO_CACHE_TIME = new Duration(5, TimeUnit.MINUTES);

  protected final ScheduledExecutorService instanceManagementExecutor;
  public final ExecutorService instanceNotificationExecutor;

  protected final Duration infoCacheTime;

  private final ExecutorService intoOperationExecutor;
  private final ExecutorService modelInferenceExecutor;

  private final MPPDataExchangeManager exchangeManager =
      MPPDataExchangeService.getInstance().getMPPDataExchangeManager();

  private static final QueryExecutionMetricSet QUERY_EXECUTION_METRIC_SET =
      QueryExecutionMetricSet.getInstance();

  public static FragmentInstanceManager getInstance() {
    return FragmentInstanceManager.InstanceHolder.INSTANCE;
  }

  private FragmentInstanceManager() {
    this(DEFAULT_INFO_CACHE_TIME);
  }

  protected FragmentInstanceManager(Duration infoCacheTime) {
    this.instanceContext = new ConcurrentHashMap<>();
    this.instanceExecution = new ConcurrentHashMap<>();
    this.instanceManagementExecutor =
        IoTDBThreadPoolFactory.newScheduledThreadPool(
            1, ThreadName.FRAGMENT_INSTANCE_MANAGEMENT.getName());
    this.instanceNotificationExecutor =
        IoTDBThreadPoolFactory.newFixedThreadPool(
            IoTDBDescriptor.getInstance().getConfig().getFragmentInstanceNotificationThreadCount(),
            ThreadName.FRAGMENT_INSTANCE_NOTIFICATION.getName());

    this.infoCacheTime = requireNonNull(infoCacheTime);

    ScheduledExecutorUtil.safelyScheduleWithFixedDelay(
        instanceManagementExecutor,
        queryAttempts::removeExpired,
        2000,
        2000,
        TimeUnit.MILLISECONDS);

    ScheduledExecutorUtil.safelyScheduleWithFixedDelay(
        instanceManagementExecutor, this::removeOldInstances, 2000, 2000, TimeUnit.MILLISECONDS);
    ScheduledExecutorUtil.safelyScheduleWithFixedDelay(
        instanceManagementExecutor,
        this::cancelTimeoutFlushingInstances,
        2000,
        2000,
        TimeUnit.MILLISECONDS);

    this.intoOperationExecutor =
        IoTDBThreadPoolFactory.newFixedThreadPool(
            IoTDBDescriptor.getInstance().getConfig().getIntoOperationExecutionThreadCount(),
            "into-operation-executor");

    this.modelInferenceExecutor =
        IoTDBThreadPoolFactory.newFixedThreadPool(
            CommonDescriptor.getInstance().getConfig().getModelInferenceExecutionThreadCount(),
            "model-inference-executor");
  }

  @SuppressWarnings("squid:S1181")
  public FragmentInstanceInfo execDataQueryFragmentInstance(
      FragmentInstance instance, IDataRegionForQuery dataRegion) {
    long startTime = System.nanoTime();
    FragmentInstanceId instanceId = instance.getId();
    AtomicLong driversCount = new AtomicLong();
    try (SetThreadName fragmentInstanceName = new SetThreadName(instanceId.getFullId())) {
      AtomicReference<FragmentInstanceInfo> failedInstanceInfo = new AtomicReference<>();
      FragmentInstanceExecution execution =
          instanceExecution.computeIfAbsent(
              instanceId,
              id -> {
                FragmentInstanceStateMachine stateMachine =
                    new FragmentInstanceStateMachine(instanceId, instanceNotificationExecutor);

                boolean[] contextCreated = new boolean[] {false};
                QueryAttemptRegistry.Registration[] registrations =
                    new QueryAttemptRegistry.Registration[1];
                FragmentInstanceContext context =
                    instanceContext.computeIfAbsent(
                        instanceId,
                        fragmentInstanceId -> {
                          contextCreated[0] = true;
                          registrations[0] = queryAttempts.register(instance, stateMachine, true);
                          try {
                            FragmentInstanceContext createdContext =
                                createFragmentInstanceContext(
                                    fragmentInstanceId,
                                    stateMachine,
                                    instance.getSessionInfo(),
                                    dataRegion,
                                    instance.getGlobalTimePredicate(),
                                    registrations[0].getContext(),
                                    DriverTask.computeDeadlineTimeInMs(instance.getTimeOut()),
                                    instance.isDebug(),
                                    instance.isVerbose());
                            createdContext.setExchangeDeadlineMs(instance.getQueryDeadlineMs());
                            createdContext.adoptUDFQueryScope(instance.claimUDFQueryScope());
                            return createdContext;
                          } catch (Throwable t) {
                            registrations[0].close();
                            throw t;
                          }
                        });
                rejectIfRepeatedDispatch(contextCreated[0], instanceId);
                context.setQueryAttemptRegistration(registrations[0]);
                context.setHighestPriority(instance.isHighestPriority());

                try {
                  if (stateMachine.getState().isDone()) {
                    failedInstanceInfo.set(context.getInstanceInfo());
                    try {
                      context.finalizeUDFQuery();
                    } finally {
                      context.releaseDataNodeQueryContext();
                    }
                    return null;
                  }
                  List<PipelineDriverFactory> driverFactories =
                      planner.plan(
                          instance.getFragment().getPlanNodeTree(),
                          instance.getFragment().getTypeProvider(),
                          context,
                          registrations[0].getContext());

                  List<IDriver> drivers = new ArrayList<>();
                  driverFactories.forEach(factory -> drivers.add(factory.createDriver()));
                  // For ShowQueries related instances, isHighestPriority == true
                  if (instance.isHighestPriority()) {
                    drivers.forEach(driver -> driver.setHighestPriority(true));
                  }

                  context.initializeNumOfDrivers(drivers.size());
                  // get the sink of last driver
                  ISink sink = drivers.get(drivers.size() - 1).getSink();

                  driversCount.addAndGet(drivers.size());
                  return createFragmentInstanceExecution(
                      scheduler,
                      instanceId,
                      context,
                      drivers,
                      sink,
                      stateMachine,
                      instance.getTimeOut(),
                      instance.isExplainAnalyze(),
                      exchangeManager);
                } catch (Throwable t) {
                  // deal with
                  if (t instanceof IllegalStateException
                      && TOO_MANY_CONCURRENT_QUERIES_ERROR_MSG.equals(t.getMessage())) {
                    logger.warn(TOO_MANY_CONCURRENT_QUERIES_ERROR_MSG);
                    stateMachine.failed(
                        new IoTDBException(
                            TOO_MANY_CONCURRENT_QUERIES_ERROR_MSG,
                            TOO_MANY_CONCURRENT_QUERIES_ERROR.getStatusCode()));
                  } else if (t instanceof IoTDBRuntimeException) {
                    stateMachine.failed(t);
                  } else if (t instanceof UDFTypeMismatchException) {
                    stateMachine.failed(new SemanticException(t.getMessage()));
                  } else if (t instanceof UDFException) {
                    logger.warn(DataNodeQueryMessages.EXCEPTION_HAPPENED_WHEN_EXECUTING_UDTF, t);
                    stateMachine.failed(
                        new IoTDBRuntimeException(
                            t.getMessage(), TSStatusCode.EXECUTE_UDF_ERROR.getStatusCode(), true));
                  } else {
                    logger.warn(
                        DataNodeQueryMessages.ERROR_WHEN_CREATE_FRAGMENTINSTANCEEXECUTION, t);
                    stateMachine.failed(t);
                  }
                  // cancelTask may remove the context from instanceContext while this execution is
                  // still being created. Capture the failure result from the local context before
                  // returning from computeIfAbsent instead of looking it up from the map later.
                  failedInstanceInfo.set(context.getInstanceInfo());
                  try {
                    context.finalizeUDFQuery();
                    clearFIRelatedResources(instanceId);
                  } finally {
                    // Once execution cleanup is installed, it owns the reference until driver
                    // teardown finishes, including failures while submitting the drivers.
                    if (!context.isExecutionInitialized()) {
                      context.releaseDataNodeQueryContext();
                    }
                  }
                  return null;
                }
              });

      if (execution != null) {
        execution
            .getStateMachine()
            .addStateChangeListener(
                newState -> {
                  if (newState.isDone()) {
                    instanceExecution.remove(instanceId);
                  }
                });
        return execution.getInstanceInfo();
      } else {
        return failedInstanceInfo.get();
      }
    } finally {
      QueryRelatedResourceMetricSet.getInstance()
          .updateFragmentInstanceCount(
              instanceContext.size(), instanceExecution.size(), driversCount.get());
      QUERY_EXECUTION_METRIC_SET.recordExecutionCost(
          LOCAL_EXECUTION_PLANNER, System.nanoTime() - startTime);
    }
  }

  /**
   * If {@code instanceContext.computeIfAbsent} returned an existing {@link FragmentInstanceContext}
   * for this {@code instanceId} (i.e. {@code contextCreated} is false), the same FragmentInstance
   * has been dispatched before (e.g. an RPC retry in {@code
   * FragmentInstanceDispatcherImpl#dispatchRemote}). The previous execution may have already
   * released its resources (dataRegion == null), so reusing this cached context would run a fresh
   * driver against a released context and trigger an NPE. Reject the duplicated dispatch with
   * REPEATED_RPC_CALL instead of reusing it.
   *
   * <p>This must be called before the planning try block on purpose, so it propagates up
   * (RegionReadExecutor carries the status code) without touching the first execution's cached
   * resources.
   */
  private static void rejectIfRepeatedDispatch(
      boolean contextCreated, FragmentInstanceId instanceId) {
    if (!contextCreated) {
      throw new IoTDBRuntimeException(
          String.format(
              DataNodeQueryMessages
                  .QUERY_EXCEPTION_REPEATED_RPC_CALL_DETECTED_FOR_FRAGMENTINSTANCE_S_REJECT_BF609A26,
              instanceId.getFullId()),
          TSStatusCode.REPEATED_RPC_CALL.getStatusCode());
    }
  }

  private void clearFIRelatedResources(FragmentInstanceId instanceId) {
    // close and remove all the handles of the fragment instance
    exchangeManager.forceDeregisterFragmentInstance(instanceId.toThrift());
    // clear MemoryPool
    exchangeManager.deRegisterFragmentInstanceFromMemoryPool(
        instanceId.getQueryId().getId(), instanceId.getFragmentInstanceId(), false);
  }

  @SuppressWarnings("squid:S1181")
  public FragmentInstanceInfo execSchemaQueryFragmentInstance(
      FragmentInstance instance, ISchemaRegion schemaRegion) {
    FragmentInstanceId instanceId = instance.getId();
    AtomicReference<FragmentInstanceInfo> failedInstanceInfo = new AtomicReference<>();
    FragmentInstanceExecution execution =
        instanceExecution.computeIfAbsent(
            instanceId,
            id -> {
              FragmentInstanceStateMachine stateMachine =
                  new FragmentInstanceStateMachine(instanceId, instanceNotificationExecutor);

              boolean[] contextCreated = new boolean[] {false};
              QueryAttemptRegistry.Registration[] registrations =
                  new QueryAttemptRegistry.Registration[1];
              FragmentInstanceContext context =
                  instanceContext.computeIfAbsent(
                      instanceId,
                      fragmentInstanceId -> {
                        contextCreated[0] = true;
                        registrations[0] = queryAttempts.register(instance, stateMachine, false);
                        try {
                          FragmentInstanceContext createdContext =
                              createFragmentInstanceContext(
                                  fragmentInstanceId,
                                  stateMachine,
                                  instance.getSessionInfo(),
                                  DriverTask.computeDeadlineTimeInMs(instance.getTimeOut()),
                                  instance.isDebug(),
                                  instance.isVerbose());
                          createdContext.setExchangeDeadlineMs(instance.getQueryDeadlineMs());
                          createdContext.adoptUDFQueryScope(instance.claimUDFQueryScope());
                          return createdContext;
                        } catch (Throwable t) {
                          registrations[0].close();
                          throw t;
                        }
                      });
              rejectIfRepeatedDispatch(contextCreated[0], instanceId);
              context.setQueryAttemptRegistration(registrations[0]);
              context.setHighestPriority(instance.isHighestPriority());

              try {
                if (stateMachine.getState().isDone()) {
                  failedInstanceInfo.set(context.getInstanceInfo());
                  try {
                    context.finalizeUDFQuery();
                  } finally {
                    context.releaseDataNodeQueryContext();
                  }
                  return null;
                }
                List<PipelineDriverFactory> driverFactories =
                    planner.plan(
                        instance.getFragment().getPlanNodeTree(),
                        instance.getFragment().getTypeProvider(),
                        context,
                        schemaRegion);
                List<IDriver> drivers = new ArrayList<>();
                driverFactories.forEach(factory -> drivers.add(factory.createDriver()));
                context.initializeNumOfDrivers(drivers.size());
                // get the sink of last driver
                ISink sink = drivers.get(drivers.size() - 1).getSink();

                return createFragmentInstanceExecution(
                    scheduler,
                    instanceId,
                    context,
                    drivers,
                    sink,
                    stateMachine,
                    instance.getTimeOut(),
                    false,
                    exchangeManager);
              } catch (Throwable t) {
                // deal with
                if (t instanceof IllegalStateException
                    && TOO_MANY_CONCURRENT_QUERIES_ERROR_MSG.equals(t.getMessage())) {
                  logger.warn(TOO_MANY_CONCURRENT_QUERIES_ERROR_MSG);
                  stateMachine.failed(
                      new IoTDBException(
                          TOO_MANY_CONCURRENT_QUERIES_ERROR_MSG,
                          TOO_MANY_CONCURRENT_QUERIES_ERROR.getStatusCode()));
                } else if (t instanceof IoTDBRuntimeException) {
                  stateMachine.failed(t);
                } else {
                  logger.warn(DataNodeQueryMessages.EXECUTE_ERROR_CAUSED_BY, t);
                  stateMachine.failed(t);
                }
                // See execDataQueryFragmentInstance for why this result must not be fetched from
                // instanceContext after computeIfAbsent returns.
                failedInstanceInfo.set(context.getInstanceInfo());
                try {
                  context.finalizeUDFQuery();
                  clearFIRelatedResources(instanceId);
                } finally {
                  if (!context.isExecutionInitialized()) {
                    context.releaseDataNodeQueryContext();
                  }
                }
                return null;
              }
            });
    if (execution != null) {
      execution
          .getStateMachine()
          .addStateChangeListener(
              newState -> {
                if (newState.isDone()) {
                  instanceExecution.remove(instanceId);
                }
              });
      return execution.getInstanceInfo();
    } else {
      return failedInstanceInfo.get();
    }
  }

  /** Aborts a FragmentInstance. keep FragmentInstanceContext for later state tracking */
  public FragmentInstanceInfo abortFragmentInstance(FragmentInstanceId fragmentInstanceId) {
    instanceExecution.remove(fragmentInstanceId);
    FragmentInstanceContext context = instanceContext.get(fragmentInstanceId);
    if (context != null) {
      context.abort();
      return context.getInstanceInfo();
    }
    return null;
  }

  /** Cancels a FragmentInstance. */
  public FragmentInstanceInfo cancelTask(FragmentInstanceId instanceId, boolean hasThrowable) {
    logger.debug(DataNodeQueryMessages.CANCEL_FI);
    requireNonNull(instanceId, DataNodeQueryMessages.EXCEPTION_TASKID_IS_NULL_E1221EB2);

    FragmentInstanceContext context = instanceContext.remove(instanceId);
    if (context != null) {
      instanceExecution.remove(instanceId);
      if (hasThrowable) {
        context.cancel();
      } else {
        context.finished();
      }
      return context.getInstanceInfo();
    }
    return null;
  }

  public void closeQueryAttempt(
      QueryId queryId, int attemptId, TQueryAdmissionToken token, boolean hasThrowable) {
    queryAttempts.close(new QueryAttemptId(queryId, attemptId), token, hasThrowable);
  }

  public TQueryAdmissionToken fetchQueryAdmissionToken(long validityMs) {
    return queryAttempts.issueAdmissionToken(validityMs);
  }

  QueryAttemptRegistry getQueryAttempts() {
    return queryAttempts;
  }

  public FragmentInstanceContext getInstanceContext(FragmentInstanceId instanceId) {
    requireNonNull(instanceId, DataNodeQueryMessages.EXCEPTION_INSTANCEID_IS_NULL_343234DC);
    return instanceContext.get(instanceId);
  }

  /**
   * Gets the info for the specified fragment instance.
   *
   * <p>NOTE: this design assumes that only fragment instances that will eventually exist are
   * queried.
   */
  public FragmentInstanceInfo getInstanceInfo(FragmentInstanceId instanceId) {
    FragmentInstanceContext context = getInstanceContext(instanceId);
    if (context == null) {
      return null;
    }
    return context.getInstanceInfo();
  }

  public TFetchFragmentInstanceStatisticsResp getFragmentInstanceStatistics(
      FragmentInstanceId instanceId) {
    requireNonNull(instanceId, DataNodeQueryMessages.EXCEPTION_INSTANCEID_IS_NULL_343234DC);
    // If the instance is still running, we directly get the statistics from instanceExecution
    FragmentInstanceExecution fragmentInstanceExecution = instanceExecution.get(instanceId);
    if (fragmentInstanceExecution != null) {
      try {
        fragmentInstanceExecution.lockStatistics();
        if (!fragmentInstanceExecution.isStaticsRemoved()) {
          return fragmentInstanceExecution.buildStatistics();
        }
      } finally {
        fragmentInstanceExecution.unlockStatistics();
      }
    }
    // If the instance has finished, we get the statistics which was cached in the instanceContext
    // when instanceExecution was removed.
    FragmentInstanceContext context = instanceContext.get(instanceId);
    if (context == null) {
      return new TFetchFragmentInstanceStatisticsResp();
    }
    TFetchFragmentInstanceStatisticsResp statisticsResp = context.getFragmentInstanceStatistics();
    return statisticsResp == null ? new TFetchFragmentInstanceStatisticsResp() : statisticsResp;
  }

  protected void removeOldInstances() {
    long oldestAllowedInstance = System.currentTimeMillis() - infoCacheTime.toMillis();
    instanceContext
        .entrySet()
        .removeIf(
            entry -> {
              long endTime = entry.getValue().getEndTime();
              return endTime != -1 && endTime <= oldestAllowedInstance;
            });
  }

  private void cancelTimeoutFlushingInstances() {
    long now = System.currentTimeMillis();
    instanceExecution.forEach(
        (key, execution) -> {
          if (execution.getStateMachine().getState() == FragmentInstanceState.FLUSHING
              && (now - execution.getStartTime()) > execution.getTimeoutInMs()) {
            execution
                .getStateMachine()
                .failed(
                    new QueryTimeoutException(
                        String.format(
                            DataNodeQueryMessages
                                .QUERY_EXCEPTION_QUERY_HAS_EXECUTED_MORE_THAN_SMS_AND_NOW_IS_IN_FLUSHING_4BF7535B,
                            execution.getTimeoutInMs())));
          }
        });
    Coordinator.getInstance().cleanUpStaleQueries();
  }

  public ExecutorService getIntoOperationExecutor() {
    return intoOperationExecutor;
  }

  public ExecutorService getModelInferenceExecutor() {
    return modelInferenceExecutor;
  }

  private static class InstanceHolder {

    private InstanceHolder() {}

    private static final FragmentInstanceManager INSTANCE =
        StandaloneMode.isEnabled()
            ? new StandaloneFragmentInstanceManager()
            : new FragmentInstanceManager();
  }
}
