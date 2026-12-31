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

package org.apache.iotdb.db.queryengine.execution.schedule;

import org.apache.iotdb.calc.execution.schedule.queue.IndexedBlockingQueue;
import org.apache.iotdb.commons.exception.IoTDBException;
import org.apache.iotdb.commons.exception.IoTDBRuntimeException;
import org.apache.iotdb.commons.utils.ErrorHandlingCommonUtils;
import org.apache.iotdb.commons.utils.RegexUtils;
import org.apache.iotdb.db.exception.CorruptedTsFileException;
import org.apache.iotdb.db.i18n.DataNodeQueryMessages;
import org.apache.iotdb.db.queryengine.execution.schedule.task.DriverTask;
import org.apache.iotdb.db.utils.SetThreadName;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.time.format.DateTimeParseException;

import static org.apache.iotdb.rpc.TSStatusCode.DATE_OUT_OF_RANGE;
import static org.apache.iotdb.rpc.TSStatusCode.SEMANTIC_ERROR;

/** An abstract executor for {@link DriverTask}. */
public abstract class AbstractDriverThread extends Thread implements Closeable {

  private static final Logger logger = LoggerFactory.getLogger(AbstractDriverThread.class);
  private final IndexedBlockingQueue<DriverTask> queue;
  private final ThreadProducer producer;
  protected final ITaskScheduler scheduler;
  private volatile boolean closed;

  protected AbstractDriverThread(
      String workerId,
      ThreadGroup tg,
      IndexedBlockingQueue<DriverTask> queue,
      ITaskScheduler scheduler,
      ThreadProducer producer) {
    super(tg, workerId);
    this.queue = queue;
    this.scheduler = scheduler;
    this.closed = false;
    this.producer = producer;
  }

  @Override
  public void run() {
    DriverTask next;
    try {
      while (!closed && !Thread.currentThread().isInterrupted()) {
        try {
          next = queue.poll();
        } catch (InterruptedException e) {
          if (!closed) {
            logger.warn(
                DataNodeQueryMessages.EXECUTOR_FAILED_TO_POLL_DRIVER_TASK_FROM_QUEUE,
                this.getName());
          }
          Thread.currentThread().interrupt();
          break;
        }

        if (next == null) {
          logger.error(DataNodeQueryMessages.DRIVERTASK_SHOULD_NEVER_BE_NULL);
          continue;
        }

        try (SetThreadName driverTaskName = new SetThreadName(next.getDriverTaskId().getFullId())) {
          execute(next);
        } catch (Exception e) {
          // Try-with-resource syntax will call close once after try block is done, so we need to
          // reset the thread name here
          try (SetThreadName driverTaskName =
              new SetThreadName(next.getDriver().getDriverTaskId().getFullId())) {
            Throwable rootCause = ErrorHandlingCommonUtils.getRootCause(e);
            if (closed && rootCause instanceof InterruptedException) {
              Thread.currentThread().interrupt();
              // Still abort the task below so that shutdown releases its query resources.
              next.setAbortCause(
                  new DriverTaskAbortedException(
                      next.getDriverTaskId().getFullId(),
                      DriverTaskAbortedException.BY_SCHEDULER_SHUTDOWN));
            } else if (rootCause instanceof CorruptedTsFileException) {
              // CorruptedTsFileException no longer chains the original IOException as its
              // cause (it uses addSuppressed instead), so getRootCause returns the exception
              // itself and we can match it here.
              CorruptedTsFileException corruptedTsFileException =
                  (CorruptedTsFileException) rootCause;
              if (next.getDriver()
                  .getDriverContext()
                  .getFragmentInstanceContext()
                  .isExternalTsFileScan()) {
                logger.info(
                    DataNodeQueryMessages
                        .LOG_TSFILE_MAY_BE_CORRUPTED_DURING_QUERY_EXECUTION_FILE_ARG_STAGE_ARG_9F77E8B3,
                    corruptedTsFileException.getTsFile(),
                    corruptedTsFileException.getStage(),
                    rootCause);
              } else {
                logger.warn(
                    DataNodeQueryMessages
                        .LOG_TSFILE_MAY_BE_CORRUPTED_DURING_QUERY_EXECUTION_FILE_ARG_STAGE_ARG_9F77E8B3,
                    corruptedTsFileException.getTsFile(),
                    corruptedTsFileException.getStage(),
                    rootCause);
              }
              next.setAbortCause(rootCause);
            } else if (rootCause instanceof IoTDBRuntimeException) {
              next.setAbortCause(rootCause);
            } else if (rootCause instanceof IoTDBException) {
              next.setAbortCause(rootCause);
            } else if (rootCause instanceof DateTimeParseException) {
              next.setAbortCause(
                  new IoTDBRuntimeException(
                      rootCause.getMessage(), DATE_OUT_OF_RANGE.getStatusCode(), true));
            } else if (RegexUtils.isPatternAccessThresholdExceeded(rootCause)) {
              next.setAbortCause(
                  new IoTDBRuntimeException(
                      rootCause.getMessage(), SEMANTIC_ERROR.getStatusCode(), true));
            } else {
              logger.warn(DataNodeQueryMessages.EXECUTEFAILED, rootCause);
              next.setAbortCause(
                  new DriverTaskAbortedException(
                      next.getDriverTaskId().getFullId(),
                      DriverTaskAbortedException.BY_INTERNAL_ERROR_SCHEDULED));
            }
            scheduler.toAborted(next);
          }
        } finally {
          // Clear the interrupted flag on the current thread, driver cancellation may have
          // triggered an interrupt
          if (Thread.interrupted() && closed) {
            // Reset interrupted flag if closed before interrupt
            Thread.currentThread().interrupt();
          }
        }
      }
    } finally {
      // Unless we have been closed, we need to replace this thread
      if (!closed) {
        logger.warn(
            DataNodeQueryMessages
                .EXECUTOR_ARG_EXITS_BECAUSE_IT_S_INTERRUPTED_WE_WILL_PRODUCE_ANOTHER_THREAD_TO_REPLACE,
            this.getName());
        producer.produce(getName(), getThreadGroup(), queue, producer);
      } else {
        logger.info(DataNodeQueryMessages.EXECUTOR_EXITS_BECAUSE_IT_IS_CLOSED, this.getName());
      }
    }
  }

  /**
   * Processing a task.
   *
   * @throws InterruptedException if the task processing is interrupted
   */
  protected abstract void execute(DriverTask task) throws InterruptedException;

  @Override
  public void close() throws IOException {
    closed = true;
  }
}
