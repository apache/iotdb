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

package org.apache.iotdb.db.pipe.agent.task.subtask.sink;

import org.apache.iotdb.commons.client.exception.ClientManagerException;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeSinkCriticalException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeSinkNonReportTimeConfigurableException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeSinkResourceException;
import org.apache.iotdb.commons.pipe.agent.task.connection.UnboundedBlockingPendingQueue;
import org.apache.iotdb.commons.pipe.agent.task.progress.CommitterKey;
import org.apache.iotdb.commons.pipe.agent.task.subtask.PipeSubtask;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.event.EnrichedEvent;
import org.apache.iotdb.commons.pipe.resource.PipeResourceFailureType;
import org.apache.iotdb.commons.pipe.sink.protocol.IoTDBSink;
import org.apache.iotdb.commons.pipe.sink.protocol.PipeConnectorWithEventDiscard;
import org.apache.iotdb.commons.utils.ErrorHandlingCommonUtils;
import org.apache.iotdb.db.pipe.event.common.heartbeat.PipeHeartbeatEvent;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.metric.source.PipeDataRegionEventCounter;
import org.apache.iotdb.db.pipe.sink.protocol.thrift.async.IoTDBDataRegionAsyncSink;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.subscription.task.subtask.SubscriptionSinkSubtask;
import org.apache.iotdb.pipe.api.PipeConnector;
import org.apache.iotdb.pipe.api.customizer.configuration.PipeConnectorRuntimeConfiguration;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameterValidator;
import org.apache.iotdb.pipe.api.customizer.parameter.PipeParameters;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;
import org.apache.iotdb.pipe.api.event.dml.insertion.TsFileInsertionEvent;
import org.apache.iotdb.pipe.api.exception.PipeConnectionException;
import org.apache.iotdb.pipe.api.exception.PipeException;

import org.apache.ratis.thirdparty.com.google.common.util.concurrent.Uninterruptibles;
import org.apache.thrift.transport.TTransportException;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

public class PipeSinkSubtaskTest {

  @Test
  public void testCleanupPoolQueuesTaskWhenSaturated() throws Exception {
    final CountDownLatch cleanupTasksStarted =
        new CountDownLatch(PipeSinkSubtask.MAX_CLEANUP_THREAD_COUNT);
    final CountDownLatch releaseCleanupTasks = new CountDownLatch(1);
    final CountDownLatch cleanupTasksFinished =
        new CountDownLatch(PipeSinkSubtask.MAX_CLEANUP_THREAD_COUNT);
    final CountDownLatch queuedCleanupTaskFinished = new CountDownLatch(1);
    final AtomicReference<Thread> cleanupThread = new AtomicReference<>();
    final Thread submittingThread = Thread.currentThread();

    for (int i = 0; i < PipeSinkSubtask.MAX_CLEANUP_THREAD_COUNT; i++) {
      PipeSinkSubtask.executeCleanupTask(
          () -> {
            cleanupTasksStarted.countDown();
            try {
              releaseCleanupTasks.await();
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            } finally {
              cleanupTasksFinished.countDown();
            }
          });
    }

    try {
      Assert.assertTrue(cleanupTasksStarted.await(30, TimeUnit.SECONDS));

      PipeSinkSubtask.executeCleanupTask(
          () -> {
            cleanupThread.set(Thread.currentThread());
            queuedCleanupTaskFinished.countDown();
          });

      Assert.assertNull(cleanupThread.get());
    } finally {
      releaseCleanupTasks.countDown();
    }

    Assert.assertTrue(cleanupTasksFinished.await(30, TimeUnit.SECONDS));
    Assert.assertTrue(queuedCleanupTaskFinished.await(30, TimeUnit.SECONDS));
    Assert.assertNotSame(submittingThread, cleanupThread.get());
  }

  @Test
  public void testDeferredCloseDoesNotBlockCleanupPoolOnOperationLocks() throws Exception {
    final int subtaskCount = PipeSinkSubtask.MAX_CLEANUP_THREAD_COUNT;
    final CountDownLatch transfersStarted = new CountDownLatch(subtaskCount);
    final CountDownLatch releaseTransfers = new CountDownLatch(1);
    final CountDownLatch connectorsClosed = new CountDownLatch(subtaskCount);
    final CountDownLatch cleanupTaskFinished = new CountDownLatch(1);
    final List<PipeSinkSubtask> subtasks = new ArrayList<>(subtaskCount);
    final List<Thread> transferThreads = new ArrayList<>(subtaskCount);
    final List<FutureTask<Boolean>> transferTasks = new ArrayList<>(subtaskCount);

    for (int i = 0; i < subtaskCount; i++) {
      final Event event = mock(Event.class);
      final UnboundedBlockingPendingQueue<Event> pendingQueue =
          mock(UnboundedBlockingPendingQueue.class);
      when(pendingQueue.waitedPoll()).thenReturn(event);

      final PipeConnector connector = mock(PipeConnector.class);
      doAnswer(
              invocation -> {
                transfersStarted.countDown();
                Assert.assertTrue(releaseTransfers.await(30, TimeUnit.SECONDS));
                return null;
              })
          .when(connector)
          .transfer(event);
      doAnswer(
              invocation -> {
                connectorsClosed.countDown();
                return null;
              })
          .when(connector)
          .close();

      final PipeSinkSubtask subtask =
          new PipeSinkSubtask(
              "PipeSinkSubtaskTest",
              "PipeSinkSubtaskTest_" + i,
              System.nanoTime(),
              "data_test",
              i,
              pendingQueue,
              connector);
      final FutureTask<Boolean> transferTask = new FutureTask<>(subtask::executeOnce);
      final Thread transferThread = new Thread(transferTask);
      transferThread.setDaemon(true);
      subtasks.add(subtask);
      transferTasks.add(transferTask);
      transferThreads.add(transferThread);
    }

    try {
      for (final Thread transferThread : transferThreads) {
        transferThread.start();
      }
      Assert.assertTrue(transfersStarted.await(30, TimeUnit.SECONDS));

      for (final PipeSinkSubtask subtask : subtasks) {
        subtask.close();
      }

      PipeSinkSubtask.executeCleanupTask(cleanupTaskFinished::countDown);
      Assert.assertTrue(cleanupTaskFinished.await(5, TimeUnit.SECONDS));

      releaseTransfers.countDown();
      for (final FutureTask<Boolean> transferTask : transferTasks) {
        Assert.assertTrue(transferTask.get(30, TimeUnit.SECONDS));
      }
      Assert.assertTrue(connectorsClosed.await(30, TimeUnit.SECONDS));
    } finally {
      releaseTransfers.countDown();
      for (final PipeSinkSubtask subtask : subtasks) {
        subtask.close();
      }
      for (final Thread transferThread : transferThreads) {
        transferThread.join(30_000);
      }
      Assert.assertTrue(connectorsClosed.await(30, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testCloseRacingWithOperationLockReleaseStillClosesConnector() throws Exception {
    final CountDownLatch unlockStarted = new CountDownLatch(1);
    final CountDownLatch continueUnlock = new CountDownLatch(1);
    final CountDownLatch connectorClosed = new CountDownLatch(1);
    final BlockingUnlockReentrantLock operationLock =
        new BlockingUnlockReentrantLock(unlockStarted, continueUnlock);
    final IoTDBSink connector = mock(IoTDBSink.class);
    doAnswer(
            invocation -> {
              connectorClosed.countDown();
              return null;
            })
        .when(connector)
        .close();

    final PipeSinkSubtask subtask =
        new PipeSinkSubtask(
            null,
            "PipeSinkSubtaskCloseRaceTest" + System.nanoTime(),
            System.nanoTime(),
            "data_test",
            "data_test",
            0,
            mock(UnboundedBlockingPendingQueue.class),
            connector,
            false);
    final Field operationLockField =
        PipeSinkSubtask.class.getDeclaredField("outputPipeSinkOperationLock");
    operationLockField.setAccessible(true);
    operationLockField.set(subtask, operationLock);

    final FutureTask<Boolean> handshakeTask = new FutureTask<>(subtask::handshakeOutputPipeSink);
    final Thread handshakeThread = new Thread(handshakeTask);
    handshakeThread.setDaemon(true);

    try {
      handshakeThread.start();
      Assert.assertTrue(unlockStarted.await(30, TimeUnit.SECONDS));

      subtask.close();
      Assert.assertEquals(1L, connectorClosed.getCount());

      continueUnlock.countDown();
      Assert.assertTrue(handshakeTask.get(30, TimeUnit.SECONDS));
      Assert.assertTrue(connectorClosed.await(30, TimeUnit.SECONDS));
    } finally {
      continueUnlock.countDown();
      subtask.close();
      handshakeThread.join(30_000);
    }
  }

  @Test
  public void testCloseContinuesWhenTransferAbortFails() throws Exception {
    final IoTDBSink connector = mock(IoTDBSink.class);
    final EnrichedEvent lastEvent = mock(EnrichedEvent.class);
    doThrow(new IllegalStateException("abort failed")).when(connector).abortTransfers();

    final AbortFailurePipeSinkSubtask subtask =
        new AbortFailurePipeSinkSubtask(mock(UnboundedBlockingPendingQueue.class), connector);
    subtask.setLastEventForTest(lastEvent);

    try {
      subtask.close();

      verify(connector).close();
      verify(lastEvent).clearReferenceCount(PipeSubtask.class.getName());
    } finally {
      subtask.close();
    }
  }

  @Test
  public void testLegacyConstructorDoesNotUseRawAttributesAsDisplayString() {
    final PipeConnector connector = mock(PipeConnector.class);
    final String rawAttributes = "data_connector.token=synthetic-token-value";
    final long creationTime = System.currentTimeMillis();
    final PipeSinkSubtask subtask =
        new PipeSinkSubtask(
            "PipeSinkSubtaskDisplayTest" + System.nanoTime(),
            creationTime,
            rawAttributes,
            0,
            mock(UnboundedBlockingPendingQueue.class),
            connector);
    final PipeSinkSubtask pipeSpecificSubtask =
        new PipeSinkSubtask(
            "pipe",
            "PipeSinkSubtaskDisplayTestWithPipe" + System.nanoTime(),
            creationTime,
            rawAttributes,
            0,
            mock(UnboundedBlockingPendingQueue.class),
            connector);
    final PipeSinkSubtask explicitDisplaySubtask =
        new PipeSinkSubtask(
            null,
            "PipeSinkSubtaskExplicitDisplayTest" + System.nanoTime(),
            creationTime,
            rawAttributes,
            rawAttributes,
            0,
            mock(UnboundedBlockingPendingQueue.class),
            connector);

    try {
      Assert.assertEquals(PipeSinkSubtask.SINK_METRIC_NAME, subtask.getAttributeDisplayString());
      Assert.assertFalse(subtask.getAttributeDisplayString().contains("synthetic-token-value"));
      Assert.assertEquals(PipeSinkSubtask.SINK_METRIC_NAME, subtask.getMetricName());
      Assert.assertEquals(
          PipeSinkSubtask.SINK_METRIC_NAME, pipeSpecificSubtask.getAttributeDisplayString());
      Assert.assertFalse(
          pipeSpecificSubtask.getAttributeDisplayString().contains("synthetic-token-value"));
      Assert.assertTrue(
          explicitDisplaySubtask.getAttributeDisplayString().contains("synthetic-token-value"));
      Assert.assertFalse(
          explicitDisplaySubtask.getDisplayTaskID().contains("synthetic-token-value"));
      Assert.assertNotEquals(subtask.getDisplayTaskID(), explicitDisplaySubtask.getDisplayTaskID());
      Assert.assertEquals(PipeSinkSubtask.SINK_METRIC_NAME, explicitDisplaySubtask.getMetricName());
    } finally {
      subtask.close();
      pipeSpecificSubtask.close();
      explicitDisplaySubtask.close();
    }
  }

  @Test
  public void testSubscriptionMetricNameDoesNotExposeConfigurationAndStaysUnique() {
    final long creationTime = System.currentTimeMillis();
    final UnboundedBlockingPendingQueue<Event> pendingQueue =
        mock(UnboundedBlockingPendingQueue.class);
    final SubscriptionSinkSubtask firstSubtask =
        new SubscriptionSinkSubtask(
            "subscription-first-token=first-secret",
            creationTime,
            "subscription.token=first-secret",
            0,
            pendingQueue,
            mock(PipeConnector.class),
            "topic-one",
            "group-one");
    final SubscriptionSinkSubtask secondSubtask =
        new SubscriptionSinkSubtask(
            "subscription-second-token=second-secret",
            creationTime,
            "subscription.token=second-secret",
            0,
            pendingQueue,
            mock(PipeConnector.class),
            "topic-two",
            "group-two");

    try {
      Assert.assertNotEquals(firstSubtask.getMetricName(), secondSubtask.getMetricName());
      Assert.assertTrue(firstSubtask.getMetricName().startsWith("subscription_sink_"));
      Assert.assertFalse(firstSubtask.getMetricName().contains("first-secret"));
      Assert.assertFalse(firstSubtask.getDisplayTaskID().contains("first-secret"));
      Assert.assertNotEquals(firstSubtask.getDisplayTaskID(), secondSubtask.getDisplayTaskID());
    } finally {
      firstSubtask.close();
      secondSubtask.close();
    }
  }

  @Test
  public void testDiscardFailedTsFileReleasesStartupReservation() throws Exception {
    final int initialCounter =
        PipeConfig.getInstance().getPipeRealTimeQueueMaxWaitingTsFileSize() - 1;
    final AtomicInteger counter = new AtomicInteger(initialCounter);
    final PipeRealtimePriorityBlockingQueue queue = newStartupReservationQueue(counter);
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final PipeTsFileInsertionEvent event = newTsFileEvent(committerKey);
    final PipeTsFileInsertionEvent otherEvent =
        newTsFileEvent(new CommitterKey("otherPipe", 1L, 1, 0));
    final IoTDBDataRegionAsyncSink sink = mock(IoTDBDataRegionAsyncSink.class);
    doThrow(new PipeException("startup failed")).when(sink).transfer(event);
    final CapturingPipeSinkSubtask subtask = new CapturingPipeSinkSubtask(queue, sink);
    try {
      Assert.assertTrue(queue.offer(event));
      try {
        subtask.executeOnce();
        Assert.fail("The startup failure should be retained for retry.");
      } catch (final PipeException expected) {
        Assert.assertEquals("startup failed", expected.getMessage());
      }
      Assert.assertTrue(queue.offer(otherEvent));
      Assert.assertEquals(initialCounter + 1, counter.get());
      Assert.assertNull(queue.directPoll());

      subtask.discardEventsOfPipe(committerKey);

      Assert.assertEquals(initialCounter, counter.get());
      Assert.assertSame(otherEvent, queue.directPoll());
      Assert.assertTrue(queue.cancelTsFileStartupReservation(otherEvent));
      verify(event).clearReferenceCount(any(String.class));
    } finally {
      subtask.close();
    }
  }

  @Test
  public void testDiscardExecutingTsFileKeepsReservationUntilStartupFails() throws Exception {
    final int initialCounter =
        PipeConfig.getInstance().getPipeRealTimeQueueMaxWaitingTsFileSize() - 1;
    final AtomicInteger counter = new AtomicInteger(initialCounter);
    final PipeRealtimePriorityBlockingQueue queue = newStartupReservationQueue(counter);
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final PipeTsFileInsertionEvent event = newTsFileEvent(committerKey);
    final PipeTsFileInsertionEvent otherEvent =
        newTsFileEvent(new CommitterKey("otherPipe", 1L, 1, 0));
    final IoTDBDataRegionAsyncSink sink = mock(IoTDBDataRegionAsyncSink.class);
    final CountDownLatch startupEntered = new CountDownLatch(1);
    final CountDownLatch allowStartupFailure = new CountDownLatch(1);
    doAnswer(
            invocation -> {
              startupEntered.countDown();
              Assert.assertTrue(allowStartupFailure.await(5, TimeUnit.SECONDS));
              throw new PipeException("startup failed");
            })
        .when(sink)
        .transfer(event);
    final CapturingPipeSinkSubtask subtask = new CapturingPipeSinkSubtask(queue, sink);
    final FutureTask<Boolean> execution = new FutureTask<>(subtask::executeOnce);
    final Thread executingThread = new Thread(execution);
    try {
      Assert.assertTrue(queue.offer(event));
      executingThread.start();
      Assert.assertTrue(startupEntered.await(5, TimeUnit.SECONDS));

      subtask.discardEventsOfPipe(committerKey);

      Assert.assertTrue(queue.offer(otherEvent));
      Assert.assertEquals(initialCounter + 1, counter.get());
      Assert.assertNull(queue.directPoll());
      verify(event, never()).clearReferenceCount(any(String.class));

      allowStartupFailure.countDown();
      try {
        execution.get(5, TimeUnit.SECONDS);
        Assert.fail("The startup should fail before handing off the reservation.");
      } catch (final ExecutionException expected) {
        Assert.assertTrue(expected.getCause() instanceof PipeException);
      }

      Assert.assertEquals(initialCounter, counter.get());
      Assert.assertSame(otherEvent, queue.directPoll());
      Assert.assertTrue(queue.cancelTsFileStartupReservation(otherEvent));
    } finally {
      allowStartupFailure.countDown();
      executingThread.interrupt();
      executingThread.join(5_000);
      subtask.close();
    }
  }

  @Test
  public void testDiscardTsFileBeforePollReturnsCancelsStartupReservation() throws Exception {
    final AtomicInteger counter = new AtomicInteger(0);
    final PipeRealtimePriorityBlockingQueue queue =
        Mockito.spy(newStartupReservationQueue(counter));
    final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, 0);
    final PipeTsFileInsertionEvent event = newTsFileEvent(committerKey);
    final IoTDBDataRegionAsyncSink sink = mock(IoTDBDataRegionAsyncSink.class);
    final CountDownLatch polled = new CountDownLatch(1);
    final CountDownLatch allowPollToReturn = new CountDownLatch(1);
    doAnswer(
            invocation -> {
              final Event result = (Event) invocation.callRealMethod();
              polled.countDown();
              Assert.assertTrue(allowPollToReturn.await(5, TimeUnit.SECONDS));
              return result;
            })
        .when(queue)
        .waitedPoll();
    final CapturingPipeSinkSubtask subtask = new CapturingPipeSinkSubtask(queue, sink);
    final FutureTask<Boolean> execution = new FutureTask<>(subtask::executeOnce);
    final Thread executingThread = new Thread(execution);
    try {
      Assert.assertTrue(queue.offer(event));
      executingThread.start();
      Assert.assertTrue(polled.await(5, TimeUnit.SECONDS));
      Assert.assertEquals(1, counter.get());

      subtask.discardEventsOfPipe(committerKey);
      allowPollToReturn.countDown();

      Assert.assertTrue(execution.get(5, TimeUnit.SECONDS));
      Assert.assertEquals(0, counter.get());
      verify(sink, never()).transfer(any(TsFileInsertionEvent.class));
      verify(event).clearReferenceCount(any(String.class));
    } finally {
      allowPollToReturn.countDown();
      executingThread.interrupt();
      executingThread.join(5_000);
      subtask.close();
    }
  }

  private static PipeRealtimePriorityBlockingQueue newStartupReservationQueue(
      final AtomicInteger counter) {
    final PipeRealtimePriorityBlockingQueue queue = new PipeRealtimePriorityBlockingQueue(true);
    queue.setOfferTsFileCounter(counter);
    queue.enableTsFileStartupReservation();
    return queue;
  }

  private static PipeTsFileInsertionEvent newTsFileEvent(final CommitterKey committerKey) {
    final PipeTsFileInsertionEvent event =
        Mockito.spy(
            new PipeTsFileInsertionEvent(
                false,
                "root.db",
                new TsFileResource(new File("target/sequence/1/0/reservation.tsfile")),
                null,
                false,
                false,
                false,
                null,
                committerKey.getPipeName(),
                committerKey.getCreationTime(),
                null,
                null,
                null,
                null,
                null,
                null,
                true,
                Long.MIN_VALUE,
                Long.MAX_VALUE));
    event.setCommitterKeyAndCommitId(committerKey, 1L);
    return event;
  }

  @Test
  public void testDiscardEventsOfPipeDelegatesToConnector() {
    final PipeConnector connector =
        mock(
            PipeConnector.class,
            withSettings().extraInterfaces(PipeConnectorWithEventDiscard.class));
    final UnboundedBlockingPendingQueue<?> pendingQueue = mock(UnboundedBlockingPendingQueue.class);

    final PipeSinkSubtask subtask =
        Mockito.spy(
            new PipeSinkSubtask(
                "PipeSinkSubtaskTest",
                System.currentTimeMillis(),
                "data_test",
                "data_test",
                0,
                (UnboundedBlockingPendingQueue) pendingQueue,
                connector));

    try {
      final CommitterKey committerKey = new CommitterKey("pipe", 1L, 1, -1);
      subtask.discardEventsOfPipe(committerKey);

      verify((PipeConnectorWithEventDiscard) connector).discardEventsOfPipe(committerKey);
    } finally {
      subtask.close();
    }
  }

  @Test
  public void testExternalSinkDiscardEventsOfPipeNotBlockedByConnectionRetry() throws Exception {
    final CountDownLatch handshakeEntered = new CountDownLatch(1);
    final CountDownLatch releaseHandshake = new CountDownLatch(1);
    final CountDownLatch discardEntered = new CountDownLatch(1);
    final AtomicBoolean discardDuringHandshake = new AtomicBoolean(false);
    final PipeConnector connector =
        new BlockingHandshakeConnector(
            handshakeEntered,
            releaseHandshake,
            new CountDownLatch(0),
            new AtomicBoolean(false),
            discardEntered,
            discardDuringHandshake);
    final UnboundedBlockingPendingQueue<?> pendingQueue = mock(UnboundedBlockingPendingQueue.class);

    final PipeSinkSubtask subtask =
        new PipeSinkSubtask(
            null,
            "PipeSinkSubtaskTest",
            System.currentTimeMillis(),
            "data_test",
            "data_test",
            0,
            (UnboundedBlockingPendingQueue) pendingQueue,
            connector);

    final Thread failureThread =
        new Thread(() -> subtask.onFailure(new PipeConnectionException("connection broken")));
    failureThread.setDaemon(true);
    Thread discardThread = null;

    try {
      failureThread.start();
      Assert.assertTrue(handshakeEntered.await(30, TimeUnit.SECONDS));

      final CountDownLatch discardReturned = new CountDownLatch(1);
      discardThread =
          new Thread(
              () -> {
                try {
                  subtask.discardEventsOfPipe(new CommitterKey("pipe", 1L, 1, -1));
                } finally {
                  discardReturned.countDown();
                }
              });
      discardThread.setDaemon(true);
      discardThread.start();

      Assert.assertTrue(discardReturned.await(30, TimeUnit.SECONDS));
      Assert.assertEquals(1L, discardEntered.getCount());
      Assert.assertFalse(discardDuringHandshake.get());
    } finally {
      releaseHandshake.countDown();
      try {
        failureThread.join(30_000);
        Assert.assertFalse(failureThread.isAlive());
        if (discardThread != null) {
          discardThread.join(30_000);
          Assert.assertFalse(discardThread.isAlive());
          // Closing the subtask also drains pending discards. Check the handshake path first.
          Assert.assertTrue(discardEntered.await(30, TimeUnit.SECONDS));
          Assert.assertFalse(discardDuringHandshake.get());
        }
      } finally {
        subtask.close();
      }
    }
  }

  @Test
  public void testBuiltinSinkDiscardEventsOfPipeDoesNotWaitForConnectionRetry() throws Exception {
    final CountDownLatch handshakeEntered = new CountDownLatch(1);
    final CountDownLatch releaseHandshake = new CountDownLatch(1);
    final CountDownLatch discardEntered = new CountDownLatch(1);
    final AtomicBoolean discardDuringHandshake = new AtomicBoolean(false);
    final PipeConnector connector =
        new BlockingHandshakeConnector(
            handshakeEntered,
            releaseHandshake,
            new CountDownLatch(0),
            new AtomicBoolean(false),
            discardEntered,
            discardDuringHandshake);
    final UnboundedBlockingPendingQueue<?> pendingQueue = mock(UnboundedBlockingPendingQueue.class);

    final PipeSinkSubtask subtask =
        new PipeSinkSubtask(
            null,
            "PipeSinkSubtaskTest",
            System.currentTimeMillis(),
            "data_test",
            "data_test",
            0,
            (UnboundedBlockingPendingQueue) pendingQueue,
            connector,
            false);

    final Thread failureThread =
        new Thread(() -> subtask.onFailure(new PipeConnectionException("connection broken")));
    failureThread.setDaemon(true);
    final CountDownLatch discardReturned = new CountDownLatch(1);
    final Thread discardThread =
        new Thread(
            () -> {
              try {
                subtask.discardEventsOfPipe(new CommitterKey("pipe", 1L, 1, -1));
              } finally {
                discardReturned.countDown();
              }
            });
    discardThread.setDaemon(true);

    try {
      failureThread.start();
      Assert.assertTrue(handshakeEntered.await(30, TimeUnit.SECONDS));

      discardThread.start();
      Assert.assertTrue(discardReturned.await(5, TimeUnit.SECONDS));
      Assert.assertEquals(1L, discardEntered.getCount());
      Assert.assertFalse(discardDuringHandshake.get());

      releaseHandshake.countDown();
      discardThread.join(30_000);
      failureThread.join(30_000);
      Assert.assertFalse(discardThread.isAlive());
      Assert.assertFalse(failureThread.isAlive());
      // Closing the subtask also drains pending discards. Check normal completion first.
      Assert.assertTrue(discardEntered.await(30, TimeUnit.SECONDS));
      Assert.assertFalse(discardDuringHandshake.get());
    } finally {
      releaseHandshake.countDown();
      try {
        discardThread.join(30_000);
        failureThread.join(30_000);
      } finally {
        subtask.close();
      }
    }
  }

  @Test
  public void testExternalSinkCloseNotConcurrentWithConnectionRetry() throws Exception {
    final int originalTimeout =
        CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS();
    CommonDescriptor.getInstance().getConfig().setDnConnectionTimeoutInMS(30);

    final CountDownLatch handshakeEntered = new CountDownLatch(1);
    final CountDownLatch releaseHandshake = new CountDownLatch(1);
    final CountDownLatch closeEntered = new CountDownLatch(1);
    final AtomicBoolean closeDuringHandshake = new AtomicBoolean(false);
    final PipeConnector connector =
        new BlockingHandshakeConnector(
            handshakeEntered,
            releaseHandshake,
            closeEntered,
            closeDuringHandshake,
            new CountDownLatch(0),
            new AtomicBoolean(false));
    final UnboundedBlockingPendingQueue<?> pendingQueue = mock(UnboundedBlockingPendingQueue.class);

    final PipeSinkSubtask subtask =
        new PipeSinkSubtask(
            null,
            "PipeSinkSubtaskTest",
            System.currentTimeMillis(),
            "data_test",
            "data_test",
            0,
            (UnboundedBlockingPendingQueue) pendingQueue,
            connector);

    final Thread failureThread =
        new Thread(() -> subtask.onFailure(new PipeConnectionException("connection broken")));
    failureThread.setDaemon(true);
    final FutureTask<Void> closeTask =
        new FutureTask<>(
            () -> {
              subtask.close();
              return null;
            });
    final Thread closeThread = new Thread(closeTask);
    closeThread.setDaemon(true);
    boolean closeStarted = false;

    try {
      failureThread.start();
      Assert.assertTrue(handshakeEntered.await(30, TimeUnit.SECONDS));

      closeThread.start();
      closeStarted = true;

      closeTask.get(1, TimeUnit.SECONDS);
      Assert.assertFalse(closeEntered.await(100, TimeUnit.MILLISECONDS));
      Assert.assertFalse(closeDuringHandshake.get());
    } finally {
      releaseHandshake.countDown();
      try {
        if (!closeStarted) {
          subtask.close();
        }
        closeThread.join(30_000);
        failureThread.join(30_000);
        Assert.assertFalse(closeThread.isAlive());
        Assert.assertTrue(closeEntered.await(30, TimeUnit.SECONDS));
        Assert.assertFalse(closeDuringHandshake.get());
      } finally {
        CommonDescriptor.getInstance().getConfig().setDnConnectionTimeoutInMS(originalTimeout);
      }
    }

    Assert.assertFalse(failureThread.isAlive());
  }

  @Test
  public void testBuiltinSinkCloseDoesNotWaitForConnectionRetry() throws Exception {
    final CountDownLatch handshakeEntered = new CountDownLatch(1);
    final CountDownLatch releaseHandshake = new CountDownLatch(1);
    final CountDownLatch closeEntered = new CountDownLatch(1);
    final AtomicBoolean closeDuringHandshake = new AtomicBoolean(false);
    final PipeConnector connector =
        new BlockingHandshakeConnector(
            handshakeEntered,
            releaseHandshake,
            closeEntered,
            closeDuringHandshake,
            new CountDownLatch(0),
            new AtomicBoolean(false));
    final UnboundedBlockingPendingQueue<?> pendingQueue = mock(UnboundedBlockingPendingQueue.class);

    final PipeSinkSubtask subtask =
        new PipeSinkSubtask(
            null,
            "PipeSinkSubtaskTest",
            System.currentTimeMillis(),
            "data_test",
            "data_test",
            0,
            (UnboundedBlockingPendingQueue) pendingQueue,
            connector,
            false);

    final Thread failureThread =
        new Thread(() -> subtask.onFailure(new PipeConnectionException("connection broken")));
    failureThread.setDaemon(true);
    final FutureTask<Void> closeTask =
        new FutureTask<>(
            () -> {
              subtask.close();
              return null;
            });
    final Thread closeThread = new Thread(closeTask);
    closeThread.setDaemon(true);

    try {
      failureThread.start();
      Assert.assertTrue(handshakeEntered.await(30, TimeUnit.SECONDS));

      closeThread.start();
      closeTask.get(1, TimeUnit.SECONDS);
      Assert.assertEquals(1L, closeEntered.getCount());
      Assert.assertFalse(closeDuringHandshake.get());
    } finally {
      releaseHandshake.countDown();
      try {
        closeThread.join(30_000);
        failureThread.join(30_000);
        Assert.assertFalse(closeThread.isAlive());
        Assert.assertFalse(failureThread.isAlive());
        Assert.assertTrue(closeEntered.await(30, TimeUnit.SECONDS));
        Assert.assertFalse(closeDuringHandshake.get());
      } finally {
        subtask.close();
      }
    }
  }

  @Test
  public void testDeferredCloseKeepsTabletAliveUntilTransferFinishes() throws Exception {
    final Tablet tablet =
        new Tablet("root.test.d1", List.of(new MeasurementSchema("s1", TSDataType.INT32)), 1);
    tablet.addTimestamp(0, 1L);
    tablet.addValue("s1", 0, 1);
    final PipeRawTabletInsertionEvent event = new PipeRawTabletInsertionEvent(false, tablet, false);
    final String holder = getClass().getName();
    final UnboundedBlockingPendingQueue<Event> pendingQueue =
        new UnboundedBlockingPendingQueue<>(new PipeDataRegionEventCounter());
    final PipeConnector connector = mock(PipeConnector.class);
    final CountDownLatch transferEntered = new CountDownLatch(1);
    final CountDownLatch finishTransfer = new CountDownLatch(1);
    final CountDownLatch connectorClosed = new CountDownLatch(1);
    doAnswer(
            invocation -> {
              transferEntered.countDown();
              Assert.assertTrue(finishTransfer.await(30, TimeUnit.SECONDS));
              Assert.assertSame(tablet, event.convertToTablet());
              return null;
            })
        .when(connector)
        .transfer(event);
    doAnswer(
            invocation -> {
              connectorClosed.countDown();
              return null;
            })
        .when(connector)
        .close();

    final PipeSinkSubtask subtask =
        new PipeSinkSubtask(
            "PipeSinkSubtaskTest",
            System.currentTimeMillis(),
            "data_test",
            0,
            pendingQueue,
            connector);
    final FutureTask<Boolean> transferTask = new FutureTask<>(subtask::executeOnce);
    final Thread transferThread = new Thread(transferTask);
    transferThread.setDaemon(true);
    final FutureTask<Void> closeTask = new FutureTask<>(subtask::close, null);
    final Thread closeThread = new Thread(closeTask);
    closeThread.setDaemon(true);
    try {
      Assert.assertTrue(event.increaseReferenceCount(holder));
      Assert.assertTrue(pendingQueue.offer(event));
      transferThread.start();
      Assert.assertTrue(transferEntered.await(30, TimeUnit.SECONDS));

      closeThread.start();
      closeTask.get(1, TimeUnit.SECONDS);
      Assert.assertFalse(event.isReleased());
      Assert.assertEquals(1L, connectorClosed.getCount());

      finishTransfer.countDown();
      Assert.assertTrue(transferTask.get(30, TimeUnit.SECONDS));
      Assert.assertTrue(connectorClosed.await(30, TimeUnit.SECONDS));
      Assert.assertTrue(event.isReleased());
    } finally {
      finishTransfer.countDown();
      transferThread.join(30_000);
      closeThread.join(30_000);
      subtask.close();
      event.clearReferenceCount(holder);
    }
  }

  @Test
  public void testReceiverRuntimeSessionDiscardDoesNotWaitForConnectionRetry() throws Exception {
    final CountDownLatch handshakeEntered = new CountDownLatch(1);
    final CountDownLatch releaseHandshake = new CountDownLatch(1);
    final CountDownLatch discardEntered = new CountDownLatch(1);
    final AtomicBoolean handshaking = new AtomicBoolean(false);
    final AtomicBoolean discardDuringHandshake = new AtomicBoolean(false);
    final IoTDBSink connector = mock(IoTDBSink.class);
    final UnboundedBlockingPendingQueue<?> pendingQueue = mock(UnboundedBlockingPendingQueue.class);

    doAnswer(
            invocation -> {
              handshaking.set(true);
              handshakeEntered.countDown();
              try {
                releaseHandshake.await();
              } finally {
                handshaking.set(false);
              }
              return null;
            })
        .when(connector)
        .handshake();
    doAnswer(
            invocation -> {
              discardDuringHandshake.set(handshaking.get());
              discardEntered.countDown();
              return null;
            })
        .when(connector)
        .discardReceiverRuntimeSessions("pipe", 1L);

    final PipeSinkSubtask subtask =
        new PipeSinkSubtask(
            "pipe",
            "PipeSinkSubtaskTest",
            1L,
            "data_test",
            "data_test",
            0,
            (UnboundedBlockingPendingQueue) pendingQueue,
            connector,
            false);

    final Thread failureThread =
        new Thread(() -> subtask.onFailure(new PipeConnectionException("connection broken")));
    failureThread.setDaemon(true);
    final FutureTask<Void> discardTask =
        new FutureTask<>(
            () -> {
              subtask.discardReceiverRuntimeSessions("pipe", 1L);
              return null;
            });
    final Thread discardThread = new Thread(discardTask);
    discardThread.setDaemon(true);

    try {
      failureThread.start();
      Assert.assertTrue(handshakeEntered.await(30, TimeUnit.SECONDS));

      discardThread.start();
      discardTask.get(1, TimeUnit.SECONDS);
      Assert.assertEquals(1L, discardEntered.getCount());
      Assert.assertFalse(discardDuringHandshake.get());

      releaseHandshake.countDown();
      Assert.assertTrue(discardEntered.await(30, TimeUnit.SECONDS));
      Assert.assertFalse(discardDuringHandshake.get());
    } finally {
      releaseHandshake.countDown();
      try {
        discardThread.join(30_000);
        failureThread.join(30_000);
        Assert.assertFalse(discardThread.isAlive());
        Assert.assertFalse(failureThread.isAlive());
      } finally {
        subtask.close();
      }
    }
  }

  @Test
  public void testExternalSinkCloseDoesNotWaitForeverForConnectorClose() throws Exception {
    final int originalTimeout =
        CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS();

    final PipeConnector connector = mock(PipeConnector.class);
    final UnboundedBlockingPendingQueue<?> pendingQueue = mock(UnboundedBlockingPendingQueue.class);
    final CountDownLatch closeEntered = new CountDownLatch(1);
    final CountDownLatch releaseClose = new CountDownLatch(1);
    final CountDownLatch connectorCloseReturned = new CountDownLatch(1);

    doAnswer(
            invocation -> {
              closeEntered.countDown();
              Uninterruptibles.awaitUninterruptibly(releaseClose);
              connectorCloseReturned.countDown();
              return null;
            })
        .when(connector)
        .close();

    final PipeSinkSubtask subtask =
        new PipeSinkSubtask(
            "PipeSinkSubtaskTest",
            System.currentTimeMillis(),
            "data_test",
            "data_test",
            0,
            (UnboundedBlockingPendingQueue) pendingQueue,
            connector);

    final FutureTask<Void> closeTask =
        new FutureTask<>(
            () -> {
              subtask.close();
              return null;
            });
    final Thread closeThread = new Thread(closeTask);
    closeThread.setDaemon(true);

    try {
      CommonDescriptor.getInstance().getConfig().setDnConnectionTimeoutInMS(30);
      closeThread.start();
      Assert.assertTrue(closeEntered.await(30, TimeUnit.SECONDS));
      closeTask.get(1, TimeUnit.SECONDS);
      Assert.assertEquals(1L, connectorCloseReturned.getCount());
    } finally {
      releaseClose.countDown();
      try {
        closeThread.join(30_000);
      } finally {
        CommonDescriptor.getInstance().getConfig().setDnConnectionTimeoutInMS(originalTimeout);
      }
    }

    Assert.assertFalse(closeThread.isAlive());
    Assert.assertTrue(connectorCloseReturned.await(30, TimeUnit.SECONDS));
  }

  @Test
  public void testBuiltinSinkCloseWaitsForConnectorClose() throws Exception {
    final int originalTimeout =
        CommonDescriptor.getInstance().getConfig().getDnConnectionTimeoutInMS();
    final PipeConnector connector = mock(PipeConnector.class);
    final UnboundedBlockingPendingQueue<?> pendingQueue = mock(UnboundedBlockingPendingQueue.class);
    final CountDownLatch closeEntered = new CountDownLatch(1);
    final CountDownLatch releaseClose = new CountDownLatch(1);

    doAnswer(
            invocation -> {
              closeEntered.countDown();
              releaseClose.await();
              return null;
            })
        .when(connector)
        .close();

    final PipeSinkSubtask subtask =
        new PipeSinkSubtask(
            null,
            "PipeSinkSubtaskTest",
            System.currentTimeMillis(),
            "data_test",
            "data_test",
            0,
            (UnboundedBlockingPendingQueue) pendingQueue,
            connector,
            false);
    final FutureTask<Void> closeTask =
        new FutureTask<>(
            () -> {
              subtask.close();
              return null;
            });
    final Thread closeThread = new Thread(closeTask);
    closeThread.setDaemon(true);

    try {
      CommonDescriptor.getInstance().getConfig().setDnConnectionTimeoutInMS(30);
      closeThread.start();
      Assert.assertTrue(closeEntered.await(30, TimeUnit.SECONDS));
      Assert.assertThrows(TimeoutException.class, () -> closeTask.get(100, TimeUnit.MILLISECONDS));
    } finally {
      releaseClose.countDown();
      try {
        closeThread.join(30_000);
      } finally {
        CommonDescriptor.getInstance().getConfig().setDnConnectionTimeoutInMS(originalTimeout);
      }
    }

    Assert.assertFalse(closeThread.isAlive());
    closeTask.get();
  }

  @Test
  public void testTransferExceptionUsesDisplayTaskID() throws Exception {
    final PipeConnector connector = mock(PipeConnector.class);
    final UnboundedBlockingPendingQueue<Event> pendingQueue =
        mock(UnboundedBlockingPendingQueue.class);
    final Event event = mock(Event.class);

    when(pendingQueue.waitedPoll()).thenReturn(event);
    doThrow(new RuntimeException("No more authentication methods available"))
        .when(connector)
        .transfer(any(Event.class));

    final PipeSinkSubtask subtask =
        new PipeSinkSubtask(
            "data_{sink=TSFILE_REMOTE_SINK, sink.token=test-token}_1701687309493_0",
            1701687309493L,
            "data_{sink=TSFILE_REMOTE_SINK, sink.token=test-token}",
            "data_{sink=TSFILE_REMOTE_SINK, sink.endpoint=test-endpoint}",
            0,
            pendingQueue,
            connector);

    try {
      subtask.executeOnce();
      Assert.fail();
    } catch (final PipeException e) {
      Assert.assertTrue(e.getMessage().contains("Exception in pipe transfer, subtask: sink_"));
      Assert.assertTrue(e.getMessage().contains("No more authentication methods available"));
      Assert.assertFalse(e.getMessage().contains("sink.token"));
      Assert.assertFalse(e.getMessage().contains("test-token"));
      Assert.assertFalse(e.getMessage().contains("test-endpoint"));
    } finally {
      subtask.close();
    }
  }

  @Test
  public void testTransferExceptionWithNullRootCauseMessageIncludesExceptionType()
      throws Exception {
    final PipeConnector connector = mock(PipeConnector.class);
    final UnboundedBlockingPendingQueue<Event> pendingQueue =
        mock(UnboundedBlockingPendingQueue.class);
    final Event event = mock(Event.class);
    final NullPointerException rootCause = new NullPointerException();

    when(pendingQueue.waitedPoll()).thenReturn(event);
    doThrow(rootCause).when(connector).transfer(any(Event.class));

    final PipeSinkSubtask subtask =
        new PipeSinkSubtask(
            "PipeSinkSubtaskTest",
            System.currentTimeMillis(),
            "data_test",
            "data_test",
            0,
            pendingQueue,
            connector);

    try {
      subtask.executeOnce();
      Assert.fail();
    } catch (final PipeException e) {
      Assert.assertTrue(e.getMessage().contains("root cause: java.lang.NullPointerException"));
      Assert.assertFalse(e.getMessage().contains("root cause: null"));
      Assert.assertSame(rootCause, e.getCause());
    } finally {
      subtask.close();
    }
  }

  @Test
  public void testOnFailurePreservesOriginalCause() {
    final PipeConnector connector = mock(PipeConnector.class);
    final UnboundedBlockingPendingQueue<Event> pendingQueue =
        mock(UnboundedBlockingPendingQueue.class);
    final EnrichedEvent event = mock(EnrichedEvent.class);
    final NullPointerException rootCause = new NullPointerException();
    final PipeException failure = new PipeException("transfer failed", rootCause);
    final CapturingPipeSinkSubtask subtask = new CapturingPipeSinkSubtask(pendingQueue, connector);

    subtask.prepareFailure(event);
    try {
      subtask.onFailure(failure);

      final PipeRuntimeException reportedException = subtask.getReportedException();
      Assert.assertTrue(reportedException instanceof PipeRuntimeSinkCriticalException);
      Assert.assertSame(failure, reportedException.getCause());
      Assert.assertSame(rootCause, ErrorHandlingCommonUtils.getRootCause(reportedException));
    } finally {
      subtask.close();
    }
  }

  @Test
  public void testHeartbeatPreservesReceiverProbeDelayException() throws Exception {
    final long originalSleepIntervalInitMs =
        CommonDescriptor.getInstance().getConfig().getPipeSinkSubtaskSleepIntervalInitMs();
    final long originalSleepIntervalMaxMs =
        CommonDescriptor.getInstance().getConfig().getPipeSinkSubtaskSleepIntervalMaxMs();
    CommonDescriptor.getInstance().getConfig().setPipeSinkSubtaskSleepIntervalInitMs(1);
    CommonDescriptor.getInstance().getConfig().setPipeSinkSubtaskSleepIntervalMaxMs(2);

    final PipeConnector connector = mock(PipeConnector.class);
    final UnboundedBlockingPendingQueue<Event> pendingQueue =
        mock(UnboundedBlockingPendingQueue.class);
    when(pendingQueue.waitedPoll()).thenReturn(new PipeHeartbeatEvent(1, false));
    doThrow(new PipeRuntimeSinkNonReportTimeConfigurableException("probe delayed", Long.MAX_VALUE))
        .when(connector)
        .transfer(any(Event.class));

    final PipeSinkSubtask subtask =
        new PipeSinkSubtask(
            "PipeSinkSubtaskTest",
            System.currentTimeMillis(),
            "data_test",
            "data_test",
            0,
            pendingQueue,
            connector);

    try {
      Assert.assertTrue(subtask.executeOnce());
      verify(connector, never()).handshake();
    } finally {
      subtask.close();
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSinkSubtaskSleepIntervalInitMs(originalSleepIntervalInitMs);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSinkSubtaskSleepIntervalMaxMs(originalSleepIntervalMaxMs);
    }
  }

  @Test
  public void testClientBorrowFailureRetriesLocallyWithoutReportingCriticalException() {
    final long originalSleepIntervalInitMs =
        CommonDescriptor.getInstance().getConfig().getPipeSinkSubtaskSleepIntervalInitMs();
    final long originalSleepIntervalMaxMs =
        CommonDescriptor.getInstance().getConfig().getPipeSinkSubtaskSleepIntervalMaxMs();
    CommonDescriptor.getInstance().getConfig().setPipeSinkSubtaskSleepIntervalInitMs(1);
    CommonDescriptor.getInstance().getConfig().setPipeSinkSubtaskSleepIntervalMaxMs(2);

    final PipeConnector connector = mock(PipeConnector.class);
    final UnboundedBlockingPendingQueue<Event> pendingQueue =
        mock(UnboundedBlockingPendingQueue.class);
    final CapturingPipeSinkSubtask subtask = new CapturingPipeSinkSubtask(pendingQueue, connector);

    try {
      subtask.handleExceptionForTest(
          mock(EnrichedEvent.class), new ClientManagerException("client pool exhausted"));

      Assert.assertEquals(
          PipeResourceFailureType.NETWORK_TIMEOUT, subtask.getReportedResourceFailureType());
      Assert.assertNull(subtask.getReportedException());
    } finally {
      subtask.close();
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSinkSubtaskSleepIntervalInitMs(originalSleepIntervalInitMs);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSinkSubtaskSleepIntervalMaxMs(originalSleepIntervalMaxMs);
    }
  }

  @Test
  public void testBrokenPipeFromReceiverResourcePressureDoesNotReportCriticalException() {
    final long originalSleepIntervalInitMs =
        CommonDescriptor.getInstance().getConfig().getPipeSinkSubtaskSleepIntervalInitMs();
    final long originalSleepIntervalMaxMs =
        CommonDescriptor.getInstance().getConfig().getPipeSinkSubtaskSleepIntervalMaxMs();
    CommonDescriptor.getInstance().getConfig().setPipeSinkSubtaskSleepIntervalInitMs(1);
    CommonDescriptor.getInstance().getConfig().setPipeSinkSubtaskSleepIntervalMaxMs(2);

    final PipeConnector connector = mock(PipeConnector.class);
    final UnboundedBlockingPendingQueue<Event> pendingQueue =
        mock(UnboundedBlockingPendingQueue.class);
    final CapturingPipeSinkSubtask subtask = new CapturingPipeSinkSubtask(pendingQueue, connector);

    try {
      subtask.handleExceptionForTest(
          mock(EnrichedEvent.class),
          new PipeException("transfer failed", new IOException("Broken pipe")));

      Assert.assertEquals(
          PipeResourceFailureType.NETWORK_TIMEOUT, subtask.getReportedResourceFailureType());
      Assert.assertNull(subtask.getReportedException());
    } finally {
      subtask.close();
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSinkSubtaskSleepIntervalInitMs(originalSleepIntervalInitMs);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSinkSubtaskSleepIntervalMaxMs(originalSleepIntervalMaxMs);
    }
  }

  @Test
  public void testConnectionResetRetriesLocallyWhenConnectionRetryIsDisabled() throws Exception {
    final long originalSleepIntervalInitMs =
        CommonDescriptor.getInstance().getConfig().getPipeSinkSubtaskSleepIntervalInitMs();
    final long originalSleepIntervalMaxMs =
        CommonDescriptor.getInstance().getConfig().getPipeSinkSubtaskSleepIntervalMaxMs();
    final boolean originalRetryLocallyForConnectionError =
        CommonDescriptor.getInstance().getConfig().isPipeSinkRetryLocallyForConnectionError();
    CommonDescriptor.getInstance().getConfig().setPipeSinkSubtaskSleepIntervalInitMs(1);
    CommonDescriptor.getInstance().getConfig().setPipeSinkSubtaskSleepIntervalMaxMs(2);
    CommonDescriptor.getInstance().getConfig().setPipeSinkRetryLocallyForConnectionError(false);

    final PipeConnector connector = mock(PipeConnector.class);
    final UnboundedBlockingPendingQueue<Event> pendingQueue =
        mock(UnboundedBlockingPendingQueue.class);
    final CapturingPipeSinkSubtask subtask = new CapturingPipeSinkSubtask(pendingQueue, connector);
    final EnrichedEvent event = mock(EnrichedEvent.class);
    subtask.prepareFailure(event);
    subtask.allowSubmittingSelf();

    try {
      subtask.onFailure(
          new PipeConnectionException(
              "transfer failed", new TTransportException(new SocketException("Connection reset"))));

      Assert.assertEquals(
          PipeResourceFailureType.NETWORK_TIMEOUT, subtask.getReportedResourceFailureType());
      Assert.assertNull(subtask.getReportedException());
      Assert.assertEquals(1, subtask.getRetrySubmissionCount());
      verify(connector).handshake();
    } finally {
      subtask.close();
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSinkSubtaskSleepIntervalInitMs(originalSleepIntervalInitMs);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSinkSubtaskSleepIntervalMaxMs(originalSleepIntervalMaxMs);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSinkRetryLocallyForConnectionError(originalRetryLocallyForConnectionError);
    }
  }

  @Test
  public void testForcedRetryQueueResourceFailureRetriesWithoutCriticalStop() {
    final long originalSleepIntervalInitMs =
        CommonDescriptor.getInstance().getConfig().getPipeSinkSubtaskSleepIntervalInitMs();
    final long originalSleepIntervalMaxMs =
        CommonDescriptor.getInstance().getConfig().getPipeSinkSubtaskSleepIntervalMaxMs();
    CommonDescriptor.getInstance().getConfig().setPipeSinkSubtaskSleepIntervalInitMs(1);
    CommonDescriptor.getInstance().getConfig().setPipeSinkSubtaskSleepIntervalMaxMs(2);

    final PipeConnector connector = mock(PipeConnector.class);
    final UnboundedBlockingPendingQueue<Event> pendingQueue =
        mock(UnboundedBlockingPendingQueue.class);
    final CapturingPipeSinkSubtask subtask = new CapturingPipeSinkSubtask(pendingQueue, connector);
    final EnrichedEvent event = mock(EnrichedEvent.class);
    subtask.prepareFailure(event);
    subtask.allowSubmittingSelf();

    try {
      subtask.onFailure(
          new PipeRuntimeSinkResourceException(
              "retry queue resource failure", PipeResourceFailureType.NETWORK_TIMEOUT, true));

      Assert.assertNull(subtask.getReportedException());
      Assert.assertNull(subtask.getReportedResourceFailureType());
      Assert.assertEquals(1, subtask.getRetrySubmissionCount());
    } finally {
      subtask.close();
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSinkSubtaskSleepIntervalInitMs(originalSleepIntervalInitMs);
      CommonDescriptor.getInstance()
          .getConfig()
          .setPipeSinkSubtaskSleepIntervalMaxMs(originalSleepIntervalMaxMs);
    }
  }

  private static class CapturingPipeSinkSubtask extends PipeSinkSubtask {

    private PipeRuntimeException reportedException;
    private PipeResourceFailureType reportedResourceFailureType;
    private int retrySubmissionCount;

    private CapturingPipeSinkSubtask(
        final UnboundedBlockingPendingQueue<Event> pendingQueue, final PipeConnector connector) {
      super(
          "PipeSinkSubtaskTest",
          System.currentTimeMillis(),
          "data_test",
          "data_test",
          0,
          pendingQueue,
          connector);
    }

    private void prepareFailure(final EnrichedEvent event) {
      setLastEvent(event);
      setLastExceptionEvent(event);
      retryCount.set(MAX_RETRY_TIMES);
    }

    private PipeRuntimeException getReportedException() {
      return reportedException;
    }

    private PipeResourceFailureType getReportedResourceFailureType() {
      return reportedResourceFailureType;
    }

    private int getRetrySubmissionCount() {
      return retrySubmissionCount;
    }

    private void handleExceptionForTest(final EnrichedEvent event, final Exception exception) {
      handleException(event, exception);
    }

    @Override
    public void submitSelf() {
      retrySubmissionCount++;
    }

    @Override
    protected void sleepIfNoHighPriorityTask(final long sleepMillis) {}

    @Override
    protected void report(final EnrichedEvent event, final PipeRuntimeException exception) {
      reportedException = exception;
    }

    @Override
    protected void reportResourceFailure(
        final EnrichedEvent event, final PipeResourceFailureType failureType) {
      reportedResourceFailureType = failureType;
    }
  }

  private static class AbortFailurePipeSinkSubtask extends PipeSinkSubtask {

    private AbortFailurePipeSinkSubtask(
        final UnboundedBlockingPendingQueue<Event> pendingQueue, final PipeConnector connector) {
      super(
          null,
          "PipeSinkSubtaskAbortFailureTest" + System.nanoTime(),
          System.nanoTime(),
          "data_test",
          "data_test",
          0,
          pendingQueue,
          connector,
          false);
    }

    private void setLastEventForTest(final Event event) {
      setLastEvent(event);
    }
  }

  private static class BlockingUnlockReentrantLock extends ReentrantLock {

    private final CountDownLatch unlockStarted;
    private final CountDownLatch continueUnlock;
    private final AtomicBoolean blockNextUnlock = new AtomicBoolean(true);

    private BlockingUnlockReentrantLock(
        final CountDownLatch unlockStarted, final CountDownLatch continueUnlock) {
      this.unlockStarted = unlockStarted;
      this.continueUnlock = continueUnlock;
    }

    @Override
    public void unlock() {
      if (blockNextUnlock.compareAndSet(true, false)) {
        unlockStarted.countDown();
        Uninterruptibles.awaitUninterruptibly(continueUnlock);
      }
      super.unlock();
    }
  }

  private static class BlockingHandshakeConnector
      implements PipeConnector, PipeConnectorWithEventDiscard {

    private final CountDownLatch handshakeEntered;
    private final CountDownLatch releaseHandshake;
    private final CountDownLatch closeEntered;
    private final AtomicBoolean closeDuringHandshake;
    private final CountDownLatch discardEntered;
    private final AtomicBoolean discardDuringHandshake;
    private volatile boolean handshaking;

    private BlockingHandshakeConnector(
        final CountDownLatch handshakeEntered, final CountDownLatch releaseHandshake) {
      this(
          handshakeEntered,
          releaseHandshake,
          new CountDownLatch(0),
          new AtomicBoolean(false),
          new CountDownLatch(0),
          new AtomicBoolean(false));
    }

    private BlockingHandshakeConnector(
        final CountDownLatch handshakeEntered,
        final CountDownLatch releaseHandshake,
        final CountDownLatch closeEntered,
        final AtomicBoolean closeDuringHandshake,
        final CountDownLatch discardEntered,
        final AtomicBoolean discardDuringHandshake) {
      this.handshakeEntered = handshakeEntered;
      this.releaseHandshake = releaseHandshake;
      this.closeEntered = closeEntered;
      this.closeDuringHandshake = closeDuringHandshake;
      this.discardEntered = discardEntered;
      this.discardDuringHandshake = discardDuringHandshake;
    }

    @Override
    public void validate(final PipeParameterValidator validator) throws Exception {
      // No-op
    }

    @Override
    public void customize(
        final PipeParameters parameters, final PipeConnectorRuntimeConfiguration configuration)
        throws Exception {
      // No-op
    }

    @Override
    public void handshake() throws Exception {
      handshaking = true;
      handshakeEntered.countDown();
      try {
        releaseHandshake.await();
      } finally {
        handshaking = false;
      }
    }

    @Override
    public void heartbeat() throws Exception {
      // No-op
    }

    @Override
    public void transfer(final TabletInsertionEvent tabletInsertionEvent) throws Exception {
      // No-op
    }

    @Override
    public void transfer(final Event event) throws Exception {
      // No-op
    }

    @Override
    public void close() throws Exception {
      if (handshaking) {
        closeDuringHandshake.set(true);
      }
      closeEntered.countDown();
    }

    @Override
    public void discardEventsOfPipe(
        final String pipeName, final long creationTime, final int regionId) {
      if (handshaking) {
        discardDuringHandshake.set(true);
      }
      discardEntered.countDown();
    }
  }
}
