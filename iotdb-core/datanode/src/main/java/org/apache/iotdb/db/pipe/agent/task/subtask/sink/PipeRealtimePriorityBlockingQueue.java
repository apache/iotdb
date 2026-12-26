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

import org.apache.iotdb.commons.i18n.PipeMessages;
import org.apache.iotdb.commons.pipe.agent.task.connection.BlockingPendingQueue;
import org.apache.iotdb.commons.pipe.agent.task.connection.UnboundedBlockingPendingQueue;
import org.apache.iotdb.commons.pipe.agent.task.progress.CommitterKey;
import org.apache.iotdb.commons.pipe.config.PipeConfig;
import org.apache.iotdb.commons.pipe.event.EnrichedEvent;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.pipe.agent.task.connection.PipeEventCollector;
import org.apache.iotdb.db.pipe.event.common.heartbeat.PipeHeartbeatEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeCompactedTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.PipeTsFileInsertionEvent;
import org.apache.iotdb.db.pipe.metric.source.PipeDataRegionEventCounter;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.pipe.api.event.Event;
import org.apache.iotdb.pipe.api.event.dml.insertion.TsFileInsertionEvent;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

public class PipeRealtimePriorityBlockingQueue extends UnboundedBlockingPendingQueue<Event> {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(PipeRealtimePriorityBlockingQueue.class);

  private static final PipeConfig PIPE_CONFIG = PipeConfig.getInstance();

  private final BlockingDeque<TsFileInsertionEvent> tsfileInsertEventDeque =
      new LinkedBlockingDeque<>();

  private final Object tsfileInsertEventDequeLock = new Object();

  private final boolean enableCompaction;

  private final AtomicInteger pollTsFileCounter = new AtomicInteger(0);

  private final AtomicLong pollHistoricalTsFileCounter = new AtomicLong(0);

  // Need to ensure that NPE does not occur
  private AtomicInteger offerTsFileCounter = new AtomicInteger(0);

  private final AtomicInteger waitingPollers = new AtomicInteger(0);

  private final Set<TsFileInsertionEvent> reservedTsFileStartupEvents =
      Collections.newSetFromMap(new IdentityHashMap<>());

  private volatile boolean reserveTsFileStartupOnPoll;

  public PipeRealtimePriorityBlockingQueue() {
    this(false);
  }

  public PipeRealtimePriorityBlockingQueue(final boolean enableCompaction) {
    super(new PipeDataRegionEventCounter());
    this.enableCompaction = enableCompaction;
  }

  @Override
  public boolean offer(final Event event) {
    if (event instanceof TsFileInsertionEvent) {
      synchronized (tsfileInsertEventDequeLock) {
        if (!checkBeforeOffer(event)) {
          return false;
        }
        tsfileInsertEventDeque.add((TsFileInsertionEvent) event);
      }
      return true;
    }

    if (!checkBeforeOffer(event)) {
      return false;
    }

    final Event lastEvent = super.peekLast();
    if (event instanceof PipeHeartbeatEvent
        && !((PipeHeartbeatEvent) event).isCompletionBarrier()
        && lastEvent instanceof PipeHeartbeatEvent
        && !((PipeHeartbeatEvent) lastEvent).isCompletionBarrier()) {
      // We can NOT keep too many PipeHeartbeatEvent in bufferQueue because they may cause OOM.
      ((EnrichedEvent) event).decreaseReferenceCount(PipeEventCollector.class.getName(), false);
      return false;
    } else {
      final boolean offered = super.offer(event);
      if (offered && waitingPollers.get() > 0) {
        synchronized (offerTsFileCounter) {
          offerTsFileCounter.notifyAll();
        }
      }
      return offered;
    }
  }

  @Override
  public boolean put(final Event event) {
    offer(event);
    return true;
  }

  @Override
  public Event directPoll() {
    Event event = null;
    final int pollHistoricalTsFileThreshold =
        PIPE_CONFIG.getPipeRealTimeQueuePollHistoricalTsFileThreshold();
    final int realTimeQueueMaxWaitingTsFileSize =
        PIPE_CONFIG.getPipeRealTimeQueueMaxWaitingTsFileSize();

    if (pollTsFileCounter.get() >= PIPE_CONFIG.getPipeRealTimeQueuePollTsFileThreshold()
        && hasTsFileStartupCapacity(realTimeQueueMaxWaitingTsFileSize)) {
      event =
          pollTsFileEventIfCapacityAvailable(
              pollHistoricalTsFileThreshold, realTimeQueueMaxWaitingTsFileSize);
      pollTsFileCounter.set(0);
    }

    if (Objects.isNull(event)) {
      // Sequentially poll the first offered non-TsFileInsertionEvent
      event = super.directPoll();
      if (Objects.isNull(event) && hasTsFileStartupCapacity(realTimeQueueMaxWaitingTsFileSize)) {
        event =
            pollTsFileEventIfCapacityAvailable(
                pollHistoricalTsFileThreshold, realTimeQueueMaxWaitingTsFileSize);
      }
      if (event != null) {
        pollTsFileCounter.incrementAndGet();
      }
    }

    return event;
  }

  /**
   * When the number of polls exceeds the pollHistoryThreshold, the {@link TsFileInsertionEvent} of
   * the earliest write to the queue is returned. if the pollHistoryThreshold is not reached then an
   * attempt is made to poll the queue for the latest insertion {@link Event}. First, it tries to
   * poll the first provided If there is no such {@link Event}, poll the last supplied {@link
   * TsFileInsertionEvent}. If no {@link Event} is available, it blocks until a {@link Event} is
   * available.
   *
   * @return the freshest insertion {@link Event}. can be {@code null} if no {@link Event} is
   *     available.
   */
  @Override
  public Event waitedPoll() {
    Event event = null;
    final int pollHistoricalTsFileThreshold =
        PIPE_CONFIG.getPipeRealTimeQueuePollHistoricalTsFileThreshold();
    final int realTimeQueueMaxWaitingTsFileSize =
        PIPE_CONFIG.getPipeRealTimeQueueMaxWaitingTsFileSize();

    if (pollTsFileCounter.get() >= PIPE_CONFIG.getPipeRealTimeQueuePollTsFileThreshold()
        && hasTsFileStartupCapacity(realTimeQueueMaxWaitingTsFileSize)) {
      event =
          pollTsFileEventIfCapacityAvailable(
              pollHistoricalTsFileThreshold, realTimeQueueMaxWaitingTsFileSize);
      pollTsFileCounter.set(0);
    }
    if (event == null) {
      // Sequentially poll the first offered non-TsFileInsertionEvent
      event = super.directPoll();
      if (event == null && hasTsFileStartupCapacity(realTimeQueueMaxWaitingTsFileSize)) {
        // Keep excess TsFiles in this queue so compaction can still replace them.
        event =
            pollTsFileEventIfCapacityAvailable(
                pollHistoricalTsFileThreshold, realTimeQueueMaxWaitingTsFileSize);
      }
      if (event != null) {
        pollTsFileCounter.incrementAndGet();
      }
    }

    // If no event is available, block until an event is available
    if (Objects.isNull(event)) {
      event = waitedPollNonTsFileEvent(realTimeQueueMaxWaitingTsFileSize);
      if (Objects.isNull(event) && hasTsFileStartupCapacity(realTimeQueueMaxWaitingTsFileSize)) {
        event =
            pollTsFileEventIfCapacityAvailable(
                pollHistoricalTsFileThreshold, realTimeQueueMaxWaitingTsFileSize);
      }
      if (event != null) {
        pollTsFileCounter.incrementAndGet();
      }
    }

    return event;
  }

  private Event waitedPollNonTsFileEvent(final int maxWaitingTsFiles) {
    if (hasTsFileStartupCapacity(maxWaitingTsFiles)) {
      // Capacity may have become available since the initial poll. Do not delay queued files.
      return tsfileInsertEventDeque.isEmpty() ? super.waitedPoll() : super.directPoll();
    }

    final long timeoutNanos =
        TimeUnit.MILLISECONDS.toNanos(
            PIPE_CONFIG.getPipeSubtaskExecutorPendingQueueMaxBlockingTimeMs());
    final long startTime = System.nanoTime();
    // The async sink notifies this shared counter when a startup task finishes or is rejected.
    // Offers notify it as well, so non-TsFile events remain available during backpressure.
    synchronized (offerTsFileCounter) {
      waitingPollers.incrementAndGet();
      try {
        Event event;
        while ((event = super.directPoll()) == null
            && !hasTsFileStartupCapacity(maxWaitingTsFiles)) {
          final long remainingNanos = timeoutNanos - (System.nanoTime() - startTime);
          if (remainingNanos <= 0) {
            return null;
          }
          TimeUnit.NANOSECONDS.timedWait(offerTsFileCounter, remainingNanos);
        }
        return event;
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        LOGGER.info(PipeMessages.PENDING_QUEUE_POLL_INTERRUPTED, e);
        return null;
      } finally {
        waitingPollers.decrementAndGet();
      }
    }
  }

  @Override
  public Event peek() {
    final Event event = pendingQueue.peek();
    if (Objects.nonNull(event)) {
      return event;
    }
    return tsfileInsertEventDeque.peek();
  }

  public void replace(
      String dataRegionId, Set<TsFileResource> sourceFiles, List<TsFileResource> targetFiles) {
    if (!enableCompaction) {
      return;
    }
    if (targetFiles.isEmpty()) {
      return;
    }

    final int regionId = Integer.parseInt(dataRegionId);
    final Set<Path> sourceFilePaths =
        sourceFiles.stream()
            .map(TsFileResource::getTsFile)
            .map(PipeRealtimePriorityBlockingQueue::normalizePath)
            .collect(Collectors.toSet());
    final Map<CommitterKey, Set<PipeTsFileInsertionEvent>> eventsToBeRemovedGroupByCommitterKey;
    synchronized (tsfileInsertEventDequeLock) {
      final List<TsFileInsertionEvent> queueSnapshot = new ArrayList<>(tsfileInsertEventDeque);
      final List<PipeTsFileInsertionEvent> regionEventsInQueue =
          queueSnapshot.stream()
              .filter(
                  event ->
                      event instanceof PipeTsFileInsertionEvent
                          && ((PipeTsFileInsertionEvent) event).getRegionId() == regionId)
              .map(event -> (PipeTsFileInsertionEvent) event)
              .collect(Collectors.toList());
      eventsToBeRemovedGroupByCommitterKey =
          regionEventsInQueue.stream()
              .filter(event -> sourceFilePaths.contains(normalizePath(event.getSourceTsFile())))
              .collect(
                  Collectors.groupingBy(
                      PipeTsFileInsertionEvent::getCommitterKey, Collectors.toSet()))
              .entrySet()
              .stream()
              // Replace only when every source file is present exactly once for this pipe.
              .filter(entry -> entry.getValue().size() == sourceFilePaths.size())
              .filter(
                  entry ->
                      entry.getValue().stream()
                          .map(PipeTsFileInsertionEvent::getSourceTsFile)
                          .map(PipeRealtimePriorityBlockingQueue::normalizePath)
                          .collect(Collectors.toSet())
                          .equals(sourceFilePaths))
              .filter(
                  entry ->
                      areSourceEventsAtQueueHead(
                          regionEventsInQueue, entry.getKey(), entry.getValue()))
              .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }
    if (eventsToBeRemovedGroupByCommitterKey.isEmpty()) {
      LOGGER.debug(
          DataNodePipeMessages.REGION_NO_TSFILEINSERTIONEVENTS_TO_REPLACE_FOR_SOURCE,
          regionId,
          sourceFiles.stream()
              .map(TsFileResource::getTsFilePath)
              .collect(Collectors.joining(", ")));
      return;
    }

    final Map<CommitterKey, List<PipeTsFileInsertionEvent>> eventsToBeAddedGroupByCommitterKey =
        new HashMap<>();
    final List<PipeTsFileInsertionEvent> createdReplacementEvents = new ArrayList<>();
    try {
      for (final Map.Entry<CommitterKey, Set<PipeTsFileInsertionEvent>> entry :
          eventsToBeRemovedGroupByCommitterKey.entrySet()) {
        final CommitterKey committerKey = entry.getKey();
        final PipeTsFileInsertionEvent anyEvent =
            entry.getValue().stream().findFirst().orElse(null);
        final List<PipeTsFileInsertionEvent> newEvents = new ArrayList<>();
        for (int i = 0; i < targetFiles.size(); i++) {
          final PipeTsFileInsertionEvent newEvent =
              new PipeCompactedTsFileInsertionEvent(
                  committerKey,
                  entry.getValue(),
                  anyEvent,
                  targetFiles.get(i),
                  i == targetFiles.size() - 1);
          newEvents.add(newEvent);
          createdReplacementEvents.add(newEvent);
        }
        eventsToBeAddedGroupByCommitterKey.put(committerKey, newEvents);
      }
    } catch (final RuntimeException e) {
      closeUnreferencedReplacementEvents(createdReplacementEvents, Collections.emptySet());
      throw e;
    }

    if (!increaseReplacementEventReferences(createdReplacementEvents)) {
      return;
    }

    boolean replacementInstalled = false;
    try {
      synchronized (tsfileInsertEventDequeLock) {
        final List<TsFileInsertionEvent> queueSnapshot = new ArrayList<>(tsfileInsertEventDeque);
        final List<PipeTsFileInsertionEvent> regionEventsInQueue =
            queueSnapshot.stream()
                .filter(
                    event ->
                        event instanceof PipeTsFileInsertionEvent
                            && ((PipeTsFileInsertionEvent) event).getRegionId() == regionId)
                .map(event -> (PipeTsFileInsertionEvent) event)
                .collect(Collectors.toList());
        if (!areReplacementSourcesStillQueued(
            queueSnapshot, regionEventsInQueue, eventsToBeRemovedGroupByCommitterKey)) {
          return;
        }

        final Set<PipeTsFileInsertionEvent> eventsToRemove = new HashSet<>();
        eventsToBeRemovedGroupByCommitterKey.values().forEach(eventsToRemove::addAll);
        eventsToRemove.forEach(tsfileInsertEventDeque::remove);

        for (final Map.Entry<CommitterKey, Set<PipeTsFileInsertionEvent>> entry :
            eventsToBeRemovedGroupByCommitterKey.entrySet()) {
          final List<PipeTsFileInsertionEvent> replacementEvents =
              eventsToBeAddedGroupByCommitterKey.get(entry.getKey());
          final PipeCompactedTsFileInsertionEvent commitEvent =
              (PipeCompactedTsFileInsertionEvent)
                  replacementEvents.get(replacementEvents.size() - 1);
          final Set<PipeCompactedTsFileInsertionEvent.CommitBarrier> inheritedCommitBarriers =
              Collections.newSetFromMap(new IdentityHashMap<>());
          for (final PipeTsFileInsertionEvent sourceEvent : entry.getValue()) {
            if (sourceEvent instanceof PipeCompactedTsFileInsertionEvent) {
              inheritedCommitBarriers.addAll(
                  ((PipeCompactedTsFileInsertionEvent) sourceEvent).getCommitBarriers());
            }
          }

          final PipeCompactedTsFileInsertionEvent.CommitBarrier commitBarrier =
              new PipeCompactedTsFileInsertionEvent.CommitBarrier(
                  replacementEvents.get(0).getCommitIds(),
                  replacementEvents.size(),
                  commitEvent,
                  inheritedCommitBarriers);
          entry
              .getValue()
              .forEach(sourceEvent -> sourceEvent.deferCommitForCompactionReplacement(commitEvent));
          for (final PipeTsFileInsertionEvent replacementEvent : replacementEvents) {
            final PipeCompactedTsFileInsertionEvent compactedEvent =
                (PipeCompactedTsFileInsertionEvent) replacementEvent;
            inheritedCommitBarriers.forEach(compactedEvent::addCommitBarrier);
            compactedEvent.addCommitBarrier(commitBarrier);
          }

          for (final PipeCompactedTsFileInsertionEvent.CommitBarrier inheritedCommitBarrier :
              inheritedCommitBarriers) {
            final int replacedTargetCount =
                (int)
                    entry.getValue().stream()
                        .filter(PipeCompactedTsFileInsertionEvent.class::isInstance)
                        .map(PipeCompactedTsFileInsertionEvent.class::cast)
                        .filter(
                            sourceEvent ->
                                sourceEvent.getCommitBarriers().contains(inheritedCommitBarrier))
                        .count();
            inheritedCommitBarrier.replaceTargets(
                replacedTargetCount, replacementEvents.size(), commitEvent);
          }
        }

        for (final List<PipeTsFileInsertionEvent> events :
            eventsToBeAddedGroupByCommitterKey.values()) {
          // Insert outputs at the oldest source position while preserving their file order.
          for (int i = events.size() - 1; i >= 0; i--) {
            final PipeTsFileInsertionEvent event = events.get(i);
            tsfileInsertEventDeque.addFirst(event);
            eventCounter.increaseEventCount(event);
          }
        }

        eventsToRemove.forEach(eventCounter::decreaseEventCount);
        replacementInstalled = true;
      }
    } finally {
      if (!replacementInstalled) {
        releaseReplacementEventReferences(createdReplacementEvents);
      }
    }

    for (final Set<PipeTsFileInsertionEvent> events :
        eventsToBeRemovedGroupByCommitterKey.values()) {
      for (final PipeTsFileInsertionEvent event : events) {
        try {
          event.decreaseReferenceCount(PipeRealtimePriorityBlockingQueue.class.getName(), false);
        } catch (final Exception e) {
          LOGGER.warn(DataNodePipeMessages.FAILED_TO_DECREASE_REFERENCE_COUNT_FOR_EVENT, event, e);
        }
      }
    }

    LOGGER.info(
        DataNodePipeMessages.REGION_REPLACED_TSFILEINSERTIONEVENTS_WITH,
        regionId,
        eventsToBeRemovedGroupByCommitterKey.values().stream()
            .flatMap(Set::stream)
            .map(PipeTsFileInsertionEvent::coreReportMessage)
            .collect(Collectors.joining(", ")),
        eventsToBeAddedGroupByCommitterKey.values().stream()
            .flatMap(List::stream)
            .map(PipeTsFileInsertionEvent::coreReportMessage)
            .collect(Collectors.joining(", ")));
  }

  boolean increaseReplacementEventReferences(
      final List<PipeTsFileInsertionEvent> replacementEvents) {
    final List<PipeTsFileInsertionEvent> successfullyReferenceIncreasedEvents = new ArrayList<>();
    final Set<PipeTsFileInsertionEvent> successfullyReferenceIncreasedEventSet =
        Collections.newSetFromMap(new IdentityHashMap<>());
    for (final PipeTsFileInsertionEvent event : replacementEvents) {
      try {
        if (!event.increaseReferenceCount(PipeRealtimePriorityBlockingQueue.class.getName())) {
          releaseReplacementEventReferences(successfullyReferenceIncreasedEvents);
          closeUnreferencedReplacementEvents(
              replacementEvents, successfullyReferenceIncreasedEventSet);
          return false;
        }
        successfullyReferenceIncreasedEvents.add(event);
        successfullyReferenceIncreasedEventSet.add(event);
      } catch (final Exception e) {
        releaseReplacementEventReferences(successfullyReferenceIncreasedEvents);
        closeUnreferencedReplacementEvents(
            replacementEvents, successfullyReferenceIncreasedEventSet);
        return false;
      }
    }
    return true;
  }

  private static void releaseReplacementEventReferences(
      final List<PipeTsFileInsertionEvent> replacementEvents) {
    for (final PipeTsFileInsertionEvent event : replacementEvents) {
      try {
        event.clearReferenceCount(PipeRealtimePriorityBlockingQueue.class.getName());
      } catch (final Exception e) {
        LOGGER.warn(DataNodePipeMessages.FAILED_TO_DECREASE_REFERENCE_COUNT_FOR_EVENT, event, e);
      }
    }
  }

  private static boolean areReplacementSourcesStillQueued(
      final List<TsFileInsertionEvent> queueSnapshot,
      final List<PipeTsFileInsertionEvent> regionEventsInQueue,
      final Map<CommitterKey, Set<PipeTsFileInsertionEvent>> sourceEventsByCommitter) {
    for (final Map.Entry<CommitterKey, Set<PipeTsFileInsertionEvent>> entry :
        sourceEventsByCommitter.entrySet()) {
      if (!queueSnapshot.containsAll(entry.getValue())
          || !areSourceEventsAtQueueHead(regionEventsInQueue, entry.getKey(), entry.getValue())) {
        return false;
      }
    }
    return true;
  }

  private static void closeUnreferencedReplacementEvents(
      final List<PipeTsFileInsertionEvent> replacementEvents,
      final Set<PipeTsFileInsertionEvent> referenceIncreasedEvents) {
    for (final PipeTsFileInsertionEvent event : replacementEvents) {
      if (!referenceIncreasedEvents.contains(event)) {
        event.close();
      }
    }
  }

  private static boolean areSourceEventsAtQueueHead(
      final List<PipeTsFileInsertionEvent> regionEventsInQueue,
      final CommitterKey committerKey,
      final Set<PipeTsFileInsertionEvent> sourceEvents) {
    final List<PipeTsFileInsertionEvent> eventsFromCommitter =
        regionEventsInQueue.stream()
            .filter(event -> committerKey.equals(event.getCommitterKey()))
            .collect(Collectors.toList());
    return eventsFromCommitter.size() >= sourceEvents.size()
        && new HashSet<>(eventsFromCommitter.subList(0, sourceEvents.size())).equals(sourceEvents);
  }

  @Override
  public void clear() {
    clearTsFileStartupReservations(event -> true);
    super.clear();
    synchronized (tsfileInsertEventDequeLock) {
      tsfileInsertEventDeque.clear();
    }
  }

  @Override
  public void forEach(final Consumer<? super Event> action) {
    super.forEach(action);
    tsfileInsertEventDeque.forEach(action);
  }

  @Override
  public void discardAllEvents() {
    clearTsFileStartupReservations(event -> true);
    super.discardAllEvents();
    synchronized (tsfileInsertEventDequeLock) {
      tsfileInsertEventDeque.removeIf(
          event -> {
            if (event instanceof EnrichedEvent) {
              if (((EnrichedEvent) event)
                  .clearReferenceCount(BlockingPendingQueue.class.getName())) {
                eventCounter.decreaseEventCount(event);
              }
            }
            return true;
          });
      eventCounter.reset();
    }
  }

  @Override
  public void discardEventsOfPipe(
      final String pipeNameToDrop, final long creationTimeToDrop, final int regionId) {
    discardEventsOfPipe(new CommitterKey(pipeNameToDrop, creationTimeToDrop, regionId, -1));
  }

  @Override
  public void discardEventsOfPipe(final CommitterKey committerKey) {
    super.discardEventsOfPipe(committerKey);
    synchronized (tsfileInsertEventDequeLock) {
      tsfileInsertEventDeque.removeIf(
          event -> {
            if (event instanceof EnrichedEvent
                && isEventFromPipe((EnrichedEvent) event, committerKey)) {
              if (((EnrichedEvent) event)
                  .clearReferenceCount(PipeRealtimePriorityBlockingQueue.class.getName())) {
                eventCounter.decreaseEventCount(event);
              }
              return true;
            }
            return false;
          });
    }
  }

  @Override
  public boolean isEmpty() {
    return super.isEmpty() && tsfileInsertEventDeque.isEmpty();
  }

  @Override
  public int size() {
    return super.size() + tsfileInsertEventDeque.size();
  }

  @Override
  public int getTsFileInsertionEventCount() {
    return tsfileInsertEventDeque.size();
  }

  private TsFileInsertionEvent pollTsFileEventIfCapacityAvailable(
      final int pollHistoricalTsFileThreshold, final int maxWaitingTsFiles) {
    synchronized (tsfileInsertEventDequeLock) {
      synchronized (offerTsFileCounter) {
        if (!hasTsFileStartupCapacity(maxWaitingTsFiles)) {
          return null;
        }

        final TsFileInsertionEvent event =
            pollTsFileEventWithoutLock(pollHistoricalTsFileThreshold);
        if (event != null && enableCompaction && reserveTsFileStartupOnPoll) {
          offerTsFileCounter.incrementAndGet();
          reservedTsFileStartupEvents.add(event);
        }
        return event;
      }
    }
  }

  private TsFileInsertionEvent pollTsFileEventWithoutLock(final int pollHistoricalTsFileThreshold) {
    return pollHistoricalTsFileCounter.incrementAndGet() % pollHistoricalTsFileThreshold == 0
        ? tsfileInsertEventDeque.pollFirst()
        : tsfileInsertEventDeque.pollLast();
  }

  private boolean hasTsFileStartupCapacity(final int maxWaitingTsFiles) {
    return !enableCompaction || offerTsFileCounter.get() < maxWaitingTsFiles;
  }

  private static Path normalizePath(final File file) {
    return file.toPath().toAbsolutePath().normalize();
  }

  public synchronized void setOfferTsFileCounter(AtomicInteger offerTsFileCounter) {
    this.offerTsFileCounter = offerTsFileCounter;
  }

  public void enableTsFileStartupReservation() {
    reserveTsFileStartupOnPoll = enableCompaction;
  }

  public boolean consumeTsFileStartupReservation(final TsFileInsertionEvent event) {
    synchronized (offerTsFileCounter) {
      return reservedTsFileStartupEvents.remove(event);
    }
  }

  public boolean cancelTsFileStartupReservation(final TsFileInsertionEvent event) {
    synchronized (offerTsFileCounter) {
      if (!reservedTsFileStartupEvents.remove(event)) {
        return false;
      }
      offerTsFileCounter.decrementAndGet();
      offerTsFileCounter.notifyAll();
      return true;
    }
  }

  private void clearTsFileStartupReservations(final Predicate<TsFileInsertionEvent> predicate) {
    synchronized (offerTsFileCounter) {
      final int sizeBefore = reservedTsFileStartupEvents.size();
      reservedTsFileStartupEvents.removeIf(predicate);
      final int canceledReservations = sizeBefore - reservedTsFileStartupEvents.size();
      if (canceledReservations > 0) {
        offerTsFileCounter.addAndGet(-canceledReservations);
        offerTsFileCounter.notifyAll();
      }
    }
  }
}
