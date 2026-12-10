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

package org.apache.iotdb.db.storageengine.load.converter;

import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.pipe.datastructure.pattern.IoTDBPipePattern;
import org.apache.iotdb.commons.pipe.datastructure.pattern.PipePattern;
import org.apache.iotdb.db.exception.LoadAnalyzeInvalidPathException;
import org.apache.iotdb.db.exception.load.LoadRuntimeOutOfMemoryException;
import org.apache.iotdb.db.pipe.event.common.tablet.PipeRawTabletInsertionEvent;
import org.apache.iotdb.db.pipe.event.common.tsfile.container.query.TsFileInsertionQueryDataContainer;
import org.apache.iotdb.db.pipe.event.common.tsfile.container.scan.TsFileInsertionScanDataContainer;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileParseFailureException;
import org.apache.iotdb.db.storageengine.load.TsFileStructureCorruptionUtils;
import org.apache.iotdb.db.storageengine.load.memory.LoadTsFileParserMemoryManager;
import org.apache.iotdb.pipe.api.event.dml.insertion.TabletInsertionEvent;

import org.apache.tsfile.exception.PathParseException;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.PlainDeviceID;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.TsFileSequenceReaderTimeseriesMetadataIterator;
import org.apache.tsfile.utils.Pair;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.stream.Collectors;

import static org.apache.iotdb.db.storageengine.load.LoadTsFilePathUtils.getValidatedDevicePath;

/**
 * Load uses scan parsing first for throughput. If scan parsing hits corruption, fall back to query
 * parsing for the remaining measurements and devices so later data can still be loaded. Report any
 * unrecoverable query failure after exhausting the readable data so a partial load cannot succeed.
 */
class LoadTreeTsFileTabletIterator
    implements Iterable<Pair<Tablet, Boolean>>, Iterator<Pair<Tablet, Boolean>>, AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(LoadTreeTsFileTabletIterator.class);

  private static final PipePattern LOAD_TREE_PATTERN =
      new IoTDBPipePattern(null) {
        @Override
        public boolean mayOverlapWithDevice(final String device) {
          try {
            getValidatedDevicePath(new PlainDeviceID(device));
          } catch (final LoadAnalyzeInvalidPathException e) {
            throw new IllegalArgumentException(e.getMessage(), e);
          }
          return super.mayOverlapWithDevice(device);
        }
      };

  private final File file;
  private final boolean isWithMod;
  private final ScanParserFactory scanParserFactory;
  private final QueryParserFactory queryParserFactory;
  private final ArrayDeque<QueryTask> pendingQueryTasks = new ArrayDeque<>();

  private TsFileInsertionScanDataContainer scanParser;
  private QueryTask activeQueryTask;
  private TsFileInsertionQueryDataContainer activeQueryParser;
  private Iterator<Pair<Tablet, Boolean>> activeIterator;
  private boolean scanInitialized;
  private boolean fallbackTriggered;
  private long scanCorruptionOffset = -1;
  private long unrecoverableCorruptionOffset = -1;
  private RuntimeException unrecoverableQueryFailure;

  private final Map<IDeviceID, Map<String, Long>> lastEmittedTimestampsByDevice =
      new LinkedHashMap<>();

  LoadTreeTsFileTabletIterator(final File file, final boolean isWithMod) {
    this(
        file,
        isWithMod,
        sourceFile ->
            new TsFileInsertionScanDataContainer(
                sourceFile,
                LOAD_TREE_PATTERN,
                Long.MIN_VALUE,
                Long.MAX_VALUE,
                null,
                null,
                isWithMod,
                LoadTsFileParserMemoryManager.getInstance()),
        (sourceFile, device, measurements, startTime, endTime, withMod) ->
            new TsFileInsertionQueryDataContainer(
                sourceFile,
                LOAD_TREE_PATTERN,
                startTime,
                endTime,
                Collections.singletonMap(device, measurements),
                withMod,
                LoadTsFileParserMemoryManager.getInstance()));
  }

  LoadTreeTsFileTabletIterator(
      final File file,
      final boolean isWithMod,
      final ScanParserFactory scanParserFactory,
      final QueryParserFactory queryParserFactory) {
    this.file = file;
    this.isWithMod = isWithMod;
    this.scanParserFactory = scanParserFactory;
    this.queryParserFactory = queryParserFactory;
  }

  @Override
  public Iterator<Pair<Tablet, Boolean>> iterator() {
    return this;
  }

  @Override
  public boolean hasNext() {
    while (true) {
      try {
        ensureActiveIterator();
        if (Objects.isNull(activeIterator)) {
          return finishIteration();
        }

        if (activeIterator.hasNext()) {
          return true;
        }

        if (!switchToNextIterator()) {
          return finishIteration();
        }
      } catch (final Exception e) {
        if (recoverFromIteratorFailure(e)) {
          continue;
        }
        if (!shouldRethrow(e)) {
          close();
        }
        throw toRuntimeException(e);
      }
    }
  }

  @Override
  public Pair<Tablet, Boolean> next() {
    while (true) {
      if (!hasNext()) {
        close();
        throw new NoSuchElementException();
      }

      try {
        final Pair<Tablet, Boolean> next = activeIterator.next();
        recordProgress(next);
        return next;
      } catch (final Exception e) {
        if (recoverFromIteratorFailure(e)) {
          continue;
        }
        if (!shouldRethrow(e)) {
          close();
        }
        throw toRuntimeException(e);
      }
    }
  }

  private void ensureActiveIterator() throws Exception {
    if (Objects.nonNull(activeIterator)) {
      return;
    }

    if (!scanInitialized && !fallbackTriggered) {
      scanInitialized = true;
      try {
        scanParser = scanParserFactory.create(file);
        activeIterator = scanParser.toTabletWithIsAligneds().iterator();
        return;
      } catch (final Exception e) {
        if (shouldRethrow(e)) {
          scanInitialized = false;
          throw toRuntimeException(e);
        }
        if (!switchFromScanToQuery(e)) {
          throw toRuntimeException(e);
        }
      }
    }

    activateNextQueryParser();
  }

  private boolean switchToNextIterator() {
    if (Objects.nonNull(activeQueryParser)) {
      closeActiveQueryParser();
      return activateNextQueryParser();
    }

    closeScanParser();
    return activateNextQueryParser();
  }

  private boolean recoverFromIteratorFailure(final Exception e) {
    if (shouldRethrow(e)) {
      return false;
    }

    if (Objects.nonNull(activeQueryTask)) {
      LOGGER.warn(
          "Load: Query fallback failed for device {} measurements {} in TsFile {}. "
              + "Split or skip this query task and continue.",
          activeQueryTask.device,
          activeQueryTask.measurements,
          file.getAbsolutePath(),
          e);
      splitOrSkipActiveQueryTask(e);
      return true;
    }

    return switchFromScanToQuery(e);
  }

  private boolean switchFromScanToQuery(final Exception e) {
    if (fallbackTriggered) {
      return false;
    }

    fallbackTriggered = true;
    if (e instanceof TsFileParseFailureException) {
      scanCorruptionOffset = ((TsFileParseFailureException) e).getOffset();
    } else if (Objects.nonNull(scanParser)
        && TsFileStructureCorruptionUtils.isStructureCorruption(e)) {
      scanCorruptionOffset = scanParser.getCurrentOffset();
    }
    if (scanCorruptionOffset >= 0) {
      unrecoverableCorruptionOffset = scanCorruptionOffset;
    }
    final IDeviceID currentDevice =
        Objects.nonNull(scanParser) ? scanParser.getCurrentDevice() : null;
    closeScanParser();

    try {
      pendingQueryTasks.addAll(buildQueryTasks());
    } catch (final Exception queryInitException) {
      LOGGER.warn(
          "Load: Failed to initialize query fallback for TsFile {} after scan parser failure.",
          file.getAbsolutePath(),
          queryInitException);
      if (scanCorruptionOffset >= 0
          && TsFileStructureCorruptionUtils.isStructureCorruption(queryInitException)) {
        unrecoverableQueryFailure = toRuntimeException(queryInitException);
        return true;
      }
      return false;
    }

    LOGGER.warn(
        "Load: Scan parser detected a corrupted section in TsFile {} at device {}. "
            + "Switch to query parsing for remaining devices.",
        file.getAbsolutePath(),
        currentDevice,
        e);
    return true;
  }

  private ArrayDeque<QueryTask> buildQueryTasks() throws IOException {
    final LinkedHashMap<IDeviceID, List<String>> deviceMeasurementsMap =
        readDeviceMeasurementsInOrder();
    if (deviceMeasurementsMap.isEmpty()) {
      return new ArrayDeque<>();
    }

    final ArrayDeque<QueryTask> tasks = new ArrayDeque<>();
    // Devices and measurements can recur in later chunk groups. The metadata index order does
    // not describe the scan position, so resume every series from its own emitted prefix.
    for (final Map.Entry<IDeviceID, List<String>> entry : deviceMeasurementsMap.entrySet()) {
      addQueryTasks(tasks, entry.getKey(), entry.getValue(), Long.MIN_VALUE, Long.MAX_VALUE);
    }

    return tasks;
  }

  private LinkedHashMap<IDeviceID, List<String>> readDeviceMeasurementsInOrder()
      throws IOException {
    final LinkedHashMap<IDeviceID, List<String>> deviceMeasurementsMap = new LinkedHashMap<>();
    try (final TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath())) {
      // iterAllTimeseriesMetadata treats an IOException as the end of iteration. Use the
      // throwing batch iterator so an incomplete metadata index cannot turn a partial load into a
      // success without rereading every device's metadata separately.
      final TsFileSequenceReaderTimeseriesMetadataIterator metadataIterator =
          new TsFileSequenceReaderTimeseriesMetadataIterator(reader, false);
      while (metadataIterator.hasNext()) {
        for (final Map.Entry<IDeviceID, List<TimeseriesMetadata>> deviceMetadata :
            metadataIterator.next().entrySet()) {
          final Map<String, Long> emittedTimestamps =
              lastEmittedTimestampsByDevice.getOrDefault(
                  deviceMetadata.getKey(), Collections.emptyMap());
          deviceMeasurementsMap
              .computeIfAbsent(deviceMetadata.getKey(), key -> new ArrayList<>())
              .addAll(
                  deviceMetadata.getValue().stream()
                      .filter(
                          metadata -> {
                            final Long emittedTimestamp =
                                emittedTimestamps.get(metadata.getMeasurementId());
                            return !metadata.getMeasurementId().isEmpty()
                                && (emittedTimestamp == null
                                    || emittedTimestamp < metadata.getStatistics().getEndTime());
                          })
                      .map(TimeseriesMetadata::getMeasurementId)
                      .collect(Collectors.toList()));
        }
      }
    }
    return deviceMeasurementsMap;
  }

  private void addQueryTasks(
      final ArrayDeque<QueryTask> tasks,
      final IDeviceID device,
      final List<String> measurements,
      final long startTime,
      final long endTime) {
    final Map<String, Long> emittedTimestamps =
        lastEmittedTimestampsByDevice.getOrDefault(device, Collections.emptyMap());
    final Map<Long, List<String>> measurementsByStartTime = new LinkedHashMap<>();
    for (final String measurement : measurements) {
      final Long emittedTimestamp = emittedTimestamps.get(measurement);
      if (emittedTimestamp != null && emittedTimestamp >= endTime) {
        continue;
      }
      // A missing checkpoint differs from a checkpoint at Long.MIN_VALUE. A start time of
      // Long.MAX_VALUE is also valid when the last unconsumed point has that timestamp.
      final long resumeStartTime =
          emittedTimestamp == null ? startTime : Math.max(startTime, emittedTimestamp + 1);
      if (resumeStartTime <= endTime) {
        measurementsByStartTime
            .computeIfAbsent(resumeStartTime, key -> new ArrayList<>())
            .add(measurement);
      }
    }

    measurementsByStartTime.forEach(
        (resumeStartTime, taskMeasurements) ->
            tasks.addLast(new QueryTask(device, taskMeasurements, resumeStartTime, endTime)));
  }

  private boolean activateNextQueryParser() {
    closeActiveQueryParser();

    while (!pendingQueryTasks.isEmpty()) {
      activeQueryTask = pendingQueryTasks.removeFirst();
      try {
        getValidatedDevicePath(activeQueryTask.device);
        activeQueryParser =
            queryParserFactory.create(
                file,
                activeQueryTask.device,
                activeQueryTask.measurements,
                activeQueryTask.startTime,
                activeQueryTask.endTime,
                isWithMod);
        final Iterator<TabletInsertionEvent> tabletIterator =
            activeQueryParser.toTabletInsertionEvents().iterator();
        activeIterator =
            new Iterator<Pair<Tablet, Boolean>>() {
              @Override
              public boolean hasNext() {
                return tabletIterator.hasNext();
              }

              @Override
              public Pair<Tablet, Boolean> next() {
                final TabletInsertionEvent event = tabletIterator.next();
                if (!(event instanceof PipeRawTabletInsertionEvent)) {
                  throw new IllegalStateException(
                      "Expected PipeRawTabletInsertionEvent but got " + event.getClass().getName());
                }

                final PipeRawTabletInsertionEvent rawTabletInsertionEvent =
                    (PipeRawTabletInsertionEvent) event;
                return new Pair<>(
                    rawTabletInsertionEvent.convertToTablet(), rawTabletInsertionEvent.isAligned());
              }
            };
        return true;
      } catch (final Exception e) {
        if (shouldRethrow(e)) {
          pendingQueryTasks.addFirst(activeQueryTask);
          activeQueryTask = null;
          throw toRuntimeException(e);
        }
        LOGGER.warn(
            "Load: Failed to initialize query fallback for device {} measurements {} in TsFile {}. "
                + "Split or skip this query task and continue.",
            activeQueryTask.device,
            activeQueryTask.measurements,
            file.getAbsolutePath(),
            e);
        splitOrSkipActiveQueryTask(e);
      }
    }

    activeIterator = null;
    return false;
  }

  private void recordProgress(final Pair<Tablet, Boolean> tabletWithIsAligned) {
    final Tablet tablet = tabletWithIsAligned.getLeft();
    if (Objects.isNull(tablet) || tablet.rowSize == 0) {
      return;
    }

    final IDeviceID device = new PlainDeviceID(tablet.deviceId);
    final Map<String, Long> emittedTimestamps =
        lastEmittedTimestampsByDevice.computeIfAbsent(device, key -> new LinkedHashMap<>());
    final long timestamp = tablet.timestamps[tablet.rowSize - 1];
    for (final String measurement : extractMeasurementNames(tablet)) {
      emittedTimestamps.merge(measurement, timestamp, Math::max);
    }
  }

  private boolean shouldRethrow(final Exception e) {
    if (LoadTsFileDataTypeConverter.isMemoryPressureException(e)) {
      return true;
    }
    Throwable current = e;
    while (Objects.nonNull(current)) {
      if (current instanceof InterruptedException
          // Invalid paths cannot be recovered by query parsing or splitting measurements.
          || current instanceof PathParseException
          || current instanceof IllegalPathException
          || current instanceof LoadAnalyzeInvalidPathException
          || current instanceof PipeRuntimeOutOfMemoryCriticalException
          || current instanceof LoadRuntimeOutOfMemoryException) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  private RuntimeException toRuntimeException(final Exception e) {
    if (e instanceof LoadAnalyzeInvalidPathException) {
      return new IllegalArgumentException(e.getMessage(), e);
    }
    return e instanceof RuntimeException
        ? (RuntimeException) e
        : new IllegalStateException("Failed to iterate tablets while loading TsFile.", e);
  }

  private void closeScanParser() {
    activeIterator = null;
    if (Objects.nonNull(scanParser)) {
      scanParser.close();
      scanParser = null;
    }
  }

  private void closeActiveQueryParser() {
    activeIterator = null;
    activeQueryTask = null;
    if (Objects.isNull(activeQueryParser)) {
      return;
    }

    activeQueryParser.close();
    activeQueryParser = null;
  }

  @Override
  public void close() {
    activeIterator = null;
    closeScanParser();
    closeActiveQueryParser();
    pendingQueryTasks.clear();
  }

  private boolean finishIteration() {
    close();
    if (Objects.nonNull(unrecoverableQueryFailure)) {
      if (TsFileStructureCorruptionUtils.isStructureCorruption(unrecoverableQueryFailure)
          && !TsFileStructureCorruptionUtils.hasDiagnosticMessage(unrecoverableQueryFailure)) {
        throw createStructureCorruptionFailure(
            unrecoverableCorruptionOffset, unrecoverableQueryFailure);
      }
      throw unrecoverableQueryFailure;
    }
    return false;
  }

  private RuntimeException createStructureCorruptionFailure(
      final long corruptionOffset, final Throwable cause) {
    return new IllegalStateException(
        TsFileStructureCorruptionUtils.createDiagnosticMessage(file, corruptionOffset, cause),
        cause);
  }

  private void splitOrSkipActiveQueryTask(final Exception failure) {
    final QueryTask failedTask = activeQueryTask;
    final long queryFailureOffset =
        TsFileStructureCorruptionUtils.isStructureCorruption(failure)
                && Objects.nonNull(activeQueryParser)
            ? activeQueryParser.getCurrentOffset()
            : -1;
    closeActiveQueryParser();
    if (Objects.isNull(failedTask)) {
      return;
    }

    if (failedTask.measurements.size() <= 1) {
      // Keep salvaging later tasks, but retain the first failure so the caller preserves the
      // source.
      if (Objects.isNull(unrecoverableQueryFailure)) {
        unrecoverableQueryFailure = toRuntimeException(failure);
        if (queryFailureOffset >= 0) {
          unrecoverableCorruptionOffset = queryFailureOffset;
        }
      }
      return;
    }

    final ArrayDeque<QueryTask> splitTasks = new ArrayDeque<>();
    for (final QueryTask task : failedTask.split(failedTask.startTime)) {
      addQueryTasks(splitTasks, task.device, task.measurements, task.startTime, task.endTime);
    }
    while (!splitTasks.isEmpty()) {
      pendingQueryTasks.addFirst(splitTasks.removeLast());
    }
  }

  private List<String> extractMeasurementNames(final Tablet tablet) {
    return tablet.getSchemas().stream()
        .map(MeasurementSchema::getMeasurementId)
        .collect(Collectors.toList());
  }

  @FunctionalInterface
  interface ScanParserFactory {
    TsFileInsertionScanDataContainer create(File file) throws IOException, IllegalPathException;
  }

  @FunctionalInterface
  interface QueryParserFactory {
    TsFileInsertionQueryDataContainer create(
        File file,
        IDeviceID device,
        List<String> measurements,
        long startTime,
        long endTime,
        boolean isWithMod)
        throws IOException;
  }

  private static class QueryTask {
    private final IDeviceID device;
    private final List<String> measurements;
    private final long startTime;
    private final long endTime;

    private QueryTask(
        final IDeviceID device,
        final List<String> measurements,
        final long startTime,
        final long endTime) {
      this.device = device;
      this.measurements = new ArrayList<>(measurements);
      this.startTime = startTime;
      this.endTime = endTime;
    }

    private LinkedHashMap<IDeviceID, List<String>> toDeviceMeasurementsMap() {
      final LinkedHashMap<IDeviceID, List<String>> deviceMeasurementsMap = new LinkedHashMap<>();
      deviceMeasurementsMap.put(device, measurements);
      return deviceMeasurementsMap;
    }

    private List<QueryTask> split(final long resumeStartTime) {
      final int middle = measurements.size() / 2;
      if (middle <= 0) {
        return Collections.emptyList();
      }

      final List<QueryTask> splitTasks = new ArrayList<>(2);
      splitTasks.add(
          new QueryTask(device, measurements.subList(0, middle), resumeStartTime, endTime));
      splitTasks.add(
          new QueryTask(
              device, measurements.subList(middle, measurements.size()), resumeStartTime, endTime));
      return splitTasks;
    }
  }
}
