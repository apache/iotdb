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

package org.apache.iotdb.db.subscription.broker.consensus;

import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeType;
import org.apache.iotdb.consensus.common.request.IndexedConsensusRequest;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.i18n.DataNodePipeMessages;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.SearchNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntryType;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALInfoEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.ProgressWALReader;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALFileVersion;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALMetaData;
import org.apache.iotdb.db.storageengine.dataregion.wal.io.WALWriter;
import org.apache.iotdb.db.storageengine.dataregion.wal.node.WALNode;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileStatus;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileUtils;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.Assume;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FilenameFilter;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ProgressWALIteratorTest {

  @Test
  public void testBoundedScanKeepsSkippedPrefixAndPendingFragmentsAcrossRounds() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-bounded-scan");
    final File dataWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 2, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      try (WALWriter writer = new WALWriter(dataWal, WALFileVersion.V3)) {
        for (int fragment = 0; fragment < 5; fragment++) {
          writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 1000L, 7, 1L));
        }
        for (int fragment = 0; fragment < 5; fragment++) {
          writer.write(
              searchableEntry(SearchNode.NO_CONSENSUS_INDEX),
              singleEntryMeta(19, SearchNode.NO_CONSENSUS_INDEX, 1L, 2000L, 8, 50L));
        }
        writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 3000L, 7, 2L));
      }
      try (WALWriter ignored = new WALWriter(successorWal, WALFileVersion.V3)) {
        // Seal a successor so replay reads the historical file.
      }

      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 2L)) {
        assertFalse(iterator.hasPendingRequestFragments());
        for (int round = 0; round < 5; round++) {
          final ProgressWALIterator.ScanBudget budget =
              new ProgressWALIterator.ScanBudget(2, Long.MAX_VALUE);
          assertFalse(iterator.hasNext(budget));
          assertTrue(budget.hasYielded());
          assertTrue(iterator.hasYieldedScan());
          assertFalse(iterator.hasBufferedNext());
          assertFalse(iterator.hasIncompleteScan());
          assertTrue(iterator.hasPendingRequestFragments());
          iterator.releaseReadBuffers();
          // Releasing the segment must preserve both the physical cursor and request fragments.
          iterator.releaseReadBuffers();
          // Neither a skipped prefix nor an unfinished follower request is a completed delivery.
          assertFalse(iterator.hasNext(budget));
        }

        final ProgressWALIterator.ScanBudget budget =
            new ProgressWALIterator.ScanBudget(2, Long.MAX_VALUE);
        assertTrue(iterator.hasNext(budget));
        final IndexedConsensusRequest follower = iterator.next();
        assertTrue(iterator.hasPendingRequestFragments());
        assertEquals(SearchNode.NO_CONSENSUS_INDEX, follower.getSearchIndex());
        assertEquals(8, follower.getNodeId());
        assertEquals(50L, follower.getProgressLocalSeq());
        assertEquals(5, follower.getRequests().size());
        // Repeated probes share the same budget and retain the final pending local request.
        assertTrue(iterator.hasNext(budget));
        assertEquals(2L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasPendingRequestFragments());
        assertFalse(iterator.hasNext(budget));
        assertFalse(budget.hasYielded());
        assertFalse(iterator.hasIncompleteScan());
      }
    } finally {
      Files.deleteIfExists(dataWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testScanBudgetStartsWhenWalScanningBegins() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-delayed-scan");
    final File walFile =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final AtomicLong clock = new AtomicLong();
    try {
      try (WALWriter writer = new WALWriter(walFile, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 1000L, 7, 1L));
        writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 2000L, 7, 2L));
      }
      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 1L)) {
        final ProgressWALIterator.ScanBudget budget =
            new ProgressWALIterator.ScanBudget(100, 50L, clock::get);
        // Queue housekeeping, realtime materialization, or a JVM pause can consume a whole
        // time slice before the first WAL probe. That must not starve replay.
        clock.set(1000L);
        assertTrue(iterator.hasNext(budget));
        assertEquals(1L, iterator.next().getSearchIndex());
        assertFalse(budget.hasYielded());
      }
    } finally {
      Files.deleteIfExists(walFile.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testElapsedScanBudgetYieldsWithoutFlushingIncompleteRequest() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-scan-time-slice");
    final File dataWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 1, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final AtomicLong clock = new AtomicLong();
    try {
      try (WALWriter writer = new WALWriter(dataWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 1000L, 7, 1L));
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 1000L, 7, 1L));
      }
      try (WALWriter ignored = new WALWriter(successorWal, WALFileVersion.V3)) {
        // Seal a successor so replay reads the historical file.
      }
      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 1L)) {
        final ProgressWALIterator.ScanBudget first =
            new ProgressWALIterator.ScanBudget(1, Long.MAX_VALUE);
        assertFalse(iterator.hasNext(first));
        final ProgressWALIterator.ScanBudget expired =
            new ProgressWALIterator.ScanBudget(100, 50L, () -> clock.getAndAdd(50L));
        assertFalse(iterator.hasNext(expired));
        assertTrue(expired.hasYielded());
        assertFalse(iterator.hasBufferedNext());
        assertFalse(iterator.hasIncompleteScan());

        final ProgressWALIterator.ScanBudget resumed =
            new ProgressWALIterator.ScanBudget(100, 50L, clock::get);
        assertTrue(iterator.hasNext(resumed));
        final IndexedConsensusRequest request = iterator.next();
        assertEquals(1L, request.getSearchIndex());
        assertEquals(2, request.getRequests().size());
        iterator.retry(request);
        // Already buffered requests remain available even when no further I/O is permitted.
        assertTrue(iterator.hasNext(expired));
        assertEquals(request, iterator.next());
        assertFalse(iterator.hasNext(resumed));
      }
    } finally {
      Files.deleteIfExists(dataWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testIteratorGroupsByLocalSeqAndCarriesWriterMetadata() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator");
    final File firstWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File lastWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 12, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();

    try {
      try (WALWriter writer = new WALWriter(firstWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(5L), singleEntryMeta(19, 5L, 1L, 1000L, 7, 105L));
        writer.write(searchableEntry(5L), singleEntryMeta(19, 5L, 1L, 1000L, 7, 105L));
        writer.write(searchableEntry(12L), singleEntryMeta(19, 12L, 1L, 2000L, 7, 112L));
      }
      try (WALWriter ignored = new WALWriter(lastWal, WALFileVersion.V3)) {
        // Create a sealed successor so the first WAL becomes historical and readable.
      }

      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 6L)) {
        assertTrue(iterator.hasNext());
        final IndexedConsensusRequest request = iterator.next();
        assertEquals(12L, request.getSearchIndex());
        assertEquals(112L, request.getProgressLocalSeq());
        assertEquals(2000L, request.getPhysicalTime());
        assertEquals(7, request.getNodeId());
        assertEquals(1, request.getRequests().size());
        assertFalse(iterator.hasNext());
      }
    } finally {
      Files.deleteIfExists(firstWal.toPath());
      Files.deleteIfExists(lastWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testIteratorUsesBodySearchIndexForStartFiltering() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-metadata-search-index");
    final File firstWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File lastWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 6, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();

    try {
      try (WALWriter writer = new WALWriter(firstWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(5L), singleEntryMeta(19, 5L, 1L, 1000L, 7, 105L));
        writer.write(searchableEntry(6L), singleEntryMeta(19, 6L, 1L, 2000L, 7, 106L));
      }
      try (WALWriter ignored = new WALWriter(lastWal, WALFileVersion.V3)) {
        // Create a sealed successor so the first WAL becomes historical and readable.
      }

      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 6L)) {
        assertTrue(iterator.hasNext());
        final IndexedConsensusRequest request = iterator.next();
        assertEquals(6L, request.getSearchIndex());
        assertEquals(106L, request.getProgressLocalSeq());
        assertEquals(2000L, request.getPhysicalTime());
        assertEquals(7, request.getNodeId());
        assertFalse(iterator.hasNext());
      }
    } finally {
      Files.deleteIfExists(firstWal.toPath());
      Files.deleteIfExists(lastWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testIteratorPreservesAbsentLocalIndexAfterManyFragments() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-mixed-fragments");
    final File dataWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 1878, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();

    try {
      try (WALWriter writer = new WALWriter(dataWal, WALFileVersion.V3)) {
        // Physical WAL entries count fragments, not local consensus requests. The old fallback
        // assigns the replicated entry 1877 + 550 = 2427, creating a false [1878, 2427) gap.
        for (int fragment = 0; fragment < 550; fragment++) {
          writer.write(searchableEntry(1877L), singleEntryMeta(19, 1877L, 1L, 1000L, 7, 1877L));
        }
        writer.write(
            searchableEntry(SearchNode.NO_CONSENSUS_INDEX),
            singleEntryMeta(19, SearchNode.NO_CONSENSUS_INDEX, 1L, 2000L, 8, 10000L));
        writer.write(searchableEntry(1878L), singleEntryMeta(19, 1878L, 1L, 3000L, 7, 1878L));
      }
      try (WALWriter ignored = new WALWriter(successorWal, WALFileVersion.V3)) {
        // Keep both files retained and sealed; there is no deletion or concurrent write.
      }

      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), Long.MIN_VALUE)) {
        assertTrue(iterator.hasNext());
        final IndexedConsensusRequest fragmented = iterator.next();
        assertEquals(1877L, fragmented.getSearchIndex());
        assertEquals(1877L, fragmented.getProgressLocalSeq());
        assertEquals(7, fragmented.getNodeId());
        assertEquals(550, fragmented.getRequests().size());

        assertTrue(iterator.hasNext());
        final IndexedConsensusRequest replicated = iterator.next();
        assertEquals(SearchNode.NO_CONSENSUS_INDEX, replicated.getSearchIndex());
        assertEquals(10000L, replicated.getProgressLocalSeq());
        assertEquals(2000L, replicated.getPhysicalTime());
        assertEquals(8, replicated.getNodeId());
        assertEquals(1, replicated.getRequests().size());

        assertTrue(iterator.hasNext());
        final IndexedConsensusRequest nextLocal = iterator.next();
        assertEquals(1878L, nextLocal.getSearchIndex());
        assertEquals(1878L, nextLocal.getProgressLocalSeq());
        assertEquals(7, nextLocal.getNodeId());
        assertEquals(1, nextLocal.getRequests().size());
        assertFalse(iterator.hasNext());
        assertFalse(iterator.hasIncompleteScan());
        assertTrue(dataWal.isFile());
      }

      // A local-index seek must also retain replicated requests with their own writer progress.
      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 1878L)) {
        assertTrue(iterator.hasNext());
        assertEquals(SearchNode.NO_CONSENSUS_INDEX, iterator.next().getSearchIndex());
        assertTrue(iterator.hasNext());
        assertEquals(1878L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasNext());
        assertFalse(iterator.hasIncompleteScan());
      }
    } finally {
      Files.deleteIfExists(dataWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testIteratorMergesFragmentsWithSameLocalSeq() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-merge");
    final File firstWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File lastWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 9, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();

    try {
      try (WALWriter writer = new WALWriter(firstWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(9L), singleEntryMeta(19, 9L, 1L, 900L, 5, 1009L));
        writer.write(searchableEntry(9L), singleEntryMeta(19, 9L, 1L, 900L, 5, 1009L));
      }
      try (WALWriter ignored = new WALWriter(lastWal, WALFileVersion.V3)) {
        // Create a sealed successor so the first WAL becomes historical and readable.
      }

      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), Long.MIN_VALUE)) {
        assertTrue(iterator.hasNext());
        final IndexedConsensusRequest request = iterator.next();
        assertEquals(9L, request.getSearchIndex());
        assertEquals(1009L, request.getProgressLocalSeq());
        assertEquals(900L, request.getPhysicalTime());
        assertEquals(5, request.getNodeId());
        assertEquals(2, request.getRequests().size());
        assertFalse(iterator.hasNext());
      }
    } finally {
      Files.deleteIfExists(firstWal.toPath());
      Files.deleteIfExists(lastWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testIteratorKeepsDifferentWritersWithSameLocalSeqSeparated() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-writers");
    final File firstWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File lastWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 16, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();

    try {
      try (WALWriter writer = new WALWriter(firstWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(15L), singleEntryMeta(19, 15L, 1L, 1500L, 7, 1L));
        writer.write(searchableEntry(16L), singleEntryMeta(19, 16L, 1L, 1501L, 8, 1L));
      }
      try (WALWriter ignored = new WALWriter(lastWal, WALFileVersion.V3)) {
        // Create a sealed successor so the first WAL becomes historical and readable.
      }

      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), Long.MIN_VALUE)) {
        assertTrue(iterator.hasNext());
        final IndexedConsensusRequest first = iterator.next();
        assertEquals(15L, first.getSearchIndex());
        assertEquals(1L, first.getProgressLocalSeq());
        assertEquals(7, first.getNodeId());

        assertTrue(iterator.hasNext());
        final IndexedConsensusRequest second = iterator.next();
        assertEquals(16L, second.getSearchIndex());
        assertEquals(1L, second.getProgressLocalSeq());
        assertEquals(8, second.getNodeId());

        assertFalse(iterator.hasNext());
      }
    } finally {
      Files.deleteIfExists(firstWal.toPath());
      Files.deleteIfExists(lastWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testIteratorDoesNotSkipNextWalFileAfterExhaustingCurrentOne() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-sequential-files");
    final File firstWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File secondWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 1, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File thirdWal =
        dir.resolve(WALFileUtils.getLogFileName(2, 2, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();

    try {
      try (WALWriter writer = new WALWriter(firstWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
      }
      try (WALWriter writer = new WALWriter(secondWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 200L, 7, 2L));
      }
      try (WALWriter writer = new WALWriter(thirdWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(3L), singleEntryMeta(19, 3L, 1L, 300L, 7, 3L));
      }

      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), Long.MIN_VALUE)) {
        assertTrue(iterator.hasNext());
        assertEquals(1L, iterator.next().getSearchIndex());

        assertTrue(iterator.hasNext());
        assertEquals(2L, iterator.next().getSearchIndex());

        assertTrue(iterator.hasNext());
        assertEquals(3L, iterator.next().getSearchIndex());

        assertFalse(iterator.hasNext());
      }
    } finally {
      Files.deleteIfExists(firstWal.toPath());
      Files.deleteIfExists(secondWal.toPath());
      Files.deleteIfExists(thirdWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testLocalLowerBoundKeepsFollowerEntryWithoutSynthesizingSearchIndex()
      throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-follower");
    final File firstWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File lastWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();

    try {
      try (WALWriter writer = new WALWriter(firstWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(-1L), singleEntryMeta(19, -1L, 1L, 900L, 5, 1009L));
      }
      try (WALWriter writer = new WALWriter(lastWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 1000L, 6, 1L));
      }

      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 1L)) {
        assertTrue(iterator.hasNext());
        final IndexedConsensusRequest request = iterator.next();
        assertEquals(-1L, request.getSearchIndex());
        assertEquals(1009L, request.getProgressLocalSeq());
        assertEquals(900L, request.getPhysicalTime());
        assertEquals(5, request.getNodeId());
        assertTrue(iterator.hasNext());
        assertEquals(1L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasNext());
      }
    } finally {
      Files.deleteIfExists(firstWal.toPath());
      Files.deleteIfExists(lastWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testIteratorAggregatesUnreadableRetainedWalFiles() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-unreadable-files");
    final CountingDirectory countingDirectory = new CountingDirectory(dir.toFile());
    final File firstBrokenWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File secondBrokenWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 1, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File lastWal =
        dir.resolve(WALFileUtils.getLogFileName(2, 2, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final Logger logger = (Logger) LoggerFactory.getLogger(ProgressWALIterator.class);
    final Level originalLevel = logger.getLevel();
    logger.setLevel(Level.WARN);
    final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.setContext(logger.getLoggerContext());
    appender.start();
    logger.addAppender(appender);

    try {
      Files.write(firstBrokenWal.toPath(), new byte[128]);
      Files.write(secondBrokenWal.toPath(), new byte[128]);
      try (WALWriter writer = new WALWriter(lastWal, WALFileVersion.V3)) {
        // Create a readable successor so both malformed WAL files are treated as retained history.
        writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 200L, 7, 2L));
      }

      try (ProgressWALIterator iterator =
          new ProgressWALIterator(countingDirectory, Long.MIN_VALUE, null, () -> 0L)) {
        assertTrue(iterator.hasNext());
        // A continuously readable iterator must log every skip before reaching exhaustion.
        assertEquals(2, appender.list.size());
        assertTrue(appender.list.get(0).getFormattedMessage().contains(firstBrokenWal.getName()));
        assertTrue(appender.list.get(1).getFormattedMessage().contains(secondBrokenWal.getName()));
        assertTrue(appender.list.get(0).getFormattedMessage().contains("versionId=0"));
        assertTrue(
            appender.list.get(0).getFormattedMessage().contains("error=BrokenWALFileException"));
        assertEquals(0L, iterator.getSkippedBrokenWalEntryCount());
        final String detail = iterator.getSkippedBrokenWalFileDetails(0);
        assertTrue(detail.contains(firstBrokenWal.getName()));
        assertTrue(detail.contains(secondBrokenWal.getName()));
        assertTrue(
            detail.contains("skippedEntries=" + DataNodePipeMessages.MESSAGE_UNKNOWN_AD921D60));
        assertEquals(2L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasNext());
        assertTrue(iterator.hasSkippedBrokenWalFiles());
        assertEquals(2, iterator.getSkippedBrokenWalFileCount());
        assertTrue(iterator.hasIncompleteScan());
        assertFalse(iterator.hasReadError());
        iterator.refresh();
        assertEquals(2, countingDirectory.getListCalls());
        assertFalse(iterator.hasNext());
      }
    } finally {
      logger.detachAppender(appender);
      logger.setLevel(originalLevel);
      appender.stop();
      Files.deleteIfExists(firstBrokenWal.toPath());
      Files.deleteIfExists(secondBrokenWal.toPath());
      Files.deleteIfExists(
          firstBrokenWal.toPath().resolveSibling(firstBrokenWal.getName() + ".broken"));
      Files.deleteIfExists(
          secondBrokenWal.toPath().resolveSibling(secondBrokenWal.getName() + ".broken"));
      Files.deleteIfExists(lastWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testIteratorSkipsUnreadableEntryAndPreservesCompletedPendingRequest()
      throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-unreadable-entry");
    final File dataWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 3, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final int originalEntrySizeLimit =
        IoTDBDescriptor.getInstance().getConfig().getWalEntrySizeLimitInByte();

    try {
      IoTDBDescriptor.getInstance().getConfig().setWalEntrySizeLimitInByte(64);
      try (WALWriter writer = new WALWriter(dataWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
        writer.write(oversizedSearchableEntry(65, 2L), singleEntryMeta(65, 2L, 1L, 200L, 7, 2L));
      }
      try (WALWriter writer = new WALWriter(successorWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(3L), singleEntryMeta(19, 3L, 1L, 300L, 7, 3L));
      }

      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), Long.MIN_VALUE)) {
        assertTrue(iterator.hasNext());
        assertEquals(1L, iterator.next().getSearchIndex());
        assertTrue(iterator.hasNext());
        assertEquals(3L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasNext());
        assertEquals(1, iterator.getSkippedBrokenWalFileCount());
        assertEquals(1L, iterator.getSkippedBrokenWalEntryCount());
        assertTrue(iterator.getSkippedBrokenWalFileDetails(0).contains("entryRange=[1, 2)"));
        assertTrue(iterator.hasIncompleteScan());
      }
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setWalEntrySizeLimitInByte(originalEntrySizeLimit);
      Files.deleteIfExists(dataWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testIteratorDropsPendingRequestWhenUnreadableEntryContinuesSameWriterProgress()
      throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-incomplete-request");
    final File dataWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 3, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final int originalEntrySizeLimit =
        IoTDBDescriptor.getInstance().getConfig().getWalEntrySizeLimitInByte();

    try {
      IoTDBDescriptor.getInstance().getConfig().setWalEntrySizeLimitInByte(64);
      try (WALWriter writer = new WALWriter(dataWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
        writer.write(oversizedSearchableEntry(65, 2L), singleEntryMeta(65, 2L, 1L, 100L, 7, 1L));
      }
      try (WALWriter writer = new WALWriter(successorWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(3L), singleEntryMeta(19, 3L, 1L, 300L, 7, 3L));
      }

      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), Long.MIN_VALUE)) {
        assertTrue(iterator.hasNext());
        assertEquals(3L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasNext());
        assertEquals(1, iterator.getSkippedBrokenWalFileCount());
        assertEquals(2L, iterator.getSkippedBrokenWalEntryCount());
      }
    } finally {
      IoTDBDescriptor.getInstance().getConfig().setWalEntrySizeLimitInByte(originalEntrySizeLimit);
      Files.deleteIfExists(dataWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testRetainedEofRetriesAndPreservesPendingFragments() throws Exception {
    verifyEofRetryPreservesPendingFragments(false);
  }

  @Test
  public void testNearLiveEofDoesNotBlacklistFileOnRepeatedReads() throws Exception {
    verifyEofRetryPreservesPendingFragments(true);
  }

  private void verifyEofRetryPreservesPendingFragments(final boolean nearLive) throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-eof-retry");
    final File dataWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 1, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      writeFragmentedWal(dataWal, 38);
      final WALMetaData successorMetadata = singleEntryMeta(19, 2L, 1L, 200L, 7, 2L);
      try (WALWriter writer = new WALWriter(successorWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(2L), successorMetadata);
      }
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getLogDirectory()).thenReturn(dir.toFile());
      when(walNode.getCurrentWALFileVersion()).thenReturn(1L);
      when(walNode.getWALMetaDataSnapshot(anyLong())).thenReturn(successorMetadata);
      try (ProgressWALIterator iterator =
          nearLive
              ? new ProgressWALIterator(walNode, 1L)
              : new ProgressWALIterator(dir.toFile(), 1L)) {
        assertFalse(iterator.hasNext());
        assertTrue(iterator.isWaitingForReadableWal());
        assertEquals(0, iterator.getSkippedBrokenWalFileCount());
        if (nearLive) {
          assertFalse(iterator.hasNext());
          assertEquals(0, iterator.getSkippedBrokenWalFileCount());
        }
        // Simulate bytes/footer becoming readable after the first EOF. The retry must resume at
        // entry offset one, retaining the first fragment exactly once.
        Files.delete(dataWal.toPath());
        writeFragmentedWal(dataWal, 19);
        assertTrue(iterator.hasNext());
        final IndexedConsensusRequest recovered = iterator.next();
        assertEquals(1L, recovered.getSearchIndex());
        assertEquals(2, recovered.getRequests().size());
        assertTrue(iterator.hasNext());
        assertEquals(2L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasNext());
        assertEquals(0, iterator.getSkippedBrokenWalFileCount());
      }
    } finally {
      Files.deleteIfExists(dataWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testRepeatedEofInStableRetainedFileReportsTruncatedRequest() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-confirmed-truncation");
    final File dataWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 1, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      writeFragmentedWal(dataWal, 38);
      try (WALWriter writer = new WALWriter(successorWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 200L, 7, 2L));
      }
      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 1L)) {
        assertFalse(iterator.hasNext());
        assertEquals(0, iterator.getSkippedBrokenWalFileCount());
        assertTrue(iterator.hasNext());
        assertEquals(2L, iterator.next().getSearchIndex());
        assertEquals(1, iterator.getSkippedBrokenWalFileCount());
        assertEquals(2L, iterator.getSkippedBrokenWalEntryCount());
        final String detail = iterator.getSkippedBrokenWalFileDetails(0);
        assertTrue(detail.contains(dataWal.getName()));
        assertTrue(detail.contains("fileSearchIndexRange=(0, 1]"));
        assertTrue(detail.contains("entryRange=[0, 2)"));
        assertTrue(detail.contains("error=EOFException"));
      }
    } finally {
      Files.deleteIfExists(dataWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testTruncatedWalReopenDoesNotRetryUnreachableOffsetForever() throws Exception {
    assertTruncatedWalReplayResumes(false);
  }

  @Test
  public void testHeaderOnlyWalTruncationDoesNotPublishIncompleteRequest() throws Exception {
    assertTruncatedWalReplayResumes(true);
  }

  private void assertTruncatedWalReplayResumes(final boolean headerOnly) throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-retry-truncated-offset");
    final File dataWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 2, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      try (WALWriter writer = new WALWriter(dataWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
        writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 200L, 7, 2L));
        writer.write(searchableEntry(2L), singleEntryMeta(38, 2L, 1L, 200L, 7, 2L));
      }
      try (WALWriter writer = new WALWriter(successorWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(3L), singleEntryMeta(19, 3L, 1L, 300L, 7, 3L));
      }
      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 1L)) {
        assertTrue(iterator.hasNext());
        assertEquals(1L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasNext());
        assertTrue(iterator.isWaitingForReadableWal());

        // A repaired/truncated retained file now has fewer entries than the saved retry offset.
        Files.delete(dataWal.toPath());
        try (WALWriter writer = new WALWriter(dataWal, WALFileVersion.V3)) {
          if (!headerOnly) {
            writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
          }
        }
        assertFalse(iterator.hasNext());
        assertEquals(0, iterator.getSkippedBrokenWalFileCount());
        assertTrue(iterator.hasNext());
        assertEquals(3L, iterator.next().getSearchIndex());
        assertEquals(1, iterator.getSkippedBrokenWalFileCount());
        assertTrue(iterator.getSkippedBrokenWalFileDetails(0).contains("EOFException"));
        assertFalse(iterator.hasNext());
      }
    } finally {
      Files.deleteIfExists(dataWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testLiveSnapshotEofPreservesIncompleteRequestUntilBytesAreVisible() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-live-eof-retry");
    final File liveWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      final WALMetaData metadata = singleEntryMeta(19, 1L, 1L, 100L, 7, 1L);
      metadata.add(19, 1L, 1L, 100L, 7, 1L);
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getLogDirectory()).thenReturn(dir.toFile());
      when(walNode.getCurrentWALFileVersion()).thenReturn(0L);
      when(walNode.getWALMetaDataSnapshot(anyLong())).thenReturn(metadata);
      try (WALWriter writer = new WALWriter(liveWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
        try (ProgressWALIterator iterator = new ProgressWALIterator(walNode, 1L)) {
          assertFalse(iterator.hasNext());
          assertEquals(0, iterator.getSkippedBrokenWalFileCount());
          writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
          assertTrue(iterator.hasNext());
          final IndexedConsensusRequest recovered = iterator.next();
          assertEquals(1L, recovered.getSearchIndex());
          assertEquals(2, recovered.getRequests().size());
          assertEquals(0, iterator.getSkippedBrokenWalFileCount());
        }
      }
    } finally {
      Files.deleteIfExists(liveWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  private static void writeFragmentedWal(final File walFile, final int secondEntrySize)
      throws Exception {
    try (WALWriter writer = new WALWriter(walFile, WALFileVersion.V3)) {
      writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
      writer.write(searchableEntry(1L), singleEntryMeta(secondEntrySize, 1L, 1L, 100L, 7, 1L));
    }
  }

  @Test
  public void testSkippedFileDetailsRemainBoundedDuringContinuousReplay() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-bounded-errors");
    final List<File> files = new ArrayList<>();
    try {
      for (int version = 0; version < 10; version++) {
        final File file =
            dir.resolve(
                    WALFileUtils.getLogFileName(
                        version, version, WALFileStatus.CONTAINS_SEARCH_INDEX))
                .toFile();
        files.add(file);
        Files.write(file.toPath(), new byte[128]);
      }
      final File successor =
          dir.resolve(WALFileUtils.getLogFileName(10, 10, WALFileStatus.CONTAINS_SEARCH_INDEX))
              .toFile();
      files.add(successor);
      try (WALWriter writer = new WALWriter(successor, WALFileVersion.V3)) {
        writer.write(searchableEntry(11L), singleEntryMeta(19, 11L, 1L, 200L, 7, 11L));
      }
      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 1L)) {
        assertTrue(iterator.hasNext());
        assertEquals(10, iterator.getSkippedBrokenWalFileCount());
        final String detail = iterator.getSkippedBrokenWalFileDetails(0);
        assertEquals(8, detail.split("versionId=").length - 1);
        assertFalse(detail.contains(files.get(0).getAbsolutePath()));
        assertTrue(detail.contains(files.get(9).getAbsolutePath()));
        assertEquals(2, iterator.getSkippedBrokenWalFileDetails(8).split("versionId=").length - 1);
      }
    } finally {
      for (final File file : files) {
        Files.deleteIfExists(file.toPath());
        Files.deleteIfExists(file.toPath().resolveSibling(file.getName() + ".broken"));
      }
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testRetryContinuesAfterSealedEmptyWalIsFiltered() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-retry-empty-file");
    final File emptyWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      // Simulate an open failure while this is the active WAL. The same version will become a
      // valid sealed header-only file, which refreshFileList deliberately filters out.
      assertTrue(emptyWal.mkdir());
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getLogDirectory()).thenReturn(dir.toFile());
      when(walNode.getCurrentWALFileVersion()).thenReturn(0L);
      when(walNode.getWALMetaDataSnapshot(anyLong())).thenReturn(new WALMetaData());
      try (ProgressWALIterator iterator = new ProgressWALIterator(walNode, 1L)) {
        assertFalse(iterator.hasNext());
        assertTrue(iterator.isWaitingForReadableWal());
        Files.delete(emptyWal.toPath());
        try (WALWriter ignored = new WALWriter(emptyWal, WALFileVersion.V3)) {
          // A sealed empty WAL has only its version header.
        }
        final WALMetaData metadata = singleEntryMeta(19, 1L, 1L, 100L, 7, 1L);
        try (WALWriter writer = new WALWriter(successorWal, WALFileVersion.V3)) {
          writer.write(searchableEntry(1L), metadata);
        }
        when(walNode.getCurrentWALFileVersion()).thenReturn(1L);
        when(walNode.getWALMetaDataSnapshot(anyLong())).thenReturn(metadata);

        assertTrue(iterator.toString(), iterator.hasNext());
        assertEquals(1L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasNext());
        assertFalse(iterator.isWaitingForReadableWal());
        assertEquals(0, iterator.getSkippedBrokenWalFileCount());
      }
    } finally {
      Files.deleteIfExists(emptyWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testMissingActiveWalRetriesUntilItReappears() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-retry-invisible-file");
    final File liveWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      assertTrue(liveWal.mkdir());
      final WALMetaData metadata = singleEntryMeta(19, 1L, 1L, 100L, 7, 1L);
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getLogDirectory()).thenReturn(dir.toFile());
      when(walNode.getCurrentWALFileVersion()).thenReturn(0L);
      when(walNode.getWALMetaDataSnapshot(0L)).thenReturn(metadata);
      try (ProgressWALIterator iterator = new ProgressWALIterator(walNode, 1L)) {
        assertFalse(iterator.hasNext());
        Files.delete(liveWal.toPath());
        for (int attempt = 0; attempt < 3; attempt++) {
          assertFalse(iterator.hasNext());
          assertTrue(iterator.isWaitingForReadableWal());
          assertEquals(0, iterator.getSkippedBrokenWalFileCount());
        }
        assertTrue(iterator.toString().contains("retryFile=" + liveWal));
        assertTrue(iterator.toString().contains("retryReason="));
        try (WALWriter writer = new WALWriter(liveWal, WALFileVersion.V3)) {
          writer.write(searchableEntry(1L), metadata);
        }
        assertTrue(iterator.hasNext());
        assertEquals(1L, iterator.next().getSearchIndex());
        assertEquals(0, iterator.getSkippedBrokenWalFileCount());
      }
    } finally {
      Files.deleteIfExists(liveWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testMissingRetainedRetryFileIsReportedBeforeReplayContinues() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-retry-missing-file");
    final File missingWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 1, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      assertTrue(missingWal.mkdir());
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getLogDirectory()).thenReturn(dir.toFile());
      when(walNode.getCurrentWALFileVersion()).thenReturn(0L);
      when(walNode.getWALMetaDataSnapshot(0L)).thenReturn(new WALMetaData());
      try (ProgressWALIterator iterator = new ProgressWALIterator(walNode, 1L)) {
        assertFalse(iterator.hasNext());
        Files.delete(missingWal.toPath());
        final WALMetaData metadata = singleEntryMeta(19, 2L, 1L, 200L, 7, 2L);
        try (WALWriter writer = new WALWriter(successorWal, WALFileVersion.V3)) {
          writer.write(searchableEntry(2L), metadata);
        }
        when(walNode.getCurrentWALFileVersion()).thenReturn(1L);
        when(walNode.getWALMetaDataSnapshot(1L)).thenReturn(metadata);
        assertFalse(iterator.hasNext());
        assertEquals(0, iterator.getSkippedBrokenWalFileCount());
        assertTrue(iterator.hasNext());
        assertEquals(2L, iterator.next().getSearchIndex());
        assertEquals(1, iterator.getSkippedBrokenWalFileCount());
        final String detail = iterator.getSkippedBrokenWalFileDetails(0);
        assertTrue(detail.contains(missingWal.getName()));
        assertTrue(detail.contains("fileSearchIndexRange=(0, 1]"));
        assertFalse(iterator.hasNext());
      }
    } finally {
      Files.deleteIfExists(missingWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testRotationDuringSnapshotCaptureDoesNotUseSuccessorMetadata() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-snapshot-rotation");
    final File emptyWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      try (WALWriter ignored = new WALWriter(emptyWal, WALFileVersion.V3)) {
        // Empty WAL that is current when opening starts.
      }
      final WALMetaData metadata = singleEntryMeta(19, 1L, 1L, 100L, 7, 1L);
      final AtomicLong currentVersion = new AtomicLong(0L);
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getLogDirectory()).thenReturn(dir.toFile());
      when(walNode.getCurrentWALFileVersion()).thenAnswer(ignored -> currentVersion.get());
      when(walNode.getWALMetaDataSnapshot(0L))
          .thenAnswer(
              ignored -> {
                try (WALWriter writer = new WALWriter(successorWal, WALFileVersion.V3)) {
                  writer.write(searchableEntry(1L), metadata);
                }
                currentVersion.set(1L);
                return null;
              });
      when(walNode.getWALMetaDataSnapshot(1L)).thenReturn(metadata);
      try (ProgressWALIterator iterator = new ProgressWALIterator(walNode, 1L)) {
        assertFalse(iterator.hasNext());
        assertTrue(iterator.isWaitingForReadableWal());
        assertTrue(iterator.hasNext());
        assertEquals(1L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasNext());
        assertEquals(0, iterator.getSkippedBrokenWalFileCount());
      }
    } finally {
      Files.deleteIfExists(emptyWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testLiveWalReopenReusesMetadataSnapshot() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-live-snapshot");
    final File liveWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();

    try {
      try (WALWriter writer = new WALWriter(liveWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 1000L, 7, 1L));
        writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 1001L, 7, 2L));
      }

      final WALMetaData firstSnapshot = singleEntryMeta(19, 1L, 1L, 1000L, 7, 1L);
      final WALMetaData secondSnapshot = firstSnapshot.copy();
      secondSnapshot.add(19, 2L, 1L, 1001L, 7, 2L);

      final WALNode walNode = mock(WALNode.class);
      when(walNode.getLogDirectory()).thenReturn(dir.toFile());
      when(walNode.getCurrentWALFileVersion()).thenReturn(0L);
      when(walNode.getWALMetaDataSnapshot(anyLong())).thenReturn(firstSnapshot, secondSnapshot);

      try (ProgressWALIterator iterator = new ProgressWALIterator(walNode, 1L)) {
        assertTrue(iterator.hasNext());
        assertEquals(1L, iterator.next().getSearchIndex());
        assertTrue(iterator.hasNext());
        assertEquals(2L, iterator.next().getSearchIndex());
        verify(walNode, times(2)).getWALMetaDataSnapshot(anyLong());
      }
    } finally {
      Files.deleteIfExists(liveWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testIteratorMarksIncompleteScanWhenNearLiveWalCannotBeOpened() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-incomplete-scan");
    final File brokenLiveWal =
        dir.resolve(WALFileUtils.getLogFileName(7, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();

    try {
      assertTrue(brokenLiveWal.mkdir());

      final WALNode walNode = mock(WALNode.class);
      when(walNode.getLogDirectory()).thenReturn(dir.toFile());
      when(walNode.getCurrentWALFileVersion()).thenReturn(7L);
      when(walNode.getWALMetaDataSnapshot(anyLong())).thenReturn(new WALMetaData());

      try (ProgressWALIterator iterator = new ProgressWALIterator(walNode, Long.MIN_VALUE)) {
        assertFalse(iterator.hasNext());
        assertTrue(iterator.hasIncompleteScan());
        assertTrue(iterator.hasReadError());
        assertTrue(iterator.getIncompleteScanDetail().contains(brokenLiveWal.getName()));
        assertEquals(0, iterator.getSkippedBrokenWalFileCount());
      }
    } finally {
      Files.deleteIfExists(brokenLiveWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testBufferedNextDoesNotScanPastStaleLocalRequest() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-buffered-next");
    final File dataWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 2, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      try (WALWriter writer = new WALWriter(dataWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
        writer.write(searchableEntry(-1L), singleEntryMeta(19, -1L, 1L, 200L, 8, 20L));
        writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 300L, 7, 2L));
      }
      try (WALWriter ignored = new WALWriter(successorWal, WALFileVersion.V3)) {
        // Seal the data file so all requests can be read from retained WAL.
      }
      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 1L)) {
        assertFalse(iterator.hasBufferedNext());
        assertTrue(iterator.hasNext());
        assertTrue(iterator.hasBufferedNext());

        iterator.advanceTo(2L, null);
        assertFalse(iterator.hasBufferedNext());
        assertTrue(iterator.hasNext());
        assertTrue(iterator.hasBufferedNext());

        iterator.advanceTo(3L, null);
        assertTrue(iterator.hasBufferedNext());
        assertEquals(-1L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasBufferedNext());
        assertFalse(iterator.hasNext());
      }
    } finally {
      Files.deleteIfExists(dataWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testAdvanceToKeepsUncoveredFollowerRequestInCurrentFile() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-current-file-advance");
    final File dataWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 3, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();

    try {
      try (WALWriter writer = new WALWriter(dataWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
      }
      try (WALWriter writer = new WALWriter(successorWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(-1L), singleEntryMeta(19, -1L, 1L, 200L, 8, 20L));
        writer.write(searchableEntry(3L), singleEntryMeta(19, 3L, 1L, 300L, 7, 3L));
      }

      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 1L)) {
        assertTrue(iterator.hasNext());
        assertEquals(1L, iterator.next().getSearchIndex());

        iterator.advanceTo(3L, (physicalTime, nodeId, localSeq) -> false);

        assertTrue(iterator.hasNext());
        final IndexedConsensusRequest followerRequest = iterator.next();
        assertEquals(-1L, followerRequest.getSearchIndex());
        assertEquals(8, followerRequest.getNodeId());
        assertTrue(iterator.hasNext());
        assertEquals(3L, iterator.next().getSearchIndex());
      }
    } finally {
      Files.deleteIfExists(dataWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testDeliveryRangeOpensOnlyWalFileContainingRecordedSearchIndex() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-delivery-range");
    final File firstWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File targetWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 2, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File liveWal =
        dir.resolve(WALFileUtils.getLogFileName(2, 4, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final WALNode walNode = mock(WALNode.class);
    when(walNode.getLogDirectory()).thenReturn(dir.toFile());
    when(walNode.getCurrentWALFileVersion()).thenReturn(2L);
    when(walNode.getSortedWalFilesSnapshot()).thenReturn(new File[] {firstWal, targetWal, liveWal});

    try {
      try (WALWriter writer = new WALWriter(firstWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
        writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 200L, 7, 2L));
      }
      try (WALWriter writer = new WALWriter(targetWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(3L), singleEntryMeta(19, 3L, 1L, 300L, 7, 3L));
      }
      try (WALWriter ignored = new WALWriter(liveWal, WALFileVersion.V3)) {
        // Keep a current-file boundary after the target search index.
      }

      final ProgressWALIterator.DeliveryRange range =
          new ProgressWALIterator.DeliveryRange(
              3L, 3L, (physicalTime, nodeId, localSeq) -> nodeId == 7 && localSeq == 3L);
      try (ProgressWALIterator iterator = new ProgressWALIterator(walNode, range)) {
        assertTrue(iterator.hasNext());
        final IndexedConsensusRequest request = iterator.next();
        assertEquals(3L, request.getSearchIndex());
        assertEquals(300L, request.getPhysicalTime());
        assertEquals(3L, request.getLocalSeq());
        assertFalse(iterator.hasNext());
        assertFalse(iterator.hasIncompleteScan());
        assertTrue(iterator.toString().contains("readerOpenAttempts=1"));
      }
    } finally {
      Files.deleteIfExists(firstWal.toPath());
      Files.deleteIfExists(targetWal.toPath());
      Files.deleteIfExists(liveWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testDeliveryRangeIncludesWalFileStartingAtMaximumSearchIndex() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-delivery-range-inclusive-end");
    final File firstWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File previousWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 2, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File targetWal =
        dir.resolve(WALFileUtils.getLogFileName(2, 4, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final WALNode walNode = mock(WALNode.class);
    when(walNode.getLogDirectory()).thenReturn(dir.toFile());
    when(walNode.getCurrentWALFileVersion()).thenReturn(2L);
    when(walNode.getSortedWalFilesSnapshot())
        .thenReturn(new File[] {firstWal, previousWal, targetWal});

    try {
      try (WALWriter writer = new WALWriter(firstWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
        writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 200L, 7, 2L));
      }
      try (WALWriter writer = new WALWriter(previousWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(3L), singleEntryMeta(19, 3L, 1L, 300L, 7, 3L));
      }
      try (WALWriter writer = new WALWriter(targetWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(4L), singleEntryMeta(19, 4L, 1L, 400L, 7, 40L));
      }
      try (ProgressWALReader reader = new ProgressWALReader(targetWal)) {
        when(walNode.getWALMetaDataSnapshot(2L)).thenReturn(reader.getMetaData());
      }

      final ProgressWALIterator.DeliveryRange range =
          new ProgressWALIterator.DeliveryRange(
              4L, 4L, (physicalTime, nodeId, localSeq) -> nodeId == 7 && localSeq == 40L);
      try (ProgressWALIterator iterator = new ProgressWALIterator(walNode, range)) {
        assertTrue(iterator.hasNext());
        final IndexedConsensusRequest request = iterator.next();
        assertEquals(4L, request.getSearchIndex());
        assertEquals(400L, request.getPhysicalTime());
        assertEquals(40L, request.getLocalSeq());
        assertFalse(iterator.hasNext());
        assertFalse(iterator.hasIncompleteScan());
        assertTrue(iterator.toString().contains("readerOpenAttempts=2"));
      }
    } finally {
      Files.deleteIfExists(firstWal.toPath());
      Files.deleteIfExists(previousWal.toPath());
      Files.deleteIfExists(targetWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testAdvanceToSkipsOnlyFullyCoveredWalFiles() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-covered-file-advance");
    final File localWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File followerWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 2, WALFileStatus.CONTAINS_NONE_SEARCH_INDEX))
            .toFile();
    final File targetWal =
        dir.resolve(WALFileUtils.getLogFileName(2, 2, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();

    try {
      try (WALWriter writer = new WALWriter(localWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
        final ByteBuffer separator = ByteBuffer.allocate(WALInfoEntry.FIXED_SERIALIZED_SIZE);
        separator.put(WALEntryType.CONTINUOUS_SAME_SEARCH_INDEX_SEPARATOR_NODE.getCode());
        separator.putLong(-1L);
        writer.write(
            separator, singleEntryMeta(WALInfoEntry.FIXED_SERIALIZED_SIZE, -1L, -1L, 0L, -1, -1L));
        writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 200L, 7, 2L));
      }
      try (WALWriter writer = new WALWriter(followerWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(-1L), singleEntryMeta(19, -1L, 1L, 300L, 8, 30L));
      }
      try (WALWriter writer = new WALWriter(targetWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(6L), singleEntryMeta(19, 6L, 1L, 600L, 7, 6L));
        writer.write(searchableEntry(7L), singleEntryMeta(19, 7L, 1L, 700L, 7, 7L));
      }

      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 1L)) {
        assertTrue(iterator.hasNext());
        assertEquals(1L, iterator.next().getSearchIndex());

        iterator.advanceTo(6L, (physicalTime, nodeId, localSeq) -> nodeId == 7);

        assertTrue(iterator.hasNext());
        final IndexedConsensusRequest uncoveredFollower = iterator.next();
        assertEquals(-1L, uncoveredFollower.getSearchIndex());
        assertEquals(8, uncoveredFollower.getNodeId());
      }

      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 1L)) {
        assertTrue(iterator.hasNext());
        assertEquals(1L, iterator.next().getSearchIndex());

        iterator.advanceTo(6L, (physicalTime, nodeId, localSeq) -> true);

        assertTrue(iterator.hasNext());
        assertEquals(6L, iterator.next().getSearchIndex());
      }

      // A freshly rebuilt replay iterator already has this lower bound, but has not read or
      // skipped any files yet. It must still fast-forward covered history before a bounded scan.
      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 6L)) {
        iterator.advanceTo(6L, (physicalTime, nodeId, localSeq) -> true);
        final ProgressWALIterator.ScanBudget budget =
            new ProgressWALIterator.ScanBudget(2, Long.MAX_VALUE);
        assertTrue(iterator.hasNext(budget));
        assertEquals(6L, iterator.next().getSearchIndex());
        assertFalse(budget.hasYielded());
      }

      // Equal-bound realignment must retain uncovered follower entries, just like an increasing
      // bound. They have no local search index and cannot be skipped using the local cursor.
      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 6L)) {
        iterator.advanceTo(6L, (physicalTime, nodeId, localSeq) -> nodeId == 7);
        assertTrue(iterator.hasNext());
        assertEquals(8, iterator.next().getNodeId());
        assertTrue(iterator.hasNext());
        assertEquals(6L, iterator.next().getSearchIndex());
      }

      final WALNode walNode = mock(WALNode.class);
      when(walNode.getLogDirectory()).thenReturn(dir.toFile());
      when(walNode.getCurrentWALFileVersion()).thenReturn(2L);
      when(walNode.getCurrentSearchIndex()).thenReturn(7L);
      try (ProgressWALReader reader = new ProgressWALReader(targetWal)) {
        when(walNode.getWALMetaDataSnapshot(2L)).thenReturn(reader.getMetaData());
      }
      // A pending-path cursor can advance one past the live tail. Local search indexes still
      // cannot justify skipping an uncovered follower with no local search index.
      try (ProgressWALIterator iterator = new ProgressWALIterator(walNode, 1L)) {
        iterator.advanceTo(8L, (physicalTime, nodeId, localSeq) -> nodeId == 7);
        assertTrue(iterator.hasNext());
        assertEquals(8, iterator.next().getNodeId());
      }
      try (ProgressWALIterator iterator = new ProgressWALIterator(walNode, 1L)) {
        iterator.advanceTo(8L, (physicalTime, nodeId, localSeq) -> true);
        // Committed/materialized history may now be reclaimed before the next WAL probe. The
        // iterator must already be positioned beyond those files, without reporting data loss.
        Files.delete(localWal.toPath());
        Files.delete(followerWal.toPath());
        for (int probe = 0; probe < 3; probe++) {
          assertFalse(iterator.hasNext());
        }
        assertEquals(0, iterator.getSkippedBrokenWalFileCount());
        assertFalse(iterator.isWaitingForReadableWal());
      }
    } finally {
      Files.deleteIfExists(localWal.toPath());
      Files.deleteIfExists(followerWal.toPath());
      Files.deleteIfExists(targetWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testRepeatedAdvanceDoesNotRecheckReclaimedPrefix() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-reclaimed-prefix");
    final File historyWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File middleWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 2, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File targetWal =
        dir.resolve(WALFileUtils.getLogFileName(2, 4, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      try (WALWriter writer = new WALWriter(historyWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
        writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 200L, 7, 2L));
      }
      try (WALWriter writer = new WALWriter(middleWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(3L), singleEntryMeta(19, 3L, 1L, 300L, 7, 3L));
        writer.write(searchableEntry(4L), singleEntryMeta(19, 4L, 1L, 400L, 7, 4L));
      }
      try (WALWriter writer = new WALWriter(targetWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(5L), singleEntryMeta(19, 5L, 1L, 500L, 7, 5L));
      }
      try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 1L)) {
        iterator.advanceTo(3L, (physicalTime, nodeId, localSeq) -> true);
        Files.delete(historyWal.toPath());
        // No new WAL roll refreshes the file list between these pending-path advances.
        iterator.advanceTo(5L, (physicalTime, nodeId, localSeq) -> true);
        Files.delete(middleWal.toPath());
        assertTrue(iterator.hasNext());
        assertEquals(5L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasSkippedBrokenWalFiles());
        assertFalse(iterator.isWaitingForReadableWal());
      }
    } finally {
      Files.deleteIfExists(historyWal.toPath());
      Files.deleteIfExists(middleWal.toPath());
      Files.deleteIfExists(targetWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testAdvanceToKeepsIncompleteWriterMetadata() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-incomplete-progress");
    final File historyWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File targetWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 2, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      try (WALWriter writer = new WALWriter(targetWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(6L), singleEntryMeta(19, 6L, 1L, 600L, 7, 6L));
        writer.write(searchableEntry(7L), singleEntryMeta(19, 7L, 1L, 700L, 7, 7L));
      }
      // Only the complete non-search sentinel may be ignored. A missing writer, time or
      // sequence on a searchable entry must still force sequential replay.
      final long[][] incompleteProgress = {
        {100L, -1L, -1L}, {0L, -1L, 1L}, {0L, 7L, -1L}, {-1L, 7L, 1L}
      };
      for (final long[] progress : incompleteProgress) {
        try (WALWriter writer = new WALWriter(historyWal, WALFileVersion.V3)) {
          writer.write(
              searchableEntry(-1L),
              singleEntryMeta(19, -1L, 1L, progress[0], (int) progress[1], progress[2]));
          writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 200L, 7, 2L));
        }
        try (ProgressWALIterator iterator = new ProgressWALIterator(dir.toFile(), 6L)) {
          iterator.advanceTo(6L, (physicalTime, nodeId, localSeq) -> true);
          final ProgressWALIterator.ScanBudget budget =
              new ProgressWALIterator.ScanBudget(1, Long.MAX_VALUE);
          assertFalse(iterator.hasNext(budget));
          assertTrue(budget.hasYielded());
          assertEquals(-1L, iterator.next().getSearchIndex());
        }
        Files.delete(historyWal.toPath());
      }
    } finally {
      Files.deleteIfExists(historyWal.toPath());
      Files.deleteIfExists(targetWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testRefreshAfterExhaustionDiscoversNextWalFile() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-refresh-after-exhaustion");
    final CountingDirectory countingDirectory = new CountingDirectory(dir.toFile());
    final File firstWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File secondWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 1, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();

    try {
      try (WALWriter writer = new WALWriter(firstWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
      }

      try (ProgressWALIterator iterator =
          new ProgressWALIterator(countingDirectory, 1L, null, () -> 0L)) {
        assertEquals(1, countingDirectory.getListCalls());
        assertTrue(iterator.hasNext());
        assertEquals(1L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasNext());
        iterator.refresh();
        assertEquals(1, countingDirectory.getListCalls());

        try (WALWriter writer = new WALWriter(secondWal, WALFileVersion.V3)) {
          writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 200L, 7, 2L));
        }
        countingDirectory.markModified();
        iterator.refresh();
        assertEquals(2, countingDirectory.getListCalls());

        assertTrue(iterator.hasNext());
        assertEquals(2L, iterator.next().getSearchIndex());
      }
    } finally {
      Files.deleteIfExists(firstWal.toPath());
      Files.deleteIfExists(secondWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testRefreshRetriesAfterWalDirectoryListingFailure() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-refresh-list-failure");
    final CountingDirectory countingDirectory = new CountingDirectory(dir.toFile());
    final File walFile =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      try (WALWriter writer = new WALWriter(walFile, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
      }

      countingDirectory.failNextList();
      try (ProgressWALIterator iterator =
          new ProgressWALIterator(countingDirectory, 1L, null, () -> 0L)) {
        assertEquals(1, countingDirectory.getListCalls());
        assertFalse(iterator.hasNext());
        assertTrue(iterator.hasIncompleteScan());
        assertTrue(iterator.isWaitingForReadableWal());
        iterator.refresh();
        assertEquals(2, countingDirectory.getListCalls());
        assertFalse(iterator.hasIncompleteScan());
        assertFalse(iterator.isWaitingForReadableWal());
        assertTrue(iterator.hasNext());
        assertEquals(1L, iterator.next().getSearchIndex());
      }
    } finally {
      Files.deleteIfExists(walFile.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testRefreshFailurePreservesCurrentReaderPosition() throws Exception {
    assertRefreshFailurePreservesPosition(false);
  }

  @Test
  public void testRefreshFailurePreservesExhaustedCursor() throws Exception {
    assertRefreshFailurePreservesPosition(true);
  }

  private void assertRefreshFailurePreservesPosition(final boolean exhausted) throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-refresh-failure-cursor");
    final CountingDirectory countingDirectory = new CountingDirectory(dir.toFile());
    final File firstWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File secondWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 2, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      try (WALWriter writer = new WALWriter(firstWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
        writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 200L, 7, 2L));
      }
      try (WALWriter writer = new WALWriter(secondWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(3L), singleEntryMeta(19, 3L, 1L, 300L, 7, 3L));
      }
      try (ProgressWALIterator iterator =
          new ProgressWALIterator(countingDirectory, 1L, null, () -> 0L)) {
        assertEquals(1L, iterator.next().getSearchIndex());
        if (exhausted) {
          assertEquals(2L, iterator.next().getSearchIndex());
          assertEquals(3L, iterator.next().getSearchIndex());
          assertFalse(iterator.hasNext());
        }

        countingDirectory.markModified();
        countingDirectory.failNextList();
        iterator.refresh();
        assertEquals(2, countingDirectory.getListCalls());
        assertTrue(iterator.hasIncompleteScan());
        assertTrue(iterator.isWaitingForReadableWal());
        iterator.refresh();
        assertEquals(3, countingDirectory.getListCalls());
        assertFalse(iterator.isWaitingForReadableWal());
        if (!exhausted) {
          assertEquals(2L, iterator.next().getSearchIndex());
          assertEquals(3L, iterator.next().getSearchIndex());
        }
        assertFalse(iterator.hasNext());
        assertFalse(iterator.hasIncompleteScan());
      }
    } finally {
      Files.deleteIfExists(firstWal.toPath());
      Files.deleteIfExists(secondWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testRefreshDiscoversWalAfterCacheExpiryWithUnchangedDirectoryTimestamp()
      throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-refresh-expiry");
    final CountingDirectory countingDirectory = new CountingDirectory(dir.toFile());
    final AtomicLong clock = new AtomicLong();
    final File firstWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File secondWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 1, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      try (WALWriter writer = new WALWriter(firstWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
      }
      try (ProgressWALIterator iterator =
          new ProgressWALIterator(countingDirectory, 1L, null, clock::get)) {
        assertEquals(1L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasNext());
        try (WALWriter writer = new WALWriter(secondWal, WALFileVersion.V3)) {
          writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 200L, 7, 2L));
        }
        clock.set(TimeUnit.SECONDS.toNanos(1L) - 1L);
        iterator.refresh();
        assertEquals(1, countingDirectory.getListCalls());
        assertFalse(iterator.hasNext());
        clock.incrementAndGet();
        iterator.refresh();
        assertEquals(2, countingDirectory.getListCalls());
        assertEquals(2L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasNext());
      }
    } finally {
      Files.deleteIfExists(firstWal.toPath());
      Files.deleteIfExists(secondWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testLiveRotationRefreshesHeaderOnlyWalWithUnchangedDirectoryTimestamp()
      throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-refresh-rotation");
    final CountingDirectory countingDirectory = new CountingDirectory(dir.toFile());
    final File emptyWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      try (WALWriter ignored = new WALWriter(emptyWal, WALFileVersion.V3)) {
        // An empty active WAL must remain in the cache until rotation seals it.
      }
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getCurrentWALFileVersion()).thenReturn(0L);
      when(walNode.getWALMetaDataSnapshot(0L)).thenReturn(new WALMetaData());
      try (ProgressWALIterator iterator =
          new ProgressWALIterator(countingDirectory, 1L, walNode, () -> 0L)) {
        assertFalse(iterator.hasNext());
        iterator.refresh();
        assertEquals(1, countingDirectory.getListCalls());

        final WALMetaData metadata = singleEntryMeta(19, 1L, 1L, 100L, 7, 1L);
        try (WALWriter writer = new WALWriter(successorWal, WALFileVersion.V3)) {
          writer.write(searchableEntry(1L), metadata);
        }
        when(walNode.getCurrentWALFileVersion()).thenReturn(1L);
        when(walNode.getWALMetaDataSnapshot(1L)).thenReturn(metadata);
        assertTrue(iterator.hasNext());
        assertEquals(2, countingDirectory.getListCalls());
        assertEquals(1L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasNext());
        assertFalse(iterator.hasIncompleteScan());
      }
    } finally {
      Files.deleteIfExists(emptyWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testRefreshDoesNotSkipUnpublishedSuccessorWal() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-unpublished-successor");
    final CountingDirectory countingDirectory = new CountingDirectory(dir.toFile());
    final File sealedWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      try (WALWriter ignored = new WALWriter(sealedWal, WALFileVersion.V3)) {
        // The old writer is sealed before its successor is constructed.
      }
      final WALNode walNode = mock(WALNode.class);
      when(walNode.getCurrentWALFileVersion()).thenReturn(0L);
      try (WALWriter writer = new WALWriter(successorWal, WALFileVersion.V3);
          ProgressWALIterator iterator =
              new ProgressWALIterator(countingDirectory, 1L, walNode, () -> 0L)) {
        // Rotation has created the successor header but has not published its version yet.
        assertFalse(iterator.hasNext());
        assertFalse(iterator.hasNext());
        assertEquals(1, countingDirectory.getListCalls());
        assertTrue(iterator.isWaitingForReadableWal());
        assertTrue(iterator.hasIncompleteScan());
        assertFalse(iterator.hasReadError());
        verify(walNode, times(0)).getWALMetaDataSnapshot(anyLong());

        final WALMetaData metadata = singleEntryMeta(19, 1L, 1L, 100L, 7, 1L);
        when(walNode.getCurrentWALFileVersion()).thenReturn(1L);
        when(walNode.getWALMetaDataSnapshot(1L)).thenReturn(metadata);
        writer.write(searchableEntry(1L), metadata);
        iterator.refresh();

        assertTrue(iterator.hasNext());
        assertEquals(2, countingDirectory.getListCalls());
        assertEquals(1L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasNext());
        assertFalse(iterator.isWaitingForReadableWal());
        assertFalse(iterator.hasSkippedBrokenWalFiles());
      }
    } finally {
      Files.deleteIfExists(sealedWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testReportedBrokenWalInvalidatesCacheAfterListingFailure() throws Exception {
    final Path dir = Files.createTempDirectory("progress-wal-iterator-refresh-broken-files");
    final CountingDirectory countingDirectory = new CountingDirectory(dir.toFile());
    final File firstWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File secondWal =
        dir.resolve(WALFileUtils.getLogFileName(1, 1, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File thirdWal =
        dir.resolve(WALFileUtils.getLogFileName(2, 2, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    try {
      try (WALWriter writer = new WALWriter(firstWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(1L), singleEntryMeta(19, 1L, 1L, 100L, 7, 1L));
      }
      try (WALWriter writer = new WALWriter(secondWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(2L), singleEntryMeta(19, 2L, 1L, 200L, 7, 2L));
      }
      try (WALWriter writer = new WALWriter(thirdWal, WALFileVersion.V3)) {
        writer.write(searchableEntry(3L), singleEntryMeta(19, 3L, 1L, 300L, 7, 3L));
      }
      try (ProgressWALIterator iterator =
          new ProgressWALIterator(countingDirectory, 1L, null, () -> 0L)) {
        countingDirectory.failNextList();
        iterator.skipReportedBrokenWalFiles(Collections.singleton(1L));
        assertEquals(2, countingDirectory.getListCalls());
        // The previous table is still usable, but reported broken versions must not be opened.
        assertEquals(1L, iterator.next().getSearchIndex());
        assertEquals(3L, iterator.next().getSearchIndex());
        assertFalse(iterator.hasNext());
        iterator.refresh();
        assertEquals(3, countingDirectory.getListCalls());
        assertFalse(iterator.hasNext());
      }
    } finally {
      Files.deleteIfExists(firstWal.toPath());
      Files.deleteIfExists(secondWal.toPath());
      Files.deleteIfExists(thirdWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  @Test
  public void testIteratorReusePerformance() throws Exception {
    Assume.assumeTrue(
        "Enable with -Diotdb.test.subscription.performance=true",
        Boolean.getBoolean("iotdb.test.subscription.performance"));

    final int entryCount = Integer.getInteger("iotdb.test.subscription.performance.entries", 4096);
    final int batchSize = Integer.getInteger("iotdb.test.subscription.performance.batch-size", 64);
    assertTrue("entry count must be positive", entryCount > 0);
    assertTrue("batch size must be positive", batchSize > 0);
    final Path dir = Files.createTempDirectory("progress-wal-iterator-performance");
    final File dataWal =
        dir.resolve(WALFileUtils.getLogFileName(0, 0, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();
    final File successorWal =
        dir.resolve(
                WALFileUtils.getLogFileName(
                    1, entryCount + 1L, WALFileStatus.CONTAINS_SEARCH_INDEX))
            .toFile();

    try {
      try (WALWriter writer = new WALWriter(dataWal, WALFileVersion.V3)) {
        for (long index = 1; index <= entryCount; index++) {
          writer.write(searchableEntry(index), singleEntryMeta(19, index, 1L, index, 7, index));
        }
      }
      try (WALWriter ignored = new WALWriter(successorWal, WALFileVersion.V3)) {
        // Seal the data WAL so both benchmark variants read the same historical file.
      }

      assertEquals(entryCount, consumeWithReusedIterator(dir.toFile(), entryCount));

      final long reopenStartNanos = System.nanoTime();
      assertEquals(entryCount, consumeWithReopenedIterator(dir.toFile(), entryCount, batchSize));
      final long reopenNanos = System.nanoTime() - reopenStartNanos;

      final long refreshStartNanos = System.nanoTime();
      assertEquals(entryCount, consumeWithRefreshedIterator(dir.toFile(), entryCount, batchSize));
      final long refreshNanos = System.nanoTime() - refreshStartNanos;

      final long reuseStartNanos = System.nanoTime();
      assertEquals(entryCount, consumeWithReusedIterator(dir.toFile(), entryCount));
      final long reuseNanos = System.nanoTime() - reuseStartNanos;

      final double reopenSpeedup = (double) reopenNanos / Math.max(1L, reuseNanos);
      final double refreshSpeedup = (double) refreshNanos / Math.max(1L, reuseNanos);
      System.out.printf(
          "Subscription WAL iterator benchmark: entries=%d, batchSize=%d, "
              + "reopen=%.3f ms, refreshEachBatch=%.3f ms, reuse=%.3f ms, "
              + "reopenSpeedup=%.2fx, refreshSpeedup=%.2fx%n",
          entryCount,
          batchSize,
          reopenNanos / 1_000_000.0,
          refreshNanos / 1_000_000.0,
          reuseNanos / 1_000_000.0,
          reopenSpeedup,
          refreshSpeedup);
      assertTrue(
          "Reusing the iterator should be faster than reopening each batch", reopenSpeedup > 1.0);
    } finally {
      Files.deleteIfExists(dataWal.toPath());
      Files.deleteIfExists(successorWal.toPath());
      Files.deleteIfExists(dir);
    }
  }

  private static int consumeWithReopenedIterator(
      final File walDirectory, final int entryCount, final int batchSize) throws Exception {
    int consumed = 0;
    long nextSearchIndex = 1L;
    while (consumed < entryCount) {
      int batchCount = 0;
      try (ProgressWALIterator iterator = new ProgressWALIterator(walDirectory, nextSearchIndex)) {
        while (batchCount < batchSize && iterator.hasNext()) {
          nextSearchIndex = iterator.next().getSearchIndex() + 1L;
          batchCount++;
          consumed++;
        }
      }
      if (batchCount == 0) {
        break;
      }
    }
    return consumed;
  }

  private static int consumeWithReusedIterator(final File walDirectory, final int entryCount)
      throws Exception {
    int consumed = 0;
    try (ProgressWALIterator iterator = new ProgressWALIterator(walDirectory, 1L)) {
      while (consumed < entryCount && iterator.hasNext()) {
        iterator.next();
        consumed++;
      }
    }
    return consumed;
  }

  private static int consumeWithRefreshedIterator(
      final File walDirectory, final int entryCount, final int batchSize) throws Exception {
    int consumed = 0;
    try (ProgressWALIterator iterator = new ProgressWALIterator(walDirectory, 1L)) {
      while (consumed < entryCount) {
        iterator.refresh();
        int batchCount = 0;
        while (batchCount < batchSize && iterator.hasNext()) {
          iterator.next();
          batchCount++;
          consumed++;
        }
        if (batchCount == 0) {
          break;
        }
      }
    }
    return consumed;
  }

  private static ByteBuffer searchableEntry(final long bodySearchIndex) {
    final ByteBuffer buffer =
        ByteBuffer.allocate(WALInfoEntry.FIXED_SERIALIZED_SIZE + PlanNodeType.BYTES + Long.BYTES);
    buffer.put(WALEntryType.INSERT_ROW_NODE.getCode());
    buffer.putLong(1L);
    buffer.putShort(PlanNodeType.INSERT_ROW.getNodeType());
    buffer.putLong(bodySearchIndex);
    return buffer;
  }

  private static ByteBuffer oversizedSearchableEntry(final int size, final long bodySearchIndex) {
    final ByteBuffer buffer = ByteBuffer.allocate(size);
    buffer.put(WALEntryType.INSERT_ROW_NODE.getCode());
    buffer.putLong(1L);
    buffer.putShort(PlanNodeType.INSERT_ROW.getNodeType());
    buffer.putLong(bodySearchIndex);
    buffer.position(size);
    return buffer;
  }

  private static WALMetaData singleEntryMeta(
      final int size,
      final long searchIndex,
      final long memTableId,
      final long physicalTime,
      final int nodeId,
      final long localSeq) {
    final WALMetaData metaData = new WALMetaData();
    metaData.add(size, searchIndex, memTableId, physicalTime, nodeId, localSeq);
    return metaData;
  }

  private static class CountingDirectory extends File {

    private static final long serialVersionUID = 1L;

    private int listCalls;
    private boolean failNextList;
    private long lastModified = 1L;

    private CountingDirectory(final File directory) {
      super(directory.getAbsolutePath());
    }

    @Override
    public long lastModified() {
      return lastModified;
    }

    private void markModified() {
      lastModified++;
    }

    @Override
    public File[] listFiles(final FilenameFilter filter) {
      listCalls++;
      if (failNextList) {
        failNextList = false;
        return null;
      }
      return super.listFiles(filter);
    }

    private void failNextList() {
      failNextList = true;
    }

    private int getListCalls() {
      return listCalls;
    }
  }
}
