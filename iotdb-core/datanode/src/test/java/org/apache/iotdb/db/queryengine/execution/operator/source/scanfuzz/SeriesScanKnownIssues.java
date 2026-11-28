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

package org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz;

import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.FileNode;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.MemChunk;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.Row;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.Source;

import org.apache.tsfile.read.common.TimeRange;

import java.util.List;

/**
 * Shapes of scenarios that hit a known defect of the scan. {@code SeriesScanUtilFuzzTest} leaves
 * them out so that it stays green and keeps hunting for new defects; {@code
 * SeriesScanUtilDefectTest} pins each of them down with a minimal scenario. Every predicate here
 * should disappear together with the defect it describes.
 */
public final class SeriesScanKnownIssues {

  /** Whether every check has to run, known defects included. */
  public static final boolean STRICT = option("scan_strict", 0) == 1;

  private SeriesScanKnownIssues() {
    // utility class
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // defects that change the rows a scan returns
  /////////////////////////////////////////////////////////////////////////////////////////////////

  /**
   * DELETION_IGNORED_IN_MEMORY_CHUNK: a value deletion recorded for a flushing memory table is not
   * applied to the values the memory chunk yields, so the scan can return deleted values and
   * evaluate value filters on them.
   *
   * <p>Only aligned series carry value deletions. The defect shows when the chunk is merged with
   * other data, which reads it point by point, and when a memory table holds two TVLists that do
   * not overlap. Reading such a chunk page by page applies the deletion, so not every scenario with
   * a value deletion fails.
   */
  public static boolean deletionIgnoredInMemoryChunk(SeriesScanScenario scenario) {
    if (!scenario.aligned()) {
      return false;
    }
    for (FileNode file : scenario.files) {
      for (MemChunk memChunk : file.memChunks) {
        for (List<TimeRange> ranges : memChunk.valueDeletions) {
          if (!ranges.isEmpty()) {
            return true;
          }
        }
      }
    }
    return false;
  }

  /**
   * OFFSET_SKIPS_CHUNK_WITH_UNPACKED_OVERLAP: the same stale horizon leaves a later file out of the
   * chunk cache when a chunk of another file is skipped to consume the offset, although the two
   * overlap. The skipped chunk is the newer data for timestamps that the later file holds too, so
   * its stale rows surface afterwards.
   */
  public static boolean offsetSkipsChunkWithUnpackedOverlap(SeriesScanScenario scenario) {
    return scenario.offset > 0 && overlapMissedAfterChunklessFile(scenario);
  }

  /**
   * MEMORY_CHUNKS_OF_ONE_FILE_UNORDERED: the memory chunks of one open file share a single
   * MergeReaderPriority, so at a timestamp present in both the older one can win over the newer.
   */
  public static boolean memoryChunksOfOneFileUnordered(SeriesScanScenario scenario) {
    for (FileNode file : scenario.files) {
      if (file.memChunks.size() > 1) {
        return true;
      }
    }
    return false;
  }

  /**
   * NON_STREAMING_PAGE_STATISTICS_IN_TABLE_MODEL: a memory chunk that is read page by page reports
   * the statistics of its only value column instead of those of the time column, while a
   * table-model page keeps rows whose values are all null. Rows get lost, duplicated or emitted out
   * of order, and the aggregation path can throw.
   */
  public static boolean nonStreamingPageStatisticsInTableModel(SeriesScanScenario scenario) {
    if (scenario.config.streaming || scenario.model != SeriesScanScenario.Model.ALIGNED_TABLE) {
      return false;
    }
    for (FileNode file : scenario.files) {
      if (!file.memChunks.isEmpty()) {
        return true;
      }
    }
    return false;
  }

  /**
   * OFFSET_COUNTS_ROWS_WITHOUT_VALUES: with a wildcard the scan takes the time column for "every
   * row of this page is selected" and skips whole pages while the offset lasts. The time column
   * still counts the rows whose queried values were all deleted, although they are dropped when the
   * page is read, so the offset is consumed too fast and the scan returns the wrong rows.
   */
  public static boolean offsetCountsRowsWithoutValues(SeriesScanScenario scenario) {
    return scenario.offset > 0
        && scenario.queryAllSensors
        && timeStatisticsCountDroppedRows(scenario);
  }

  /**
   * PUSH_DOWN_FILTER_SKIPS_DELETED_VALUES: a value filter is applied to a page only when its
   * statistics do not already satisfy the filter. The statistics are taken before deletions, so
   * after a value deletion a page can pass that test while holding nulls, which no value filter
   * accepts; those rows are returned without being filtered.
   */
  public static boolean pushDownFilterSkipsDeletedValues(SeriesScanScenario scenario) {
    if (!scenario.aligned() || scenario.pushDownFilter == null) {
      return false;
    }
    for (FileNode file : scenario.files) {
      for (List<TimeRange> ranges : file.valueDeletions) {
        if (!ranges.isEmpty()) {
          return true;
        }
      }
    }
    return false;
  }

  /** Scenarios whose rows a scan cannot get right yet: every driver is skipped for them. */
  public static boolean scenarioHitsKnownDefect(SeriesScanScenario scenario) {
    return !STRICT
        && (deletionIgnoredInMemoryChunk(scenario)
            || memoryChunksOfOneFileUnordered(scenario)
            || nonStreamingPageStatisticsInTableModel(scenario)
            || offsetCountsRowsWithoutValues(scenario)
            || offsetSkipsChunkWithUnpackedOverlap(scenario)
            || pushDownFilterSkipsDeletedValues(scenario));
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // defects that leave the rows alone but make the statistics unusable
  /////////////////////////////////////////////////////////////////////////////////////////////////

  /**
   * OVERLAP_MISSED_AFTER_CHUNKLESS_FILE: the horizon up to which later files are unpacked is the
   * end of the first time series metadata. When that metadata yields no chunk, because every chunk
   * of its file was deleted, the chunk that takes its place can reach beyond the horizon; a later
   * file overlapping it stays unpacked, the overlap goes unnoticed, and the statistics of both
   * chunks are used as if neither had newer data.
   */
  public static boolean overlapMissedAfterChunklessFile(SeriesScanScenario scenario) {
    for (FileNode file : scenario.files) {
      if (file.open || file.diskChunks.isEmpty()) {
        continue;
      }
      List<Row> rows = SeriesScanScenario.rowsOf(file);
      long start = rows.get(0).time;
      long end = rows.get(rows.size() - 1).time;
      for (TimeRange range : file.timeDeletions) {
        if (range.contains(start, end)) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * TIME_STATISTICS_COUNT_DROPPED_ROWS: the tree model drops a row whose queried values are all
   * null, but the scan still reports the time statistics of its chunk or page as usable. They count
   * the dropped rows, so a timestamp aggregation such as count_time over-counts, and a skipped page
   * consumes more offset than it should. A row gets that way in three ways: all its queried values
   * are deleted; it never had any because the scan selects a subset of the sensors stored for the
   * device; or its whole row is deleted while every value page holding one of its values is deleted
   * entirely, because such a page is dropped instead of being marked modified.
   */
  public static boolean timeStatisticsCountDroppedRows(SeriesScanScenario scenario) {
    if (!scenario.aligned() || !scenario.ignoreAllNullRows()) {
      return false;
    }
    for (FileNode file : scenario.files) {
      for (Source chunk : file.diskChunks) {
        for (List<Row> page : chunk.pages) {
          if (pageDropsRowsSilently(scenario, chunk, page)) {
            return true;
          }
        }
      }
      for (MemChunk memChunk : file.memChunks) {
        for (Source tvList : memChunk.tvLists) {
          for (Row row : tvList.rows()) {
            if (!hasQueriedValue(scenario, tvList, row)) {
              return true;
            }
          }
        }
      }
    }
    return false;
  }

  /**
   * Whether reading this page of an on-disk chunk drops a row although none of the pages of the
   * chunk that the reader keeps is marked modified.
   */
  private static boolean pageDropsRowsSilently(
      SeriesScanScenario scenario, Source chunk, List<Row> page) {
    int storedCount = scenario.storedTypes.size();
    // columns whose every value in this page is deleted have their page dropped as a whole
    boolean[] pageDeletedEntirely = new boolean[storedCount];
    for (int storedColumn = 0; storedColumn < storedCount; storedColumn++) {
      boolean deleted = true;
      for (Row row : page) {
        if (row.values[storedColumn] != null && !valueGone(scenario, chunk, row, storedColumn)) {
          deleted = false;
          break;
        }
      }
      pageDeletedEntirely[storedColumn] = deleted;
    }
    for (Row row : page) {
      boolean dropped =
          scenario.timeDeleted(chunk, row.time) || !hasQueriedValue(scenario, chunk, row);
      if (!dropped) {
        continue;
      }
      // a deleted value in a page that is kept marks that page modified, which makes the
      // statistics unusable; a value that is not deleted touches nothing
      boolean marksAPageModified = false;
      for (int storedColumn = 0;
          storedColumn < storedCount && !marksAPageModified;
          storedColumn++) {
        marksAPageModified =
            row.values[storedColumn] != null
                && valueGone(scenario, chunk, row, storedColumn)
                && !pageDeletedEntirely[storedColumn];
      }
      if (!marksAPageModified) {
        return true;
      }
    }
    return false;
  }

  /** Whether the value of {@code storedColumn} at the row is gone when the page is read. */
  private static boolean valueGone(
      SeriesScanScenario scenario, Source source, Row row, int storedColumn) {
    return scenario.timeDeleted(source, row.time)
        || scenario.valueDeleted(source, storedColumn, row.time);
  }

  private static boolean hasQueriedValue(SeriesScanScenario scenario, Source source, Row row) {
    for (int column = 0; column < scenario.columnCount(); column++) {
      int storedColumn = scenario.queriedColumns.get(column);
      if (row.values[storedColumn] != null
          && !scenario.valueDeleted(source, storedColumn, row.time)) {
        return true;
      }
    }
    return false;
  }

  /**
   * FILE_STATISTICS_DOUBLE_COUNT_MEMORY: a memory chunk that is read page by page is merged into
   * the statistics of its open file, which then counts a timestamp twice when the file holds it
   * both in a flushed chunk and in memory, as after an update. The file is not marked modified, so
   * an aggregation uses those statistics.
   */
  public static boolean fileStatisticsDoubleCountMemory(SeriesScanScenario scenario) {
    if (scenario.config.streaming) {
      return false;
    }
    for (FileNode file : scenario.files) {
      if (!file.open || file.diskChunks.isEmpty()) {
        continue;
      }
      for (MemChunk memChunk : file.memChunks) {
        for (Source tvList : memChunk.tvLists) {
          for (Row row : tvList.rows()) {
            for (Source chunk : file.diskChunks) {
              if (chunk.rowAt(row.time) != null) {
                return true;
              }
            }
          }
        }
      }
    }
    return false;
  }

  /** Scenarios whose rows come out right but whose statistics cannot be trusted yet. */
  public static boolean statisticsHitKnownDefect(SeriesScanScenario scenario) {
    return !STRICT
        && (scenarioHitsKnownDefect(scenario)
            || overlapMissedAfterChunklessFile(scenario)
            || fileStatisticsDoubleCountMemory(scenario)
            || timeStatisticsCountDroppedRows(scenario));
  }

  /** Surefire does not forward -D options to the test JVM, so the environment is read as well. */
  private static int option(String name, int defaultValue) {
    String value = System.getProperty(name);
    if (value == null) {
      value = System.getenv(name);
    }
    return value == null ? defaultValue : Integer.parseInt(value.trim());
  }
}
