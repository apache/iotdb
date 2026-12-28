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

import org.apache.iotdb.db.queryengine.plan.statement.component.Ordering;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.read.filter.basic.Filter;
import org.apache.tsfile.read.filter.factory.FilterFactory;
import org.apache.tsfile.read.filter.factory.TimeFilterApi;
import org.apache.tsfile.read.filter.factory.ValueFilterApi;
import org.apache.tsfile.utils.Binary;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * In-memory description of one scan scenario and a brute-force oracle for its expected result.
 *
 * <p>A scenario is a set of files. Every file holds sources of points: an on-disk chunk, or one
 * TVList inside a memory chunk. Each source is an independent writer with its own priority. A
 * closed file only has on-disk chunks, whose deletions live in the file's modification entries. An
 * open file may start with chunks that were already flushed to disk, followed by one or two memory
 * tables; a deletion that arrives while a memory table is flushing is handed to it and to every
 * older one.
 *
 * <p>The oracle is intentionally naive: it walks every timestamp, asks every source whether it has
 * a point there, and resolves conflicts by priority.
 */
public final class SeriesScanScenario {

  public enum Model {
    NON_ALIGNED,
    ALIGNED_TREE,
    ALIGNED_TABLE
  }

  /** Knobs of the generator that are not part of the data itself. */
  public static final class Config {
    /** Shrinks the page bound, so that memory chunks split into several fake pages. */
    public boolean smallPage = false;

    /** Lets an open unordered file hold a flushing and a working memory table at once. */
    public boolean multipleMemChunks = false;

    /** Lets an open file hold flushed chunks in front of its memory tables. */
    public boolean flushedChunks = false;

    /** Lets an aligned scan select a subset of the sensors stored for the device. */
    public boolean subsetSensors = false;

    public boolean deletions = true;
    public boolean filters = true;
    public boolean pagination = true;
  }

  /** One row of the device. A null element means "no value in this column". */
  public static final class Row {
    public final long time;
    public final Object[] values;

    public Row(long time, Object[] values) {
      this.time = time;
      this.values = values;
    }

    @Override
    public String toString() {
      StringBuilder sb = new StringBuilder().append(time).append(":[");
      for (int i = 0; i < values.length; i++) {
        if (i > 0) {
          sb.append(',');
        }
        sb.append(values[i]);
      }
      return sb.append(']').toString();
    }
  }

  /** One writer: an on-disk chunk, or one TVList of a memory chunk. */
  public static final class Source {
    public final FileNode file;

    /** -1 for an on-disk chunk, otherwise the index of the memory chunk inside its file. */
    public final int memChunkIndex;

    /** Chunk order inside the file, or TVList order inside the memory chunk (older is smaller). */
    public final int rank;

    /** On-disk: one list per page. Memory: a single list holding every row. */
    public final List<List<Row>> pages = new ArrayList<>();

    private final Map<Long, Row> byTime = new HashMap<>();
    private List<Row> rows;

    public Source(FileNode file, int memChunkIndex, int rank) {
      this.file = file;
      this.memChunkIndex = memChunkIndex;
      this.rank = rank;
    }

    public void addRow(Row row) {
      if (pages.isEmpty()) {
        pages.add(new ArrayList<>());
      }
      pages.get(pages.size() - 1).add(row);
      Row existing = byTime.get(row.time);
      if (existing == null) {
        byTime.put(row.time, row);
      } else {
        Object[] merged = Arrays.copyOf(existing.values, existing.values.length);
        for (int i = 0; i < row.values.length && i < merged.length; i++) {
          if (row.values[i] != null) {
            merged[i] = row.values[i];
          }
        }
        byTime.put(row.time, new Row(row.time, merged));
      }
      rows = null;
    }

    public void startNewPage() {
      if (pages.isEmpty() || !pages.get(pages.size() - 1).isEmpty()) {
        pages.add(new ArrayList<>());
      }
    }

    public Row rowAt(long time) {
      return byTime.get(time);
    }

    public List<Row> rows() {
      if (rows == null) {
        List<Row> result = new ArrayList<>();
        for (List<Row> page : pages) {
          result.addAll(page);
        }
        rows = Collections.unmodifiableList(result);
      }
      return rows;
    }

    public String kind() {
      return memChunkIndex < 0 ? "diskChunk" : "mem" + memChunkIndex + ".tv" + rank;
    }
  }

  /** The part of an open file that lives in one memory table. */
  public static final class MemChunk {
    /** Older TVLists first. */
    public final List<Source> tvLists = new ArrayList<>();

    /** Deletions recorded while this memory table was the newest flushing one. */
    public List<TimeRange> timeDeletions = new ArrayList<>();

    public List<List<TimeRange>> valueDeletions = new ArrayList<>();
  }

  public static final class FileNode {
    public final boolean seq;
    public final boolean open;
    public final long version;

    /** Timestamp in the TsFile name. Memory chunks do not use it: they rank as Long.MAX_VALUE. */
    public final long fileTimestamp;

    public final int ordinal;

    /** Closed file: every chunk. Open file: the chunks flushed before the memory tables. */
    public final List<Source> diskChunks = new ArrayList<>();

    public final List<MemChunk> memChunks = new ArrayList<>();

    /** Time-column deletions (aligned) or whole-series deletions (non-aligned), closed files. */
    public List<TimeRange> timeDeletions = new ArrayList<>();

    /** Per-column value deletions of a closed file. Empty for a non-aligned series. */
    public List<List<TimeRange>> valueDeletions = new ArrayList<>();

    /** Optional raw modification entries written verbatim after time/value deletions. */
    public final List<ModEntry> extraMods = new ArrayList<>();

    public FileNode(boolean seq, boolean open, long version, long fileTimestamp, int ordinal) {
      this.seq = seq;
      this.open = open;
      this.version = version;
      this.fileTimestamp = fileTimestamp;
      this.ordinal = ordinal;
    }

    public String name() {
      return (seq ? "seq" : "unseq") + (open ? "-open" : "") + "#" + ordinal + "(v" + version + ")";
    }
  }

  public final Model model;
  public final Ordering ordering;

  /** Type of every column stored for the device. */
  public final List<TSDataType> storedTypes;

  /** Indices, ascending, of the stored columns the scan reads. */
  public final List<Integer> queriedColumns;

  public final List<FileNode> files = new ArrayList<>();
  public Filter globalTimeFilter;
  public Filter pushDownFilter;
  public long limit;
  public long offset;

  /** The scenario number accepted by {@code scan_seed}; only used in reports. */
  public long seed;

  public final Config config;

  private SeriesScanScenario(
      Model model,
      Ordering ordering,
      List<TSDataType> storedTypes,
      List<Integer> queriedColumns,
      Config config) {
    this.model = model;
    this.ordering = ordering;
    this.storedTypes = storedTypes;
    this.queriedColumns = queriedColumns;
    this.config = config;
  }

  public boolean aligned() {
    return model != Model.NON_ALIGNED;
  }

  public boolean ignoreAllNullRows() {
    return model != Model.ALIGNED_TABLE;
  }

  /** Number of value columns the scan returns. */
  public int columnCount() {
    return queriedColumns.size();
  }

  public TSDataType columnType(int column) {
    return storedTypes.get(queriedColumns.get(column));
  }

  /** Types of the value columns the scan returns. */
  public List<TSDataType> columnTypes() {
    List<TSDataType> result = new ArrayList<>();
    for (int column = 0; column < columnCount(); column++) {
      result.add(columnType(column));
    }
    return result;
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // generator
  /////////////////////////////////////////////////////////////////////////////////////////////////

  private static final TSDataType[] VALUE_TYPES = {
    TSDataType.INT32,
    TSDataType.INT64,
    TSDataType.FLOAT,
    TSDataType.DOUBLE,
    TSDataType.BOOLEAN,
    TSDataType.STRING
  };

  public static Object randomValue(Random rnd, TSDataType type) {
    switch (type) {
      case INT32:
        return rnd.nextInt(200);
      case INT64:
        return (long) rnd.nextInt(200);
      case FLOAT:
        return (float) (rnd.nextInt(2000) / 10.0);
      case DOUBLE:
        return rnd.nextInt(2000) / 10.0;
      case BOOLEAN:
        return rnd.nextBoolean();
      case STRING:
        return new Binary("v" + rnd.nextInt(30), TSFileConfig.STRING_CHARSET);
      default:
        throw new UnsupportedOperationException("Unsupported type " + type);
    }
  }

  private static <T> T pick(Random rnd, T... items) {
    return items[rnd.nextInt(items.length)];
  }

  public static SeriesScanScenario generate(
      Random rnd, Model model, Ordering ordering, Config config) {
    List<TSDataType> storedTypes = new ArrayList<>();
    int storedCount = model == Model.NON_ALIGNED ? 1 : pick(rnd, 1, 2, 2, 3);
    for (int i = 0; i < storedCount; i++) {
      storedTypes.add(pick(rnd, VALUE_TYPES));
    }
    List<Integer> queriedColumns = new ArrayList<>();
    boolean subset =
        model != Model.NON_ALIGNED
            && config.subsetSensors
            && storedCount > 1
            && rnd.nextInt(2) == 0;
    for (int c = 0; c < storedCount; c++) {
      if (!subset || rnd.nextBoolean()) {
        queriedColumns.add(c);
      }
    }
    if (queriedColumns.isEmpty() || queriedColumns.size() == storedCount && subset) {
      queriedColumns.clear();
      // a single sensor, chosen at random, is the interesting case: chunk and page statistics
      // then come from that sensor instead of the time column
      queriedColumns.add(rnd.nextInt(storedCount));
    }
    SeriesScanScenario scenario =
        new SeriesScanScenario(
            model, ordering, Collections.unmodifiableList(storedTypes), queriedColumns, config);

    // Closed sequence files live in [0, closedSeqEnd); the open sequence file, if any, holds newer
    // data in [closedSeqEnd, domainEnd). Unordered files may span the whole domain.
    int closedSeqEnd = 1 + rnd.nextInt(40);
    boolean hasOpenSeq = rnd.nextInt(3) == 0;
    int domainEnd = closedSeqEnd + (hasOpenSeq ? 2 + rnd.nextInt(20) : 0);
    // 0..5; a value is null with probability nullLevel / 5 (aligned series only)
    int nullLevel = scenario.aligned() ? rnd.nextInt(6) : 0;

    // 1. decide which files exist and which time range each one covers
    List<FileSpec> orderedSpecs = new ArrayList<>(); // closed sequence files, in time order
    List<FileSpec> unorderedSpecs = new ArrayList<>();
    int seqCount = rnd.nextInt(4);
    TreeSet<Integer> cuts = new TreeSet<>();
    while (cuts.size() < Math.max(0, seqCount - 1) && rnd.nextInt(4) != 0) {
      cuts.add(1 + rnd.nextInt(Math.max(1, closedSeqEnd - 1)));
    }
    List<Integer> bounds = new ArrayList<>();
    bounds.add(0);
    bounds.addAll(cuts);
    bounds.add(closedSeqEnd);
    for (int i = 0; i + 1 < bounds.size(); i++) {
      FileSpec spec = new FileSpec();
      spec.seq = true;
      spec.from = bounds.get(i);
      spec.to = bounds.get(i + 1);
      spec.density = rnd.nextInt(12) == 0 && seqCount > 1 ? 0 : 0.2 + 0.8 * rnd.nextDouble();
      orderedSpecs.add(spec);
    }
    if (hasOpenSeq) {
      FileSpec spec = new FileSpec();
      spec.seq = true;
      spec.open = true;
      spec.from = closedSeqEnd;
      spec.to = domainEnd;
      spec.density = 0.4 + 0.6 * rnd.nextDouble();
      unorderedSpecs.add(spec);
    }
    int unseqCount = rnd.nextInt(4);
    for (int i = 0; i < unseqCount; i++) {
      FileSpec spec = new FileSpec();
      spec.from = rnd.nextInt(domainEnd);
      spec.to = spec.from + rnd.nextInt(domainEnd - spec.from);
      spec.density = 0.1 + 0.7 * rnd.nextDouble();
      unorderedSpecs.add(spec);
    }
    int openUnseqCount = rnd.nextInt(3);
    for (int i = 0; i < openUnseqCount; i++) {
      FileSpec spec = new FileSpec();
      spec.open = true;
      spec.from = rnd.nextInt(domainEnd);
      spec.to = spec.from + rnd.nextInt(domainEnd - spec.from);
      spec.density = 0.3 + 0.7 * rnd.nextDouble();
      unorderedSpecs.add(spec);
    }

    // 2. decide creation order, which gives versions: closed sequence files first (shuffled), then
    // every unordered file plus the open sequence file (shuffled)
    Collections.shuffle(orderedSpecs, rnd);
    Collections.shuffle(unorderedSpecs, rnd);
    List<FileSpec> creationOrder = new ArrayList<>(orderedSpecs);
    creationOrder.addAll(unorderedSpecs);
    long version = 0;
    for (FileSpec spec : creationOrder) {
      spec.version = ++version;
    }

    // 3. fill every file
    int ordinal = 0;
    for (FileSpec spec : creationOrder) {
      List<Row> rows = sampleRows(rnd, scenario, spec.from, spec.to, spec.density, nullLevel);
      FileNode file =
          new FileNode(spec.seq, spec.open, spec.version, 1000L * spec.version, ordinal++);
      if (spec.open) {
        if (rows.isEmpty()) {
          rows.add(new Row(Math.max(0, spec.from), randomRowValues(rnd, scenario, nullLevel)));
        }
        splitOpenFile(rnd, scenario, file, rows, nullLevel);
      } else {
        splitIntoDiskChunks(rnd, file, rows);
      }
      scenario.files.add(file);
    }

    // 4. deletions
    if (config.deletions) {
      for (FileNode file : scenario.files) {
        if (file.open && file.diskChunks.isEmpty()) {
          continue;
        }
        List<Row> rows = file.open ? rowsOfDiskChunks(file) : rowsOf(file);
        if (rows.isEmpty()) {
          continue;
        }
        if (rnd.nextInt(5) < 2) {
          file.timeDeletions = randomDeletionRanges(rnd, rows);
        }
        if (scenario.aligned() && rnd.nextInt(5) < 2) {
          file.valueDeletions = randomValueDeletions(rnd, scenario, rows);
        }
      }
      for (FileNode file : scenario.files) {
        for (int i = 0; i < file.memChunks.size(); i++) {
          if (rnd.nextInt(3) != 0) {
            continue;
          }
          MemChunk memChunk = file.memChunks.get(i);
          List<Row> rows = new ArrayList<>();
          for (Source tvList : memChunk.tvLists) {
            rows.addAll(tvList.rows());
          }
          // A time deletion on a sequence file has to leave the newest rows alone, otherwise the
          // file could become empty.
          if (rnd.nextBoolean() && !(file.seq && i == file.memChunks.size() - 1)) {
            memChunk.timeDeletions = randomDeletionRanges(rnd, rows);
          }
          if (scenario.aligned() && rnd.nextBoolean()) {
            memChunk.valueDeletions = randomValueDeletions(rnd, scenario, rows);
          }
        }
      }
    }

    // 5. filters and pagination
    if (config.filters) {
      if (rnd.nextInt(2) == 0) {
        scenario.globalTimeFilter = randomTimeFilter(rnd, domainEnd);
      }
      if (rnd.nextInt(2) == 0) {
        scenario.pushDownFilter = randomPushDownFilter(rnd, scenario, domainEnd);
      }
    }
    if (config.pagination && rnd.nextInt(2) == 0) {
      scenario.offset = rnd.nextInt(4);
      scenario.limit = rnd.nextInt(12);
    }
    return scenario;
  }

  private static final class FileSpec {
    boolean seq;
    boolean open;
    int from;
    int to;
    double density;
    long version;
  }

  private static boolean hasValue(Object[] values) {
    for (Object value : values) {
      if (value != null) {
        return true;
      }
    }
    return false;
  }

  private static Object[] randomRowValues(Random rnd, SeriesScanScenario scenario, int nullLevel) {
    Object[] values = new Object[scenario.storedTypes.size()];
    for (int c = 0; c < values.length; c++) {
      values[c] = rnd.nextInt(5) < nullLevel ? null : randomValue(rnd, scenario.storedTypes.get(c));
    }
    // A tree-model file never stores a row whose values are all null. A table-model row may.
    if (scenario.aligned() && scenario.ignoreAllNullRows() && !hasValue(values)) {
      int c = rnd.nextInt(values.length);
      values[c] = randomValue(rnd, scenario.storedTypes.get(c));
    }
    return values;
  }

  /** A row with the same timestamp as {@code row} but at least one different queried value. */
  private static Row rewrittenRow(Random rnd, SeriesScanScenario scenario, Row row, int nullLevel) {
    for (int attempt = 0; attempt < 20; attempt++) {
      Object[] values = randomRowValues(rnd, scenario, nullLevel);
      boolean differs = false;
      for (int column = 0; column < scenario.columnCount() && !differs; column++) {
        int stored = scenario.queriedColumns.get(column);
        differs = !Objects.equals(values[stored], row.values[stored]);
      }
      if (differs) {
        return new Row(row.time, values);
      }
    }
    return new Row(row.time, randomRowValues(rnd, scenario, nullLevel));
  }

  private static List<Row> sampleRows(
      Random rnd, SeriesScanScenario scenario, int from, int to, double density, int nullLevel) {
    List<Row> rows = new ArrayList<>();
    for (long t = Math.max(0, from); t < to; t++) {
      if (rnd.nextDouble() > density) {
        continue;
      }
      rows.add(new Row(t, randomRowValues(rnd, scenario, nullLevel)));
    }
    return rows;
  }

  private static void splitIntoDiskChunks(Random rnd, FileNode file, List<Row> rows) {
    int index = 0;
    while (index < rows.size()) {
      int chunkLength = 1 + rnd.nextInt(9);
      Source chunk = new Source(file, -1, file.diskChunks.size());
      int pageLength = 1 + rnd.nextInt(5);
      int inPage = 0;
      while (index < rows.size() && chunk.rows().size() < chunkLength) {
        if (inPage == pageLength) {
          chunk.startNewPage();
          pageLength = 1 + rnd.nextInt(5);
          inPage = 0;
        }
        chunk.addRow(rows.get(index++));
        inPage++;
      }
      file.diskChunks.add(chunk);
    }
  }

  /**
   * Fills an open file. Its rows go to up to three writers in time order: the chunks already
   * flushed to disk, the flushing memory table and the working memory table. Right after a writer
   * took over, a timestamp may be written to the newer writer while the older one still holds the
   * previous value for it.
   */
  private static void splitOpenFile(
      Random rnd, SeriesScanScenario scenario, FileNode file, List<Row> rows, int nullLevel) {
    boolean withFlushed = config(scenario).flushedChunks && rows.size() > 3 && rnd.nextInt(3) == 0;
    boolean twoMemChunks =
        config(scenario).multipleMemChunks && !file.seq && rows.size() > 3 && rnd.nextInt(3) == 0;
    // writer index 0: flushed chunks; 1: first memory table; 2: second memory table
    int writerCount = (withFlushed ? 1 : 0) + (twoMemChunks ? 2 : 1);
    List<List<Row>> writers = new ArrayList<>();
    for (int i = 0; i < writerCount; i++) {
      writers.add(new ArrayList<>());
    }
    long[] takeOver = new long[writerCount - 1];
    long[] rewriteWindow = new long[writerCount - 1];
    long splitTime = rows.get(rows.size() / 2).time;
    for (int i = 0; i < takeOver.length; i++) {
      takeOver[i] =
          i == 0 && !withFlushed ? splitTime : splitTime + (i == 0 ? 0 : 1 + rnd.nextInt(3));
      // a sequence file only receives growing timestamps, so nothing is ever rewritten there
      rewriteWindow[i] = file.seq ? 0 : rnd.nextInt(4);
    }
    for (Row row : rows) {
      int writer = writerCount - 1;
      for (int i = 0; i < takeOver.length; i++) {
        if (row.time < takeOver[i]) {
          writer = i;
          break;
        }
      }
      writers.get(writer).add(row);
      int previous = writer - 1;
      if (previous >= 0
          && row.time < takeOver[previous] + rewriteWindow[previous]
          && rnd.nextInt(5) < 3) {
        writers.get(previous).add(rewrittenRow(rnd, scenario, row, nullLevel));
      }
    }
    // drop the writers that stayed empty and keep the time order of the remaining ones
    List<List<Row>> nonEmpty = new ArrayList<>();
    for (List<Row> writerRows : writers) {
      if (!writerRows.isEmpty()) {
        nonEmpty.add(writerRows);
      }
    }
    if (nonEmpty.isEmpty()) {
      nonEmpty.add(new ArrayList<>(rows));
    }
    boolean[] kinds = new boolean[nonEmpty.size()]; // true: flushed chunks
    for (int i = 0; i < nonEmpty.size(); i++) {
      kinds[i] = withFlushed && !writers.get(0).isEmpty() && i == 0;
    }
    for (int i = 0; i < nonEmpty.size(); i++) {
      List<Row> writerRows = new ArrayList<>(nonEmpty.get(i));
      writerRows.sort((a, b) -> Long.compare(a.time, b.time));
      if (kinds[i]) {
        splitIntoDiskChunks(rnd, file, writerRows);
      } else {
        fillMemChunk(rnd, scenario, file, file.memChunks.size(), writerRows, nullLevel);
      }
    }
  }

  /** Puts the rows of one memory table into one TVList, or into two of them. */
  private static void fillMemChunk(
      Random rnd,
      SeriesScanScenario scenario,
      FileNode file,
      int memChunkIndex,
      List<Row> rows,
      int nullLevel) {
    MemChunk memChunk = new MemChunk();
    // Several TVLists inside one memory chunk: either disjoint (an ordered iterator merges
    // them) or overlapping around the split (a merge-sort iterator merges them).
    boolean twoTvLists = rows.size() > 2 && rnd.nextInt(3) == 0;
    if (!twoTvLists) {
      Source tvList = new Source(file, memChunkIndex, 0);
      rows.forEach(tvList::addRow);
      maybeAddDuplicateTimestamp(rnd, scenario, tvList, nullLevel);
      memChunk.tvLists.add(tvList);
    } else {
      int split = 1 + rnd.nextInt(rows.size() - 1);
      boolean overlapping = rnd.nextBoolean();
      Source older = new Source(file, memChunkIndex, 0);
      Source newer = new Source(file, memChunkIndex, 1);
      for (int i = 0; i < rows.size(); i++) {
        boolean goesToNewer = i >= split || (overlapping && i >= split - 2 && rnd.nextBoolean());
        (goesToNewer ? newer : older).addRow(rows.get(i));
      }
      if (older.rows().isEmpty()) {
        older.addRow(rows.get(0));
      }
      if (newer.rows().isEmpty()) {
        newer.addRow(rows.get(rows.size() - 1));
      }
      maybeAddDuplicateTimestamp(rnd, scenario, older, nullLevel);
      maybeAddDuplicateTimestamp(rnd, scenario, newer, nullLevel);
      memChunk.tvLists.add(older);
      memChunk.tvLists.add(newer);
    }
    file.memChunks.add(memChunk);
  }

  /**
   * Occasionally appends a repeated timestamp with partial nulls inside a single aligned TVList.
   */
  private static void maybeAddDuplicateTimestamp(
      Random rnd, SeriesScanScenario scenario, Source tvList, int nullLevel) {
    if (!scenario.aligned() || tvList.rows().isEmpty() || rnd.nextInt(3) != 0) {
      return;
    }
    Row base = tvList.rows().get(rnd.nextInt(tvList.rows().size()));
    tvList.addRow(rewrittenRow(rnd, scenario, base, Math.max(2, nullLevel)));
  }

  private static List<Row> rowsOfDiskChunks(FileNode file) {
    List<Row> rows = new ArrayList<>();
    for (Source chunk : file.diskChunks) {
      rows.addAll(chunk.rows());
    }
    rows.sort((a, b) -> Long.compare(a.time, b.time));
    return rows;
  }

  private static Config config(SeriesScanScenario scenario) {
    return scenario.config;
  }

  public static List<Row> rowsOf(FileNode file) {
    List<Row> rows = new ArrayList<>();
    for (Source chunk : file.diskChunks) {
      rows.addAll(chunk.rows());
    }
    for (MemChunk memChunk : file.memChunks) {
      for (Source tvList : memChunk.tvLists) {
        rows.addAll(tvList.rows());
      }
    }
    rows.sort((a, b) -> Long.compare(a.time, b.time));
    return rows;
  }

  private static List<TimeRange> randomDeletionRanges(Random rnd, List<Row> rows) {
    List<TimeRange> ranges = new ArrayList<>();
    long start = Long.MAX_VALUE;
    long end = Long.MIN_VALUE;
    for (Row row : rows) {
      start = Math.min(start, row.time);
      end = Math.max(end, row.time);
    }
    int count = 1 + rnd.nextInt(2);
    for (int i = 0; i < count; i++) {
      switch (rnd.nextInt(4)) {
        case 0:
          ranges.add(new TimeRange(start, end));
          break;
        case 1:
          long a = rows.get(rnd.nextInt(rows.size())).time;
          long b = rows.get(rnd.nextInt(rows.size())).time;
          ranges.add(new TimeRange(Math.min(a, b), Math.max(a, b)));
          break;
        case 2:
          long point = rows.get(rnd.nextInt(rows.size())).time;
          ranges.add(new TimeRange(point, point));
          break;
        default:
          ranges.add(new TimeRange(start - 3, end + 3));
          break;
      }
    }
    return TimeRange.sortAndMerge(ranges);
  }

  /** Value-column deletions for aligned series: one list per column, many of them empty. */
  private static List<List<TimeRange>> randomValueDeletions(
      Random rnd, SeriesScanScenario scenario, List<Row> rows) {
    List<List<TimeRange>> result = new ArrayList<>();
    for (int c = 0; c < scenario.storedTypes.size(); c++) {
      result.add(rnd.nextInt(3) == 0 ? randomDeletionRanges(rnd, rows) : new ArrayList<>());
    }
    return result;
  }

  private static long randomTime(Random rnd, int domainEnd) {
    return rnd.nextInt(Math.max(1, domainEnd));
  }

  private static Filter randomTimeFilter(Random rnd, int domainEnd) {
    long a = randomTime(rnd, domainEnd);
    long b = a + rnd.nextInt(Math.max(1, domainEnd - (int) a));
    switch (rnd.nextInt(5)) {
      case 0:
        return TimeFilterApi.between(a, b);
      case 1:
        return TimeFilterApi.gtEq(a);
      case 2:
        return TimeFilterApi.ltEq(a);
      case 3:
        long c = Math.min(b + 1, domainEnd - 1);
        long d = Math.min(domainEnd - 1L, c + rnd.nextInt(Math.max(1, domainEnd - (int) c)));
        return FilterFactory.or(TimeFilterApi.between(a, a), TimeFilterApi.between(c, d));
      default:
        return FilterFactory.and(TimeFilterApi.between(0, domainEnd), TimeFilterApi.notEq(a));
    }
  }

  private static Filter randomValueFilter(Random rnd, SeriesScanScenario scenario) {
    int column = rnd.nextInt(scenario.columnCount());
    int nullPick = rnd.nextInt(10);
    if (nullPick == 0) {
      return ValueFilterApi.isNull(column);
    }
    if (nullPick == 1) {
      return ValueFilterApi.isNotNull(column);
    }
    TSDataType type = scenario.columnType(column);
    Object operand = randomValue(rnd, type);
    switch (type) {
      case INT32:
      case INT64:
      case FLOAT:
      case DOUBLE:
        switch (rnd.nextInt(6)) {
          case 0:
            return ValueFilterApi.gt(column, operand, type);
          case 1:
            return ValueFilterApi.gtEq(column, operand, type);
          case 2:
            return ValueFilterApi.lt(column, operand, type);
          case 3:
            return ValueFilterApi.ltEq(column, operand, type);
          case 4:
            return ValueFilterApi.notEq(column, operand, type);
          default:
            Object other = randomValue(rnd, type);
            @SuppressWarnings("unchecked")
            int cmp = ((Comparable<Object>) operand).compareTo(other);
            Object lower = cmp <= 0 ? operand : other;
            Object upper = cmp <= 0 ? other : operand;
            return ValueFilterApi.between(column, lower, upper, type);
        }
      default:
        return rnd.nextBoolean()
            ? ValueFilterApi.eq(column, operand, type)
            : ValueFilterApi.notEq(column, operand, type);
    }
  }

  private static Filter randomPushDownFilter(Random rnd, SeriesScanScenario scenario, int end) {
    Filter valueFilter = randomValueFilter(rnd, scenario);
    switch (rnd.nextInt(4)) {
      case 0:
        return valueFilter;
      case 1:
        return FilterFactory.and(valueFilter, TimeFilterApi.gtEq(randomTime(rnd, end)));
      case 2:
        return FilterFactory.or(valueFilter, TimeFilterApi.ltEq(randomTime(rnd, end)));
      default:
        return FilterFactory.and(valueFilter, randomValueFilter(rnd, scenario));
    }
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // hand-written scenarios
  /////////////////////////////////////////////////////////////////////////////////////////////////

  /** An empty scenario for a device storing the given sensors, all of which the scan reads. */
  public static SeriesScanScenario create(
      Model model, Ordering ordering, TSDataType... storedTypes) {
    List<Integer> queriedColumns = new ArrayList<>();
    for (int c = 0; c < storedTypes.length; c++) {
      queriedColumns.add(c);
    }
    return new SeriesScanScenario(
        model,
        ordering,
        Collections.unmodifiableList(Arrays.asList(storedTypes)),
        queriedColumns,
        new Config());
  }

  /** Narrows the scan to the given stored columns. */
  public void queryColumns(int... storedColumns) {
    queriedColumns.clear();
    for (int storedColumn : storedColumns) {
      queriedColumns.add(storedColumn);
    }
  }

  /**
   * Adds a file. {@code version} is the creation order of the file among those of the scenario: the
   * newer a file, the higher its version and its priority.
   */
  public FileNode addFile(boolean seq, boolean open, long version) {
    FileNode file = new FileNode(seq, open, version, 1000L * (version + 10), files.size());
    files.add(file);
    return file;
  }

  public static Row row(long time, Object... values) {
    return new Row(time, values);
  }

  public static List<Row> page(Row... rows) {
    return Arrays.asList(rows);
  }

  /** Adds an on-disk chunk to the file, with one page per argument. */
  public static Source addDiskChunk(FileNode file, List<Row>... pages) {
    Source chunk = new Source(file, -1, file.diskChunks.size());
    for (List<Row> page : pages) {
      chunk.startNewPage();
      page.forEach(chunk::addRow);
    }
    file.diskChunks.add(chunk);
    return chunk;
  }

  /**
   * Adds a memory table to the open file, holding one TVList per argument. Its value deletions
   * start out empty, one list per stored sensor.
   */
  public MemChunk addMemChunk(FileNode file, List<Row>... tvLists) {
    MemChunk memChunk = new MemChunk();
    for (List<Row> tvList : tvLists) {
      Source source = new Source(file, file.memChunks.size(), memChunk.tvLists.size());
      tvList.forEach(source::addRow);
      memChunk.tvLists.add(source);
    }
    memChunk.valueDeletions = noValueDeletions();
    file.memChunks.add(memChunk);
    return memChunk;
  }

  /**
   * Closed ranges given as start and end bounds: {@code ranges(1, 2, 5, 5)} is [1, 2] and [5, 5].
   */
  public static List<TimeRange> ranges(long... bounds) {
    List<TimeRange> ranges = new ArrayList<>();
    for (int i = 0; i + 1 < bounds.length; i += 2) {
      ranges.add(new TimeRange(bounds[i], bounds[i + 1]));
    }
    return TimeRange.sortAndMerge(ranges);
  }

  /** Value deletions for the stored sensors of a scenario, none at first. */
  public List<List<TimeRange>> noValueDeletions() {
    List<List<TimeRange>> result = new ArrayList<>();
    for (int c = 0; c < storedTypes.size(); c++) {
      result.add(new ArrayList<>());
    }
    return result;
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // oracle
  /////////////////////////////////////////////////////////////////////////////////////////////////

  /** All sources of the scenario, sorted from the lowest to the highest priority. */
  public List<Source> sourcesByPriority() {
    List<Source> sources = new ArrayList<>();
    for (FileNode file : files) {
      sources.addAll(file.diskChunks);
      for (MemChunk memChunk : file.memChunks) {
        sources.addAll(memChunk.tvLists);
      }
    }
    sources.sort(SeriesScanScenario::comparePriority);
    return sources;
  }

  /** Mirrors MergeReaderPriority: unordered beats sequence, then version, file, offset. */
  private static int comparePriority(Source a, Source b) {
    // !seq: an unordered file (seq == false) must sort after a sequence file
    int result = Boolean.compare(!a.file.seq, !b.file.seq);
    if (result != 0) {
      return result;
    }
    result = Long.compare(a.file.version, b.file.version);
    if (result != 0) {
      return result;
    }
    // Memory chunks are loaded through MemChunkLoader, whose "timestamp in file name" is MAX_VALUE,
    // so they outrank the flushed chunks of the same file.
    result =
        Long.compare(
            a.memChunkIndex < 0 ? a.file.fileTimestamp : Long.MAX_VALUE,
            b.memChunkIndex < 0 ? b.file.fileTimestamp : Long.MAX_VALUE);
    if (result != 0) {
      return result;
    }
    result = Integer.compare(a.memChunkIndex, b.memChunkIndex);
    if (result != 0) {
      return result;
    }
    return Integer.compare(a.rank, b.rank);
  }

  private static boolean contains(List<TimeRange> ranges, long time) {
    if (ranges == null) {
      return false;
    }
    for (TimeRange range : ranges) {
      if (range.contains(time)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Whether the row at {@code time} of {@code source} is hit by a deletion of the time column
   * (aligned) or of the series (non-aligned).
   */
  public boolean timeDeleted(Source source, long time) {
    if (source.memChunkIndex < 0) {
      return contains(source.file.timeDeletions, time);
    }
    // A deletion recorded for memory table i also applies to every older memory table.
    for (int i = source.memChunkIndex; i < source.file.memChunks.size(); i++) {
      if (contains(source.file.memChunks.get(i).timeDeletions, time)) {
        return true;
      }
    }
    return false;
  }

  /** Whether stored column {@code storedColumn} at {@code time} of {@code source} is deleted. */
  public boolean valueDeleted(Source source, int storedColumn, long time) {
    if (source.memChunkIndex < 0) {
      return source.file.valueDeletions.size() > storedColumn
          && contains(source.file.valueDeletions.get(storedColumn), time);
    }
    for (int i = source.memChunkIndex; i < source.file.memChunks.size(); i++) {
      List<List<TimeRange>> perColumn = source.file.memChunks.get(i).valueDeletions;
      if (perColumn.size() > storedColumn && contains(perColumn.get(storedColumn), time)) {
        return true;
      }
    }
    return false;
  }

  /** Rows of every source merged by priority, with the deletions applied, before any filter. */
  public TreeMap<Long, Object[]> mergedRows() {
    List<Source> sources = sourcesByPriority();
    TreeSet<Long> times = new TreeSet<>();
    for (Source source : sources) {
      for (Row row : source.rows()) {
        times.add(row.time);
      }
    }
    TreeMap<Long, Object[]> merged = new TreeMap<>();
    for (long time : times) {
      Object[] mergedRow = new Object[columnCount()];
      boolean exists = false;
      // ascending priority: a non-null value written by a newer source overrides an older one
      for (Source source : sources) {
        Row row = source.rowAt(time);
        if (row == null || timeDeleted(source, time)) {
          continue;
        }
        Object[] values = new Object[columnCount()];
        boolean hasValue = false;
        for (int column = 0; column < values.length; column++) {
          int storedColumn = queriedColumns.get(column);
          values[column] = row.values[storedColumn];
          if (values[column] != null && valueDeleted(source, storedColumn, time)) {
            values[column] = null;
          }
          hasValue |= values[column] != null;
        }
        // The tree model drops a row whose queried values are all null; the table model keeps it.
        if (aligned() && ignoreAllNullRows() && !hasValue) {
          continue;
        }
        exists = true;
        for (int column = 0; column < values.length; column++) {
          if (values[column] != null) {
            mergedRow[column] = values[column];
          }
        }
      }
      if (exists) {
        merged.put(time, mergedRow);
      }
    }
    return merged;
  }

  /** The rows a correct scan must return, in scan order. */
  public List<Row> expectedRows() {
    List<Row> rows = new ArrayList<>();
    for (Map.Entry<Long, Object[]> entry : mergedRows().entrySet()) {
      long time = entry.getKey();
      Object[] values = entry.getValue();
      if (globalTimeFilter != null && !globalTimeFilter.satisfyRow(time, null)) {
        continue;
      }
      if (pushDownFilter != null && !pushDownFilter.satisfyRow(time, values)) {
        continue;
      }
      rows.add(new Row(time, values));
    }
    if (!ordering.isAscending()) {
      Collections.reverse(rows);
    }
    if (offset > 0) {
      rows = new ArrayList<>(rows.subList((int) Math.min(offset, rows.size()), rows.size()));
    }
    if (limit > 0 && rows.size() > limit) {
      rows = new ArrayList<>(rows.subList(0, (int) limit));
    }
    return rows;
  }

  /** Human readable dump, used in failure messages. */
  public String describe() {
    StringBuilder sb = new StringBuilder();
    sb.append("model=").append(model).append(" order=").append(ordering);
    sb.append(" storedTypes=").append(storedTypes);
    sb.append(" queriedColumns=").append(queriedColumns).append('\n');
    for (FileNode file : files) {
      sb.append("  ").append(file.name());
      if (!file.timeDeletions.isEmpty()) {
        sb.append(" timeDel=").append(file.timeDeletions);
      }
      if (!file.valueDeletions.isEmpty()
          && file.valueDeletions.stream().anyMatch(range -> !range.isEmpty())) {
        sb.append(" valueDel=").append(file.valueDeletions);
      }
      sb.append('\n');
      for (Source chunk : file.diskChunks) {
        describeSource(sb, chunk);
      }
      for (MemChunk memChunk : file.memChunks) {
        if (!memChunk.timeDeletions.isEmpty()) {
          sb.append("    memDel(time)=").append(memChunk.timeDeletions).append('\n');
        }
        if (memChunk.valueDeletions.stream().anyMatch(range -> !range.isEmpty())) {
          sb.append("    memDel(value)=").append(memChunk.valueDeletions).append('\n');
        }
        for (Source tvList : memChunk.tvLists) {
          describeSource(sb, tvList);
        }
      }
    }
    sb.append("  globalTimeFilter=").append(globalTimeFilter).append('\n');
    sb.append("  pushDownFilter=").append(pushDownFilter).append('\n');
    sb.append("  offset=").append(offset).append(" limit=").append(limit).append('\n');
    sb.append("  config: smallPage=").append(config.smallPage);
    sb.append(" multipleMemChunks=").append(config.multipleMemChunks);
    sb.append(" flushedChunks=").append(config.flushedChunks);
    sb.append(" subsetSensors=").append(config.subsetSensors);
    sb.append(" seed=").append(seed).append('\n');
    return sb.toString();
  }

  private static void describeSource(StringBuilder sb, Source source) {
    sb.append("    ").append(source.kind()).append(" pages=");
    for (List<Row> page : source.pages) {
      sb.append(page).append(' ');
    }
    sb.append('\n');
  }
}
