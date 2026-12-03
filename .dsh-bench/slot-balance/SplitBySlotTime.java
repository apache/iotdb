/*
 * Local load-test tool.
 *
 * A source file that is already one database, one series slot, and time-increasing
 * per device is hardlinked. Any other source file is rewritten on aligned-chunk
 * boundaries. A chunk is never cut. Chunks are written with TsFileIOWriter.writeChunk
 * (Chunk), the same whole-chunk write the Load receiver uses.
 *
 * Work is split into piles first: a pile is one database and one time partition, and
 * piles are completely independent. Inside a pile one output TsFile is exactly one
 * series slot of that partition, so a slot is not packed with another slot. A chunk
 * belongs to the partition of its start time and a chunk is never cut, so a slot has one
 * output file per partition it has data in. A plan therefore only covers the files,
 * chunk marks and device order of one pile instead of every partition of a database.
 *
 * Inside a pile, source files are ordered as LSM levels by file start time. Devices in a
 * slot follow the device order of the source file that contains the most of those
 * devices, so most devices are read forward. A device is one contiguous chunk group and
 * its chunks stay in time order. A single-slot source whose chunks are already
 * time-ordered is hardlinked instead of rewritten.
 *
 * Different databases are not mixed. Every file of one database is placed on the
 * same node, so only that node loads the database and creates its DataRegions.
 *
 * The metadata of all source files is read first, on --scan-threads threads; files are
 * independent, so this is the only phase that scales with cores. --read-threads is how
 * many piles are written at once, and a pile keeps every slot file of the pile open
 * while it writes, so slots-per-pile * read-threads file handles are open at once.
 *
 * A finished file is not fsynced by default: with one file per slot the per-file fsync
 * costs more than the copy itself. Run `sync` before the LOAD, or pass fsync=true.
 *
 * Series slot uses BKDR, the same hash ConfigNode uses (default 1000 slots).
 */

import org.apache.iotdb.commons.partition.executor.SeriesPartitionExecutor;
import org.apache.iotdb.commons.partition.executor.hash.BKDRHashExecutor;
import org.apache.iotdb.commons.utils.TimePartitionUtils;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.header.ChunkHeader;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TableSchema;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.file.metadata.statistics.Statistics;
import org.apache.tsfile.read.TsFileDeviceIterator;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.read.reader.TsFileInput;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;
import org.apache.tsfile.write.writer.TsFileOutput;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.StandardOpenOption;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.stream.Stream;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class SplitBySlotTime {

  /** Matches DataNode target_compaction_file_size. A file may grow past this. */
  static final long DEFAULT_TARGET_BYTES = 2147483648L;

  /** Bytes held before one async spill. Device changes do not flush this buffer. */
  static final int DEFAULT_BATCH_BYTES = 16 * 1024 * 1024;

  /** One sequential read. Chunk headers and bodies are taken from this buffer. */
  private static final int READ_WINDOW = 32 * 1024 * 1024;

  /** Smaller window when several slot writers keep source files open. */
  private static final int DEVICE_WINDOW = 4 * 1024 * 1024;

  /** Per-slot buffer. One database keeps every slot file open, so this stays small. */
  private static final int SLOT_BATCH = 256 * 1024;

  /** Async writes kept in flight for one output file. */
  private static final int WRITE_AHEAD = 2;

  static final int DEFAULT_READ_THREADS =
      Math.max(2, Math.min(4, Runtime.getRuntime().availableProcessors()));

  /** Files scanned at once. The scan is CPU bound on metadata, so it scales with cores. */
  static final int DEFAULT_SCAN_THREADS =
      Math.max(2, Math.min(8, Runtime.getRuntime().availableProcessors()));

  /**
   * One output file per slot means one fsync per slot file, and that fsync dominates the run once
   * the files are small. Off by default: the caller runs {@code sync} before the LOAD instead.
   */
  private static boolean fsyncFiles = false;

  private static int databaseLevel = 1;
  private static int batchBytes = DEFAULT_BATCH_BYTES;
  private static int scanThreads = DEFAULT_SCAN_THREADS;

  /**
   * Reads source-file metadata for the scan and for the read plan. Metadata of one file is read
   * once by one thread, so the two phases can share one pool instead of the write threads reading
   * their database's files one after another.
   */
  private static ExecutorService metaPool = null;

  /** Merge mode: every source file is scanned into (database, slot, partition) parts, never kept. */
  private static boolean mergeMode = false;

  private static final class SlotInfo {
    long bytes;
    int devices;
    int chunks;
    final List<File> sources = new ArrayList<>();
    final Set<Long> times = new TreeSet<>();

    void addSource(File source) {
      if (sources.isEmpty() || sources.get(sources.size() - 1) != source) {
        sources.add(source);
      }
    }
  }

  private static final class FileInfo {
    String database;
    int slot = -1;
    boolean singleDatabase = true;
    boolean singleSlot = true;
    boolean timesIncrease = true;
  }

  private static final class Group {
    final String database;
    final List<Integer> slots = new ArrayList<>();

    /**
     * The time partition this output covers. One output file is one slot of one time partition,
     * so a pile is planned, written and verified on its own.
     */
    long timePartition = Long.MIN_VALUE;

    int start;
    int end;
    long bytes;
    int devices;
    int chunks;
    final Set<Long> times = new TreeSet<>();
    volatile Out writer;
    int writtenDevices;
    int writtenChunks;

    /** Merge mode: the whole pile is one output file, named <database>_p<partition>.tsfile. */
    boolean merged;

    Group(String database) {
      this.database = database;
    }

    void add(int slot, SlotInfo info) {
      if (slots.isEmpty()) {
        start = slot;
      }
      slots.add(slot);
      end = slot;
      bytes += info.bytes;
      devices += info.devices;
      chunks += info.chunks;
      times.addAll(info.times);
    }

    boolean contains(int slot) {
      return slot >= start && slot <= end;
    }

    /** File name of this pile output: database, slot and, if set, the time partition. */
    String fileName() {
      if (merged) {
        return database + "_p" + timePartition + ".tsfile";
      }
      String name = start == end ? database + "_s" + start : database + "_s" + start + "-" + end;
      if (timePartition != Long.MIN_VALUE) {
        name += "_p" + timePartition;
      }
      return name + ".tsfile";
    }
  }

  private static final class Out {
    final File temp;
    final File done;
    final TsFileIOWriter writer;
    final BatchOutput batch;
    int devices;
    int chunks;

    Out(File temp, File done, TsFileIOWriter writer, BatchOutput batch) {
      this.temp = temp;
      this.done = done;
      this.writer = writer;
      this.batch = batch;
    }
  }

  /** A source file that is already one database and one slot. It is hardlinked. */
  private static final class Kept {
    final File source;
    final String database;
    final int slot;
    final long bytes;
    final int devices;
    final int chunks;
    final Set<Long> times;

    Kept(File source, String database, int slot, long bytes, int devices, int chunks, Set<Long> times) {
      this.source = source;
      this.database = database;
      this.slot = slot;
      this.bytes = bytes;
      this.devices = devices;
      this.chunks = chunks;
      this.times = times;
    }
  }

  private static final class Placed {
    String database;
    int start;
    int end;
    int slotCount;
    int devices;
    int chunks;
    long bytes;
    boolean kept;
    String timeLabel;
    File file;
  }

  public static void main(String[] args) throws Exception {
    if (args.length == 0) {
      usage();
      return;
    }
    String command = args[0];
    if ("split".equals(command)) {
      split(args);
    } else if ("verify".equals(command)) {
      verify(args);
    } else {
      usage();
      System.exit(2);
    }
  }

  private static void usage() {
    System.out.println(
        "用法:\n"
            + "  java -cp <jars> SplitBySlotTime split <输入目录> <输出目录> [槽位数=1000] [机器数=3] [目标字节=2147483648] [攒批字节=16777216] [读线程="
            + DEFAULT_READ_THREADS
            + "] [扫描线程="
            + DEFAULT_SCAN_THREADS
            + "] [fsync=true|false]\n"
            + "  java -cp <jars> SplitBySlotTime verify <输出目录> [槽位数=1000]\n"
            + "已经是同一个槽的源文件不拆，直接链接。\n"
            + "先按库和时间分区分堆：一堆是一个库的一个时间分区，堆之间完全独立，可以同时拆。\n"
            + "一堆里再按槽拆，一个生成文件只有一个槽、一个时间分区。\n"
            + "Plan 只覆盖一堆：文件、Chunk 标记、Device 顺序都只算这一堆的，不会把整库的\n"
            + "所有分区都装进一个计划。\n"
            + "多个库可以同时读。扫描阶段按文件并行，默认可用的核数，最多 8 个线程。\n"
            + "文件结束落盘后才把里面的槽记下来，已完成的记在 <输出目录>/_build/slots-done.tsv，再次运行会跳过。\n"
            + "Device 的先后不要求一致，每个 Device 里的 Chunk 按时间递增，且在一个文件里连续。\n"
            + "默认不逐个文件 fsync，几千个槽文件时这一步会占掉大半时间；用前先跑 sync。fsync=true 恢复每个文件落盘。\n"
            + "不同的库不混在一个文件里。同一个库的全部分文件放在同一台机器。\n"
            + "输出: <输出目录>/nodeK/<database>/<database>_s<槽>_p<时间分区>.tsfile\n"
            + "不拆的原文件: <database>_s<槽>_k<序号>.tsfile\n"
            + "耗时写到 <输出目录>/timing.txt。");
  }

  private static void split(String[] args) throws Exception {
    if (args.length < 3) {
      usage();
      System.exit(2);
    }
    File input = new File(args[1]);
    File output = new File(args[2]);
    int slotNum = args.length > 3 ? Integer.parseInt(args[3]) : 1000;
    int nodeCount = args.length > 4 ? Integer.parseInt(args[4]) : 3;
    long targetBytes = args.length > 5 ? Long.parseLong(args[5]) : DEFAULT_TARGET_BYTES;
    int batch = args.length > 6 ? Integer.parseInt(args[6]) : DEFAULT_BATCH_BYTES;
    int readThreads = args.length > 7 ? Integer.parseInt(args[7]) : DEFAULT_READ_THREADS;
    int scanThreadCount = args.length > 8 ? Integer.parseInt(args[8]) : DEFAULT_SCAN_THREADS;
    boolean fsync = args.length > 9 && Boolean.parseBoolean(args[9]);
    if (!input.isDirectory()) {
      throw new IllegalArgumentException("输入目录不存在: " + input);
    }
    if (slotNum <= 0
        || nodeCount <= 0
        || targetBytes <= 0
        || batch <= 0
        || readThreads <= 0
        || scanThreadCount <= 0) {
      throw new IllegalArgumentException("槽位数、机器数、目标字节、攒批字节、读线程、扫描线程必须大于 0");
    }
    TimePartitionUtils.setTimePartitionInterval(604800000L);
    TimePartitionUtils.setTimePartitionOrigin(0L);
    splitIntoPiles(
        input,
        output,
        new BKDRHashExecutor(slotNum),
        slotNum,
        nodeCount,
        targetBytes,
        1,
        "BKDR",
        604800000L,
        0L,
        batch,
        readThreads,
        scanThreadCount,
        fsync);
  }

  /**
   * Packs whole databases into {@code nodeCount} piles, balancing the total TsFile bytes of every
   * pile. A database is never split across piles; the tool only links (or copies) the original
   * files, so it never re-encodes a TsFile and never touches the TableSchema.
   *
   * <p>Typical use: the databases already live under one directory, each database is one pile, and
   * every node loads the databases assigned to it with the LOAD affinity attribute.
   */
  static void packByDatabase(
      File input, File output, int nodeCount, boolean copyFiles, boolean dryRun) throws IOException {
    if (!input.isDirectory()) {
      throw new IllegalArgumentException("输入目录不存在: " + input);
    }
    if (nodeCount <= 0) {
      throw new IllegalArgumentException("机器数必须大于 0");
    }

    // One pile per database directory; a directory that is not a database is ignored.
    final List<DatabasePile> piles = new ArrayList<>();
    final File[] children = input.listFiles(File::isDirectory);
    if (children != null) {
      for (File child : children) {
        final DatabasePile pile = DatabasePile.of(child);
        if (pile.fileCount > 0) {
          piles.add(pile);
        }
      }
    }
    if (piles.isEmpty()) {
      throw new IllegalArgumentException("输入目录下没有按库组织的子目录（或没有 *.tsfile）: " + input);
    }
    piles.sort(Comparator.comparingLong((DatabasePile p) -> p.bytes).reversed());

    // LPT: the largest database goes to the currently lightest node.
    final long[] load = new long[nodeCount];
    final List<List<DatabasePile>> assign = new ArrayList<>(nodeCount);
    for (int i = 0; i < nodeCount; i++) {
      assign.add(new ArrayList<>());
    }
    for (DatabasePile pile : piles) {
      int target = 0;
      for (int i = 1; i < nodeCount; i++) {
        if (load[i] < load[target]) {
          target = i;
        }
      }
      assign.get(target).add(pile);
      load[target] += pile.bytes;
    }
    // A few swap passes: never increase the maximum pile.
    for (int pass = 0; pass < 200; pass++) {
      boolean improved = false;
      for (int a = 0; a < nodeCount; a++) {
        for (int b = a + 1; b < nodeCount; b++) {
          for (DatabasePile pa : new ArrayList<>(assign.get(a))) {
            for (DatabasePile pb : new ArrayList<>(assign.get(b))) {
              final long newA = load[a] - pa.bytes + pb.bytes;
              final long newB = load[b] - pb.bytes + pa.bytes;
              if (Math.max(newA, newB) < Math.max(load[a], load[b])) {
                assign.get(a).remove(pa);
                assign.get(b).remove(pb);
                assign.get(a).add(pb);
                assign.get(b).add(pa);
                load[a] = newA;
                load[b] = newB;
                improved = true;
              }
            }
          }
        }
      }
      if (!improved) {
        break;
      }
    }

    long totalBytes = 0;
    long totalFiles = 0;
    for (DatabasePile pile : piles) {
      totalBytes += pile.bytes;
      totalFiles += pile.fileCount;
    }
    final long min = Arrays.stream(load).min().orElse(0);
    final long max = Arrays.stream(load).max().orElse(0);
    System.out.printf(
        "计划 库=%d 文件=%d 字节=%d 每台平均=%d 最大=%d 最小=%d 超下限=%.1f%%%n",
        piles.size(),
        totalFiles,
        totalBytes,
        totalBytes / nodeCount,
        max,
        min,
        max == 0 ? 0.0 : (100.0 * (max - Math.ceil((double) totalBytes / nodeCount)) / max));
    for (int i = 0; i < nodeCount; i++) {
      final StringBuilder databases = new StringBuilder();
      for (DatabasePile pile : assign.get(i)) {
        databases.append(pile.name).append(' ');
      }
      System.out.printf(
          "node%d 库=%d 文件=%d 字节=%d %s%n",
          i + 1,
          assign.get(i).size(),
          assign.get(i).stream().mapToLong(p -> p.fileCount).sum(),
          load[i],
          databases.toString().trim());
    }
    if (dryRun) {
      return;
    }

    // Materialize: nodeK/<database>/<relative path>, hard links by default (same file system),
    // copies with --copy. Existing links are left untouched, so the tool is idempotent.
    final File[] nodeDirs = new File[nodeCount];
    for (int i = 0; i < nodeCount; i++) {
      nodeDirs[i] = new File(output, "node" + (i + 1));
      Files.createDirectories(nodeDirs[i].toPath());
    }
    final StringBuilder manifest = new StringBuilder("database\tfiles\tbytes\tnode\n");
    for (int i = 0; i < nodeCount; i++) {
      for (DatabasePile pile : assign.get(i)) {
        final Path dest = nodeDirs[i].toPath().resolve(pile.name);
        final Path src = pile.dir.toPath();
        for (Path file : pile.files) {
          final Path target = dest.resolve(src.relativize(file));
          Files.createDirectories(target.getParent());
          if (Files.exists(target)) {
            continue;
          }
          if (copyFiles) {
            Files.copy(file, target);
          } else {
            try {
              Files.createLink(target, file);
            } catch (IOException e) {
              // Cross-device or unsupported: fall back to a copy.
              Files.copy(file, target);
            }
          }
        }
        manifest
            .append(pile.name)
            .append('\t')
            .append(pile.fileCount)
            .append('\t')
            .append(pile.bytes)
            .append('\t')
            .append(i + 1)
            .append('\n');
      }
    }
    Files.write(
        new File(output, "manifest.tsv").toPath(),
        manifest.toString().getBytes(StandardCharsets.UTF_8));
    final StringBuilder plan = new StringBuilder();
    plan.append("input=").append(input.getAbsolutePath()).append('\n');
    plan.append("nodes=").append(nodeCount).append('\n');
    plan.append("databases=").append(piles.size()).append('\n');
    plan.append("files=").append(totalFiles).append('\n');
    plan.append("bytes=").append(totalBytes).append('\n');
    for (int i = 0; i < nodeCount; i++) {
      plan.append("node")
          .append(i + 1)
          .append("_bytes=")
          .append(load[i])
          .append('\n');
    }
    Files.write(
        new File(output, "plan.txt").toPath(), plan.toString().getBytes(StandardCharsets.UTF_8));
    System.out.println("分库目录 " + output.getAbsolutePath());
  }

  /** One database directory and the TsFiles it owns. */
  static final class DatabasePile {
    final String name;
    final File dir;
    final List<Path> files = new ArrayList<>();
    long bytes;
    long fileCount;

    private DatabasePile(File dir) {
      this.dir = dir;
      this.name = dir.getName();
    }

    static DatabasePile of(File dir) throws IOException {
      final DatabasePile pile = new DatabasePile(dir);
      try (Stream<Path> walk = Files.walk(dir.toPath())) {
        walk.filter(p -> p.toString().endsWith(".tsfile"))
            .forEach(
                p -> {
                  try {
                    pile.files.add(p);
                    pile.bytes += Files.size(p);
                    pile.fileCount++;
                  } catch (IOException e) {
                    throw new UncheckedIOException(e);
                  }
                });
      }
      return pile;
    }
  }

  /**
   * Merges the source TsFiles of one database and one time partition into a single TsFile.
   *
   * <p>The chunk bytes are copied verbatim (no decode / re-encode), which is the sequential case:
   * every device's chunks must be time-ascending across the source files. A device with
   * overlapping chunks is rejected, because that needs the disordered merge of the IoTDB
   * compaction path instead of a plain concatenation.
   */
  static void mergeIntoPiles(
      File input,
      File output,
      SeriesPartitionExecutor hasher,
      int slotNum,
      int level,
      String hashName,
      long timeInterval,
      long timeOrigin,
      int configuredBatchBytes,
      int readThreads,
      int configuredScanThreads,
      boolean configuredFsyncFiles)
      throws Exception {
    if (!input.isDirectory()) {
      throw new IllegalArgumentException("输入目录不存在: " + input);
    }
    if (slotNum <= 0
        || level < 0
        || configuredBatchBytes <= 0
        || readThreads <= 0
        || configuredScanThreads <= 0) {
      throw new IllegalArgumentException("槽位数、层级、攒批字节、读线程、扫描线程必须大于 0");
    }
    databaseLevel = level;
    batchBytes = configuredBatchBytes;
    scanThreads = configuredScanThreads;
    fsyncFiles = configuredFsyncFiles;
    TimePartitionUtils.setTimePartitionInterval(timeInterval);
    TimePartitionUtils.setTimePartitionOrigin(timeOrigin);
    mergeMode = true;
    Files.createDirectories(output.toPath());
    metaPool =
        Executors.newFixedThreadPool(
            Math.max(1, scanThreads),
            runnable -> {
              Thread thread = new Thread(runnable, "slot-meta");
              thread.setDaemon(true);
              return thread;
            });
    List<File> sources = new ArrayList<>();
    collectTsFiles(input, output, sources);
    if (sources.isEmpty()) {
      throw new IllegalArgumentException("输入目录下没有 *.tsfile: " + input);
    }
    Map<String, Map<Integer, SlotInfo>> byDatabase = new HashMap<>();
    Map<String, Map<Long, Set<File>>> pileFiles = new HashMap<>();
    List<Kept> kept = new ArrayList<>();
    long origin = System.nanoTime();
    scan(input, sources, hasher, byDatabase, pileFiles, kept);
    long scanned = System.nanoTime();
    System.out.printf(
        "扫描 %ss 库=%d 文件=%d 分区间隔=%d%n",
        seconds(scanned - origin), byDatabase.size(), sources.size(), timeInterval);
    Map<String, Map<Long, List<Group>>> piles = planPiles(byDatabase);
    List<Pile> pending = new ArrayList<>();
    for (Map.Entry<String, Map<Long, List<Group>>> dbEntry : piles.entrySet()) {
      for (Map.Entry<Long, List<Group>> partEntry : dbEntry.getValue().entrySet()) {
        pending.add(
            new Pile(
                dbEntry.getKey(),
                partEntry.getKey(),
                partEntry.getValue(),
                new ArrayList<>(pileFiles.get(dbEntry.getKey()).get(partEntry.getKey()))));
      }
    }
    int pileCount = pending.size();
    // Piles are independent (one output file each), so they are merged in parallel.
    int threads = Math.max(1, Math.min(readThreads, pending.size()));
    ExecutorService pool =
        Executors.newFixedThreadPool(
            threads,
            runnable -> {
              Thread thread = new Thread(runnable, "merge-pile");
              thread.setDaemon(true);
              return thread;
            });
    ExecutorCompletionService<Void> completion = new ExecutorCompletionService<>(pool);
    try {
      for (Pile pile : pending) {
        completion.submit(
            () -> {
              writeMergedPile(input, output, hasher, pile);
              return null;
            });
      }
      for (int finished = 0; finished < pending.size(); finished++) {
        completion.take().get();
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException(interrupted);
    } catch (ExecutionException failure) {
      Throwable cause = failure.getCause() == null ? failure : failure.getCause();
      if (cause instanceof IOException) {
        throw (IOException) cause;
      }
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      throw new IOException(cause);
    } finally {
      pool.shutdownNow();
      metaPool.shutdownNow();
    }
    // Move the sealed files out of the _build staging directory next to the output root.
    File build = new File(output, "_build");
    File[] builtDatabases = build.listFiles(File::isDirectory);
    if (builtDatabases != null) {
      for (File builtDatabase : builtDatabases) {
        File targetDir = new File(output, builtDatabase.getName());
        Files.createDirectories(targetDir.toPath());
        File[] built = builtDatabase.listFiles((dir, name) -> name.endsWith(".tsfile"));
        if (built != null) {
          for (File file : built) {
            Files.move(
                file.toPath(),
                new File(targetDir, file.getName()).toPath(),
                java.nio.file.StandardCopyOption.REPLACE_EXISTING);
          }
        }
        Files.deleteIfExists(builtDatabase.toPath());
      }
      Files.deleteIfExists(build.toPath());
    }
    System.out.printf("合并完成 堆=%d 输出目录=%s 耗时=%ss%n", pileCount, output, seconds(System.nanoTime() - scanned));
  }

  /** Writes one database + one time partition pile as one TsFile, copying chunks verbatim. */
  private static void writeMergedPile(
      File input, File output, SeriesPartitionExecutor hasher, Pile pile) throws IOException {
    Set<Integer> wanted = new HashSet<>();
    for (Group group : pile.groups) {
      wanted.addAll(group.slots);
    }
    ReadPlan plan = planPile(input, hasher, pile.database, pile.timePartition, pile.files, wanted);
    Map<IDeviceID, List<ChunkMark>> byDevice = new LinkedHashMap<>();
    for (SourceSlice slice : plan.files) {
      for (ChunkMark mark : slice.marks) {
        byDevice.computeIfAbsent(mark.device, key -> new ArrayList<>()).add(mark);
      }
    }
    List<IDeviceID> ordered = sequentialDevices(new ArrayList<>(byDevice.keySet()), byDevice);
    Group out = new Group(pile.database);
    out.timePartition = pile.timePartition;
    out.merged = true;
    out.start = 0;
    out.end = 0;
    Out writer =
        openWriter(
            output,
            out,
            SLOT_BATCH,
            false,
            mergedTableSchemas(plan));
    BulkInput[] inputs = new BulkInput[plan.files.size()];
    try {
      for (int index = 0; index < plan.files.size(); index++) {
        SourceSlice slice = plan.files.get(index);
        FileChannel channel = FileChannel.open(slice.file.toPath(), StandardOpenOption.READ);
        inputs[index] =
            new BulkInput(channel, channel.size(), slice.file.getAbsolutePath(), DEVICE_WINDOW);
      }
      for (IDeviceID device : ordered) {
        writer.writer.startChunkGroup(device);
        long lastEnd = Long.MIN_VALUE;
        boolean seen = false;
        for (ChunkMark mark : byDevice.get(device)) {
          if (mark.end < mark.start || (seen && mark.start <= lastEnd)) {
            throw new IOException(
                "数据存在乱序(同设备 chunk 时间重叠)，顺序合并无法处理，需要 IoTDB compaction 的乱序合并路径: "
                    + pile.database
                    + " 分区="
                    + pile.timePartition
                    + " 设备="
                    + device);
          }
          SourceSlice slice = plan.files.get(mark.fileIndex);
          writeAlignedNow(
              inputs[mark.fileIndex],
              mark.aligned,
              slice.fieldsByTable.get(tableName(device)),
              writer);
          lastEnd = mark.end;
          seen = true;
          mark.aligned = null;
        }
        writer.writer.endChunkGroup();
      }
      if (writer.chunks == 0) {
        throw new IOException("合并文件没有数据: " + out.fileName());
      }
      writer.writer.endFile();
      writer.writer.close();
      Files.move(writer.temp.toPath(), writer.done.toPath(),
          java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    } finally {
      for (BulkInput in : inputs) {
        if (in != null) {
          in.close();
        }
      }
    }
  }

  static void splitIntoPiles(
      File input,
      File output,
      SeriesPartitionExecutor hasher,
      int slotNum,
      int nodeCount,
      long targetBytes,
      int level,
      String hashName,
      long timeInterval,
      long timeOrigin,
      int configuredBatchBytes,
      int readThreads,
      int configuredScanThreads,
      boolean configuredFsyncFiles)
      throws Exception {
    if (!input.isDirectory()) {
      throw new IllegalArgumentException("输入目录不存在: " + input);
    }
    if (slotNum <= 0
        || nodeCount <= 0
        || targetBytes <= 0
        || level < 0
        || configuredBatchBytes <= 0
        || readThreads <= 0
        || configuredScanThreads <= 0) {
      throw new IllegalArgumentException(
          "槽位数、机器数、目标字节、攒批字节、读线程、扫描线程必须大于 0");
    }
    databaseLevel = level;
    batchBytes = configuredBatchBytes;
    scanThreads = configuredScanThreads;
    fsyncFiles = configuredFsyncFiles;
    TimePartitionUtils.setTimePartitionInterval(timeInterval);
    TimePartitionUtils.setTimePartitionOrigin(timeOrigin);
    mergeMode = false;
    String progressHeader =
        progressHeader(hashName, slotNum, targetBytes, timeInterval, timeOrigin, level);
    boolean resume = prepareOutput(output, nodeCount, progressHeader);
    List<File> sources = new ArrayList<>();
    collectTsFiles(input, output, sources);
    if (sources.isEmpty()) {
      throw new IllegalArgumentException("输入目录下没有 *.tsfile: " + input);
    }
    sources.sort(Comparator.comparing(File::getAbsolutePath));
    Files.createDirectories(output.toPath());

    Instant started = Instant.now();
    long origin = System.nanoTime();
    System.out.printf(
        "开始 %s 哈希=%s 文件=%d 槽位数=%d 机器=%d 目标字节=%d 攒批字节=%d 读线程=%d 扫描线程=%d 逐文件fsync=%s 时间间隔=%d 续跑=%s%n",
        started,
        hashName,
        sources.size(),
        slotNum,
        nodeCount,
        targetBytes,
        batchBytes,
        readThreads,
        scanThreads,
        fsyncFiles,
        timeInterval,
        resume);

    Map<String, Map<Integer, SlotInfo>> byDatabase = new HashMap<>();
    // database -> time partition -> the source files that hold chunks of that partition
    Map<String, Map<Long, Set<File>>> pileFiles = new HashMap<>();
    List<Kept> kept = new ArrayList<>();
    metaPool =
        Executors.newFixedThreadPool(
            Math.max(1, scanThreads),
            runnable -> {
              Thread thread = new Thread(runnable, "slot-meta");
              thread.setDaemon(true);
              return thread;
            });
    List<Placed> placed;
    long scanned;
    long planned;
    int pileCount = 0;
    int groupCount = 0;
    int expectedFiles = 0;
    try {
      scan(input, sources, hasher, byDatabase, pileFiles, kept);
      scanned = System.nanoTime();
      System.out.printf(
          "扫描 %ss 库=%d 原文件不拆=%d%n",
          seconds(scanned - origin), byDatabase.size(), kept.size());

      Map<String, Map<Long, List<Group>>> piles = planPiles(byDatabase);
      for (Map<Long, List<Group>> databasePiles : piles.values()) {
        pileCount += databasePiles.size();
        for (List<Group> groups : databasePiles.values()) {
          groupCount += groups.size();
        }
      }
      planned = System.nanoTime();
      expectedFiles = groupCount + kept.size();
      System.out.printf(
          "计划 %ss 分堆=%d 期望文件=%d（槽×分区 %d + 原文件保留 %d）读线程=%d%n",
          seconds(planned - scanned),
          pileCount,
          expectedFiles,
          groupCount,
          kept.size(),
          readThreads);

      placed =
          writeGroups(
              input,
              output,
              hasher,
              byDatabase,
              piles,
              pileFiles,
              kept,
              progressHeader,
              readThreads);
    } finally {
      metaPool.shutdownNow();
    }
    long written = System.nanoTime();
    long writtenBytes = 0L;
    long maxFileBytes = 0L;
    long minFileBytes = Long.MAX_VALUE;
    int filesOverTarget = 0;
    long[] sizes = new long[placed.size()];
    for (int i = 0; i < placed.size(); i++) {
      Placed item = placed.get(i);
      writtenBytes += item.bytes;
      maxFileBytes = Math.max(maxFileBytes, item.bytes);
      minFileBytes = Math.min(minFileBytes, item.bytes);
      sizes[i] = item.bytes;
      if (item.bytes > targetBytes) {
        filesOverTarget++;
      }
    }
    java.util.Arrays.sort(sizes);
    long medianFileBytes = sizes.length == 0 ? 0L : sizes[sizes.length / 2];
    if (sizes.length == 0) {
      minFileBytes = 0L;
    }
    double writeSeconds = (written - planned) / 1_000_000_000.0;
    System.out.printf(
        "写入 %ss 文件=%d 大小KB min=%d 中位=%d max=%d%n",
        seconds(written - planned),
        placed.size(),
        minFileBytes / 1024,
        medianFileBytes / 1024,
        maxFileBytes / 1024);
    if (placed.size() != expectedFiles) {
      // One file per (slot, time partition) pair plus the hardlinked sources: any other count means
      // a pair was written twice or a slot was packed with another slot.
      System.out.printf(
          "注意：实际文件=%d 与期望=%d 不一致，说明有槽/分区被重复写出或合并%n",
          placed.size(), expectedFiles);
    }
    if (filesOverTarget > 0) {
      System.out.printf(
          "有 %d 个文件大于目标字节 %d，最大 %d。一个槽不切开，所以大槽的文件就会超过目标%n",
          filesOverTarget, targetBytes, maxFileBytes);
    }

    StringBuilder manifestBody = new StringBuilder();
    manifestBody.append(
        "node\tdatabase\tslot_start\tslot_end\tslot_count\tdevices\tchunks\tbytes\tkept\ttime_partitions\tpath\n");
    placeOnNodes(output, placed, nodeCount, manifestBody);
    relocateProgress(output, progressHeader);
    long placedAt = System.nanoTime();
    Files.writeString(new File(output, "manifest.tsv").toPath(), manifestBody.toString());
    Instant finished = Instant.now();
    String timing =
        "start "
            + started
            + "\n"
            + "end "
            + finished
            + "\n"
            + "scan_s "
            + seconds(scanned - origin)
            + "\n"
            + "plan_s "
            + seconds(planned - scanned)
            + "\n"
            + "write_s "
            + seconds(written - planned)
            + "\n"
            + "place_s "
            + seconds(placedAt - written)
            + "\n"
            + "total_s "
            + seconds(placedAt - origin)
            + "\n"
            + "piles "
            + pileCount
            + "\n"
            + "slot_partition_pairs "
            + groupCount
            + "\n"
            + "expected_files "
            + expectedFiles
            + "\n"
            + "files "
            + placed.size()
            + "\n"
            + "bytes "
            + writtenBytes
            + "\n"
            + "min_file_bytes "
            + minFileBytes
            + "\n"
            + "median_file_bytes "
            + medianFileBytes
            + "\n"
            + "max_file_bytes "
            + maxFileBytes
            + "\n"
            + "files_over_target "
            + filesOverTarget
            + "\n"
            + "write_mb_s "
            + String.format("%.1f", writeSeconds <= 0 ? 0.0 : writtenBytes / 1_000_000.0 / writeSeconds)
            + "\n"
            + "kept "
            + kept.size()
            + "\n"
            + "scan_threads "
            + scanThreads
            + "\n"
            + "fsync "
            + fsyncFiles
            + "\n"
            + "read_threads "
            + readThreads
            + "\n"
            + "batch_bytes "
            + batchBytes
            + "\n"
            + "target_bytes "
            + targetBytes
            + "\n"
            + "hash "
            + hashName
            + "\n"
            + "slots "
            + slotNum
            + "\n"
            + "nodes "
            + nodeCount
            + "\n"
            + "time_interval "
            + timeInterval
            + "\n"
            + "time_origin "
            + timeOrigin
            + "\n"
            + "database_level "
            + level
            + "\n";
    Files.writeString(new File(output, "timing.txt").toPath(), timing);
    System.out.print(timing);
    System.out.printf("manifest %s%n", new File(output, "manifest.tsv").getAbsolutePath());
  }

  /** Per-slot share of one source file. Bytes are attributed by the chunk count of the slot. */
  private static final class SlotPart {
    final File source;
    final String database;
    final int slot;
    final long bytes;
    final int devices;
    final int chunks;
    final Set<Long> times;

    SlotPart(
        File source,
        String database,
        int slot,
        long bytes,
        int devices,
        int chunks,
        Set<Long> times) {
      this.source = source;
      this.database = database;
      this.slot = slot;
      this.bytes = bytes;
      this.devices = devices;
      this.chunks = chunks;
      this.times = times;
    }
  }

  /** One source file's metadata. Read on a scan thread, merged in file order afterwards. */
  private static final class FileScan {
    final FileInfo fileInfo;
    final Kept kept;
    final List<SlotPart> parts;
    final String log;

    FileScan(FileInfo fileInfo, Kept kept, List<SlotPart> parts, String log) {
      this.fileInfo = fileInfo;
      this.kept = kept;
      this.parts = parts;
      this.log = log;
    }
  }

  /**
   * Reads every source file's metadata. Files are independent, so they are read on {@code
   * scanThreads} threads and merged in the order the files were listed, which keeps the byte
   * attribution and the log the same as a single-threaded scan.
   */
  private static void scan(
      File input,
      List<File> sources,
      SeriesPartitionExecutor hasher,
      Map<String, Map<Integer, SlotInfo>> byDatabase,
      Map<String, Map<Long, Set<File>>> pileFiles,
      List<Kept> kept)
      throws IOException {
    if (sources.isEmpty()) {
      return;
    }
    List<Future<FileScan>> pending = new ArrayList<>(sources.size());
    for (File source : sources) {
      pending.add(metaPool.submit(() -> scanFile(input, source, hasher)));
    }
    for (Future<FileScan> future : pending) {
      FileScan result = await(future);
      System.out.print(result.log);
      if (result.kept != null) {
        kept.add(result.kept);
        continue;
      }
      for (SlotPart part : result.parts) {
        SlotInfo info =
            byDatabase
                .computeIfAbsent(part.database, key -> new HashMap<>())
                .computeIfAbsent(part.slot, key -> new SlotInfo());
        info.bytes += part.bytes;
        info.devices += part.devices;
        info.chunks += part.chunks;
        info.addSource(part.source);
        if (part.times != null) {
          info.times.addAll(part.times);
          for (long timePartition : part.times) {
            pileFiles
                .computeIfAbsent(part.database, key -> new TreeMap<>())
                .computeIfAbsent(timePartition, key -> new java.util.LinkedHashSet<>())
                .add(part.source);
          }
        }
      }
    }
  }

  /** Waits for one metadata job. The cause is rethrown so the caller reports the real failure. */
  private static <T> T await(Future<T> future) throws IOException {
    try {
      return future.get();
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException(interrupted);
    } catch (ExecutionException failure) {
      Throwable cause = failure.getCause() == null ? failure : failure.getCause();
      if (cause instanceof IOException) {
        throw (IOException) cause;
      }
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw new IOException(cause);
    }
  }

  private static FileScan scanFile(File input, File source, SeriesPartitionExecutor hasher)
      throws IOException {
    FileInfo fileInfo = new FileInfo();
    Map<String, Map<Integer, int[]>> local = new HashMap<>();
    Map<String, Map<Integer, Set<Long>>> localTimes = new HashMap<>();
    int totalChunks = 0;
    try (TsFileSequenceReader reader = new TsFileSequenceReader(source.getAbsolutePath())) {
      boolean table = !reader.getTableSchemaMap().isEmpty();
      String tableDatabase = table ? tableDatabase(input, source) : null;
      TsFileDeviceIterator deviceIterator = reader.getAllDevicesIteratorWithIsAligned();
      while (deviceIterator.hasNext()) {
        IDeviceID device = deviceIterator.next().getLeft();
        List<AbstractAlignedChunkMetadata> chunks =
            reader.getAlignedChunkMetadataByMetadataIndexNode(
                device, deviceIterator.getFirstMeasurementNodeOfCurrentDevice(), false);
        if (chunks == null || chunks.isEmpty()) {
          throw new IOException("只支持对齐序列，设备没有对齐 chunk: " + device);
        }
        String databaseName = table ? tableDatabase : treeDatabase(device);
        int slot = hasher.getSeriesPartitionSlot(device).getSlotId();
        if (fileInfo.database == null) {
          fileInfo.database = databaseName;
          fileInfo.slot = slot;
        } else {
          if (!fileInfo.database.equals(databaseName)) {
            fileInfo.singleDatabase = false;
          }
          if (fileInfo.slot != slot) {
            fileInfo.singleSlot = false;
          }
        }
        int[] counts =
            local
                .computeIfAbsent(databaseName, key -> new HashMap<>())
                .computeIfAbsent(slot, key -> new int[2]);
        counts[0]++;
        counts[1] += chunks.size();
        totalChunks += chunks.size();
        // The chunk metadata already carries the time range that used to be read again from the
        // timeseries metadata of every device.
        Set<Long> deviceTimes =
            localTimes
                .computeIfAbsent(databaseName, key -> new HashMap<>())
                .computeIfAbsent(slot, key -> new TreeSet<>());
        for (AbstractAlignedChunkMetadata chunk : chunks) {
          IChunkMetadata time = chunk.getTimeChunkMetadata();
          if (time == null) {
            continue;
          }
          // Only the start decides the pile, the same rule readMetadata filters by.
          deviceTimes.add(TimePartitionUtils.getTimePartitionId(time.getStartTime()));
        }
        if (!chunkTimesIncrease(chunks)) {
          fileInfo.timesIncrease = false;
        }
      }
    }
    long fileBytes = source.length();
    if (fileInfo.database == null) {
      throw new IOException("文件没有设备: " + source);
    }
    if (!mergeMode && fileInfo.singleDatabase && fileInfo.singleSlot && fileInfo.timesIncrease) {
      int devices = 0;
      int chunks = 0;
      Set<Long> times = new TreeSet<>();
      for (Map<Integer, int[]> slots : local.values()) {
        for (int[] counts : slots.values()) {
          devices += counts[0];
          chunks += counts[1];
        }
      }
      for (Map<Integer, Set<Long>> slots : localTimes.values()) {
        for (Set<Long> slotTimes : slots.values()) {
          times.addAll(slotTimes);
        }
      }
      Kept kept =
          new Kept(source, fileInfo.database, fileInfo.slot, fileBytes, devices, chunks, times);
      return new FileScan(
          fileInfo,
          kept,
          null,
          String.format(
              "  keep %s bytes=%d slot=%d%n", source.getName(), fileBytes, fileInfo.slot));
    }
    long assigned = 0;
    int seen = 0;
    int slotEntries = 0;
    for (Map<Integer, int[]> slots : local.values()) {
      slotEntries += slots.size();
    }
    List<SlotPart> parts = new ArrayList<>(slotEntries);
    for (Map.Entry<String, Map<Integer, int[]>> databaseEntry : local.entrySet()) {
      for (Map.Entry<Integer, int[]> entry : databaseEntry.getValue().entrySet()) {
        seen++;
        long part = fileBytes * entry.getValue()[1] / totalChunks;
        if (seen == slotEntries) {
          part = fileBytes - assigned;
        }
        assigned += part;
        parts.add(
            new SlotPart(
                source,
                databaseEntry.getKey(),
                entry.getKey(),
                part,
                entry.getValue()[0],
                entry.getValue()[1],
                localTimes.get(databaseEntry.getKey()).get(entry.getKey())));
      }
    }
    return new FileScan(
        fileInfo,
        null,
        parts,
        String.format(
            "  scan %s bytes=%d singleSlot=%s timesIncrease=%s%n",
            source.getName(),
            fileBytes,
            fileInfo.singleSlot && fileInfo.singleDatabase,
            fileInfo.timesIncrease));
  }

  /**
   * Turns the scan result into piles: one pile per database and time partition, and inside a pile
   * one output file per slot. A pile is planned on its own, so a plan only ever covers the files and
   * chunks of one time partition instead of a whole database with all of its partitions.
   */
  private static Map<String, Map<Long, List<Group>>> planPiles(
      Map<String, Map<Integer, SlotInfo>> byDatabase) {
    List<String> databases = new ArrayList<>(byDatabase.keySet());
    databases.sort(Comparator.naturalOrder());
    Map<String, Map<Long, List<Group>>> piles = new java.util.LinkedHashMap<>();
    for (String databaseName : databases) {
      List<Integer> slotIds = new ArrayList<>(byDatabase.get(databaseName).keySet());
      slotIds.sort(Comparator.naturalOrder());
      Map<Long, List<Group>> databasePiles =
          piles.computeIfAbsent(databaseName, key -> new TreeMap<>());
      for (int slot : slotIds) {
        SlotInfo info = byDatabase.get(databaseName).get(slot);
        for (long timePartition : info.times) {
          Group alone = new Group(databaseName);
          alone.add(slot, info);
          alone.timePartition = timePartition;
          // The group is one partition of the slot; the aggregated partition set of the slot must
          // not leak into the name, the manifest or the progress records of this pile.
          alone.times.clear();
          alone.times.add(timePartition);
          databasePiles.computeIfAbsent(timePartition, key -> new ArrayList<>()).add(alone);
        }
      }
    }
    return piles;
  }

  private static List<Placed> writeGroups(
      File input,
      File output,
      SeriesPartitionExecutor hasher,
      Map<String, Map<Integer, SlotInfo>> byDatabase,
      Map<String, Map<Long, List<Group>>> piles,
      Map<String, Map<Long, Set<File>>> pileFiles,
      List<Kept> kept,
      String progressHeader,
      int readThreads)
      throws IOException {
    List<SlotRecord> records = loadProgress(output, progressHeader);
    Object progressLock = records;
    // One task per pile. Piles of one database touch disjoint output files, so piles are planned,
    // written and sealed independently and several of them can run at once.
    List<Pile> pending = new ArrayList<>();
    for (Map.Entry<String, Map<Long, List<Group>>> databaseEntry : piles.entrySet()) {
      for (Map.Entry<Long, List<Group>> pileEntry : databaseEntry.getValue().entrySet()) {
        pending.add(
            new Pile(
                databaseEntry.getKey(),
                pileEntry.getKey(),
                pileEntry.getValue(),
                new ArrayList<>(
                    pileFiles.get(databaseEntry.getKey()).get(pileEntry.getKey()))));
      }
    }
    // One thread per pile, bounded by the caller. Every thread keeps its pile's slot files open, so
    // raising this also raises the open-file count by slots-per-pile * threads.
    int threads = Math.max(1, Math.min(readThreads, pending.size()));
    ExecutorService pool =
        Executors.newFixedThreadPool(
            threads,
            runnable -> {
              Thread thread = new Thread(runnable, "slot-task");
              thread.setDaemon(true);
              return thread;
            });
    ExecutorCompletionService<List<Placed>> completion = new ExecutorCompletionService<>(pool);
    int started = 0;
    List<Placed> placed = new ArrayList<>();
    Throwable failure = null;
    try {
      for (Pile pile : pending) {
        completion.submit(
            () -> writePile(input, output, hasher, pile, records, progressHeader, progressLock));
        started++;
      }
      for (int finished = 0; finished < started && failure == null; finished++) {
        try {
          placed.addAll(completion.take().get());
        } catch (ExecutionException exception) {
          failure = exception.getCause() == null ? exception : exception.getCause();
        }
      }
      if (failure != null) {
        if (failure instanceof IOException) {
          throw (IOException) failure;
        }
        if (failure instanceof RuntimeException) {
          throw (RuntimeException) failure;
        }
        if (failure instanceof Error) {
          throw (Error) failure;
        }
        throw new IOException(failure);
      }
      placed.addAll(linkKept(output, kept, records, progressHeader));
      retainFinished(records, placed);
      storeProgress(output, progressHeader, records);
      return placed;
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IOException(interrupted);
    } finally {
      pool.shutdownNow();
    }
  }

  /** One database and one time partition: the unit that is planned, written and sealed at once. */
  private static final class Pile {
    final String database;
    final long timePartition;
    final List<Group> groups;
    final List<File> files;

    Pile(String database, long timePartition, List<Group> groups, List<File> files) {
      this.database = database;
      this.timePartition = timePartition;
      this.groups = groups;
      this.files = files;
    }
  }

  /**
   * Reads the pile's source files once, appends every aligned chunk of the pile's time partition to
   * the output that owns its slot, then seals each output. A pile only holds one time partition, so
   * its plan covers one pile of chunks instead of every partition of the database.
   */
  private static List<Placed> writePile(
      File input,
      File output,
      SeriesPartitionExecutor hasher,
      Pile pile,
      List<SlotRecord> records,
      String progressHeader,
      Object progressLock)
      throws IOException {
    String database = pile.database;
    long timePartition = pile.timePartition;
    List<Placed> placed = new ArrayList<>();
    List<Group> pending = new ArrayList<>();
    synchronized (progressLock) {
      for (Group group : pile.groups) {
        Placed existing = finishedGroup(output, records, group, doneFile(output, group));
        if (existing != null) {
          System.out.printf(
              "跳过已完成槽 %s %d-%d 分区=%d 文件=%s%n",
              group.database, group.start, group.end, timePartition, existing.file.getAbsolutePath());
          placed.add(existing);
        } else {
          pending.add(group);
        }
      }
    }
    if (pending.isEmpty()) {
      return placed;
    }
    Set<Integer> wanted = new HashSet<>();
    Group carrier = new Group(database);
    for (Group group : pending) {
      for (int slot : group.slots) {
        if (!wanted.add(slot)) {
          throw new IOException("槽分到了两个文件: " + database + " " + slot);
        }
        carrier.slots.add(slot);
      }
    }
    ReadPlan plan = planPile(input, hasher, database, timePartition, pile.files, wanted);
    Map<IDeviceID, List<ChunkMark>> byDevice = new LinkedHashMap<>();
    for (SourceSlice slice : plan.files) {
      for (ChunkMark mark : slice.marks) {
        byDevice.computeIfAbsent(mark.device, key -> new ArrayList<>()).add(mark);
      }
    }
    List<IDeviceID> ordered = sequentialDevices(new ArrayList<>(byDevice.keySet()), byDevice);
    int covered = majorityCount(ordered, byDevice);
    log(
        "顺序 库="
            + database
            + " 分区="
            + timePartition
            + " 设备="
            + ordered.size()
            + " 主文件顺序="
            + covered);
    Map<Integer, Group> groupsBySlot = new HashMap<>();
    for (Group group : pending) {
      groupsBySlot.put(group.start, group);
    }
    Map<Integer, Out> writers = new HashMap<>();
    List<FileChannel> channels = new ArrayList<>();
    BulkInput[] inputs = new BulkInput[plan.files.size()];
    try {
      for (int index = 0; index < plan.files.size(); index++) {
        SourceSlice slice = plan.files.get(index);
        FileChannel channel = FileChannel.open(slice.file.toPath(), StandardOpenOption.READ);
        channels.add(channel);
        inputs[index] =
            new BulkInput(channel, channel.size(), slice.file.getAbsolutePath(), DEVICE_WINDOW);
      }
      for (IDeviceID device : ordered) {
        List<ChunkMark> marks = byDevice.get(device);
        int slot = marks.get(0).slot;
        Group group = groupsBySlot.get(slot);
        if (group == null) {
          throw new IOException("槽没有输出文件: " + database + " " + slot);
        }
        Out writer = writers.get(slot);
        if (writer == null) {
          writer =
              openWriter(
                  output, group, SLOT_BATCH, false, mergedTableSchemas(plan));
          writers.put(slot, writer);
        }
        DeviceCourse course = plan.courses.get(device);
        if (course == null) {
          throw new IOException("设备不在规划里: " + device);
        }
        writer.writer.startChunkGroup(device);
        for (ChunkMark mark : marks) {
          if (course.nextFile != mark.fileIndex) {
            throw new IOException("设备不该在这个文件继续: " + device + " 文件=" + mark.fileIndex);
          }
          if (mark.end < mark.start || (course.seen && mark.start <= course.lastEnd)) {
            throw new IOException("设备时间没有递增: " + device);
          }
          SourceSlice slice = plan.files.get(mark.fileIndex);
          writeAlignedNow(
              inputs[mark.fileIndex],
              mark.aligned,
              slice.fieldsByTable.get(tableName(device)),
              writer);
          course.lastEnd = mark.end;
          course.seen = true;
          if (mark.closesSegment) {
            course.nextFile = mark.nextFile;
          }
          mark.aligned = null;
        }
        writer.writer.endChunkGroup();
      }
      for (DeviceCourse course : plan.courses.values()) {
        if (course.nextFile != -1 || !course.seen) {
          throw new IOException("设备没有读完: " + course.device);
        }
      }
      for (Group group : pending) {
        Out writer = writers.get(group.start);
        if (writer == null) {
          throw new IOException("槽组没有写入数据: " + database + " " + group.start);
        }
        placed.add(sealSlot(output, group, writer, plan, records, progressHeader, progressLock));
      }
      synchronized (progressLock) {
        storeProgress(output, progressHeader, records);
      }
      log(
          "一次读完 库="
              + database
              + " 分区="
              + timePartition
              + " 源文件="
              + plan.files.size()
              + " 输出="
              + pending.size());
      return placed;
    } catch (Throwable failure) {
      for (Out writer : writers.values()) {
        try {
          writer.writer.close();
        } catch (IOException ignored) {
          // keep the original failure
        }
        try {
          Files.deleteIfExists(writer.temp.toPath());
        } catch (IOException ignored) {
          // keep the original failure
        }
      }
      if (failure instanceof IOException) {
        throw (IOException) failure;
      }
      if (failure instanceof RuntimeException) {
        throw (RuntimeException) failure;
      }
      if (failure instanceof Error) {
        throw (Error) failure;
      }
      throw new IOException(failure);
    } finally {
      for (FileChannel channel : channels) {
        try {
          channel.close();
        } catch (IOException ignored) {
          // keep the original failure
        }
      }
    }
  }

  private static Placed sealSlot(
      File output,
      Group group,
      Out writer,
      ReadPlan plan,
      List<SlotRecord> records,
      String progressHeader,
      Object progressLock)
      throws IOException {
    if (writer.chunks == 0) {
      throw new IOException("槽组没有写入数据: " + group.database + " " + group.start);
    }
    writer.writer.endFile();
    writer.writer.close();
    Files.move(
        writer.temp.toPath(),
        writer.done.toPath(),
        java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    int devices = 0;
    for (DeviceCourse course : plan.courses.values()) {
      if (course.slot == group.start) {
        devices++;
      }
    }
    group.writtenDevices = devices;
    group.writtenChunks = writer.chunks;
    group.writer = null;
    Placed item = new Placed();
    item.database = group.database;
    item.start = group.start;
    item.end = group.end;
    item.slotCount = 1;
    item.devices = devices;
    item.chunks = writer.chunks;
    item.kept = false;
    item.timeLabel = timeLabel(group.times);
    item.bytes = writer.done.length();
    item.file = writer.done;
    synchronized (progressLock) {
      rememberFile(output, records, item, group.slots);
    }
    return item;
  }

  /**
   * Device order follows the source file that contains the most of these devices. Devices in that
   * file stay in its offset order, so those reads move forward. Devices that are not in that file
   * are appended in the order they first appear.
   */
  private static List<IDeviceID> sequentialDevices(
      List<IDeviceID> devices, Map<IDeviceID, List<ChunkMark>> byDevice) {
    Set<IDeviceID> wanted = new HashSet<>(devices);
    Map<Integer, List<ChunkMark>> marksByFile = new HashMap<>();
    for (IDeviceID device : devices) {
      List<ChunkMark> marks = byDevice.get(device);
      if (marks == null) {
        continue;
      }
      for (ChunkMark mark : marks) {
        marksByFile.computeIfAbsent(mark.fileIndex, key -> new ArrayList<>()).add(mark);
      }
    }
    int bestFile = -1;
    int bestCount = -1;
    for (List<ChunkMark> marks : marksByFile.values()) {
      marks.sort(Comparator.comparingLong(mark -> mark.offset));
    }
    for (Map.Entry<Integer, List<ChunkMark>> entry : marksByFile.entrySet()) {
      Set<IDeviceID> present = new HashSet<>();
      for (ChunkMark mark : entry.getValue()) {
        if (wanted.contains(mark.device)) {
          present.add(mark.device);
        }
      }
      if (present.size() > bestCount) {
        bestCount = present.size();
        bestFile = entry.getKey();
      }
    }
    List<IDeviceID> ordered = new ArrayList<>();
    Set<IDeviceID> seen = new HashSet<>();
    if (bestFile >= 0) {
      for (ChunkMark mark : marksByFile.get(bestFile)) {
        if (wanted.contains(mark.device) && seen.add(mark.device)) {
          ordered.add(mark.device);
        }
      }
    }
    for (IDeviceID device : devices) {
      if (seen.add(device)) {
        ordered.add(device);
      }
    }
    return ordered;
  }

  private static int majorityCount(
      List<IDeviceID> ordered, Map<IDeviceID, List<ChunkMark>> byDevice) {
    if (ordered.isEmpty()) {
      return 0;
    }
    Set<IDeviceID> wanted = new HashSet<>(ordered);
    int best = 0;
    Map<Integer, Set<IDeviceID>> present = new HashMap<>();
    for (IDeviceID device : ordered) {
      List<ChunkMark> marks = byDevice.get(device);
      if (marks == null) {
        continue;
      }
      for (ChunkMark mark : marks) {
        if (wanted.contains(mark.device)) {
          present.computeIfAbsent(mark.fileIndex, key -> new HashSet<>()).add(mark.device);
        }
      }
    }
    for (Set<IDeviceID> devices : present.values()) {
      best = Math.max(best, devices.size());
    }
    return best;
  }

  /**
   * Read plan for one database and one output file. Databases are never mixed. Source files are
   * ordered by the earliest chunk start, then by path. Inside a file, chunks stay in offset
   * order, which is the sequential read. Each device keeps {@code lastEnd} and {@code nextFile}:
   * the next chunk must belong to {@code nextFile} and start after {@code lastEnd}.
   */
  private static final class ReadPlan {
    final String database;
    final List<Integer> slots;
    final List<SourceSlice> files;
    final Map<IDeviceID, DeviceCourse> courses;

    ReadPlan(
        String database,
        List<Integer> slots,
        List<SourceSlice> files,
        Map<IDeviceID, DeviceCourse> courses) {
      this.database = database;
      this.slots = slots;
      this.files = files;
      this.courses = courses;
    }
  }

  /** One source file after the plan has given it an index. Metadata only. */
  private static final class SourceSlice {
    final int index;
    final File file;
    final long minStart;
    final long maxEnd;
    final Map<String, List<IMeasurementSchema>> fieldsByTable;
    final Map<String, TableSchema> tableSchemas;
    final List<ChunkMark> marks;

    SourceSlice(int index, FileDraft draft) {
      this.index = index;
      this.file = draft.file;
      this.minStart = draft.minStart;
      this.maxEnd = draft.maxEnd;
      this.fieldsByTable = draft.fieldsByTable;
      this.tableSchemas = draft.tableSchemas;
      this.marks = draft.marks;
    }
  }

  /** Metadata collected from one source before file order is known. */
  private static final class FileDraft {
    final File file;
    final Map<String, List<IMeasurementSchema>> fieldsByTable;
    /** The source TableSchema of every table in the file, written into the output unchanged. */
    final Map<String, TableSchema> tableSchemas = new HashMap<>();
    final List<ChunkMark> marks = new ArrayList<>();
    long timePartition = Long.MIN_VALUE;
    long minStart = Long.MAX_VALUE;
    long maxEnd = Long.MIN_VALUE;

    FileDraft(File file, Map<String, List<IMeasurementSchema>> fieldsByTable) {
      this.file = file;
      this.fieldsByTable = fieldsByTable;
    }
  }

  /** One aligned chunk. {@code nextFile} is the file of the following chunk, or -1 when done. */
  private static final class ChunkMark {
    final IDeviceID device;
    final int slot;
    final long start;
    final long end;
    final long offset;
    AbstractAlignedChunkMetadata aligned;
    int fileIndex = -1;
    int nextFile = -1;
    boolean closesSegment;

    ChunkMark(
        IDeviceID device,
        int slot,
        long start,
        long end,
        long offset,
        AbstractAlignedChunkMetadata aligned) {
      this.device = device;
      this.slot = slot;
      this.start = start;
      this.end = end;
      this.offset = offset;
      this.aligned = aligned;
    }
  }

  /** In-memory progress for one device. {@code nextFile == -1} means the device is finished. */
  private static final class DeviceCourse {
    final IDeviceID device;
    final int slot;
    long lastEnd = Long.MIN_VALUE;
    int nextFile;
    boolean seen;

    DeviceCourse(IDeviceID device, int slot, int nextFile) {
      this.device = device;
      this.slot = slot;
      this.nextFile = nextFile;
    }
  }

  /**
   * Build the read plan for one database. Only chunk metadata is read. A later group of the same
   * database gets its own plan; the scheduler never runs two plans of one database together, so
   * each source file still has one reader.
   */
  /**
   * Builds the read plan of one pile: the source files that hold this database and time partition,
   * limited to the slots that still need one. A plan therefore never covers the chunks of another
   * partition, which keeps the number of marks of one plan to one pile.
   */
  private static ReadPlan planPile(
      File input,
      SeriesPartitionExecutor hasher,
      String database,
      long timePartition,
      List<File> sources,
      Set<Integer> wanted)
      throws IOException {
    // Files of one pile are independent, so their metadata is read on the shared metadata pool.
    // The drafts are still consumed in the source-file order, which is what decides the LSM order
    // of the output.
    List<Future<FileDraft>> pending = new ArrayList<>(sources.size());
    for (File file : sources) {
      pending.add(
          metaPool.submit(
              () -> readMetadata(input, hasher, database, timePartition, wanted, file)));
    }
    List<FileDraft> drafts = new ArrayList<>(sources.size());
    for (Future<FileDraft> future : pending) {
      FileDraft draft = await(future);
      if (draft != null) {
        drafts.add(draft);
      }
    }
    if (drafts.isEmpty()) {
      throw new IOException("分堆没有可规划的源文件: " + database + " 分区=" + timePartition);
    }
    drafts = orderAsLsm(database, drafts);
    List<SourceSlice> slices = new ArrayList<>(drafts.size());
    for (int index = 0; index < drafts.size(); index++) {
      FileDraft draft = drafts.get(index);
      draft.marks.sort(Comparator.comparingLong(mark -> mark.offset));
      for (ChunkMark mark : draft.marks) {
        mark.fileIndex = index;
      }
      checkOffsetOrder(draft);
      slices.add(new SourceSlice(index, draft));
    }
    Map<IDeviceID, DeviceCourse> courses = bindCourses(slices);
    ReadPlan plan = new ReadPlan(database, new ArrayList<>(wanted), slices, courses);
    logPlan(plan);
    return plan;
  }

  /**
   * One time partition is one LSM. Partitions go from earliest to latest. Inside a partition,
   * files go from the smallest start time to the largest. A file that contains two partitions is
   * split so each LSM only merges its own time.
   */
  private static List<FileDraft> orderAsLsm(String database, List<FileDraft> drafts) {
    Map<Long, List<FileDraft>> levels = new TreeMap<>();
    for (FileDraft draft : drafts) {
      Map<Long, FileDraft> parts = new TreeMap<>();
      for (ChunkMark mark : draft.marks) {
        long partition = TimePartitionUtils.getTimePartitionId(mark.start);
        FileDraft part = parts.get(partition);
        if (part == null) {
          part = new FileDraft(draft.file, draft.fieldsByTable);
          part.tableSchemas.putAll(draft.tableSchemas);
          part.timePartition = partition;
          parts.put(partition, part);
        }
        part.marks.add(mark);
        if (mark.start < part.minStart) {
          part.minStart = mark.start;
        }
        if (mark.end > part.maxEnd) {
          part.maxEnd = mark.end;
        }
      }
      for (Map.Entry<Long, FileDraft> entry : parts.entrySet()) {
        levels.computeIfAbsent(entry.getKey(), key -> new ArrayList<>()).add(entry.getValue());
      }
    }
    List<FileDraft> ordered = new ArrayList<>();
    for (Map.Entry<Long, List<FileDraft>> level : levels.entrySet()) {
      List<FileDraft> files = level.getValue();
      files.sort(
          Comparator.comparingLong((FileDraft file) -> file.minStart)
              .thenComparingLong(file -> file.maxEnd)
              .thenComparing(file -> file.file.getAbsolutePath()));
      StringBuilder order = new StringBuilder();
      for (FileDraft file : files) {
        if (order.length() > 0) {
          order.append(',');
        }
        order.append(file.file.getName()).append('@').append(file.minStart);
      }
      log(
          "LSM 库="
              + database
              + " 分区="
              + level.getKey()
              + " 文件="
              + files.size()
              + " 顺序="
              + order);
      ordered.addAll(files);
    }
    return ordered;
  }

  /** Devices of other databases and slots outside this group are left out of the plan. */
  /** Reads one source file's chunk marks of one database and one time partition. */
  private static FileDraft readMetadata(
      File input,
      SeriesPartitionExecutor hasher,
      String database,
      long timePartition,
      Set<Integer> wanted,
      File file)
      throws IOException {
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath())) {
      boolean table = !reader.getTableSchemaMap().isEmpty();
      String tableDatabase = table ? tableDatabase(input, file) : null;
      FileDraft draft = new FileDraft(file, fieldSchemas(reader));
      draft.tableSchemas.putAll(reader.getTableSchemaMap());
      TsFileDeviceIterator deviceIterator = reader.getAllDevicesIteratorWithIsAligned();
      while (deviceIterator.hasNext()) {
        IDeviceID device = deviceIterator.next().getLeft();
        String databaseName = table ? tableDatabase : treeDatabase(device);
        if (!database.equals(databaseName)) {
          continue;
        }
        int slot = hasher.getSeriesPartitionSlot(device).getSlotId();
        if (!wanted.contains(slot)) {
          continue;
        }
        List<AbstractAlignedChunkMetadata> aligned =
            reader.getAlignedChunkMetadataByMetadataIndexNode(
                device, deviceIterator.getFirstMeasurementNodeOfCurrentDevice(), false);
        if (aligned == null || aligned.isEmpty()) {
          throw new IOException("只支持对齐序列，设备没有对齐 chunk: " + device);
        }
        for (AbstractAlignedChunkMetadata chunk : aligned) {
          long start = chunk.getTimeChunkMetadata().getStartTime();
          long end = chunk.getTimeChunkMetadata().getEndTime();
          // A chunk belongs to the partition its start falls in, which is the same rule the scan
          // used to decide which pile needs this file.
          if (TimePartitionUtils.getTimePartitionId(start) != timePartition) {
            continue;
          }
          long offset = chunk.getTimeChunkMetadata().getOffsetOfChunkHeader();
          draft.marks.add(new ChunkMark(device, slot, start, end, offset, chunk));
          if (start < draft.minStart) {
            draft.minStart = start;
          }
          if (end > draft.maxEnd) {
            draft.maxEnd = end;
          }
        }
      }
      return draft.marks.isEmpty() ? null : draft;
    }
  }

  /** Inside one file, offset order must already be increasing time for each device. */
  private static void checkOffsetOrder(FileDraft draft) throws IOException {
    Map<IDeviceID, Long> lastEnd = new HashMap<>();
    for (ChunkMark mark : draft.marks) {
      if (mark.end < mark.start) {
        throw new IOException("设备时间没有递增: " + mark.device);
      }
      Long previous = lastEnd.put(mark.device, mark.end);
      if (previous != null && mark.start <= previous) {
        throw new IOException("设备时间没有递增: " + mark.device);
      }
    }
  }

  /**
   * Tie each device to a file index. Walking the planned files must meet the same chunks as
   * sorting that device by time. A later chunk in an earlier file aborts the plan.
   */
  private static Map<IDeviceID, DeviceCourse> bindCourses(List<SourceSlice> slices)
      throws IOException {
    Map<IDeviceID, List<ChunkMark>> byDevice = new HashMap<>();
    for (SourceSlice slice : slices) {
      for (ChunkMark mark : slice.marks) {
        byDevice.computeIfAbsent(mark.device, key -> new ArrayList<>()).add(mark);
      }
    }
    Map<IDeviceID, DeviceCourse> courses = new HashMap<>();
    for (Map.Entry<IDeviceID, List<ChunkMark>> entry : byDevice.entrySet()) {
      IDeviceID device = entry.getKey();
      List<ChunkMark> readOrder = entry.getValue();
      int slot = readOrder.get(0).slot;
      List<ChunkMark> byTime = new ArrayList<>(readOrder);
      byTime.sort(
          (left, right) -> {
            int compared = Long.compare(left.start, right.start);
            return compared != 0 ? compared : Long.compare(left.end, right.end);
          });
      int previousFile = -1;
      long previousEnd = Long.MIN_VALUE;
      for (ChunkMark mark : byTime) {
        if (mark.slot != slot) {
          throw new IOException("设备跨了多个槽: " + device);
        }
        if (mark.fileIndex < 0 || mark.end < mark.start) {
          throw new IOException("设备时间没有递增: " + device);
        }
        if (previousFile >= 0) {
          if (mark.fileIndex < previousFile) {
            throw new IOException("设备的下一段不在更晚的文件: " + device + " 文件=" + mark.fileIndex);
          }
          if (mark.start <= previousEnd) {
            throw new IOException("设备时间没有递增: " + device);
          }
        }
        previousFile = mark.fileIndex;
        previousEnd = mark.end;
      }
      for (int i = 0; i < readOrder.size(); i++) {
        if (readOrder.get(i) != byTime.get(i)) {
          throw new IOException("设备时间没有递增: " + device);
        }
        ChunkMark mark = readOrder.get(i);
        int following = i + 1 == readOrder.size() ? -1 : readOrder.get(i + 1).fileIndex;
        mark.nextFile = following;
        mark.closesSegment = following != mark.fileIndex;
      }
      courses.put(device, new DeviceCourse(device, slot, readOrder.get(0).fileIndex));
    }
    return courses;
  }

  private static void logPlan(ReadPlan plan) {
    StringBuilder order = new StringBuilder();
    int first = plan.slots.get(0);
    int last = plan.slots.get(plan.slots.size() - 1);
    for (SourceSlice slice : plan.files) {
      if (order.length() > 0) {
        order.append(',');
      }
      order.append(slice.index).append(':').append(slice.file.getName()).append('@').append(slice.minStart);
    }
    int marks = 0;
    for (SourceSlice slice : plan.files) {
      marks += slice.marks.size();
    }
    System.out.printf(
        "规划 库=%s 槽=%d-%d 文件=%d 设备=%d 计划Chunk=%d 顺序=%s%n",
        plan.database, first, last, plan.files.size(), plan.courses.size(), marks, order);
  }

  /**
   * One file window. A miss loads {@link #READ_WINDOW} bytes in a single read, and later chunk
   * headers and bodies are copied out of that array.
   */
  private static final class BulkInput implements TsFileInput {
    private final FileChannel channel;
    private final long fileSize;
    private final String path;
    private byte[] window;
    private final int configuredWindow;
    private long windowStart = -1;
    private int windowLength;
    private long loaded;
    private final Map<String, String> measurementNames = new HashMap<>();
    private int varValue;
    private int varPos;

    BulkInput(FileChannel channel, long fileSize, String path) {
      this(channel, fileSize, path, READ_WINDOW);
    }

    BulkInput(FileChannel channel, long fileSize, String path, int windowBytes) {
      this.channel = channel;
      this.fileSize = fileSize;
      this.path = path;
      this.configuredWindow = windowBytes;
      this.window = new byte[windowBytes];
    }

    @Override
    public long size() {
      return fileSize;
    }

    @Override
    public long position() throws IOException {
      throw new IOException("不支持");
    }

    @Override
    public TsFileInput position(long newPosition) throws IOException {
      throw new IOException("不支持");
    }

    @Override
    public int read(ByteBuffer dst) throws IOException {
      throw new IOException("不支持");
    }

    @Override
    public int read(ByteBuffer dst, long position) throws IOException {
      if (position < 0) {
        throw new IOException("读取位置是负的");
      }
      if (position >= fileSize) {
        return -1;
      }
      int want = dst.remaining();
      if (want == 0) {
        return 0;
      }
      ensure(position, want);
      int offset = (int) (position - windowStart);
      int count = Math.min(want, windowLength - offset);
      dst.put(window, offset, count);
      return count;
    }

    @Override
    public java.io.InputStream wrapAsInputStream() throws IOException {
      throw new IOException("不支持");
    }

    @Override
    public void close() {}

    @Override
    public String getFilePath() {
      return path;
    }

    /**
     * Parse a chunk header from the window. Same fields as {@link ChunkHeader#deserializeFrom},
     * without allocating a buffer per header.
     */
    ChunkHeader readHeader(long fileOffset) throws IOException {
      long remain = fileSize - fileOffset;
      if (remain <= 0) {
        throw new IOException("chunk 头越过文件末尾");
      }
      int need = (int) Math.min(remain, 48);
      while (true) {
        ensure(fileOffset, need);
        int base = (int) (fileOffset - windowStart);
        ChunkHeader header = parseHeader(base, windowLength);
        if (header != null) {
          return header;
        }
        if (need >= remain) {
          throw new IOException("chunk 头不完整");
        }
        need = (int) Math.min(remain, need * 2L);
      }
    }

    private ChunkHeader parseHeader(int pos, int end) {
      if (pos >= end) {
        return null;
      }
      int start = pos;
      int chunkType = window[pos++] & 0xFF;
      if (!readVarInt(pos, end)) {
        return null;
      }
      int strLength = varValue;
      pos = varPos;
      if (strLength < 0 || (long) pos + strLength > end) {
        return null;
      }
      String measurement;
      if (strLength == 0) {
        measurement = "";
      } else {
        measurement = new String(window, pos, strLength, StandardCharsets.UTF_8);
        String cached = measurementNames.get(measurement);
        if (cached == null) {
          measurementNames.put(measurement, measurement);
        } else {
          measurement = cached;
        }
      }
      pos += strLength;
      if (!readUnsignedVarInt(pos, end)) {
        return null;
      }
      int dataSize = varValue;
      pos = varPos;
      if (pos > end - 3) {
        return null;
      }
      TSDataType dataType = TSDataType.deserialize(window[pos++]);
      CompressionType compression = CompressionType.deserialize(window[pos++]);
      TSEncoding encoding = TSEncoding.deserialize(window[pos++]);
      return new ChunkHeader(
          (byte) chunkType,
          measurement,
          dataSize,
          pos - start,
          dataType,
          compression,
          encoding);
    }

    private boolean readVarInt(int pos, int end) {
      if (!readUnsignedVarInt(pos, end)) {
        return false;
      }
      int value = varValue;
      int decoded = value >>> 1;
      if ((value & 1) != 0) {
        decoded = ~decoded;
      }
      varValue = decoded;
      return true;
    }

    private boolean readUnsignedVarInt(int pos, int end) {
      int value = 0;
      int shift = 0;
      int bite = 0;
      int cursor = pos;
      while (cursor < end) {
        bite = window[cursor++] & 0xFF;
        if ((bite & 0x80) == 0) {
          varValue = value | (bite << shift);
          varPos = cursor;
          return true;
        }
        value |= (bite & 0x7F) << shift;
        shift += 7;
        if (shift > 28) {
          return false;
        }
      }
      return false;
    }

    /** A view of the current window. The caller must copy it out before the next miss. */
    ByteBuffer view(long position, int size) throws IOException {
      if (size < 0) {
        throw new IOException("读取长度是负的");
      }
      if (size == 0) {
        return ByteBuffer.allocate(0);
      }
      ensure(position, size);
      int offset = (int) (position - windowStart);
      return ByteBuffer.wrap(window, offset, size);
    }

    ByteBuffer copy(long position, int size) throws IOException {
      if (size < 0) {
        throw new IOException("读取长度是负的");
      }
      if (size == 0) {
        return ByteBuffer.allocate(0);
      }
      ensure(position, size);
      int offset = (int) (position - windowStart);
      byte[] data = new byte[size];
      System.arraycopy(window, offset, data, 0, size);
      return ByteBuffer.wrap(data);
    }

    private void ensure(long position, int need) throws IOException {
      if (need < 0 || position < 0) {
        throw new IOException("读取范围不合法");
      }
      long end = position + need;
      if (windowStart >= 0 && position >= windowStart && end <= windowStart + windowLength) {
        return;
      }
      if (position >= fileSize) {
        throw new IOException("读取越过文件末尾");
      }
      int size = (int) Math.min(Math.max(configuredWindow, (long) need), fileSize - position);
      if (size < need) {
        throw new IOException("读取越过文件末尾");
      }
      if (window.length < size) {
        window = new byte[size];
      }
      ByteBuffer buffer = ByteBuffer.wrap(window, 0, size);
      int got = 0;
      while (got < size) {
        int count = channel.read(buffer, position + got);
        if (count <= 0) {
          throw new IOException("读取没有进展");
        }
        got += count;
      }
      windowStart = position;
      windowLength = got;
      loaded += got;
    }
  }

  /**
   * Copy each chunk straight into the output batch. The window is overwritten on the next miss, so
   * the chunk bytes cannot be held in a new array until later.
   */
  private static void writeAlignedNow(
      BulkInput input, AbstractAlignedChunkMetadata aligned, List<IMeasurementSchema> fields, Out out)
      throws IOException {
    IChunkMetadata time = aligned.getTimeChunkMetadata();
    if (!(time instanceof ChunkMetadata)) {
      throw new IOException("chunk metadata 类型无法复制: " + time.getClass().getName());
    }
    writeOneChunk(input, (ChunkMetadata) time, out);
    List<IChunkMetadata> values = aligned.getValueChunkMetadataList();
    for (int i = 0; i < values.size(); i++) {
      IChunkMetadata value = values.get(i);
      if (value == null) {
        if (fields == null || i >= fields.size()) {
          throw new IOException("空值列缺少表结构，列序号 " + i);
        }
        IMeasurementSchema schema = fields.get(i);
        Statistics<? extends Serializable> statistics = Statistics.getStatsByType(schema.getType());
        out.writer.writeEmptyValueChunk(
            schema.getMeasurementName(),
            schema.getCompressor(),
            schema.getType(),
            schema.getEncodingType(),
            statistics);
        out.chunks++;
        continue;
      }
      if (!(value instanceof ChunkMetadata)) {
        throw new IOException("chunk metadata 类型无法复制: " + value.getClass().getName());
      }
      writeOneChunk(input, (ChunkMetadata) value, out);
    }
  }

  private static void writeOneChunk(BulkInput input, ChunkMetadata metadata, Out out)
      throws IOException {
    long offset = metadata.getOffsetOfChunkHeader();
    ChunkHeader header = input.readHeader(offset);
    ByteBuffer data = input.view(offset + header.getSerializedSize(), header.getDataSize());
    Chunk chunk = new Chunk(header, data, metadata.getDeleteIntervalList(), metadata.getStatistics());
    try {
      if (chunk.getChunkStatistic() != null) {
        out.writer.writeChunk(chunk);
      } else {
        out.writer.writeChunk(chunk, metadata);
      }
    } finally {
      chunk.close();
    }
    out.chunks++;
  }

  /** Chunks in file order. The next chunk must start after the previous chunk ends. */
  private static boolean chunkTimesIncrease(List<AbstractAlignedChunkMetadata> chunks) {
    List<AbstractAlignedChunkMetadata> ordered = new ArrayList<>(chunks);
    ordered.sort(
        Comparator.comparingLong(aligned -> aligned.getTimeChunkMetadata().getOffsetOfChunkHeader()));
    long previousEnd = Long.MIN_VALUE;
    boolean first = true;
    for (AbstractAlignedChunkMetadata aligned : ordered) {
      long start = aligned.getTimeChunkMetadata().getStartTime();
      long end = aligned.getTimeChunkMetadata().getEndTime();
      if (end < start || (!first && start <= previousEnd)) {
        return false;
      }
      first = false;
      previousEnd = end;
    }
    return true;
  }

  private static List<Placed> linkKept(
      File output, List<Kept> kept, List<SlotRecord> records, String progressHeader)
      throws IOException {
    Map<String, Integer> index = new HashMap<>();
    List<Placed> placed = new ArrayList<>();
    for (Kept item : kept) {
      String key = item.database + "\0" + item.slot;
      int number = index.getOrDefault(key, 0);
      index.put(key, number + 1);
      String name = item.database + "_s" + item.slot + "_k" + number + ".tsfile";
      File done = new File(new File(new File(output, "_build"), item.database), name);
      Group one = new Group(item.database);
      one.start = item.slot;
      one.end = item.slot;
      one.slots.add(item.slot);
      Placed existing = finishedGroup(output, records, one, done);
      File linked = done;
      if (existing != null) {
        linked = existing.file;
      } else {
        Files.createDirectories(done.getParentFile().toPath());
        Files.deleteIfExists(done.toPath());
        try {
          Files.createLink(done.toPath(), item.source.toPath());
        } catch (IOException linkFailed) {
          Files.copy(
              item.source.toPath(),
              done.toPath(),
              java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        }
      }
      Placed placedItem = new Placed();
      placedItem.database = item.database;
      placedItem.start = item.slot;
      placedItem.end = item.slot;
      placedItem.slotCount = 1;
      placedItem.devices = item.devices;
      placedItem.chunks = item.chunks;
      placedItem.bytes = linked.length();
      placedItem.kept = true;
      placedItem.timeLabel = timeLabel(item.times);
      placedItem.file = linked;
      if (existing == null) {
        rememberFile(output, records, placedItem, one.slots);
        storeProgress(output, progressHeader, records);
        System.out.printf("记下槽 %s [%d] 字节=%d 不拆%n", item.database, item.slot, placedItem.bytes);
      } else {
        System.out.printf(
            "跳过已完成槽 %s %d 文件=%s%n",
            item.database, item.slot, linked.getAbsolutePath());
      }
      placed.add(placedItem);
      log(
          "DB "
              + item.database
              + " slots="
              + item.slot
              + "-"
              + item.slot
              + " count=1 bytes="
              + placedItem.bytes
              + " kept=true");
    }
    return placed;
  }

  private static void log(String line) {
    synchronized (SplitBySlotTime.class) {
      System.out.println(line);
    }
  }

  /** Tree database keeps the root prefix and the next databaseLevel segments. */
  private static String treeDatabase(IDeviceID device) {
    int count = device.segmentNum();
    int index = 0;
    boolean rooted = count > 0 && "root".equals(segmentText(device, 0));
    if (rooted) {
      index = 1;
    }
    if (index >= count) {
      return "unknown";
    }
    int take = Math.max(databaseLevel, 1);
    StringBuilder name = new StringBuilder();
    if (rooted) {
      name.append("root");
    }
    for (int used = 0; used < take && index < count; used++, index++) {
      if (name.length() > 0) {
        name.append('.');
      }
      name.append(segmentText(device, index));
    }
    return name.length() == 0 ? "unknown" : name.toString();
  }

  private static String timeLabel(Set<Long> times) {
    if (times.isEmpty()) {
      return "unknown";
    }
    StringBuilder label = new StringBuilder();
    for (Long id : times) {
      if (label.length() > 0) {
        label.append('-');
      }
      label.append(id);
    }
    return label.toString();
  }

  /** Table device ids start with the table name, not the database. Do not split on that segment. */
  private static String tableDatabase(File input, File source) {
    Path parent = input.toPath().relativize(source.getParentFile().toPath());
    if (parent.getNameCount() == 0) {
      return input.getName();
    }
    return parent.getName(0).toString();
  }

  private static String segmentText(IDeviceID device, int index) {
    Object segment = device.segment(index);
    return segment == null ? "null" : segment.toString();
  }

  /** One database as a placement unit: a database is never split across nodes. */
  private static final class DbPlace {
    final String name;
    final List<Placed> items;
    final long bytes;
    final int files;

    DbPlace(String name, List<Placed> items) {
      this.name = name;
      this.items = items;
      long sum = 0L;
      for (Placed item : items) {
        sum += item.bytes;
      }
      this.bytes = sum;
      this.files = items.size();
    }
  }

  /**
   * Places whole databases on nodes. A database is not split across nodes: the node that loads it
   * is the node that creates its DataRegions, so splitting it makes several nodes create regions
   * of the same database and the write of the other nodes is forwarded.
   *
   * <p>Longest-processing-time first gives the starting assignment, then single moves and pairwise
   * swaps refine it against (largest node bytes, largest node file count, sum of squares). For the
   * 8-large + 8-small database shape of the load test the bound is exactly 3 large databases on one
   * node, and the greedy step already reaches it; the refinement matters when database sizes are
   * uneven.
   */
  private static void placeOnNodes(
      File output, List<Placed> placed, int nodeCount, StringBuilder manifestBody) throws IOException {
    if (nodeCount <= 0) {
      throw new IOException("节点数必须大于 0");
    }
    Map<String, List<Placed>> byDatabase = new HashMap<>();
    for (Placed item : placed) {
      byDatabase.computeIfAbsent(item.database, key -> new ArrayList<>()).add(item);
    }
    List<DbPlace> databases = new ArrayList<>(byDatabase.size());
    for (Map.Entry<String, List<Placed>> entry : byDatabase.entrySet()) {
      databases.add(new DbPlace(entry.getKey(), entry.getValue()));
    }
    databases.sort(
        (left, right) ->
            left.bytes != right.bytes
                ? Long.compare(right.bytes, left.bytes)
                : left.name.compareTo(right.name));

    int[] owner = placeGreedy(databases, nodeCount);
    owner = refinePlacement(databases, nodeCount, owner);

    long[] loads = new long[nodeCount];
    int[] files = new int[nodeCount];
    int[] databaseCounts = new int[nodeCount];
    long total = 0L;
    for (int i = 0; i < databases.size(); i++) {
      DbPlace database = databases.get(i);
      loads[owner[i]] += database.bytes;
      files[owner[i]] += database.files;
      databaseCounts[owner[i]]++;
      total += database.bytes;
    }
    long lowerBound = total / nodeCount;
    for (DbPlace database : databases) {
      lowerBound = Math.max(lowerBound, database.bytes);
    }
    long maxLoad = 0L;
    long minLoad = Long.MAX_VALUE;
    for (long load : loads) {
      maxLoad = Math.max(maxLoad, load);
      minLoad = Math.min(minLoad, load);
    }

    for (int i = 0; i < databases.size(); i++) {
      DbPlace database = databases.get(i);
      int node = owner[i];
      for (Placed item : database.items) {
        File dir = new File(new File(output, "node" + (node + 1)), item.database);
        Files.createDirectories(dir.toPath());
        File dest = new File(dir, item.file.getName());
        if (!item.file.getAbsoluteFile().equals(dest.getAbsoluteFile())) {
          if (item.file.isFile()) {
            Files.move(
                item.file.toPath(), dest.toPath(), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
          } else if (!dest.isFile()) {
            throw new IOException("找不到已完成文件: " + item.file.getAbsolutePath());
          }
        }
        item.file = dest;
        manifestBody
            .append(node + 1)
            .append('\t')
            .append(item.database)
            .append('\t')
            .append(item.start)
            .append('\t')
            .append(item.end)
            .append('\t')
            .append(item.slotCount)
            .append('\t')
            .append(item.devices)
            .append('\t')
            .append(item.chunks)
            .append('\t')
            .append(item.bytes)
            .append('\t')
            .append(item.kept ? 1 : 0)
            .append('\t')
            .append(item.timeLabel)
            .append('\t')
            .append(dest.getAbsolutePath())
            .append('\n');
      }
      System.out.printf(
          "策略 库=%s 放在 node%d 文件=%d 字节=%d%n",
          database.name, node + 1, database.files, database.bytes);
    }
    for (int i = 0; i < nodeCount; i++) {
      System.out.printf(
          "node%d databases=%d files=%d bytes=%d%n",
          i + 1, databaseCounts[i], files[i], loads[i]);
    }
    System.out.printf(
        "装箱 最大=%d 最小=%d 平均=%d 理论下限=%d 超下线=%d（%.1f%%）%n",
        maxLoad,
        minLoad,
        total / nodeCount,
        lowerBound,
        maxLoad - lowerBound,
        100.0 * (maxLoad - lowerBound) / Math.max(1L, lowerBound));
  }

  private static int[] placeGreedy(List<DbPlace> databases, int nodeCount) {
    long[] loads = new long[nodeCount];
    int[] owner = new int[databases.size()];
    for (int i = 0; i < databases.size(); i++) {
      int node = 0;
      for (int candidate = 1; candidate < nodeCount; candidate++) {
        if (loads[candidate] < loads[node]) {
          node = candidate;
        }
      }
      owner[i] = node;
      loads[node] += databases.get(i).bytes;
    }
    return owner;
  }

  /** Single moves and pairwise swaps, as long as (max bytes, max files, sum of squares) drops. */
  private static int[] refinePlacement(List<DbPlace> databases, int nodeCount, int[] start) {
    int[] owner = start.clone();
    long[] loads = loadsOf(databases, nodeCount, owner);
    int[] files = filesOf(databases, nodeCount, owner);
    for (int round = 0; round < 200; round++) {
      int[] bestOwner = null;
      long[] bestLoads = null;
      int[] bestFiles = null;
      for (int i = 0; i < databases.size(); i++) {
        for (int node = 0; node < nodeCount; node++) {
          if (node == owner[i]) {
            continue;
          }
          int[] candidate = owner.clone();
          candidate[i] = node;
          long[] candidateLoads = loadsOf(databases, nodeCount, candidate);
          int[] candidateFiles = filesOf(databases, nodeCount, candidate);
          if (better(candidateLoads, candidateFiles, bestLoads, bestFiles)) {
            bestOwner = candidate;
            bestLoads = candidateLoads;
            bestFiles = candidateFiles;
          }
        }
      }
      if (databases.size() > 200) {
        // Pairwise swaps are quadratic in the database count; a run with that many databases is
        // already balanced by the greedy step and the single moves above.
        if (bestOwner == null) {
          return owner;
        }
        owner = bestOwner;
        continue;
      }
      for (int i = 0; i < databases.size(); i++) {
        for (int j = i + 1; j < databases.size(); j++) {
          if (owner[i] == owner[j]) {
            continue;
          }
          int[] candidate = owner.clone();
          int temp = candidate[i];
          candidate[i] = candidate[j];
          candidate[j] = temp;
          long[] candidateLoads = loadsOf(databases, nodeCount, candidate);
          int[] candidateFiles = filesOf(databases, nodeCount, candidate);
          if (better(candidateLoads, candidateFiles, bestLoads, bestFiles)) {
            bestOwner = candidate;
            bestLoads = candidateLoads;
            bestFiles = candidateFiles;
          }
        }
      }
      if (bestOwner == null) {
        return owner;
      }
      owner = bestOwner;
      loads = bestLoads;
      files = bestFiles;
    }
    return owner;
  }

  private static long[] loadsOf(List<DbPlace> databases, int nodeCount, int[] owner) {
    long[] loads = new long[nodeCount];
    for (int i = 0; i < databases.size(); i++) {
      loads[owner[i]] += databases.get(i).bytes;
    }
    return loads;
  }

  private static int[] filesOf(List<DbPlace> databases, int nodeCount, int[] owner) {
    int[] files = new int[nodeCount];
    for (int i = 0; i < databases.size(); i++) {
      files[owner[i]] += databases.get(i).files;
    }
    return files;
  }

  /** Lexicographic: smaller largest node wins, then fewer files on the largest node, then balance. */
  private static boolean better(long[] loads, int[] files, long[] bestLoads, int[] bestFiles) {
    if (bestLoads == null) {
      return true;
    }
    long maxLoad = 0L;
    long bestMaxLoad = 0L;
    int maxFiles = 0;
    int bestMaxFiles = 0;
    long sumSquares = 0L;
    long bestSumSquares = 0L;
    for (int i = 0; i < loads.length; i++) {
      maxLoad = Math.max(maxLoad, loads[i]);
      bestMaxLoad = Math.max(bestMaxLoad, bestLoads[i]);
      maxFiles = Math.max(maxFiles, files[i]);
      bestMaxFiles = Math.max(bestMaxFiles, bestFiles[i]);
      sumSquares += loads[i] * loads[i];
      bestSumSquares += bestLoads[i] * bestLoads[i];
    }
    if (maxLoad != bestMaxLoad) {
      return maxLoad < bestMaxLoad;
    }
    if (maxFiles != bestMaxFiles) {
      return maxFiles < bestMaxFiles;
    }
    return sumSquares < bestSumSquares;
  }

  private static long bytesOf(List<Placed> items) {
    long bytes = 0;
    for (Placed item : items) {
      bytes += item.bytes;
    }
    return bytes;
  }

  private static Map<String, List<IMeasurementSchema>> fieldSchemas(TsFileSequenceReader reader)
      throws IOException {
    Map<String, List<IMeasurementSchema>> fieldsByTable = new HashMap<>();
    for (Map.Entry<String, TableSchema> entry : reader.getTableSchemaMap().entrySet()) {
      List<IMeasurementSchema> columns = entry.getValue().getColumnSchemas();
      List<ColumnCategory> categories = entry.getValue().getColumnTypes();
      List<IMeasurementSchema> fields = new ArrayList<>();
      for (int i = 0; i < columns.size(); i++) {
        if (categories.get(i) == ColumnCategory.FIELD) {
          fields.add(columns.get(i));
        }
      }
      fieldsByTable.put(entry.getKey(), fields);
    }
    return fieldsByTable;
  }

  private static String tableName(IDeviceID device) {
    Object segment = device.segment(0);
    return segment == null ? "" : segment.toString();
  }

  private static File doneFile(File output, Group group) {
    return new File(new File(new File(output, "_build"), group.database), group.fileName());
  }

  /** The union of the table schemas of every source file of the plan, so that an output file keeps
   * the schema entry of every table that has a chunk in it. */
  private static Map<String, TableSchema> mergedTableSchemas(ReadPlan plan) {
    if (plan.files.isEmpty()) {
      return null;
    }
    Map<String, TableSchema> merged = new HashMap<>();
    for (SourceSlice slice : plan.files) {
      if (slice.tableSchemas != null) {
        merged.putAll(slice.tableSchemas);
      }
    }
    return merged;
  }

  private static Out openWriter(File output, Group group) throws IOException {
    return openWriter(output, group, batchBytes, true, null);
  }

  private static Out openWriter(
      File output,
      Group group,
      int batchSize,
      boolean async,
      Map<String, TableSchema> tableSchemas)
      throws IOException {
    File done = doneFile(output, group);
    Files.createDirectories(done.getParentFile().toPath());
    File temp = new File(done.getParentFile(), done.getName() + ".tmp");
    Files.deleteIfExists(temp.toPath());
    BatchOutput batch = new BatchOutput(temp, batchSize, async, fsyncFiles);
    TsFileIOWriter writer = new TsFileIOWriter(batch);
    if (tableSchemas == null || tableSchemas.isEmpty()) {
      writer.setGenerateTableSchema(true);
    } else {
      // Write the schema the source file declares. Letting the writer generate it renames the tag
      // columns to __levelN and drops the TIME column, and a LOAD then sees a different time column
      // and falls back to the chunk-splitting path.
      for (TableSchema tableSchema : tableSchemas.values()) {
        writer.getSchema().registerTableSchema(tableSchema);
      }
    }
    return new Out(temp, done, writer, batch);
  }

  private static void verify(String[] args) throws Exception {
    if (args.length < 2) {
      usage();
      System.exit(2);
    }
    File output = new File(args[1]);
    int slotNum = args.length > 2 ? Integer.parseInt(args[2]) : 1000;
    SeriesPartitionExecutor hasher = new BKDRHashExecutor(slotNum);
    List<File> files = new ArrayList<>();
    collectTsFiles(output, null, files);
    Map<String, Map<Integer, Set<File>>> seen = new HashMap<>();
    // One file per (slot, time partition): the file count must equal the number of pairs.
    Map<String, List<File>> pairs = new HashMap<>();
    int bad = 0;
    for (File file : files) {
      String problem = checkFile(file, hasher, seen);
      if (problem != null) {
        bad++;
        System.out.println("BAD " + file.getAbsolutePath() + " " + problem);
      }
      int[] range = fileRange(file.getName());
      if (range != null && range[0] == range[1]) {
        pairs
            .computeIfAbsent(
                file.getParentFile().getParentFile().getName()
                    + '\0'
                    + file.getParentFile().getName()
                    + '\0'
                    + range[0]
                    + '\0'
                    + partitionOfName(file.getName()),
                key -> new ArrayList<>())
            .add(file);
      }
    }
    int shared = 0;
    for (Map<Integer, Set<File>> slots : seen.values()) {
      for (Set<File> filesOfSlot : slots.values()) {
        if (filesOfSlot.size() > 1) {
          shared++;
        }
      }
    }
    int duplicatedPairs = 0;
    for (List<File> filesOfPair : pairs.values()) {
      if (filesOfPair.size() > 1) {
        duplicatedPairs++;
      }
    }
    System.out.printf(
        "verified files=%d slot_partition_pairs=%d bad=%d slots_in_multiple_files=%d pairs_in_multiple_files=%d%n",
        files.size(), pairs.size(), bad, shared, duplicatedPairs);
    if (bad > 0 || (files.size() != pairs.size() && duplicatedPairs > 0)) {
      System.exit(1);
    }
  }

  private static void collectTsFiles(File dir, File skip, List<File> files) {
    if (skip != null && dir.equals(skip)) {
      return;
    }
    File[] children = dir.listFiles();
    if (children == null) {
      return;
    }
    for (File child : children) {
      if (child.isDirectory()) {
        collectTsFiles(child, skip, files);
      } else if (child.getName().endsWith(".tsfile")) {
        files.add(child);
      }
    }
  }

  /** Time partition encoded in a pile file name, or {@link Long#MIN_VALUE} for the older grain. */
  private static long partitionOfName(String name) {
    int marker = name.lastIndexOf("_p");
    if (marker < 0 || !name.endsWith(".tsfile")) {
      return Long.MIN_VALUE;
    }
    try {
      return Long.parseLong(name.substring(marker + 2, name.length() - ".tsfile".length()));
    } catch (NumberFormatException exception) {
      return Long.MIN_VALUE;
    }
  }

  private static int[] fileRange(String name) {
    int marker = name.lastIndexOf("_s");
    if (marker < 0 || !name.endsWith(".tsfile")) {
      return null;
    }
    String body = name.substring(marker + 2, name.length() - ".tsfile".length());
    int underscore = body.indexOf('_');
    if (underscore >= 0) {
      body = body.substring(0, underscore);
    }
    int dash = body.indexOf('-');
    try {
      if (dash < 0) {
        int slot = Integer.parseInt(body);
        return new int[] {slot, slot};
      }
      return new int[] {
        Integer.parseInt(body.substring(0, dash)), Integer.parseInt(body.substring(dash + 1))
      };
    } catch (NumberFormatException exception) {
      return null;
    }
  }

  private static String checkFile(
      File file, SeriesPartitionExecutor hasher, Map<String, Map<Integer, Set<File>>> seen)
      throws IOException {
    int[] range = fileRange(file.getName());
    if (range == null || range[0] > range[1]) {
      return "文件名没有槽范围";
    }
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath())) {
      boolean table = !reader.getTableSchemaMap().isEmpty();
      String treePrefix = null;
      int devices = 0;
      int minSlot = Integer.MAX_VALUE;
      int maxSlot = Integer.MIN_VALUE;
      List<IDeviceID> deviceById = new ArrayList<>();
      List<long[]> places = new ArrayList<>();
      for (IDeviceID device : reader.getAllDevices()) {
        devices++;
        int deviceId = deviceById.size();
        deviceById.add(device);
        int deviceSlot = hasher.getSeriesPartitionSlot(device).getSlotId();
        minSlot = Math.min(minSlot, deviceSlot);
        maxSlot = Math.max(maxSlot, deviceSlot);
        if (deviceSlot < range[0] || deviceSlot > range[1]) {
          return "设备槽 " + deviceSlot + " 不在 " + range[0] + "-" + range[1];
        }
        if (!table) {
          String prefix = treeDatabase(device);
          if (treePrefix == null) {
            treePrefix = prefix;
          } else if (!treePrefix.equals(prefix)) {
            return "多个库前缀 " + treePrefix + " 和 " + prefix;
          }
        }
        List<AbstractAlignedChunkMetadata> chunks = reader.getAlignedChunkMetadata(device, false);
        if (chunks == null || chunks.isEmpty()) {
          return "设备没有对齐 chunk " + device;
        }
        String databaseName = table ? file.getParentFile().getName() : treePrefix;
        seen.computeIfAbsent(databaseName, key -> new HashMap<>())
            .computeIfAbsent(deviceSlot, key -> new HashSet<>())
            .add(file);
        if (!chunkTimesIncrease(chunks)) {
          return "设备时间不是递增的 " + device;
        }
        for (AbstractAlignedChunkMetadata chunk : chunks) {
          places.add(new long[] {chunk.getTimeChunkMetadata().getOffsetOfChunkHeader(), deviceId});
          List<IChunkMetadata> values = chunk.getValueChunkMetadataList();
          if (values == null) {
            continue;
          }
          for (IChunkMetadata value : values) {
            if (value != null) {
              places.add(new long[] {value.getOffsetOfChunkHeader(), deviceId});
            }
          }
        }
      }
      places.sort(Comparator.comparingLong(place -> place[0]));
      boolean[] closed = new boolean[deviceById.size()];
      int current = -1;
      for (long[] place : places) {
        int id = (int) place[1];
        if (id == current) {
          continue;
        }
        if (current >= 0) {
          closed[current] = true;
        }
        if (closed[id]) {
          return "设备的 Chunk 不连续: " + deviceById.get(id);
        }
        current = id;
      }
      if (devices == 0) {
        return "没有设备";
      }
      if (minSlot != range[0] || maxSlot != range[1]) {
        return "内容槽 " + minSlot + "-" + maxSlot + " 与文件名不一致";
      }
      if (!table && treePrefix != null && !file.getParentFile().getName().equals(treePrefix)) {
        return "目录是 " + file.getParentFile().getName() + "，前缀是 " + treePrefix;
      }
      return null;
    }
  }

  /**
   * Sequential batch of {@code batchSize} bytes. A full batch is handed to a background
   * thread, and up to {@link #WRITE_AHEAD} batches stay in flight. {@link #flush()} does
   * not spill, so a device change does not cut the batch. {@link #force()} writes the tail
   * and, when {@code fsync} is on, forces the finished file.
   */
  private static final class BatchOutput extends OutputStream implements TsFileOutput {

    /**
     * One batch buffer per open file is alive at the same time, and a zeroed {@code byte[]} of
     * 256 KiB per output file is real allocation work when a run has thousands of files. Buffers
     * of a closed file are recycled instead of allocated again.
     */
    private static final java.util.concurrent.ConcurrentLinkedQueue<byte[]> FREE_BATCHES =
        new java.util.concurrent.ConcurrentLinkedQueue<>();

    private final FileOutputStream stream;
    private final FileChannel channel;
    private final ExecutorService io;
    private final boolean async;
    private final boolean fsync;
    private final byte[] buffer;
    private final ArrayDeque<Future<?>> inflight = new ArrayDeque<>();
    private int used;
    private long position;
    private boolean closed;

    BatchOutput(File file, int batchSize) throws IOException {
      this(file, batchSize, true, true);
    }

    BatchOutput(File file, int batchSize, boolean async, boolean fsync) throws IOException {
      if (batchSize <= 0) {
        throw new IOException("攒批字节必须大于 0");
      }
      this.async = async;
      this.fsync = fsync;
      this.stream = new FileOutputStream(file);
      this.channel = stream.getChannel();
      this.buffer = borrowBatch(batchSize);
      if (async) {
        this.io =
            Executors.newSingleThreadExecutor(
                runnable -> {
                  Thread thread = new Thread(runnable, "slot-io");
                  thread.setDaemon(true);
                  return thread;
                });
      } else {
        this.io = null;
      }
    }

    private static byte[] borrowBatch(int batchSize) {
      byte[] recycled = FREE_BATCHES.poll();
      if (recycled != null && recycled.length == batchSize) {
        return recycled;
      }
      return new byte[batchSize];
    }

    @Override
    public void write(int value) throws IOException {
      if (used == buffer.length) {
        spill();
      }
      buffer[used++] = (byte) value;
      position++;
    }

    @Override
    public void write(byte[] data, int offset, int length) throws IOException {
      int index = offset;
      int remaining = length;
      while (remaining > 0) {
        if (used == buffer.length) {
          spill();
        }
        int step = Math.min(buffer.length - used, remaining);
        System.arraycopy(data, index, buffer, used, step);
        used += step;
        index += step;
        remaining -= step;
        position += step;
      }
    }

    @Override
    public void write(byte[] data) throws IOException {
      write(data, 0, data.length);
    }

    @Override
    public void write(byte value) throws IOException {
      write(value & 0xFF);
    }

    @Override
    public void write(ByteBuffer data) throws IOException {
      if (data.hasArray()) {
        write(data.array(), data.arrayOffset() + data.position(), data.remaining());
        data.position(data.limit());
        return;
      }
      byte[] copy = new byte[data.remaining()];
      data.get(copy);
      write(copy);
    }

    @Override
    public long getPosition() {
      return position;
    }

    @Override
    public OutputStream wrapAsStream() {
      return this;
    }

    @Override
    public void flush() {
      // TsFileIOWriter.endChunkGroup calls this once per device. Spilling here would
      // cut the batch into one write per device.
    }

    /** Device changes keep the current batch. The file is forced in {@link #force()}. */
    void syncData() {}

    @Override
    public void truncate(long size) throws IOException {
      finish();
      channel.truncate(size);
      position = size;
    }

    @Override
    public void force() throws IOException {
      if (closed) {
        return;
      }
      finish();
      if (fsync) {
        channel.force(true);
      }
    }

    @Override
    public void close() throws IOException {
      if (closed) {
        return;
      }
      closed = true;
      try {
        finish();
      } finally {
        if (io != null) {
          io.shutdown();
        }
        stream.close();
        FREE_BATCHES.offer(buffer);
      }
    }

    private void spill() throws IOException {
      submit(false);
    }

    private void finish() throws IOException {
      submit(true);
      while (!inflight.isEmpty()) {
        await(inflight.removeFirst());
      }
    }

    private void submit(boolean partial) throws IOException {
      if (used == 0 || (!partial && used < buffer.length)) {
        return;
      }
      while (inflight.size() >= WRITE_AHEAD) {
        await(inflight.removeFirst());
      }
      long at = position - used;
      if (!async) {
        // The write completes before the buffer is touched again, so it needs no copy.
        int length = used;
        used = 0;
        writeAtBuffer(buffer, 0, length, at);
        return;
      }
      byte[] copy = new byte[used];
      System.arraycopy(buffer, 0, copy, 0, used);
      used = 0;
      inflight.addLast(io.submit(() -> writeAt(copy, at)));
    }

    private Object writeAt(byte[] copy, long at) throws IOException {
      writeAtBuffer(copy, 0, copy.length, at);
      return null;
    }

    private void writeAtBuffer(byte[] data, int offset, int length, long at) throws IOException {
      ByteBuffer buffer = ByteBuffer.wrap(data, offset, length);
      long writeAt = at;
      while (buffer.hasRemaining()) {
        int wrote = channel.write(buffer, writeAt);
        if (wrote <= 0) {
          throw new IOException("写入没有进展");
        }
        writeAt += wrote;
      }
    }

    private static void await(Future<?> job) throws IOException {
      try {
        job.get();
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IOException(interrupted);
      } catch (ExecutionException exception) {
        Throwable cause = exception.getCause() == null ? exception : exception.getCause();
        if (cause instanceof IOException) {
          throw (IOException) cause;
        }
        throw new IOException(cause);
      }
    }
  }

  private static final class SlotRecord {
    final String database;
    final int slot;
    final String fileName;
    final long fileBytes;
    final int devices;
    final int chunks;
    final boolean kept;
    final String times;
    String relativePath;

    SlotRecord(
        String database,
        int slot,
        String fileName,
        long fileBytes,
        int devices,
        int chunks,
        boolean kept,
        String times,
        String relativePath) {
      this.database = database;
      this.slot = slot;
      this.fileName = fileName;
      this.fileBytes = fileBytes;
      this.devices = devices;
      this.chunks = chunks;
      this.kept = kept;
      this.times = times;
      this.relativePath = relativePath;
    }

    String line() {
      return database
          + '\t'
          + slot
          + '\t'
          + fileName
          + '\t'
          + fileBytes
          + '\t'
          + devices
          + '\t'
          + chunks
          + '\t'
          + (kept ? 1 : 0)
          + '\t'
          + times
          + '\t'
          + relativePath;
    }
  }

  private static String progressHeader(
      String hashName, int slotNum, long targetBytes, long timeInterval, long timeOrigin, int level) {
    // The grain is part of the header: outputs of the older per-slot grain must not be resumed as
    // if they were piles of one time partition each.
    return "v2-pile\t"
        + hashName
        + '\t'
        + slotNum
        + '\t'
        + targetBytes
        + '\t'
        + timeInterval
        + '\t'
        + timeOrigin
        + '\t'
        + level;
  }

  private static File progressFile(File output) {
    return new File(new File(output, "_build"), "slots-done.tsv");
  }

  private static boolean prepareOutput(File output, int nodeCount, String header) throws IOException {
    Files.createDirectories(output.toPath());
    File progress = progressFile(output);
    if (!progress.isFile()) {
      deleteTree(new File(output, "_build"));
      for (int node = 1; node <= nodeCount; node++) {
        deleteTree(new File(output, "node" + node));
      }
      Files.createDirectories(new File(output, "_build").toPath());
      return false;
    }
    List<String> lines = Files.readAllLines(progress.toPath());
    if (lines.isEmpty() || !header.equals(lines.get(0))) {
      throw new IllegalArgumentException(
          "已有拆分进度的参数和这次不一致。进度文件 "
              + progress.getAbsolutePath()
              + " 请换一个输出目录，或删掉该文件后重来");
    }
    deleteTemps(output);
    return true;
  }

  private static void deleteTree(File file) throws IOException {
    if (!file.exists()) {
      return;
    }
    if (file.isDirectory()) {
      File[] children = file.listFiles();
      if (children != null) {
        for (File child : children) {
          deleteTree(child);
        }
      }
    }
    Files.delete(file.toPath());
  }

  private static void deleteTemps(File dir) throws IOException {
    File[] children = dir.listFiles();
    if (children == null) {
      return;
    }
    for (File child : children) {
      if (child.isDirectory()) {
        deleteTemps(child);
      } else if (child.getName().endsWith(".tmp")) {
        Files.deleteIfExists(child.toPath());
      }
    }
  }

  /**
   * Index of the progress records by database, file name and slot. It is mutated only while the
   * record list is locked (the list is the lock object the writers synchronize on); it lets a
   * sealed file update its records without scanning every record of every database, which made
   * sealing quadratic in the slot count.
   */
  private static final Map<String, SlotRecord> recordBySlot = new HashMap<>();

  private static final Set<String> recordedFiles = new HashSet<>();

  private static String recordKey(String database, String fileName, int slot) {
    return database + '\0' + fileName + '\0' + slot;
  }

  private static void indexRecord(SlotRecord record) {
    recordBySlot.put(recordKey(record.database, record.fileName, record.slot), record);
    recordedFiles.add(record.database + '\0' + record.fileName);
  }

  private static void rebuildRecordIndex(List<SlotRecord> records) {
    recordBySlot.clear();
    recordedFiles.clear();
    for (SlotRecord record : records) {
      indexRecord(record);
    }
  }

  private static List<SlotRecord> loadProgress(File output, String header) throws IOException {
    File progress = progressFile(output);
    List<SlotRecord> records = new ArrayList<>();
    if (!progress.isFile()) {
      rebuildRecordIndex(records);
      return records;
    }
    List<String> lines = Files.readAllLines(progress.toPath());
    if (lines.isEmpty() || !header.equals(lines.get(0))) {
      throw new IOException("进度文件参数不一致: " + progress.getAbsolutePath());
    }
    for (int i = 1; i < lines.size(); i++) {
      String line = lines.get(i);
      if (line.isEmpty()) {
        continue;
      }
      String[] field = line.split("\t", -1);
      if (field.length != 9) {
        throw new IOException("进度文件第 " + (i + 1) + " 行无法识别: " + progress.getAbsolutePath());
      }
      records.add(
          new SlotRecord(
              field[0],
              Integer.parseInt(field[1]),
              field[2],
              Long.parseLong(field[3]),
              Integer.parseInt(field[4]),
              Integer.parseInt(field[5]),
              "1".equals(field[6]),
              field[7],
              field[8]));
    }
    rebuildRecordIndex(records);
    return records;
  }

  private static void storeProgress(File output, String header, List<SlotRecord> records)
      throws IOException {
    File progress = progressFile(output);
    Files.createDirectories(progress.getParentFile().toPath());
    File tmp = new File(progress.getParentFile(), progress.getName() + ".tmp");
    StringBuilder body = new StringBuilder();
    body.append(header).append('\n');
    for (SlotRecord record : records) {
      body.append(record.line()).append('\n');
    }
    try (FileOutputStream stream = new FileOutputStream(tmp)) {
      stream.write(body.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
      stream.getFD().sync();
    }
    Files.move(tmp.toPath(), progress.toPath(), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
  }

  private static void relocateProgress(File output, String header) throws IOException {
    File progress = progressFile(output);
    if (!progress.isFile()) {
      return;
    }
    List<SlotRecord> records = loadProgress(output, header);
    for (SlotRecord record : records) {
      File found = locate(output, record);
      if (found != null) {
        record.relativePath = output.toPath().relativize(found.toPath()).toString();
      }
    }
    storeProgress(output, header, records);
  }

  private static void rememberFile(
      File output, List<SlotRecord> records, Placed item, List<Integer> slots) {
    String fileName = item.file.getName();
    String fileKey = item.database + '\0' + fileName;
    // A fresh run never holds a record for this file, so the scan of the whole record list - which
    // made sealing quadratic in the number of slots - only runs for a file a previous run recorded.
    if (!recordedFiles.add(fileKey)) {
      records.removeIf(
          record -> record.database.equals(item.database) && record.fileName.equals(fileName));
      recordBySlot.keySet().removeIf(key -> key.startsWith(fileKey + '\0'));
      recordedFiles.add(fileKey);
    }
    String relative = output.toPath().relativize(item.file.getAbsoluteFile().toPath()).toString();
    for (int slot : slots) {
      SlotRecord record =
          new SlotRecord(
              item.database,
              slot,
              fileName,
              item.bytes,
              item.devices,
              item.chunks,
              item.kept,
              item.timeLabel,
              relative);
      records.add(record);
      indexRecord(record);
    }
  }

  private static void retainFinished(List<SlotRecord> records, List<Placed> placed) {
    Set<String> keep = new HashSet<>();
    for (Placed item : placed) {
      keep.add(item.database + "\0" + item.file.getName());
    }
    records.removeIf(record -> !keep.contains(record.database + "\0" + record.fileName));
    rebuildRecordIndex(records);
  }

  private static SlotRecord findRecord(
      List<SlotRecord> records, String database, int slot, String fileName) {
    SlotRecord record = recordBySlot.get(recordKey(database, fileName, slot));
    if (record != null) {
      return record;
    }
    for (SlotRecord candidate : records) {
      if (candidate.database.equals(database)
          && candidate.slot == slot
          && candidate.fileName.equals(fileName)) {
        return candidate;
      }
    }
    return null;
  }

  private static Placed finishedGroup(
      File output, List<SlotRecord> records, Group group, File done) {
    List<SlotRecord> matched = new ArrayList<>();
    for (int slot : group.slots) {
      SlotRecord record = findRecord(records, group.database, slot, done.getName());
      if (record == null) {
        return null;
      }
      matched.add(record);
    }
    SlotRecord sample = matched.get(0);
    File found = locate(output, sample);
    if (found == null) {
      return null;
    }
    for (SlotRecord record : matched) {
      if (record.fileBytes != found.length()) {
        return null;
      }
    }
    Placed item = new Placed();
    item.database = sample.database;
    item.start = group.start;
    item.end = group.end;
    item.slotCount = group.slots.size();
    item.devices = sample.devices;
    item.chunks = sample.chunks;
    item.kept = sample.kept;
    item.timeLabel = sample.times;
    item.bytes = found.length();
    item.file = found;
    return item;
  }

  private static File locate(File output, SlotRecord record) {
    File direct = new File(output, record.relativePath);
    if (direct.isFile() && direct.length() == record.fileBytes) {
      return direct;
    }
    File build = new File(new File(new File(output, "_build"), record.database), record.fileName);
    if (build.isFile() && build.length() == record.fileBytes) {
      return build;
    }
    File[] nodes = output.listFiles(file -> file.isDirectory() && file.getName().startsWith("node"));
    if (nodes != null) {
      for (File node : nodes) {
        File candidate = new File(new File(node, record.database), record.fileName);
        if (candidate.isFile() && candidate.length() == record.fileBytes) {
          return candidate;
        }
      }
    }
    return null;
  }

  private static String seconds(long nanos) {
    return String.format("%.3f", nanos / 1_000_000_000.0);
  }
}
