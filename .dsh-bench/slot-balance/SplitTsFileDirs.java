import org.apache.iotdb.commons.partition.executor.SeriesPartitionExecutor;
import org.apache.iotdb.commons.utils.TimePartitionUtils;

import java.io.File;
import java.lang.reflect.Constructor;
import java.util.HashMap;
import java.util.Map;

/**
 * Pile splitter. A source file that is already one series slot is hardlinked and not
 * rewritten. A source file with several slots is split on whole aligned chunks. Rewritten
 * chunks of one slot are merged into one file, and adjacent slots share that file until it
 * reaches the target size. A slot is not cut to stay under the target, and the same slot may
 * also remain in a hardlinked source file. Each finished file goes to one node.
 */
public class SplitTsFileDirs {
  public static void main(String[] args) throws Exception {
    Map<String, String> option = parse(args);
    if (option.containsKey("help") || !option.containsKey("input")) {
      usage();
      if (!option.containsKey("input")) {
        System.exit(2);
      }
      return;
    }
    File input = new File(option.get("input"));
    if (!input.isDirectory()) {
      throw new IllegalArgumentException("输入目录不存在: " + input.getAbsolutePath());
    }
    File output =
        option.containsKey("output")
            ? new File(option.get("output"))
            : new File(input.getParentFile() == null ? input : input.getParentFile(), "piles");
    if (output.getAbsoluteFile().equals(input.getAbsoluteFile())) {
      throw new IllegalArgumentException("输出目录不能是输入目录");
    }
    String hashName = option.getOrDefault("hash", "BKDR");
    int slotNum = Integer.parseInt(option.getOrDefault("slots", "1000"));
    long timeInterval = Long.parseLong(option.getOrDefault("time-interval", "604800000"));
    long timeOrigin = Long.parseLong(option.getOrDefault("time-origin", "0"));
    int nodes = Integer.parseInt(option.getOrDefault("nodes", "3"));
    int databaseLevel = Integer.parseInt(option.getOrDefault("database-level", "1"));
    long targetBytes =
        Long.parseLong(option.getOrDefault("target-bytes", Long.toString(SplitBySlotTime.DEFAULT_TARGET_BYTES)));
    int batchBytes =
        Integer.parseInt(option.getOrDefault("batch-bytes", Integer.toString(SplitBySlotTime.DEFAULT_BATCH_BYTES)));
    int readThreads =
        Integer.parseInt(
            option.getOrDefault("read-threads", Integer.toString(SplitBySlotTime.DEFAULT_READ_THREADS)));
    int scanThreads =
        Integer.parseInt(
            option.getOrDefault(
                "scan-threads", Integer.toString(SplitBySlotTime.DEFAULT_SCAN_THREADS)));
    boolean fsync = Boolean.parseBoolean(option.getOrDefault("fsync", "false"));
    if (option.containsKey("dry-run")) {
      throw new IllegalArgumentException("分堆会按 Chunk 生成新文件，不支持 --dry-run");
    }
    // --pack-merge: merge each (database, time partition) into a big TsFile, then pack the
    // databases into nodeK piles (a database is never split across nodes).
    if (option.containsKey("pack-merge")) {
      File stage = new File(output, "_stage");
      deleteRecursively(stage);
      SplitBySlotTime.mergeIntoPiles(
          input,
          stage,
          hasher(hashName, slotNum),
          slotNum,
          databaseLevel,
          hashName,
          timeInterval,
          timeOrigin,
          batchBytes,
          readThreads,
          scanThreads,
          fsync);
      SplitBySlotTime.packByDatabase(stage, output, nodes, false, false);
      deleteRecursively(stage);
      return;
    }
    // --merge: merge each (database, time partition) pile into one big TsFile (sequential merge).
    if (option.containsKey("merge")) {
      SplitBySlotTime.mergeIntoPiles(
          input,
          output,
          hasher(hashName, slotNum),
          slotNum,
          databaseLevel,
          hashName,
          timeInterval,
          timeOrigin,
          batchBytes,
          readThreads,
          scanThreads,
          fsync);
      return;
    }
    // Agreed usage: the default is database-level packing, a database is never split by slot.
    // Slot splitting stays available as an opt-in mode (--by-slot) for the cases that need it.
    if (!option.containsKey("by-slot")) {
      SplitBySlotTime.packByDatabase(
          input, output, nodes, option.containsKey("copy"), option.containsKey("dry-run"));
      return;
    }
    SeriesPartitionExecutor hasher = hasher(hashName, slotNum);
    SplitBySlotTime.splitIntoPiles(
        input,
        output,
        hasher,
        slotNum,
        nodes,
        targetBytes,
        databaseLevel,
        hashName,
        timeInterval,
        timeOrigin,
        batchBytes,
        readThreads,
        scanThreads,
        fsync);
    System.out.println("分堆目录 " + output.getAbsolutePath());
    System.out.println("耗时 " + new File(output, "timing.txt").getAbsolutePath());
  }

  private static void deleteRecursively(final File file) {
    File[] children = file.listFiles();
    if (children != null) {
      for (File child : children) {
        deleteRecursively(child);
      }
    }
    file.delete();
  }

  private static void usage() {
    System.out.println(
        "用法: split-tsfile-dirs.sh --input <TsFile目录> [选项]\n"
            + "  --output <目录>          分堆目录。不填则是输入目录上一级的 piles\n"
            + "  --nodes <数量>           节点数，生成 node1..nodeN，默认 3\n"
            + "  （默认）                 按库整份分堆：每个库一个堆，按字节均衡到各节点，库不拆\n"
            + "  --by-slot                改为按槽拆分（每个库的每个时间分区再按槽拆成文件）\n"
            + "  --merge                  合并模式：每个（库, 时间分区）合并成一个大 TsFile（顺序合并，chunk 直接拷贝）\n"
            + "  --pack-merge             合并后按库分堆：每个（库, 时间分区）一个大文件，再按库整份均衡到 nodeK\n"
            + "  --copy                   分库模式下复制文件（默认硬链接，要求同文件系统）\n"
            + "  --dry-run                分库模式下只打印计划，不落盘\n"
            + "  --hash BKDR|AP|JS|SDBM   序列槽哈希，默认 BKDR\n"
            + "  --slots <数量>           序列槽数量，默认 1000\n"
            + "  --time-interval <毫秒>   时间分区长度，默认 604800000（7 天）\n"
            + "  --time-origin <毫秒>     时间分区原点，默认 0\n"
            + "  --database-level <层级>  树模型在 root 之后取几段当库名，默认 1\n"
            + "  --target-bytes <字节>    保留参数。一个生成文件只放一个完整槽，不会把相邻槽拼在一起\n"
            + "  --batch-bytes <字节>     攒满多少字节再异步写出，默认 16777216。换 Device 不打断这次攒批\n"
            + "  --read-threads <数量>    同时拆几个分堆。一堆是一个库的一个时间分区，堆之间完全独立\n"
            + "  --scan-threads <数量>    同时扫描几个源文件读元数据，默认核数（最多 8）\n"
            + "  --fsync true|false       每个生成文件结束时是否 fsync，默认 false。几千个槽文件时 fsync 占大半时间，用前先 sync\n"
            + "已经是同一个槽的源文件不拆，直接链接。有多个槽的源文件按完整 Chunk 拆开。\n"
            + "先按库和时间分区分堆，再在每堆里按槽拆：Plan 只覆盖一堆，文件、Chunk 标记、Device 顺序\n"
            + "都只算这一堆的；一个库的多个时间分区不会再被装进同一个计划。\n"
            + "Chunk 归到它开始时间所在的时间分区，跨边界的 Chunk 不切。\n"
            + "一个生成文件只有一个槽、一个时间分区，命名 <数据库>_s<槽>_p<时间分区>.tsfile。\n"
            + "所以同一个槽在每个时间分区各有一个文件，文件数 = 槽数 × 有数据的分区数。\n"
            + "写完一个文件后，把里面的槽记到 <输出目录>/_build/slots-done.tsv。再次运行会跳过已记下的槽。\n"
            + "设备顺序跟着包含该槽设备最多的源文件，让大多数设备顺着这个文件读，设备内的 Chunk 在文件里连续。\n"
            + "不同的库不混在一个文件。同一个库的全部分文件放在同一台机器。\n"
            + "库按字节从大到小，放到当前字节最少的机器。耗时写到 <输出目录>/timing.txt。\n"
            + "表模型用子目录当库名，不用设备第一段。树模型去掉 root 后取前缀。");
  }

  private static Map<String, String> parse(String[] args) {
    Map<String, String> option = new HashMap<>();
    for (int i = 0; i < args.length; i++) {
      String arg = args[i];
      if (!arg.startsWith("--")) {
        throw new IllegalArgumentException("无法识别参数: " + arg);
      }
      String key = arg.substring(2);
      if ("help".equals(key)
          || "dry-run".equals(key)
          || "by-database".equals(key)
          || "by-slot".equals(key)
          || "merge".equals(key)
          || "pack-merge".equals(key)
          || "copy".equals(key)) {
        option.put(key, "true");
        continue;
      }
      if (i + 1 >= args.length) {
        throw new IllegalArgumentException("缺少取值: " + arg);
      }
      option.put(key, args[++i]);
    }
    return option;
  }

  private static SeriesPartitionExecutor hasher(String name, int slotNum) throws Exception {
    String className;
    switch (name.toUpperCase()) {
      case "BKDR":
        className = "org.apache.iotdb.commons.partition.executor.hash.BKDRHashExecutor";
        break;
      case "AP":
        className = "org.apache.iotdb.commons.partition.executor.hash.APHashExecutor";
        break;
      case "JS":
        className = "org.apache.iotdb.commons.partition.executor.hash.JSHashExecutor";
        break;
      case "SDBM":
        className = "org.apache.iotdb.commons.partition.executor.hash.SDBMHashExecutor";
        break;
      default:
        className = name;
        break;
    }
    Class<?> type = Class.forName(className);
    Constructor<?> constructor = type.getConstructor(int.class);
    return (SeriesPartitionExecutor) constructor.newInstance(slotNum);
  }
}
