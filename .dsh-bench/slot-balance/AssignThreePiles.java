import org.apache.iotdb.commons.partition.executor.SeriesPartitionExecutor;
import org.apache.iotdb.commons.utils.TimePartitionUtils;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.read.TsFileSequenceReader;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Groups existing TsFiles into N hard-link piles. Series slot follows the selected hash executor.
 * A file stays whole. The node choice keeps each series slot on one writer when the file contents
 * allow it, because every time partition of a slot is stored in that slot's data region.
 */
public class AssignThreePiles {
  public static void main(String[] args) throws Exception {
    Map<String, String> option = parse(args);
    if (option.containsKey("help")) {
      usage();
      return;
    }
    File input = new File(option.getOrDefault("input", "/ssd/tsfile-tests/all"));
    String hashName = option.getOrDefault("hash", "BKDR");
    int slotNum = Integer.parseInt(option.getOrDefault("slots", "1000"));
    long timeInterval = Long.parseLong(option.getOrDefault("time-interval", "604800000"));
    long timeOrigin = Long.parseLong(option.getOrDefault("time-origin", "0"));
    int nodes = Integer.parseInt(option.getOrDefault("nodes", "3"));
    double balance = Double.parseDouble(option.getOrDefault("balance", "1.25"));
    boolean dryRun = option.containsKey("dry-run");
    String outputDefault =
        "/ssd/tsfile-tests/assign-" + hashName.toLowerCase() + "-s" + slotNum + "-t" + timeInterval;
    File output = new File(option.getOrDefault("output", outputDefault));
    if (slotNum <= 0 || nodes <= 0 || timeInterval <= 0 || balance < 1) {
      throw new IllegalArgumentException("slots、nodes、time-interval 必须大于 0，balance 不能小于 1");
    }
    TimePartitionUtils.setTimePartitionOrigin(timeOrigin);
    TimePartitionUtils.setTimePartitionInterval(timeInterval);
    SeriesPartitionExecutor hasher = hasher(hashName, slotNum);

    List<Item> items = new ArrayList<>();
    for (File database : databaseDirs(input)) {
      File[] sources = database.listFiles((dir, name) -> name.endsWith(".tsfile"));
      if (sources == null) {
        continue;
      }
      Arrays.sort(sources, Comparator.comparing(File::getName));
      for (File source : sources) {
        items.add(scan(database.getName(), source, hasher, slotNum));
        System.out.printf(
            "扫描 %s/%s 槽=%d 时间=%s 字节=%d%n",
            database.getName(),
            source.getName(),
            items.get(items.size() - 1).slots.cardinality(),
            items.get(items.size() - 1).timeLabel,
            source.length());
      }
    }
    if (items.isEmpty()) {
      throw new IllegalArgumentException("没有找到 TsFile: " + input);
    }

    Map<String, List<Item>> byDatabase = new HashMap<>();
    for (Item item : items) {
      byDatabase.computeIfAbsent(item.database, key -> new ArrayList<>()).add(item);
    }
    for (List<Item> group : byDatabase.values()) {
      assign(group, nodes, slotNum, balance);
    }

    StringBuilder manifest = new StringBuilder();
    manifest.append("node\tdatabase\tfile\tbytes\ttime_partitions\tslots\tlocal_slots\tpath\n");
    if (!dryRun) {
      Files.createDirectories(output.toPath());
    }
    for (Item item : items) {
      File linked = new File(new File(output, "node" + (item.node + 1)), item.database);
      if (!dryRun) {
        Files.createDirectories(linked.toPath());
        link(item.file, new File(linked, item.file.getName()));
      }
      manifest
          .append(item.node + 1)
          .append('\t')
          .append(item.database)
          .append('\t')
          .append(item.file.getName())
          .append('\t')
          .append(item.bytes)
          .append('\t')
          .append(item.timeLabel)
          .append('\t')
          .append(item.slots.cardinality())
          .append('\t')
          .append(localSlots(item, byDatabase.get(item.database), slotNum, nodes))
          .append('\t')
          .append(dryRun ? "" : new File(linked, item.file.getName()).getAbsolutePath())
          .append('\n');
    }
    if (!dryRun) {
      Files.writeString(new File(output, "manifest.tsv").toPath(), manifest.toString());
    }

    System.out.printf(
        "哈希=%s 槽位数=%d 时间间隔=%d 时间原点=%d 节点=%d%n",
        hashName,
        slotNum,
        timeInterval,
        timeOrigin,
        nodes);
    System.out.println("database\tnode\tfiles\tbytes\texclusive_slots\tshared_slots\tlocal_bytes");
    long[] nodeBytes = new long[nodes];
    int[] nodeFiles = new int[nodes];
    long[] nodeLocal = new long[nodes];
    List<String> names = new ArrayList<>(byDatabase.keySet());
    names.sort(Comparator.naturalOrder());
    for (String name : names) {
      List<Item> group = byDatabase.get(name);
      long[][] slotBytes = slotBytes(group, slotNum, nodes);
      for (int node = 0; node < nodes; node++) {
        int files = 0;
        long bytes = 0;
        long local = 0;
        int exclusive = 0;
        int shared = 0;
        for (Item item : group) {
          if (item.node != node) {
            continue;
          }
          files++;
          bytes += item.bytes;
          local += localBytes(item, slotBytes);
        }
        for (int slot = 0; slot < slotNum; slot++) {
          int owners = owners(slotBytes, slot, nodes);
          if (owners == 0 || slotBytes[slot][node] == 0) {
            continue;
          }
          if (owners == 1) {
            exclusive++;
          } else {
            shared++;
          }
        }
        nodeBytes[node] += bytes;
        nodeFiles[node] += files;
        nodeLocal[node] += local;
        System.out.printf(
            "%s\t%d\t%d\t%d\t%d\t%d\t%d%n", name, node + 1, files, bytes, exclusive, shared, local);
      }
    }
    long total = 0;
    for (long bytes : nodeBytes) {
      total += bytes;
    }
    for (int node = 0; node < nodes; node++) {
      System.out.printf(
          "node%d files=%d bytes=%d local_bytes=%d local_ratio=%.1f%%%n",
          node + 1,
          nodeFiles[node],
          nodeBytes[node],
          nodeLocal[node],
          total == 0 ? 0 : nodeLocal[node] * 100.0 / total);
    }
    System.out.printf("全部字节=%d 可归到主节点的字节=%d%n", total, sum(nodeLocal));
    if (!dryRun) {
      System.out.println("输出 " + output.getAbsolutePath());
    }
  }

  private static void usage() {
    System.out.println(
        "用法: assign-3nodes.sh [选项]\n"
            + "  --hash BKDR|AP|JS|SDBM|类名    序列槽哈希，默认 BKDR\n"
            + "  --slots <数量>                序列槽数量，默认 1000\n"
            + "  --time-interval <毫秒>        时间分区长度，默认 604800000（7 天）\n"
            + "  --time-origin <毫秒>          时间分区原点，默认 0\n"
            + "  --nodes <数量>                分成几堆，默认 3\n"
            + "  --balance <倍数>              单堆字节不超过平均值的倍数，默认 1.25\n"
            + "  --input <目录>                默认 /ssd/tsfile-tests/all\n"
            + "  --output <目录>               默认 /ssd/tsfile-tests/assign-<hash>-s<槽>-t<间隔>\n"
            + "  --dry-run                     只打印分配，不建硬链接\n"
            + "同一个序列槽的所有时间分区会进同一个 DataRegion。文件不拆开，\n"
            + "所以一堆里的文件会带着它包含的全部分区；脚本让每个槽尽量只出现在一堆。");
  }

  private static Map<String, String> parse(String[] args) {
    Map<String, String> option = new HashMap<>();
    for (int i = 0; i < args.length; i++) {
      String arg = args[i];
      if (!arg.startsWith("--")) {
        throw new IllegalArgumentException("无法识别参数: " + arg);
      }
      String key = arg.substring(2);
      if ("help".equals(key) || "dry-run".equals(key)) {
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

  private static List<File> databaseDirs(File input) {
    List<File> databases = new ArrayList<>();
    File[] children = input.listFiles();
    if (children != null) {
      for (File child : children) {
        if (child.isDirectory() && hasTsFile(child)) {
          databases.add(child);
        }
      }
    }
    if (databases.isEmpty() && hasTsFile(input)) {
      databases.add(input);
    }
    databases.sort(Comparator.comparing(File::getName));
    return databases;
  }

  private static boolean hasTsFile(File dir) {
    File[] files = dir.listFiles((file, name) -> name.endsWith(".tsfile"));
    return files != null && files.length > 0;
  }

  private static Item scan(String database, File file, SeriesPartitionExecutor hasher, int slotNum)
      throws IOException {
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath())) {
      BitSet slots = new BitSet(slotNum);
      Set<Long> times = new HashSet<>();
      for (IDeviceID device : reader.getAllDevices()) {
        slots.set(hasher.getSeriesPartitionSlot(device).getSlotId());
        TimeseriesMetadata timeColumn = reader.readTimeseriesMetadata(device, "", false);
        if (timeColumn == null || timeColumn.getStatistics() == null) {
          continue;
        }
        times.add(TimePartitionUtils.getTimePartitionId(timeColumn.getStatistics().getStartTime()));
        times.add(TimePartitionUtils.getTimePartitionId(timeColumn.getStatistics().getEndTime()));
      }
      Item item = new Item();
      item.database = database;
      item.file = file;
      item.bytes = file.length();
      item.slots = slots;
      item.timeLabel = timeLabel(times);
      return item;
    }
  }

  private static String timeLabel(Set<Long> times) {
    List<Long> ids = new ArrayList<>(times);
    ids.sort(Comparator.naturalOrder());
    StringBuilder label = new StringBuilder();
    for (Long id : ids) {
      if (label.length() > 0) {
        label.append('-');
      }
      label.append(id);
    }
    return label.length() == 0 ? "unknown" : label.toString();
  }

  private static void assign(List<Item> items, int nodes, int slotNum, double balance) {
    items.sort(Comparator.comparingLong((Item item) -> item.bytes).reversed());
    long[] bytes = new long[nodes];
    BitSet[] owned = new BitSet[nodes];
    for (int node = 0; node < nodes; node++) {
      owned[node] = new BitSet(slotNum);
    }
    for (Item item : items) {
      long placed = sum(bytes);
      long cap = (long) Math.ceil((placed + item.bytes) / (double) nodes * balance);
      int best = -1;
      double bestScore = Double.NEGATIVE_INFINITY;
      for (int node = 0; node < nodes; node++) {
        if (bytes[node] + item.bytes > cap && hasRoom(bytes, item.bytes, cap)) {
          continue;
        }
        int overlap = intersection(item.slots, owned[node]);
        int conflict = 0;
        for (int other = 0; other < nodes; other++) {
          if (other != node) {
            conflict += intersection(item.slots, owned[other]);
          }
        }
        double score = overlap * 1_000_000.0 - conflict * 1_000.0 - bytes[node];
        if (score > bestScore) {
          bestScore = score;
          best = node;
        }
      }
      if (best < 0) {
        best = lightest(bytes);
      }
      item.node = best;
      bytes[best] += item.bytes;
      owned[best].or(item.slots);
    }
    for (int pass = 0; pass < 8; pass++) {
      boolean moved = false;
      for (Item item : items) {
        int from = item.node;
        double current = localRatio(items, slotNum, nodes);
        for (int node = 0; node < nodes; node++) {
          if (node == from) {
            continue;
          }
          item.node = node;
          if (!balanced(items, nodes, balance)) {
            item.node = from;
            continue;
          }
          double next = localRatio(items, slotNum, nodes);
          if (next > current + 1e-9) {
            current = next;
            from = node;
            moved = true;
          } else {
            item.node = from;
          }
        }
      }
      if (!moved) {
        break;
      }
    }
  }

  private static boolean hasRoom(long[] bytes, long fileBytes, long cap) {
    for (long used : bytes) {
      if (used + fileBytes <= cap) {
        return true;
      }
    }
    return false;
  }

  private static int lightest(long[] bytes) {
    int node = 0;
    for (int i = 1; i < bytes.length; i++) {
      if (bytes[i] < bytes[node]) {
        node = i;
      }
    }
    return node;
  }

  private static boolean balanced(List<Item> items, int nodes, double balance) {
    long[] bytes = new long[nodes];
    for (Item item : items) {
      bytes[item.node] += item.bytes;
    }
    long total = sum(bytes);
    if (total == 0) {
      return true;
    }
    long cap = (long) Math.ceil(total / (double) nodes * balance);
    for (long used : bytes) {
      if (used > cap) {
        return false;
      }
    }
    return true;
  }

  private static double localRatio(List<Item> items, int slotNum, int nodes) {
    long total = 0;
    long local = 0;
    long[][] slotBytes = slotBytes(items, slotNum, nodes);
    for (Item item : items) {
      total += item.bytes;
      local += localBytes(item, slotBytes);
    }
    return total == 0 ? 0 : local / (double) total;
  }

  private static long[][] slotBytes(List<Item> items, int slotNum, int nodes) {
    long[][] slotBytes = new long[slotNum][nodes];
    for (Item item : items) {
      for (int slot = item.slots.nextSetBit(0); slot >= 0; slot = item.slots.nextSetBit(slot + 1)) {
        slotBytes[slot][item.node] += item.bytes;
      }
    }
    return slotBytes;
  }

  private static long localBytes(Item item, long[][] slotBytes) {
    int total = item.slots.cardinality();
    if (total == 0) {
      return 0;
    }
    int owned = 0;
    int nodes = slotBytes[0].length;
    for (int slot = item.slots.nextSetBit(0); slot >= 0; slot = item.slots.nextSetBit(slot + 1)) {
      if (owner(slotBytes, slot, nodes) == item.node) {
        owned++;
      }
    }
    return item.bytes * owned / total;
  }

  private static int localSlots(Item item, List<Item> group, int slotNum, int nodes) {
    long[][] slotBytes = slotBytes(group, slotNum, nodes);
    int owned = 0;
    for (int slot = item.slots.nextSetBit(0); slot >= 0; slot = item.slots.nextSetBit(slot + 1)) {
      if (owner(slotBytes, slot, nodes) == item.node) {
        owned++;
      }
    }
    return owned;
  }

  private static int owner(long[][] slotBytes, int slot, int nodes) {
    int best = 0;
    for (int node = 1; node < nodes; node++) {
      if (slotBytes[slot][node] > slotBytes[slot][best]) {
        best = node;
      }
    }
    return best;
  }

  private static int owners(long[][] slotBytes, int slot, int nodes) {
    int count = 0;
    for (int node = 0; node < nodes; node++) {
      if (slotBytes[slot][node] > 0) {
        count++;
      }
    }
    return count;
  }

  private static int intersection(BitSet left, BitSet right) {
    BitSet copy = (BitSet) left.clone();
    copy.and(right);
    return copy.cardinality();
  }

  private static long sum(long[] values) {
    long total = 0;
    for (long value : values) {
      total += value;
    }
    return total;
  }

  private static void link(File source, File target) throws IOException {
    if (Files.exists(target.toPath())) {
      if (Files.isSameFile(source.toPath(), target.toPath())) {
        return;
      }
      Files.delete(target.toPath());
    }
    Files.createLink(target.toPath(), source.toPath());
  }

  private static final class Item {
    String database;
    File file;
    long bytes;
    BitSet slots;
    String timeLabel;
    int node;
  }
}
