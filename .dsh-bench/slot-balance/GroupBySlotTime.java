import org.apache.iotdb.commons.partition.executor.hash.BKDRHashExecutor;
import org.apache.iotdb.commons.utils.TimePartitionUtils;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.read.TsFileSequenceReader;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Read-only grouping. Existing TsFiles stay unchanged. Each file is hard-linked into a pile named
 * by its time partition and series-slot coverage.
 */
public class GroupBySlotTime {
  public static void main(String[] args) throws Exception {
    if (args.length < 2) {
      System.out.println(
          "用法: java GroupBySlotTime <输入目录> <分堆目录> [槽位数=1000] [节点数=3]");
      System.exit(2);
    }
    File input = new File(args[0]);
    File output = new File(args[1]);
    int slotNum = args.length > 2 ? Integer.parseInt(args[2]) : 1000;
    int nodeCount = args.length > 3 ? Integer.parseInt(args[3]) : 3;
    BKDRHashExecutor hasher = new BKDRHashExecutor(slotNum);
    List<File> databases = databaseDirs(input);
    List<Pile> piles = new ArrayList<>();
    for (File database : databases) {
      piles.addAll(scanDatabase(database, hasher, slotNum));
    }
    assignNodes(piles, nodeCount);
    StringBuilder manifest = new StringBuilder();
    manifest.append(
        "node\tdatabase\ttime_partition\tslot_count\tslot_hash\tfiles\tbytes\tpile\n");
    for (Pile pile : piles) {
      linkPile(output, pile);
      manifest
          .append(pile.node)
          .append('\t')
          .append(pile.database)
          .append('\t')
          .append(pile.timeLabel)
          .append('\t')
          .append(pile.slotCount)
          .append('\t')
          .append(Long.toHexString(pile.slotHash))
          .append('\t')
          .append(pile.files.size())
          .append('\t')
          .append(pile.bytes)
          .append('\t')
          .append(pile.relative)
          .append('\n');
    }
    Files.createDirectories(output.toPath());
    Files.writeString(new File(output, "manifest.tsv").toPath(), manifest.toString());
    System.out.println("database\ttime_piles\tfiles\tmin_slots\tmax_slots\tbytes");
    Map<String, List<Pile>> byDatabase = new HashMap<>();
    for (Pile pile : piles) {
      byDatabase.computeIfAbsent(pile.database, key -> new ArrayList<>()).add(pile);
    }
    List<String> names = new ArrayList<>(byDatabase.keySet());
    names.sort(Comparator.naturalOrder());
    long[] nodeBytes = new long[nodeCount];
    int[] nodeFiles = new int[nodeCount];
    for (String name : names) {
      List<Pile> group = byDatabase.get(name);
      long bytes = 0;
      for (Pile pile : group) {
        bytes += pile.bytes;
        nodeBytes[pile.node - 1] += pile.bytes;
        nodeFiles[pile.node - 1] += pile.files.size();
      }
      int minSlots = Integer.MAX_VALUE;
      int maxSlots = 0;
      for (Pile pile : group) {
        minSlots = Math.min(minSlots, pile.slotCount);
        maxSlots = Math.max(maxSlots, pile.slotCount);
      }
      System.out.printf(
          "%s\t%d\t%d\t%d\t%d\t%d%n",
          name, group.size(), group.stream().mapToInt(pile -> pile.files.size()).sum(), minSlots, maxSlots, bytes);
    }
    for (int i = 0; i < nodeCount; i++) {
      System.out.printf("node%d files=%d bytes=%d%n", i + 1, nodeFiles[i], nodeBytes[i]);
    }
    System.out.println("manifest " + new File(output, "manifest.tsv").getAbsolutePath());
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
    databases.sort(Comparator.comparing(File::getName));
    return databases;
  }

  private static boolean hasTsFile(File dir) {
    File[] files = dir.listFiles((file, name) -> name.endsWith(".tsfile"));
    return files != null && files.length > 0;
  }

  private static List<Pile> scanDatabase(File database, BKDRHashExecutor hasher, int slotNum)
      throws IOException {
    File[] sources = database.listFiles((file, name) -> name.endsWith(".tsfile"));
    Map<String, Pile> piles = new HashMap<>();
    if (sources == null) {
      return List.of();
    }
    for (File source : sources) {
      Coverage coverage = coverage(source, hasher, slotNum);
      Pile pile =
          piles.computeIfAbsent(
              coverage.timeLabel, ignored -> new Pile(database.getName(), coverage.timeLabel));
      pile.slots.or(coverage.slots);
      pile.files.add(source);
      pile.bytes += source.length();
      System.out.printf(
          "  %s/%s slots=%d time=%s bytes=%d%n",
          database.getName(),
          source.getName(),
          coverage.slotCount,
          coverage.timeLabel,
          source.length());
    }
    List<Pile> result = new ArrayList<>(piles.values());
    for (Pile pile : result) {
      pile.slotCount = pile.slots.cardinality();
      pile.slotHash = hash(pile.slots);
    }
    result.sort(Comparator.comparing(pile -> pile.timeLabel));
    return result;
  }

  private static Coverage coverage(File file, BKDRHashExecutor hasher, int slotNum)
      throws IOException {
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath())) {
      BitSet slots = new BitSet(slotNum);
      BitSet timePartitions = new BitSet();
      boolean crossed = false;
      for (IDeviceID device : reader.getAllDevices()) {
        slots.set(hasher.getSeriesPartitionSlot(device).getSlotId());
        TimeseriesMetadata timeColumn = reader.readTimeseriesMetadata(device, "", false);
        if (timeColumn == null || timeColumn.getStatistics() == null) {
          continue;
        }
        long start = TimePartitionUtils.getTimePartitionId(timeColumn.getStatistics().getStartTime());
        long end = TimePartitionUtils.getTimePartitionId(timeColumn.getStatistics().getEndTime());
        if (start != end) {
          crossed = true;
        }
        mark(timePartitions, start);
        mark(timePartitions, end);
      }
      Coverage coverage = new Coverage();
      coverage.slots = slots;
      coverage.slotCount = slots.cardinality();
      coverage.timeLabel = timeLabel(timePartitions, crossed);
      return coverage;
    }
  }

  private static void mark(BitSet bits, long partition) {
    if (partition >= 0 && partition < Integer.MAX_VALUE) {
      bits.set((int) partition);
    }
  }

  private static long hash(BitSet slots) {
    long hash = 1;
    for (long word : slots.toLongArray()) {
      hash = hash * 131 + word;
    }
    return hash;
  }

  private static String timeLabel(BitSet partitions, boolean crossed) {
    StringBuilder label = new StringBuilder();
    if (crossed) {
      label.append("cross_");
    }
    boolean any = false;
    for (int id = partitions.nextSetBit(0); id >= 0; id = partitions.nextSetBit(id + 1)) {
      if (any) {
        label.append('-');
      }
      label.append(id);
      any = true;
    }
    return any ? label.toString() : "unknown";
  }

  private static void assignNodes(List<Pile> piles, int nodeCount) {
    Map<String, List<Pile>> byDatabase = new HashMap<>();
    for (Pile pile : piles) {
      byDatabase.computeIfAbsent(pile.database, key -> new ArrayList<>()).add(pile);
    }
    for (List<Pile> group : byDatabase.values()) {
      group.sort(Comparator.comparingLong((Pile pile) -> pile.bytes).reversed());
      long[] used = new long[nodeCount];
      for (Pile pile : group) {
        int node = 0;
        for (int i = 1; i < nodeCount; i++) {
          if (used[i] < used[node]) {
            node = i;
          }
        }
        pile.node = node + 1;
        used[node] += pile.bytes;
      }
    }
  }

  private static void linkPile(File output, Pile pile) throws IOException {
    String dirName = "t" + pile.timeLabel + "_slots" + pile.slotCount;
    File pileDir = new File(new File(output, pile.database), dirName);
    File nodeDir = new File(new File(output, "node" + pile.node), pile.database);
    Files.createDirectories(pileDir.toPath());
    Files.createDirectories(nodeDir.toPath());
    pile.relative = pile.database + "/" + dirName;
    for (File source : pile.files) {
      link(source, new File(pileDir, source.getName()));
      link(source, new File(nodeDir, source.getName()));
    }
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

  private static final class Coverage {
    BitSet slots;
    int slotCount;
    String timeLabel;
  }

  private static final class Pile {
    final String database;
    final String timeLabel;
    final BitSet slots = new BitSet();
    final List<File> files = new ArrayList<>();
    int slotCount;
    long slotHash;
    long bytes;
    int node = 1;
    String relative;

    Pile(String database, String timeLabel) {
      this.database = database;
      this.timeLabel = timeLabel;
    }
  }
}
