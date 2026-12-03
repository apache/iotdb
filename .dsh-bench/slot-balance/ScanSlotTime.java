import org.apache.iotdb.commons.partition.executor.hash.BKDRHashExecutor;
import org.apache.iotdb.commons.utils.TimePartitionUtils;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TimeseriesMetadata;
import org.apache.tsfile.read.TsFileSequenceReader;

import java.io.File;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.List;

/** Read-only: print series-slot and time-partition coverage of existing TsFiles. */
public class ScanSlotTime {
  public static void main(String[] args) throws Exception {
    int slotNum = Integer.parseInt(args[0]);
    BKDRHashExecutor hasher = new BKDRHashExecutor(slotNum);
    for (int i = 1; i < args.length; i++) {
      File file = new File(args[i]);
      long t0 = System.nanoTime();
      try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getAbsolutePath())) {
        List<IDeviceID> devices = reader.getAllDevices();
        BitSet slots = new BitSet(slotNum);
        long minTime = Long.MAX_VALUE;
        long maxTime = Long.MIN_VALUE;
        BitSet timePartitions = new BitSet();
        int crossed = 0;
        for (IDeviceID device : devices) {
          slots.set(hasher.getSeriesPartitionSlot(device).getSlotId());
          TimeseriesMetadata timeColumn = reader.readTimeseriesMetadata(device, "", false);
          if (timeColumn == null || timeColumn.getStatistics() == null) {
            continue;
          }
          long start = timeColumn.getStatistics().getStartTime();
          long end = timeColumn.getStatistics().getEndTime();
          minTime = Math.min(minTime, start);
          maxTime = Math.max(maxTime, end);
          long startPartition = TimePartitionUtils.getTimePartitionId(start);
          long endPartition = TimePartitionUtils.getTimePartitionId(end);
          if (startPartition != endPartition) {
            crossed++;
          }
          if (startPartition >= 0 && startPartition < Integer.MAX_VALUE) {
            timePartitions.set((int) startPartition);
          }
          if (endPartition >= 0 && endPartition < Integer.MAX_VALUE) {
            timePartitions.set((int) endPartition);
          }
        }
        double sec = (System.nanoTime() - t0) / 1e9;
        System.out.printf(
            "%s devices=%d slots=%d timePartitions=%s crossedDevices=%d min=%d max=%d bytes=%d sec=%.1f%n",
            file.getName(),
            devices.size(),
            slots.cardinality(),
            partitions(timePartitions),
            crossed,
            minTime,
            maxTime,
            file.length(),
            sec);
      }
    }
  }

  private static String partitions(BitSet bits) {
    List<Integer> ids = new ArrayList<>();
    for (int i = bits.nextSetBit(0); i >= 0; i = bits.nextSetBit(i + 1)) {
      ids.add(i);
    }
    ids.sort(Comparator.naturalOrder());
    return ids.toString();
  }
}
