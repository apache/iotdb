import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.PlainDeviceID;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.write.chunk.ChunkWriterImpl;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;

import java.io.File;
import java.io.FileInputStream;
import java.security.MessageDigest;

public class FlushLayoutHashReuse {
  public static void main(String[] args) throws Exception {
    boolean reuse = Boolean.parseBoolean(args[1]);
    int rows = Integer.getInteger("rows", 200000);
    File out = new File(args[0]);
    MeasurementSchema schema =
        new MeasurementSchema("s_int64", TSDataType.INT64, TSEncoding.GORILLA);
    try (TsFileIOWriter writer = new TsFileIOWriter(out)) {
      writer.startChunkGroup(new PlainDeviceID("root.sg.d1"));
      ChunkWriterImpl first = new ChunkWriterImpl(schema, null);
      writeChunk(first, rows, 1L);
      first.writeToFileWriter(writer);
      ChunkWriterImpl second = reuse ? first : new ChunkWriterImpl(schema, null);
      writeChunk(second, rows, 2L);
      second.writeToFileWriter(writer);
      writer.endChunkGroup();
      writer.endFile();
    }
    System.out.printf("reuse=%s file=%s length=%d sha256=%s%n", reuse, out, out.length(), sha256(out));
  }

  private static void writeChunk(ChunkWriterImpl writer, int rows, long seed) {
    for (int i = 0; i < rows; i++) {
      seed = seed * 6364136223846793005L + 1442695040888963407L;
      writer.write(i, seed);
    }
  }

  private static String sha256(File file) throws Exception {
    MessageDigest digest = MessageDigest.getInstance("SHA-256");
    try (FileInputStream in = new FileInputStream(file)) {
      byte[] buffer = new byte[1 << 16];
      int read;
      while ((read = in.read(buffer)) > 0) {
        digest.update(buffer, 0, read);
      }
    }
    StringBuilder sb = new StringBuilder();
    for (byte b : digest.digest()) {
      sb.append(String.format("%02x", b));
    }
    return sb.toString();
  }
}
