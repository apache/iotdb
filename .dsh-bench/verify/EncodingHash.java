import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.PlainDeviceID;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.write.chunk.ChunkWriterImpl;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;

import java.io.File;
import java.io.FileInputStream;
import java.security.MessageDigest;

public class EncodingHash {
  public static void main(String[] args) throws Exception {
    int rows = Integer.getInteger("rows", 50000);
    File out = new File(args[0]);
    MeasurementSchema int64 = new MeasurementSchema("s_long", TSDataType.INT64, TSEncoding.GORILLA);
    MeasurementSchema int32 = new MeasurementSchema("s_int", TSDataType.INT32, TSEncoding.TS_2DIFF);
    MeasurementSchema bool = new MeasurementSchema("s_bool", TSDataType.BOOLEAN, TSEncoding.RLE);
    MeasurementSchema text = new MeasurementSchema("s_text", TSDataType.TEXT, TSEncoding.DICTIONARY);
    MeasurementSchema floatGorilla =
        new MeasurementSchema("s_float", TSDataType.FLOAT, TSEncoding.GORILLA);
    MeasurementSchema doubleGorilla =
        new MeasurementSchema("s_double", TSDataType.DOUBLE, TSEncoding.GORILLA);
    MeasurementSchema floatChimp =
        new MeasurementSchema("s_float_chimp", TSDataType.FLOAT, TSEncoding.CHIMP);
    MeasurementSchema doubleChimp =
        new MeasurementSchema("s_double_chimp", TSDataType.DOUBLE, TSEncoding.CHIMP);
    MeasurementSchema longChimp =
        new MeasurementSchema("s_long_chimp", TSDataType.INT64, TSEncoding.CHIMP);
    String only = System.getProperty("only", "");
    try (TsFileIOWriter writer = new TsFileIOWriter(out)) {
      if (only.isEmpty() || "int64".equals(only)) {
        write(writer, "root.sg.d0", int64, rows, 1L);
      }
      if (only.isEmpty() || "int32".equals(only)) {
        write(writer, "root.sg.d1", int32, rows, 2L);
      }
      if (only.isEmpty() || "bool".equals(only)) {
        write(writer, "root.sg.d2", bool, rows, 3L);
      }
      if (only.isEmpty() || "text".equals(only)) {
        write(writer, "root.sg.d3", text, rows, 4L);
      }
      if (only.isEmpty() || "float".equals(only)) {
        write(writer, "root.sg.d4", floatGorilla, rows, 5L);
      }
      if (only.isEmpty() || "double".equals(only)) {
        write(writer, "root.sg.d5", doubleGorilla, rows, 6L);
      }
      if (only.isEmpty() || "float_chimp".equals(only)) {
        write(writer, "root.sg.d6", floatChimp, rows, 7L);
      }
      if (only.isEmpty() || "double_chimp".equals(only)) {
        write(writer, "root.sg.d7", doubleChimp, rows, 8L);
      }
      if (only.isEmpty() || "long_chimp".equals(only)) {
        write(writer, "root.sg.d8", longChimp, rows, 9L);
      }
      writer.endFile();
    }
    System.out.printf("file=%s length=%d sha256=%s%n", out, out.length(), sha256(out));
  }

  private static void write(
      TsFileIOWriter writer, String device, MeasurementSchema schema, int rows, long seed)
      throws Exception {
    writer.startChunkGroup(new PlainDeviceID(device));
    ChunkWriterImpl chunk = new ChunkWriterImpl(schema, null);
    int expectedPages = Integer.getInteger("expectedPages", 0);
    if (expectedPages > 0) {
      try {
        chunk
            .getClass()
            .getMethod("setExpectedPageCount", int.class)
            .invoke(chunk, expectedPages);
      } catch (NoSuchMethodException ignored) {
        // the original jar has no page count hint; the fallback path is exercised instead
      } catch (ReflectiveOperationException e) {
        throw new RuntimeException(e);
      }
    }
    for (int i = 0; i < rows; i++) {
      seed = seed * 6364136223846793005L + 1442695040888963407L;
      switch (schema.getType()) {
        case INT64:
          chunk.write(i, seed);
          break;
        case INT32:
          chunk.write(i, (int) (seed >>> 40));
          break;
        case BOOLEAN:
          chunk.write(i, (seed & 1) == 0);
          break;
        case FLOAT:
          chunk.write(i, (float) (seed >>> 40) / 1024.0f);
          break;
        case DOUBLE:
          chunk.write(i, Double.longBitsToDouble(seed));
          break;
        default:
          chunk.write(i, new Binary("value-" + (seed & 1023), TSFileConfig.STRING_CHARSET));
          break;
      }
    }
    chunk.writeToFileWriter(writer);
    writer.endChunkGroup();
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
