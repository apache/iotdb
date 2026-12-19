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

import org.apache.iotdb.commons.conf.IoTDBConstant;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.AlignedFullPath;
import org.apache.iotdb.commons.path.AlignedPath;
import org.apache.iotdb.commons.path.IFullPath;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.NonAlignedFullPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.db.queryengine.execution.fragment.FragmentInstanceContext;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.FileNode;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.MemChunk;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.Row;
import org.apache.iotdb.db.queryengine.execution.operator.source.scanfuzz.SeriesScanScenario.Source;
import org.apache.iotdb.db.storageengine.buffer.BloomFilterCache;
import org.apache.iotdb.db.storageengine.buffer.ChunkCache;
import org.apache.iotdb.db.storageengine.buffer.TimeSeriesMetadataCache;
import org.apache.iotdb.db.storageengine.dataregion.memtable.AlignedReadOnlyMemChunk;
import org.apache.iotdb.db.storageengine.dataregion.memtable.ReadOnlyMemChunk;
import org.apache.iotdb.db.storageengine.dataregion.modification.DeletionPredicate;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.modification.TableDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.modification.TagPredicate.FullExactMatch;
import org.apache.iotdb.db.storageengine.dataregion.modification.TreeDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.read.control.FileReaderManager;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResourceStatus;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.generator.TsFileNameGenerator;
import org.apache.iotdb.db.utils.ModificationUtils;
import org.apache.iotdb.db.utils.datastructure.AlignedTVList;
import org.apache.iotdb.db.utils.datastructure.TVList;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.common.conf.TSFileDescriptor;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.AlignedChunkMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.TableDeviceChunkMetadata;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.write.chunk.AlignedChunkWriterImpl;
import org.apache.tsfile.write.chunk.ChunkWriterImpl;
import org.apache.tsfile.write.page.PageWriter;
import org.apache.tsfile.write.page.TimePageWriter;
import org.apache.tsfile.write.page.ValuePageWriter;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.schema.VectorMeasurementSchema;
import org.apache.tsfile.write.writer.RestorableTsFileIOWriter;
import org.apache.tsfile.write.writer.TsFileIOWriter;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.apache.tsfile.common.constant.TsFileConstant.TIME_COLUMN_ID;
import static org.apache.tsfile.read.common.TimeRange.sortAndMerge;

/**
 * Turns a {@link SeriesScanScenario} into what the storage engine hands to a scan: closed TsFiles
 * with their modification files, and snapshots of open files holding flushed chunks and memory
 * chunks.
 */
public final class SeriesScanMaterializer {

  public static final String DATABASE = "root.sg_scan";
  public static final String DEVICE = DATABASE + ".d1";
  public static final IDeviceID DEVICE_ID = IDeviceID.Factory.DEFAULT_FACTORY.create(DEVICE);
  public static final String TABLE_NAME = "t_scan";
  public static final IDeviceID TABLE_DEVICE_ID =
      IDeviceID.Factory.DEFAULT_FACTORY.create(new String[] {TABLE_NAME, "d1"});
  public static final String MEASUREMENT = "s0";

  private static final TSEncoding[] NUMERIC_ENCODINGS = {
    TSEncoding.PLAIN, TSEncoding.RLE, TSEncoding.TS_2DIFF, TSEncoding.GORILLA
  };
  private static final CompressionType[] COMPRESSIONS = {
    CompressionType.UNCOMPRESSED, CompressionType.SNAPPY, CompressionType.LZ4
  };

  private SeriesScanMaterializer() {
    // utility class
  }

  /** Everything a scan needs, plus what has to be released afterwards. */
  public static final class Handle implements AutoCloseable {
    public final SeriesScanScenario scenario;
    public final FragmentInstanceContext context;
    public final IDeviceID deviceId;

    /** The scanned path: the queried sensors, in the queried order. */
    public final IFullPath path;

    /**
     * The queried sensors, which is what a memory chunk is described by (see {@code
     * ResourceByPathUtils#getMeasurementSchema}); its column index list then maps them to the
     * stored columns.
     */
    public final VectorMeasurementSchema vectorSchema;

    private final Path dir;
    private final List<TsFileResource> seqResources = new ArrayList<>();
    private final List<TsFileResource> unseqResources = new ArrayList<>();

    /** Writers of open files that hold flushed chunks. They stay open until the scan is done. */
    private final List<RestorableTsFileIOWriter> openWriters = new ArrayList<>();

    private final int oldMaxPointsInPage;

    private Handle(
        SeriesScanScenario scenario,
        FragmentInstanceContext context,
        Path dir,
        int oldMaxPointsInPage) {
      this.scenario = scenario;
      this.context = context;
      this.deviceId =
          scenario.model == SeriesScanScenario.Model.ALIGNED_TABLE ? TABLE_DEVICE_ID : DEVICE_ID;
      this.dir = dir;
      this.oldMaxPointsInPage = oldMaxPointsInPage;
      List<IMeasurementSchema> queriedSchemas = new ArrayList<>();
      for (int storedColumn : scenario.queriedColumns) {
        queriedSchemas.add(
            new MeasurementSchema(
                measurement(storedColumn), scenario.storedTypes.get(storedColumn)));
      }
      this.path =
          scenario.aligned()
              ? new AlignedFullPath(deviceId, measurements(), queriedSchemas)
              : new NonAlignedFullPath(deviceId, queriedSchemas.get(0));
      List<TSDataType> queriedTypes = new ArrayList<>();
      List<TSEncoding> plainEncodings = new ArrayList<>();
      for (int column = 0; column < scenario.columnCount(); column++) {
        queriedTypes.add(scenario.columnType(column));
        // PLAIN keeps float and double values exact, which the oracle relies on.
        plainEncodings.add(TSEncoding.PLAIN);
      }
      this.vectorSchema =
          new VectorMeasurementSchema(
              AlignedPath.VECTOR_PLACEHOLDER,
              measurements().toArray(new String[0]),
              queriedTypes.toArray(new TSDataType[0]),
              plainEncodings.toArray(new TSEncoding[0]));
    }

    public List<TsFileResource> seqResources() {
      return seqResources;
    }

    public List<TsFileResource> unseqResources() {
      return unseqResources;
    }

    /** The sensors the scan reads, in the order of the value columns it returns. */
    public List<String> measurements() {
      List<String> result = new ArrayList<>();
      for (int storedColumn : scenario.queriedColumns) {
        result.add(measurement(storedColumn));
      }
      return result;
    }

    @Override
    public void close() throws Exception {
      for (RestorableTsFileIOWriter writer : openWriters) {
        writer.close();
      }
      FileReaderManager.getInstance().closeAndRemoveAllOpenedReaders();
      ChunkCache.getInstance().clear();
      TimeSeriesMetadataCache.getInstance().clear();
      BloomFilterCache.getInstance().clear();
      TSFileDescriptor.getInstance().getConfig().setMaxNumberOfPointsInPage(oldMaxPointsInPage);
      try (Stream<Path> paths = Files.walk(dir)) {
        paths.sorted(Comparator.reverseOrder()).forEach(SeriesScanMaterializer::deleteQuietly);
      }
    }
  }

  public static String measurement(int storedColumn) {
    return "s" + storedColumn;
  }

  private static void deleteQuietly(Path path) {
    try {
      Files.deleteIfExists(path);
    } catch (IOException e) {
      // a leftover temporary file is harmless
    }
  }

  public static Handle materialize(SeriesScanScenario scenario, FragmentInstanceContext context)
      throws Exception {
    int oldMaxPointsInPage =
        TSFileDescriptor.getInstance().getConfig().getMaxNumberOfPointsInPage();
    // A small page bound makes memory chunks split into several fake pages and bounds the batch
    // the merge reader produces, both of which need very large inputs with the default value.
    if (scenario.config.smallPage) {
      TSFileDescriptor.getInstance().getConfig().setMaxNumberOfPointsInPage(2);
    }
    Path dir = Files.createTempDirectory(Paths.get(System.getProperty("java.io.tmpdir")), "scan-");
    Handle handle = new Handle(scenario, context, dir, oldMaxPointsInPage);
    try {
      for (int i = 0; i < scenario.files.size(); i++) {
        FileNode file = scenario.files.get(i);
        Path fileDir =
            dir.resolve("data")
                .resolve(DATABASE)
                .resolve(file.seq ? "sequence" : "unsequence")
                .resolve("0")
                .resolve("0");
        Files.createDirectories(fileDir);
        File tsFile =
            new File(
                TsFileNameGenerator.generateNewTsFilePath(
                    fileDir.toString(), file.fileTimestamp, file.version, 0, 0));
        TsFileResource resource = new TsFileResource(tsFile);
        resource.setVersion(file.version);
        if (file.open) {
          buildOpenFile(handle, file, resource);
        } else {
          writeClosedFile(handle, file, resource, i);
        }
      }
    } catch (Exception e) {
      handle.close();
      throw e;
    }
    // The storage engine hands sequence files over in time order, the file still being written
    // last. The generator creates them in a different order on purpose (versions are independent).
    List<TsFileResource> seq = handle.seqResources();
    seq.sort(
        (a, b) -> {
          if (a.isClosed() != b.isClosed()) {
            return a.isClosed() ? -1 : 1;
          }
          if (!a.isClosed()) {
            return Long.compare(a.getVersion(), b.getVersion());
          }
          return Long.compare(
              a.getStartTime(handle.deviceId).orElse(Long.MAX_VALUE),
              b.getStartTime(handle.deviceId).orElse(Long.MAX_VALUE));
        });
    return handle;
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // closed files
  /////////////////////////////////////////////////////////////////////////////////////////////////

  private static void writeClosedFile(
      Handle handle, FileNode file, TsFileResource resource, int fileIndex)
      throws IOException, IllegalPathException {
    try (TsFileIOWriter writer = new TsFileIOWriter(resource.getTsFile())) {
      writeChunks(handle, writer, file.diskChunks, fileIndex);
      writer.endFile();
    }
    // a file without any row for the device simply has no entry in the device index
    List<Row> rows = SeriesScanScenario.rowsOf(file);
    if (!rows.isEmpty()) {
      updateTimes(handle, resource, rows);
    }
    resource.setStatusForTest(TsFileResourceStatus.NORMAL);
    writeMods(handle, file, resource);
    (file.seq ? handle.seqResources() : handle.unseqResources()).add(resource);
  }

  /** Writes one chunk group holding the chunks, if any. */
  private static void writeChunks(
      Handle handle, TsFileIOWriter writer, List<Source> chunks, int fileIndex) throws IOException {
    if (chunks.isEmpty()) {
      return;
    }
    writer.startChunkGroup(handle.deviceId);
    boolean[] present = presentColumns(handle.scenario, chunks);
    for (Source chunk : chunks) {
      if (handle.scenario.aligned()) {
        writeAlignedChunk(handle, writer, chunk, fileIndex, present);
      } else {
        writeNonAlignedChunk(handle, writer, chunk, fileIndex);
      }
    }
    writer.endChunkGroup();
  }

  /** The device index of the resource spans every row it holds. */
  private static void updateTimes(Handle handle, TsFileResource resource, List<Row> rows) {
    resource.updateStartTime(handle.deviceId, rows.get(0).time);
    resource.updateEndTime(handle.deviceId, rows.get(rows.size() - 1).time);
  }

  /**
   * Columns that exist in the chunk group. A flush writes every row of every column the device has
   * written since the file was created, with a null bitmap where the value is missing, so a column
   * is either present in every chunk group of the file or in none of them. Deciding that per chunk
   * instead would misalign the chunk lists and break the reader, which pairs the chunks of the
   * value columns with the chunks of the time column by index.
   */
  private static boolean[] presentColumns(SeriesScanScenario scenario, List<Source> chunks) {
    boolean[] present = new boolean[scenario.storedTypes.size()];
    for (Source chunk : chunks) {
      for (Row row : chunk.rows()) {
        for (int c = 0; c < present.length; c++) {
          present[c] |= row.values[c] != null;
        }
      }
    }
    return present;
  }

  private static void writeNonAlignedChunk(
      Handle handle, TsFileIOWriter writer, Source chunk, int fileIndex) throws IOException {
    TSDataType type = handle.scenario.storedTypes.get(0);
    TSEncoding encoding =
        type == TSDataType.STRING || type == TSDataType.BOOLEAN
            ? TSEncoding.PLAIN
            : NUMERIC_ENCODINGS[fileIndex % NUMERIC_ENCODINGS.length];
    ChunkWriterImpl chunkWriter =
        new ChunkWriterImpl(
            new MeasurementSchema(
                MEASUREMENT, type, encoding, COMPRESSIONS[fileIndex % COMPRESSIONS.length]));
    PageWriter pageWriter = chunkWriter.getPageWriter();
    for (List<Row> page : chunk.pages) {
      for (Row row : page) {
        writePoint(pageWriter, row.time, row.values[0], type);
      }
      chunkWriter.sealCurrentPage();
    }
    chunkWriter.writeToFileWriter(writer);
  }

  private static void writeAlignedChunk(
      Handle handle, TsFileIOWriter writer, Source chunk, int fileIndex, boolean[] present)
      throws IOException {
    SeriesScanScenario scenario = handle.scenario;
    TSFileConfig config = TSFileDescriptor.getInstance().getConfig();
    MeasurementSchema timeSchema =
        new MeasurementSchema(
            TIME_COLUMN_ID,
            config.getTimeSeriesDataType(),
            TSEncoding.valueOf(config.getTimeEncoder()),
            COMPRESSIONS[fileIndex % COMPRESSIONS.length]);
    List<IMeasurementSchema> valueSchemas = new ArrayList<>();
    for (int c = 0; c < present.length; c++) {
      if (present[c]) {
        TSDataType type = scenario.storedTypes.get(c);
        TSEncoding encoding =
            type == TSDataType.STRING || type == TSDataType.BOOLEAN
                ? TSEncoding.PLAIN
                : NUMERIC_ENCODINGS[(fileIndex + c) % NUMERIC_ENCODINGS.length];
        valueSchemas.add(
            new MeasurementSchema(
                measurement(c),
                type,
                encoding,
                COMPRESSIONS[(fileIndex + c) % COMPRESSIONS.length]));
      }
    }
    AlignedChunkWriterImpl chunkWriter = new AlignedChunkWriterImpl(timeSchema, valueSchemas);
    for (List<Row> page : chunk.pages) {
      TimePageWriter timePageWriter = chunkWriter.getTimeChunkWriter().getPageWriter();
      for (Row row : page) {
        timePageWriter.write(row.time);
      }
      chunkWriter.getTimeChunkWriter().sealCurrentPage();
      int written = 0;
      for (int c = 0; c < present.length; c++) {
        if (!present[c]) {
          continue;
        }
        ValuePageWriter valuePageWriter =
            chunkWriter.getValueChunkWriterList().get(written++).getPageWriter();
        for (Row row : page) {
          writeValue(valuePageWriter, row.time, row.values[c], scenario.storedTypes.get(c));
        }
        chunkWriter.getValueChunkWriterList().get(written - 1).sealCurrentPage();
      }
    }
    chunkWriter.writeToFileWriter(writer);
  }

  private static void writePoint(PageWriter pageWriter, long time, Object value, TSDataType type) {
    switch (type) {
      case INT32:
        pageWriter.write(time, (Integer) value);
        break;
      case INT64:
        pageWriter.write(time, (Long) value);
        break;
      case FLOAT:
        pageWriter.write(time, (Float) value);
        break;
      case DOUBLE:
        pageWriter.write(time, (Double) value);
        break;
      case BOOLEAN:
        pageWriter.write(time, (Boolean) value);
        break;
      case STRING:
      case TEXT:
      case BLOB:
        pageWriter.write(time, (Binary) value);
        break;
      default:
        throw new UnsupportedOperationException("Unsupported type " + type);
    }
  }

  private static void writeValue(
      ValuePageWriter pageWriter, long time, Object value, TSDataType type) {
    switch (type) {
      case INT32:
        pageWriter.write(time, value == null ? 0 : (Integer) value, value == null);
        break;
      case INT64:
        pageWriter.write(time, value == null ? 0L : (Long) value, value == null);
        break;
      case FLOAT:
        pageWriter.write(time, value == null ? 0f : (Float) value, value == null);
        break;
      case DOUBLE:
        pageWriter.write(time, value == null ? 0d : (Double) value, value == null);
        break;
      case BOOLEAN:
        pageWriter.write(time, value != null && (Boolean) value, value == null);
        break;
      case STRING:
      case TEXT:
      case BLOB:
        pageWriter.write(time, value == null ? Binary.EMPTY_VALUE : (Binary) value, value == null);
        break;
      default:
        throw new UnsupportedOperationException("Unsupported type " + type);
    }
  }

  private static void writeMods(Handle handle, FileNode file, TsFileResource resource)
      throws IOException, IllegalPathException {
    SeriesScanScenario scenario = handle.scenario;
    boolean hasValueDeletion =
        scenario.aligned() && file.valueDeletions.stream().anyMatch(range -> !range.isEmpty());
    if (file.timeDeletions.isEmpty() && !hasValueDeletion && file.extraMods.isEmpty()) {
      return;
    }
    try (ModificationFile modFile = resource.getModFileForWrite()) {
      if (scenario.model == SeriesScanScenario.Model.ALIGNED_TABLE) {
        DeletionPredicate rowPredicate =
            new DeletionPredicate(TABLE_NAME, new FullExactMatch(handle.deviceId));
        for (TimeRange range : file.timeDeletions) {
          modFile.write(
              new TableDeletionEntry(rowPredicate, new TimeRange(range.getMin(), range.getMax())));
        }
        for (int c = 0; c < scenario.storedTypes.size() && c < file.valueDeletions.size(); c++) {
          DeletionPredicate columnPredicate =
              new DeletionPredicate(
                  TABLE_NAME,
                  new FullExactMatch(handle.deviceId),
                  Collections.singletonList(measurement(c)));
          for (TimeRange range : file.valueDeletions.get(c)) {
            modFile.write(
                new TableDeletionEntry(
                    columnPredicate, new TimeRange(range.getMin(), range.getMax())));
          }
        }
      } else {
        for (TimeRange range : file.timeDeletions) {
          modFile.write(
              new TreeDeletionEntry(
                  wholeRowDeletionPath(scenario.aligned()), range.getMin(), range.getMax()));
        }
        if (scenario.aligned()) {
          for (int c = 0; c < scenario.storedTypes.size() && c < file.valueDeletions.size(); c++) {
            for (TimeRange range : file.valueDeletions.get(c)) {
              modFile.write(
                  new TreeDeletionEntry(
                      deletionPath(measurement(c)), range.getMin(), range.getMax()));
            }
          }
        }
      }
      for (ModEntry extraMod : file.extraMods) {
        modFile.write(extraMod);
      }
    }
  }

  /**
   * Same construction as CompactionPathUtils#getPath: the device path plus the measurement. It
   * survives the trip through the modification file, which a plain path with an empty measurement
   * does not: TreeDeletionEntry re-splits the path on "." and Java drops trailing empty strings.
   */
  private static MeasurementPath deletionPath(String measurement) throws IllegalPathException {
    return new PartialPath(DEVICE.split("\\.")).concatAsMeasurementPath(measurement);
  }

  /**
   * The entry that deletes whole rows, as the storage engine writes it (see {@code
   * CompactionUtils#convertTtlToDeletion}): "device.*" for an aligned device, whose "*" also
   * matches the time column, or the series itself otherwise.
   */
  private static MeasurementPath wholeRowDeletionPath(boolean aligned) throws IllegalPathException {
    return aligned
        ? new MeasurementPath(DEVICE_ID, IoTDBConstant.ONE_LEVEL_PATH_WILDCARD)
        : deletionPath(MEASUREMENT);
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // open files: flushed chunks and memory chunks
  /////////////////////////////////////////////////////////////////////////////////////////////////

  private static void buildOpenFile(Handle handle, FileNode file, TsFileResource origin)
      throws Exception {
    updateTimes(handle, origin, SeriesScanScenario.rowsOf(file));

    List<IChunkMetadata> flushedChunkMetadata = new ArrayList<>();
    if (!file.diskChunks.isEmpty()) {
      // The writer stays open, like the one of a file that is still being written to; its
      // flushed chunks can be read at their offsets all the same.
      RestorableTsFileIOWriter writer = new RestorableTsFileIOWriter(origin.getTsFile());
      handle.openWriters.add(writer);
      writeChunks(handle, writer, file.diskChunks, (int) file.version);
      writer.makeMetadataVisible();
      writeMods(handle, file, origin);
      flushedChunkMetadata = visibleChunkMetadata(handle, writer, origin);
    }
    List<ReadOnlyMemChunk> memChunks = new ArrayList<>();
    for (int index = 0; index < file.memChunks.size(); index++) {
      memChunks.add(buildMemChunk(handle, file, index));
    }
    // The same shape as TsFileProcessor#query: the path maps to the flushed chunk metadata, which
    // may be empty, and to the memory chunks.
    Map<IFullPath, List<ReadOnlyMemChunk>> memChunkMap = new HashMap<>();
    memChunkMap.put(handle.path, memChunks);
    Map<IFullPath, List<IChunkMetadata>> chunkMetadataMap = new HashMap<>();
    chunkMetadataMap.put(handle.path, flushedChunkMetadata);
    TsFileResource snapshot = new TsFileResource(memChunkMap, chunkMetadataMap, origin);
    (file.seq ? handle.seqResources() : handle.unseqResources()).add(snapshot);
  }

  /**
   * Same assembly as ResourceByPathUtils#getVisibleMetadataListFromWriter: one entry per chunk of
   * the time column, whose value chunk list follows the queried sensors, with file modifications
   * applied.
   */
  private static List<IChunkMetadata> visibleChunkMetadata(
      Handle handle, RestorableTsFileIOWriter writer, TsFileResource resource) {
    SeriesScanScenario scenario = handle.scenario;
    if (!scenario.aligned()) {
      List<IChunkMetadata> chunkMetadataList =
          new ArrayList<>(
              writer.getVisibleMetadataList(
                  handle.deviceId, MEASUREMENT, scenario.storedTypes.get(0)));
      List<ModEntry> modifications =
          handle.context.getPathModifications(resource, handle.deviceId, MEASUREMENT);
      ModificationUtils.modifyChunkMetaData(chunkMetadataList, modifications);
      return chunkMetadataList;
    }
    List<List<ChunkMetadata>> valueChunkMetadataList = new ArrayList<>();
    List<String> queriedMeasurements = new ArrayList<>(scenario.columnCount());
    for (int column = 0; column < scenario.columnCount(); column++) {
      String measurement = measurement(scenario.queriedColumns.get(column));
      queriedMeasurements.add(measurement);
      valueChunkMetadataList.add(
          writer.getVisibleMetadataList(handle.deviceId, measurement, scenario.columnType(column)));
    }
    List<AbstractAlignedChunkMetadata> result = new ArrayList<>();
    List<ChunkMetadata> timeChunkMetadataList =
        writer.getVisibleMetadataList(
            handle.deviceId, AlignedPath.VECTOR_PLACEHOLDER, TSDataType.VECTOR);
    for (int i = 0; i < timeChunkMetadataList.size(); i++) {
      List<IChunkMetadata> valueChunkMetadata = new ArrayList<>();
      // false when none of the queried sensors has a point in this chunk
      boolean exists = false;
      for (List<ChunkMetadata> chunkMetadata : valueChunkMetadataList) {
        boolean currentExists =
            i < chunkMetadata.size() && chunkMetadata.get(i).getNumOfPoints() > 0;
        exists |= currentExists;
        valueChunkMetadata.add(currentExists ? chunkMetadata.get(i) : null);
      }
      if (!scenario.ignoreAllNullRows() || exists) {
        result.add(
            scenario.ignoreAllNullRows()
                ? new AlignedChunkMetadata(timeChunkMetadataList.get(i), valueChunkMetadata)
                : new TableDeviceChunkMetadata(timeChunkMetadataList.get(i), valueChunkMetadata));
      }
    }
    List<ModEntry> timeColumnModifications =
        handle.context.getPathModifications(
            resource, handle.deviceId, AlignedPath.VECTOR_PLACEHOLDER);
    List<List<ModEntry>> valueColumnsModifications =
        handle.context.getPathModifications(resource, handle.deviceId, queriedMeasurements);
    ModificationUtils.modifyAlignedChunkMetaData(
        result, timeColumnModifications, valueColumnsModifications, scenario.ignoreAllNullRows());
    return new ArrayList<>(result);
  }

  /**
   * The deletions a query on memory table {@code index} sees. A flushing memory table is immutable,
   * so a deletion that arrives meanwhile is only recorded (see {@code
   * TsFileProcessor#deleteDataInMemory}); {@code ModificationUtils#getModificationsForMemtable}
   * then hands it to that memory table and to every older one.
   */
  private static ReadOnlyMemChunk buildMemChunk(Handle handle, FileNode file, int index)
      throws Exception {
    MemChunk memChunk = file.memChunks.get(index);
    SeriesScanScenario scenario = handle.scenario;
    int storedCount = scenario.storedTypes.size();
    List<TimeRange> timeDeletions = new ArrayList<>();
    List<List<TimeRange>> valueDeletions = new ArrayList<>();
    for (int c = 0; c < storedCount; c++) {
      valueDeletions.add(new ArrayList<>());
    }
    for (int newer = index; newer < file.memChunks.size(); newer++) {
      MemChunk source = file.memChunks.get(newer);
      timeDeletions.addAll(source.timeDeletions);
      for (int c = 0; c < storedCount && c < source.valueDeletions.size(); c++) {
        valueDeletions.get(c).addAll(source.valueDeletions.get(c));
      }
    }
    timeDeletions = sortAndMerge(timeDeletions);
    for (int c = 0; c < valueDeletions.size(); c++) {
      valueDeletions.set(c, sortAndMerge(valueDeletions.get(c)));
    }

    Map<TVList, Integer> tvListQueryMap = new LinkedHashMap<>();
    if (!scenario.aligned()) {
      TSDataType type = scenario.storedTypes.get(0);
      for (Source tvList : memChunk.tvLists) {
        TVList list = TVList.newList(type);
        for (Row row : tvList.rows()) {
          putPoint(list, row.time, row.values[0], type);
        }
        list.sort();
        tvListQueryMap.put(list, list.rowCount());
      }
      return new ReadOnlyMemChunk(
          handle.context, MEASUREMENT, type, TSEncoding.PLAIN, tvListQueryMap, null, timeDeletions);
    }
    for (Source tvList : memChunk.tvLists) {
      AlignedTVList list = AlignedTVList.newAlignedList(new ArrayList<>(scenario.storedTypes));
      for (Row row : tvList.rows()) {
        list.putAlignedValue(row.time, row.values);
      }
      list.sort();
      tvListQueryMap.put(list, list.rowCount());
    }
    List<List<TimeRange>> queriedValueDeletions = new ArrayList<>(scenario.columnCount());
    for (int c = 0; c < scenario.columnCount(); c++) {
      queriedValueDeletions.add(valueDeletions.get(scenario.queriedColumns.get(c)));
    }
    return new AlignedReadOnlyMemChunk(
        handle.context,
        new ArrayList<>(scenario.queriedColumns),
        handle.vectorSchema,
        tvListQueryMap,
        timeDeletions,
        queriedValueDeletions);
  }

  private static void putPoint(TVList list, long time, Object value, TSDataType type) {
    switch (type) {
      case INT32:
        list.putInt(time, (Integer) value);
        break;
      case INT64:
        list.putLong(time, (Long) value);
        break;
      case FLOAT:
        list.putFloat(time, (Float) value);
        break;
      case DOUBLE:
        list.putDouble(time, (Double) value);
        break;
      case BOOLEAN:
        list.putBoolean(time, (Boolean) value);
        break;
      case STRING:
      case TEXT:
      case BLOB:
        list.putBinary(time, (Binary) value);
        break;
      default:
        throw new UnsupportedOperationException("Unsupported type " + type);
    }
  }
}
