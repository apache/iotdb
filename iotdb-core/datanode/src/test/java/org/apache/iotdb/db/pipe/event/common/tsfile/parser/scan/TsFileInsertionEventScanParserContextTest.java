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

package org.apache.iotdb.db.pipe.event.common.tsfile.parser.scan;

import org.apache.iotdb.commons.exception.pipe.PipeRuntimeOutOfMemoryCriticalException;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.pipe.datastructure.pattern.PrefixTreePattern;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParser;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryBlock;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.TsFileInsertionEventParserMemoryManager;
import org.apache.iotdb.db.pipe.event.common.tsfile.parser.util.tablet.TabletPageReader;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.modification.TreeDeletionEntry;
import org.apache.iotdb.db.utils.TestFileEncryptionParameterProvider;

import org.apache.tsfile.encrypt.EncryptParameter;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.MetaMarker;
import org.apache.tsfile.file.metadata.AbstractAlignedChunkMetadata;
import org.apache.tsfile.file.metadata.ChunkMetadata;
import org.apache.tsfile.file.metadata.IDeviceID;
import org.apache.tsfile.file.metadata.enums.CompressionType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.TsFileSequenceReader;
import org.apache.tsfile.read.common.Chunk;
import org.apache.tsfile.write.chunk.AlignedChunkWriterImpl;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.apache.tsfile.write.writer.TsFileIOWriter;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.stubbing.Answer;

import java.io.File;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

public class TsFileInsertionEventScanParserContextTest {
  @Rule public final TemporaryFolder folder = new TemporaryFolder();
  private static final IDeviceID DEVICE =
      IDeviceID.Factory.DEFAULT_FACTORY.create("root.context.d1");
  private static final MeasurementSchema SCHEMA =
      new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN, CompressionType.UNCOMPRESSED);

  @Before
  public void setUp() {
    TestFileEncryptionParameterProvider.enable();
  }

  @After
  public void tearDown() {
    try {
      assertEquals(
          TestFileEncryptionParameterProvider.CREATED.get(),
          TestFileEncryptionParameterProvider.CLOSED.get());
    } finally {
      TestFileEncryptionParameterProvider.disable();
    }
  }

  @Test
  public void testScanEndAfterFilteredGroup() throws Exception {
    File file = new File(folder.getRoot(), "groups.tsfile");
    IDeviceID second = IDeviceID.Factory.DEFAULT_FACTORY.create("root.context.d2");
    long boundary;
    try (EncryptParameter parameter = TestFileEncryptionParameterProvider.newParameter();
        TsFileIOWriter writer = new TsFileIOWriter(file, parameter)) {
      writeGroup(writer, DEVICE, Collections.singletonList(SCHEMA));
      boundary = writer.getPos();
      writeGroup(writer, second, Collections.singletonList(SCHEMA));
      writer.endFile();
    }
    try (TsFileInsertionEventScanParser parser = scan(file, second.toString(), -1L, boundary)) {
      assertFalse(parser.toTabletWithIsAligneds().iterator().hasNext());
    }
    try (TsFileInsertionEventScanParser parser =
        scan(file, second.toString(), boundary, Long.MAX_VALUE)) {
      var tablets = parser.toTabletWithIsAligneds().iterator();
      Tablet tablet = tablets.next().getLeft();
      assertEquals(second.toString(), tablet.getDeviceId());
      assertEquals(1, tablet.getRowSize());
      assertFalse(tablets.hasNext());
    }
  }

  @Test
  public void testScanEndFlushesOnlyPendingAlignedValues() throws Exception {
    File file = new File(folder.getRoot(), "values.tsfile");
    try (EncryptParameter parameter = TestFileEncryptionParameterProvider.newParameter();
        TsFileIOWriter writer = new TsFileIOWriter(file, parameter)) {
      writeGroup(
          writer, DEVICE, Arrays.asList(SCHEMA, new MeasurementSchema("s2", TSDataType.INT64)));
      writer.endFile();
    }
    long boundary;
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      boundary =
          reader
              .getAlignedChunkMetadata(DEVICE, false)
              .get(0)
              .getValueChunkMetadataList()
              .get(1)
              .getOffsetOfChunkHeader();
    }
    try (TsFileInsertionEventScanParser parser = scan(file, "root", -1L, boundary)) {
      var tablets = parser.toTabletWithIsAligneds().iterator();
      Tablet tablet = tablets.next().getLeft();
      assertEquals(1, tablet.getSchemas().size());
      assertEquals("s1", tablet.getSchemas().get(0).getMeasurementName());
      assertEquals(1, tablet.getRowSize());
      assertEquals(10L, ((long[]) tablet.getValues()[0])[0]);
      assertFalse(tablets.hasNext());
    }
  }

  @Test
  public void testPendingAlignedPageMemoryIsRetainedUntilGroupsAreConsumed() throws Exception {
    final File file = new File(folder.getRoot(), "pending-pages.tsfile");
    try (EncryptParameter parameter = TestFileEncryptionParameterProvider.newParameter();
        TsFileIOWriter writer = new TsFileIOWriter(file, parameter)) {
      writeGroup(writer, DEVICE, Collections.singletonList(SCHEMA));
      writer.endFile();
    }
    try (TsFileInsertionEventScanParser parser =
        scan(file, "root", Long.MIN_VALUE, Long.MAX_VALUE)) {
      final TsFileInsertionEventParserMemoryBlock pageBlock =
          (TsFileInsertionEventParserMemoryBlock)
              getField(parser, "allocatedMemoryBlockForBatchData");
      pageBlock.forceResize(500L);

      final List<Object> pending = (List<Object>) getField(parser, "pendingAlignedChunkGroups");
      final Constructor<?> constructor =
          Class.forName(
                  TsFileInsertionEventScanParser.class.getName() + "$PendingAlignedChunkGroup")
              .getDeclaredConstructor(int.class, long.class, long.class);
      constructor.setAccessible(true);
      pending.add(constructor.newInstance(0, 100L, 300L));
      setField(parser, "pendingAlignedPageBytes", 300L);

      invoke(parser, "resizePageDataMemoryIfNeeded", new Class<?>[] {long.class}, 50L);
      assertEquals(500L, pageBlock.getMemoryUsageInBytes());

      invoke(parser, "releaseReader", new Class<?>[0]);
      assertEquals(300L, pageBlock.getMemoryUsageInBytes());
    }
  }

  private static Object getField(final Object target, final String name) throws Exception {
    final Field field = TsFileInsertionEventScanParser.class.getDeclaredField(name);
    field.setAccessible(true);
    return field.get(target);
  }

  private static void setField(final Object target, final String name, final Object value)
      throws Exception {
    final Field field = TsFileInsertionEventScanParser.class.getDeclaredField(name);
    field.setAccessible(true);
    field.set(target, value);
  }

  private static void invoke(
      final Object target,
      final String name,
      final Class<?>[] parameterTypes,
      final Object... arguments)
      throws Exception {
    final Method method =
        TsFileInsertionEventScanParser.class.getDeclaredMethod(name, parameterTypes);
    method.setAccessible(true);
    method.invoke(target, arguments);
  }

  private static void writeGroup(
      TsFileIOWriter writer, IDeviceID device, List<IMeasurementSchema> schemas) throws Exception {
    writer.startChunkGroup(device);
    AlignedChunkWriterImpl chunk =
        new AlignedChunkWriterImpl(schemas, writer.getEncryptParameter());
    chunk.getTimeChunkWriter().write(1L);
    for (int i = 0; i < schemas.size(); i++) {
      chunk.getValueChunkWriterByIndex(i).write(1L, 10L + i, false);
    }
    chunk.writeToFileWriter(writer);
    writer.endChunkGroup();
  }

  private static TsFileInsertionEventScanParser scan(File file, String prefix, long start, long end)
      throws Exception {
    return new TsFileInsertionEventScanParser(
        null,
        0L,
        file,
        new PrefixTreePattern(prefix),
        Long.MIN_VALUE,
        Long.MAX_VALUE,
        start,
        end,
        null,
        null,
        false,
        null,
        false,
        TsFileInsertionEventParserMemoryManager.pipe());
  }

  @Test
  public void testSinglePageConstructorFailureCanRetry() throws Exception {
    assertConstructorFailureCanRetry(false);
  }

  @Test
  public void testMultiPageConstructorFailureCanRetry() throws Exception {
    assertConstructorFailureCanRetry(true);
  }

  private void assertConstructorFailureCanRetry(final boolean multiPage) throws Exception {
    TsFileInsertionEventScanParser parser =
        mock(TsFileInsertionEventScanParser.class, CALLS_REAL_METHODS);
    List<Chunk> chunks = readChunks(multiPage);
    try {
      Chunk time = chunks.get(0);
      Chunk originalValue = chunks.get(1);
      Chunk value =
          spy(
              new Chunk(
                  originalValue.getHeader(),
                  originalValue.getData().duplicate(),
                  originalValue.getDeleteIntervalList(),
                  originalValue.getChunkStatistic(),
                  originalValue.getEncryptParam()));
      chunks.set(1, value);
      originalValue.close();
      AtomicBoolean fail = new AtomicBoolean(true);
      PipeRuntimeOutOfMemoryCriticalException expected =
          new PipeRuntimeOutOfMemoryCriticalException("test retaining memory pressure");
      Answer<Object> failOnce =
          call -> {
            if (fail.getAndSet(false)) {
              throw expected;
            }
            return call.callRealMethod();
          };
      doAnswer(failOnce).when(value).getData();
      assertSame(
          expected,
          assertThrows(
              PipeRuntimeOutOfMemoryCriticalException.class,
              () ->
                  parser.createAlignedReader(
                      time,
                      Collections.singletonList(value),
                      Collections.singletonList(TSDataType.INT64),
                      Collections.emptyList(),
                      null,
                      Long.MIN_VALUE,
                      Long.MAX_VALUE,
                      false,
                      false)));
      assertFalse(time.getEncryptParam().isDestroyed());
      assertFalse(value.getEncryptParam().isDestroyed());
      assertEquals(0, time.getData().position());
      assertEquals(0, value.getData().position());

      try (TabletPageReader reader =
          parser.createAlignedReader(
              time,
              Collections.singletonList(value),
              Collections.singletonList(TSDataType.INT64),
              Collections.emptyList(),
              null,
              Long.MIN_VALUE,
              Long.MAX_VALUE,
              false,
              false)) {
        // Once construction succeeds, the pending group can release its original value chunks.
        value.close();
        final Tablet tablet = new Tablet(DEVICE.toString(), Collections.singletonList(SCHEMA), 20);
        while (reader.hasNextPage()) {
          reader.loadNextPage();
          while (reader.hasCurrentRow()) {
            reader.fillTablet(tablet, tablet.getMaxRowNumber() - tablet.getRowSize());
          }
        }
        assertEquals(20, tablet.getRowSize());
        for (int row = 0; row < 20; row++) {
          assertEquals(row, tablet.getTimestamps()[row]);
          assertEquals(row * 10L, ((long[]) tablet.getValues()[0])[row]);
        }
      }
      assertFalse(time.getEncryptParam().isDestroyed());
    } finally {
      chunks.forEach(Chunk::close);
    }
  }

  @Test
  public void testPartialRetainFailureReleasesAttemptOnly() throws Exception {
    TsFileInsertionEventScanParser parser =
        mock(TsFileInsertionEventScanParser.class, CALLS_REAL_METHODS);
    List<Chunk> chunks = readChunks(false);
    try {
      Chunk broken = spy(chunks.get(1));
      IllegalStateException expected = new IllegalStateException("test retaining failure");
      doThrow(expected).when(broken).getData();
      assertSame(
          expected,
          assertThrows(
              IllegalStateException.class,
              () ->
                  parser.createAlignedReader(
                      chunks.get(0),
                      Arrays.asList(chunks.get(1), broken),
                      Collections.singletonList(TSDataType.INT64),
                      Collections.emptyList(),
                      null,
                      Long.MIN_VALUE,
                      Long.MAX_VALUE,
                      false,
                      false)));
      for (Chunk chunk : chunks) {
        assertFalse(chunk.getEncryptParam().isDestroyed());
      }
    } finally {
      chunks.forEach(Chunk::close);
    }
  }

  @Test
  public void testScanModsDoesNotReadMetadata() throws Exception {
    final File file = writeAlignedFile(false);
    try (ModificationFile modificationFile =
        new ModificationFile(ModificationFile.getExclusiveMods(file), false)) {
      modificationFile.write(new TreeDeletionEntry(new MeasurementPath(DEVICE + ".s1"), 5L, 9L));
    }

    try (TsFileInsertionEventScanParser parser =
        new TsFileInsertionEventScanParser(
            null,
            0L,
            file,
            new PrefixTreePattern("root"),
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            Long.MIN_VALUE,
            Long.MAX_VALUE,
            null,
            null,
            false,
            null,
            true,
            TsFileInsertionEventParserMemoryManager.pipe())) {
      long rows = 0;
      for (final var result : parser.toTabletWithIsAligneds()) {
        rows += result.getLeft().getRowSize();
      }
      assertEquals(15L, rows);
      final Field metadataInput =
          TsFileInsertionEventParser.class.getDeclaredField("metadataInput");
      metadataInput.setAccessible(true);
      assertEquals(null, metadataInput.get(parser));
    }
  }

  @Test
  public void testSinglePageAlignedScanTimeWindows() throws Exception {
    final File file = writeAlignedFile(false);
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      final AbstractAlignedChunkMetadata metadata =
          reader.getAlignedChunkMetadata(DEVICE, false).get(0);
      reader.position(metadata.getTimeChunkMetadata().getOffsetOfChunkHeader());
      assertEquals(MetaMarker.ONLY_ONE_PAGE_TIME_CHUNK_HEADER, reader.readMarker());
      reader.position(metadata.getValueChunkMetadataList().get(0).getOffsetOfChunkHeader());
      assertEquals(MetaMarker.ONLY_ONE_PAGE_VALUE_CHUNK_HEADER, reader.readMarker());
    }
    final PrefixTreePattern pattern = new PrefixTreePattern("root");
    try (TsFileInsertionEventScanParser parser =
        new TsFileInsertionEventScanParser(file, pattern, 7, 9, null, null, false)) {
      final var tablets = parser.toTabletWithIsAligneds().iterator();
      assertTrue(tablets.hasNext());
      final var result = tablets.next();
      assertTrue(result.getRight());
      final Tablet tablet = result.getLeft();
      assertEquals(3, tablet.getRowSize());
      for (int row = 0; row < 3; row++) {
        assertEquals(7L + row, tablet.getTimestamps()[row]);
        assertEquals((7L + row) * 10, ((long[]) tablet.getValues()[0])[row]);
      }
      assertFalse(tablets.hasNext());
    }
    try (TsFileInsertionEventScanParser parser =
        new TsFileInsertionEventScanParser(file, pattern, 20, 21, null, null, false)) {
      assertFalse(parser.toTabletWithIsAligneds().iterator().hasNext());
    }
  }

  private File writeAlignedFile(boolean multiPage) throws Exception {
    File file = new File(folder.getRoot(), "aligned.tsfile");
    try (EncryptParameter parameter = TestFileEncryptionParameterProvider.newParameter();
        TsFileIOWriter writer = new TsFileIOWriter(file, parameter)) {
      writer.startChunkGroup(DEVICE);
      AlignedChunkWriterImpl chunk =
          new AlignedChunkWriterImpl(
              Collections.singletonList(SCHEMA), writer.getEncryptParameter());
      for (int i = 0; i < 20; i++) {
        chunk.getTimeChunkWriter().write(i);
        chunk.getValueChunkWriterByIndex(0).write(i, i * 10L, false);
        if (multiPage && i == 9) {
          chunk.sealCurrentPage();
        }
      }
      chunk.writeToFileWriter(writer);
      writer.endChunkGroup();
      writer.endFile();
    }
    return file;
  }

  private List<Chunk> readChunks(boolean multiPage) throws Exception {
    final File file = writeAlignedFile(multiPage);
    try (TsFileSequenceReader reader = new TsFileSequenceReader(file.getPath())) {
      AbstractAlignedChunkMetadata metadata = reader.getAlignedChunkMetadata(DEVICE, false).get(0);
      return Arrays.asList(
          reader.readMemChunk((ChunkMetadata) metadata.getTimeChunkMetadata()),
          reader.readMemChunk((ChunkMetadata) metadata.getValueChunkMetadataList().get(0)));
    }
  }
}
