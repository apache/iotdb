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

package org.apache.iotdb.db.storageengine.load;

import org.apache.iotdb.common.rpc.thrift.TTimePartitionSlot;
import org.apache.iotdb.commons.consensus.index.ProgressIndex;
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.db.exception.load.LoadFileException;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.load.LoadTsFileConsensusNode;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.load.splitter.WholeFileData;

import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.file.metadata.enums.TSEncoding;
import org.apache.tsfile.read.common.Path;
import org.apache.tsfile.write.TsFileWriter;
import org.apache.tsfile.write.record.Tablet;
import org.apache.tsfile.write.schema.IMeasurementSchema;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.zip.CRC32C;

public class TsFileWriterManagerWholeFileTest {

  private File taskDir;
  private DataRegion dataRegion;
  private TsFileWriterManager writerManager;

  @Before
  public void setUp() throws Exception {
    taskDir = Files.createTempDirectory("whole-file-staging-test").toFile();
    dataRegion = Mockito.mock(DataRegion.class);
    writerManager = new TsFileWriterManager(dataRegion, taskDir);
  }

  @After
  public void tearDown() throws Exception {
    if (writerManager != null) {
      writerManager.close();
    }
    deleteRecursively(taskDir);
  }

  @Test
  public void testSlicesAreAppendedInOrderAndDuplicatesAreSkipped() throws Exception {
    final byte[] source = new byte[] {0, 1, 2, 3, 4, 5, 6, 7};
    final List<LoadTsFileConsensusNode.PieceRef> firstRefs =
        writerManager.writePiece(Collections.singletonList(slice(0, source, 0, 3)), 1L);
    Assert.assertTrue(firstRefs.isEmpty());
    final List<LoadTsFileConsensusNode.PieceRef> secondRefs =
        writerManager.writePiece(Collections.singletonList(slice(3, source, 3, 5)), 2L);
    Assert.assertTrue(secondRefs.isEmpty());

    // A retried first slice must not append its bytes a second time.
    writerManager.writePiece(Collections.singletonList(slice(0, source, 0, 3)), 3L);

    final File staged = new File(taskDir, "whole-file.tsfile");
    Assert.assertTrue(staged.isFile());
    Assert.assertArrayEquals(source, Files.readAllBytes(staged.toPath()));
    Assert.assertTrue(writerManager.hasStagedData());
    final LoadTsFileProgress progress = new LoadTsFileProgress(staged);
    progress.readAllRecordsRepairingTornTail();
    Assert.assertEquals(source.length, progress.getWholeFileAppliedLength());
  }

  @Test
  public void testRecoveryTruncatesUnrecordedWholeFileBytes() throws Exception {
    final byte[] source = new byte[] {0, 1, 2, 3, 4, 5, 6, 7};
    writerManager.writePiece(Collections.singletonList(slice(0, source, 0, 4)), 1L);
    writerManager.writePiece(Collections.singletonList(slice(4, source, 4, 4)), 2L);
    writerManager.close(true);

    final File staged = new File(taskDir, "whole-file.tsfile");
    // A snapshot or a crash may leave bytes past the last recorded range: they were never
    // acknowledged and a replayed slice rewrites them, so recovery drops them.
    Files.write(staged.toPath(), new byte[] {9, 9, 9}, StandardOpenOption.APPEND);

    writerManager = new TsFileWriterManager(dataRegion, taskDir).recoverFromDisk();
    Assert.assertEquals(source.length, staged.length());
    final LoadTsFileProgress progress = new LoadTsFileProgress(staged);
    progress.readAllRecordsRepairingTornTail();
    Assert.assertEquals(source.length, progress.getWholeFileAppliedLength());
  }

  @Test
  public void testRecoveryTruncatesDeletionSidecarToRecordedRanges() throws Exception {
    final byte[] source = new byte[] {0, 1, 2, 3};
    writerManager.writePiece(Collections.singletonList(slice(0, source, 0, 4)), 1L);
    writerManager.close(true);

    final File mods = ModificationFile.getExclusiveMods(new File(taskDir, "whole-file.tsfile"));
    Files.write(mods.toPath(), new byte[] {1, 2, 3, 4, 5});
    final LoadTsFileProgress modsProgress = new LoadTsFileProgress(mods);
    modsProgress.recordWholeFileRange(0L, 2L, 1L);

    writerManager = new TsFileWriterManager(dataRegion, taskDir).recoverFromDisk();
    // The first two bytes are one recorded deletion entry; the remaining three were never
    // acknowledged and must not survive as a torn entry.
    Assert.assertEquals(2L, mods.length());
  }

  @Test
  public void testRecoveryDropsDeletionBytesWithoutAnyRecord() throws Exception {
    final byte[] source = new byte[] {0, 1, 2, 3};
    writerManager.writePiece(Collections.singletonList(slice(0, source, 0, 4)), 1L);
    writerManager.close(true);

    final File mods = ModificationFile.getExclusiveMods(new File(taskDir, "whole-file.tsfile"));
    Files.write(mods.toPath(), new byte[] {1, 2, 3});

    writerManager = new TsFileWriterManager(dataRegion, taskDir).recoverFromDisk();
    Assert.assertEquals(0L, mods.length());
  }

  @Test
  public void testRecoveryKeepsAPreparedWholeFileWhoseRangesLag() throws Exception {
    final byte[] source = new byte[] {0, 1, 2, 3};
    writerManager.writePiece(Collections.singletonList(slice(0, source, 0, 4)), 1L);
    writerManager.close(true);

    final File staged = new File(taskDir, "whole-file.tsfile");
    // PREPARE serialized the resource after validating the complete length, but the last range
    // record was lost: the sealed bytes must not be truncated.
    new TsFileResource(staged).serialize();
    Files.deleteIfExists(LoadTsFileProgress.progressFileFor(staged).toPath());

    writerManager = new TsFileWriterManager(dataRegion, taskDir).recoverFromDisk();
    Assert.assertEquals(source.length, staged.length());
  }

  @Test
  public void testReplicaDefersPrepareUntilEverySliceArrived() throws Exception {
    final byte[] source = writeSourceTsFile(new File(taskDir, "source.tsfile"));
    final int firstSliceLength = source.length / 2;
    writerManager.writePiece(Collections.singletonList(slice(0, source, 0, firstSliceLength)), 1L);
    final File staged = new File(taskDir, "whole-file.tsfile");
    final File resource = new File(staged.getPath() + TsFileResource.RESOURCE_SUFFIX);

    // The replica applies the PREPARE the leader already executed, but its second slice is still in
    // flight: the seal is recorded instead of failing, and the file stays open for the slice.
    writerManager.prepare(false, progressIndexes(), expectedEnds(source.length), 2L, false);

    Assert.assertEquals(firstSliceLength, staged.length());
    Assert.assertFalse(resource.isFile());
    final LoadTsFileProgress progress = new LoadTsFileProgress(staged);
    progress.readAllRecordsRepairingTornTail();
    Assert.assertNotNull(progress.getPrepareMarker());

    writerManager.writePiece(
        Collections.singletonList(
            slice(firstSliceLength, source, firstSliceLength, source.length - firstSliceLength)),
        3L);

    // All slices are present now: the deferred PREPARE sealed the file without another command.
    Assert.assertTrue(resource.isFile());
    Assert.assertEquals(source.length, staged.length());
  }

  @Test
  public void testDeferredPrepareSurvivesRecovery() throws Exception {
    final byte[] source = writeSourceTsFile(new File(taskDir, "source.tsfile"));
    final int firstSliceLength = source.length / 2;
    writerManager.writePiece(Collections.singletonList(slice(0, source, 0, firstSliceLength)), 1L);
    writerManager.prepare(false, progressIndexes(), expectedEnds(source.length), 2L, false);
    writerManager.close(true);

    writerManager = new TsFileWriterManager(dataRegion, taskDir).recoverFromDisk();
    final File staged = new File(taskDir, "whole-file.tsfile");
    final File resource = new File(staged.getPath() + TsFileResource.RESOURCE_SUFFIX);
    final LoadTsFileProgress progress = new LoadTsFileProgress(staged);
    progress.readAllRecordsRepairingTornTail();
    Assert.assertNotNull(progress.getPrepareMarker());
    Assert.assertFalse(resource.isFile());

    writerManager.writePiece(
        Collections.singletonList(
            slice(firstSliceLength, source, firstSliceLength, source.length - firstSliceLength)),
        3L);
    Assert.assertTrue(resource.isFile());
  }

  @Test
  public void testLeaderPrepareRejectsAnIncompleteWholeFile() throws Exception {
    final byte[] source = writeSourceTsFile(new File(taskDir, "source.tsfile"));
    writerManager.writePiece(Collections.singletonList(slice(0, source, 0, source.length / 2)), 1L);

    try {
      writerManager.prepare(false, progressIndexes(), expectedEnds(source.length), 2L, true);
      Assert.fail("the leader must not seal a whole file whose slices are missing");
    } catch (final LoadFileException expected) {
      // expected: the coordinator has to abort the transaction instead of importing a short file
    }
  }

  @Test
  public void testHoleIsRejected() throws Exception {
    final byte[] source = new byte[] {0, 1, 2, 3};
    try {
      writerManager.writePiece(Collections.singletonList(slice(2, source, 2, 2)), 1L);
      Assert.fail("a slice that leaves a hole must be rejected");
    } catch (final IOException expected) {
      // expected: the receiver cannot append a slice whose predecessor never arrived
    }
  }

  private static byte[] writeSourceTsFile(final File source) throws Exception {
    final List<IMeasurementSchema> schemas =
        Arrays.asList(new MeasurementSchema("s1", TSDataType.INT64, TSEncoding.PLAIN));
    try (final TsFileWriter writer = new TsFileWriter(source)) {
      writer.registerTimeseries(new Path("root.sg.d1"), schemas);
      final Tablet tablet = new Tablet("root.sg.d1", schemas);
      for (int row = 0; row < 10; row++) {
        tablet.addTimestamp(row, row + 1L);
        tablet.addValue(row, 0, (long) row);
      }
      writer.writeTree(tablet);
    }
    return Files.readAllBytes(source.toPath());
  }

  private static Map<TTimePartitionSlot, ProgressIndex> progressIndexes() {
    return Collections.singletonMap(new TTimePartitionSlot(0L), MinimumProgressIndex.INSTANCE);
  }

  private static Map<TTimePartitionSlot, Long> expectedEnds(final long length) {
    return Collections.singletonMap(new TTimePartitionSlot(0L), length);
  }

  private static WholeFileData slice(
      final int offset, final byte[] source, final int from, final int length) {
    final byte[] payload = new byte[length];
    System.arraycopy(source, from, payload, 0, length);
    final CRC32C crc32c = new CRC32C();
    crc32c.update(payload, 0, payload.length);
    return new WholeFileData(offset, source.length, 0L, false, crc32c.getValue(), payload);
  }

  private static void deleteRecursively(final File file) {
    final File[] children = file.listFiles();
    if (children != null) {
      for (final File child : children) {
        deleteRecursively(child);
      }
    }
    file.delete();
  }
}
