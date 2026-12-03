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
import org.apache.iotdb.commons.consensus.index.impl.MinimumProgressIndex;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.load.LoadTsFileConsensusNode;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.modification.ModificationFile;
import org.apache.iotdb.db.storageengine.dataregion.modification.TreeDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.tsfile.TsFileResource;
import org.apache.iotdb.db.storageengine.load.splitter.DeletionData;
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

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.zip.CRC32C;

/**
 * A replica may apply the leader's successful PREPARE before any PIECE arrived. The command is kept
 * in the task directory, replayed after each arriving piece, and seals the file once the last slice
 * is there. A PREPARE executed on the write peer (not replayed from the WAL) keeps failing when its
 * staging is incomplete.
 */
public class LoadTsFileManagerDeferredPrepareTest {

  private static final String DATABASE = "root.load_deferred_prepare_test";

  private File tempDir;
  private String[] originalLoadBaseDirs;
  private IoTDBConfig config;
  private DataRegion dataRegion;

  @Before
  public void setUp() throws Exception {
    tempDir = Files.createTempDirectory("load-manager-deferred-prepare-test").toFile();
    config = IoTDBDescriptor.getInstance().getConfig();
    originalLoadBaseDirs = config.getLoadTsFileDirs();
    config.setLoadTsFileDirs(new String[] {tempDir.getAbsolutePath()});

    dataRegion = Mockito.mock(DataRegion.class);
    Mockito.when(dataRegion.getDatabaseName()).thenReturn(DATABASE);
    Mockito.when(dataRegion.getDataRegionIdString()).thenReturn("0");
    Mockito.when(dataRegion.getNonSystemDatabaseName()).thenReturn(Optional.of(DATABASE));
  }

  @After
  public void tearDown() throws Exception {
    config.setLoadTsFileDirs(originalLoadBaseDirs);
    deleteRecursively(tempDir);
  }

  @Test
  public void testPrepareBeforeAnyPieceSealsTheFileWhenTheLastSliceArrives() throws Exception {
    final String loadId = "deferred-whole-file";
    final LoadTsFileManager manager = new LoadTsFileManager(dataRegion);
    final byte[] source = writeSourceTsFile(new File(tempDir, "source.tsfile"));
    final TTimePartitionSlot slot = new TTimePartitionSlot(0L);
    final int firstSliceLength = source.length / 2;

    // The PREPARE reaches the replica before any slice. Only the successful result is saved, as a
    // task-level progress entry.
    Assert.assertTrue(
        manager.prepare(prepareNode(loadId, source.length, slot, true), Collections.emptyMap()));
    final File taskDir = new File(new File(tempDir, DATABASE + "-0"), loadId);
    final File deferredProgress = new File(taskDir, "task.progress");
    Assert.assertTrue(deferredProgress.isFile());
    final LoadTsFileProgress taskProgress = LoadTsFileProgress.forTask(taskDir);
    taskProgress.readAllRecordsRepairingTornTail();
    Assert.assertNotNull(taskProgress.getPrepareCommand());

    // The first slice replays the kept PREPARE; the whole-file staging records the seal request
    // on its own progress instead of sealing a short file.
    manager.writePiece(pieceNode(loadId, source, 0, firstSliceLength, 1L));
    final File staged = new File(taskDir, "whole-file.tsfile");
    final File resource = new File(staged.getPath() + TsFileResource.RESOURCE_SUFFIX);
    // The task-level progress now also carries the applied PIECE ledger and survives until the
    // terminal command, so the per-file seal request does not lose it.
    Assert.assertTrue(deferredProgress.isFile());
    Assert.assertEquals(firstSliceLength, staged.length());
    Assert.assertFalse(resource.isFile());

    // The last slice completes the file and executes the seal without another command.
    manager.writePiece(
        pieceNode(loadId, source, firstSliceLength, source.length - firstSliceLength, 2L));
    Assert.assertTrue(resource.isFile());
    Assert.assertEquals(source.length, staged.length());

    manager.deleteAll(abortNode(loadId));
  }

  @Test
  public void testCommitBeforeTheLastPieceIsDeferredAndImportedAfterwards() throws Exception {
    final String loadId = "deferred-whole-file-commit";
    final LoadTsFileManager manager = new LoadTsFileManager(dataRegion);
    final byte[] source = writeSourceTsFile(new File(tempDir, "source.tsfile"));
    final TTimePartitionSlot slot = new TTimePartitionSlot(0L);
    final int firstSliceLength = source.length / 2;

    Assert.assertTrue(
        manager.prepare(prepareNode(loadId, source.length, slot, true), Collections.emptyMap()));
    manager.writePiece(remotePieceNode(loadId, source, 0, firstSliceLength, 1L));
    final File taskDir = new File(new File(tempDir, DATABASE + "-0"), loadId);
    final File taskProgress = new File(taskDir, "task.progress");
    Assert.assertTrue(taskProgress.isFile());

    // COMMIT arrives before the second slice: it must be kept instead of importing a short file.
    Assert.assertTrue(
        manager.loadAll(commitNode(loadId, slot, source.length, true), Collections.emptyMap()));
    Mockito.verify(dataRegion, Mockito.never())
        .loadNewTsFile(
            Mockito.any(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.any());

    // The last slice completes the file and executes the kept COMMIT.
    manager.writePiece(
        remotePieceNode(loadId, source, firstSliceLength, source.length - firstSliceLength, 2L));
    Mockito.verify(dataRegion, Mockito.times(1))
        .loadNewTsFile(
            Mockito.any(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.any());
    Assert.assertFalse(taskProgress.isFile());
  }

  @Test
  public void testCommitWaitsForADeletionPieceThatArrivesAfterTheSeal() throws Exception {
    final String loadId = "deferred-deletion-piece";
    final LoadTsFileManager manager = new LoadTsFileManager(dataRegion);
    final byte[] source = writeSourceTsFile(new File(tempDir, "source.tsfile"));
    final TTimePartitionSlot slot = new TTimePartitionSlot(0L);

    // PREPARE announces two pieces: the complete TsFile slice and one deletion piece.
    Assert.assertTrue(
        manager.prepare(prepareNode(loadId, source.length, slot, true), Collections.emptyMap()));
    manager.writePiece(remotePieceNode(loadId, source, 0, source.length, 1L));
    final File taskDir = new File(new File(tempDir, DATABASE + "-0"), loadId);
    final File staged = new File(taskDir, "whole-file.tsfile");
    final File mods = ModificationFile.getExclusiveMods(staged);

    // The TsFile is sealed, but the deletion piece is still missing: COMMIT must wait.
    Assert.assertTrue(
        manager.loadAll(commitNode(loadId, slot, source.length, true), Collections.emptyMap()));
    Mockito.verify(dataRegion, Mockito.never())
        .loadNewTsFile(
            Mockito.any(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.any());

    // The import must see the deletion sidecar that this late piece staged.
    Mockito.doAnswer(
            invocation -> {
              Assert.assertTrue(
                  "the deletion sidecar must be staged before the import", mods.isFile());
              return null;
            })
        .when(dataRegion)
        .loadNewTsFile(
            Mockito.any(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.any());
    manager.writePiece(deletionPieceNode(loadId, 2L));
    Mockito.verify(dataRegion, Mockito.times(1))
        .loadNewTsFile(
            Mockito.any(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.any());
  }

  @Test
  public void testCommitBeforePrepareRunsOnceTheLatePrepareSealsTheFile() throws Exception {
    final String loadId = "commit-before-prepare";
    final LoadTsFileManager manager = new LoadTsFileManager(dataRegion);
    final byte[] source = writeSourceTsFile(new File(tempDir, "source.tsfile"));
    final TTimePartitionSlot slot = new TTimePartitionSlot(0L);

    // A reordered replica applies the complete slice and then COMMIT, before PREPARE.
    manager.writePiece(remotePieceNode(loadId, source, 0, source.length, 1L));
    Assert.assertTrue(
        manager.loadAll(commitNode(loadId, slot, source.length, true), Collections.emptyMap()));
    Mockito.verify(dataRegion, Mockito.never())
        .loadNewTsFile(
            Mockito.any(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.any());

    // The late PREPARE seals the staging and executes the COMMIT that was kept before it.
    manager.prepare(prepareNode(loadId, source.length, slot, true, 1), Collections.emptyMap());
    Mockito.verify(dataRegion, Mockito.times(1))
        .loadNewTsFile(
            Mockito.any(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.any());
  }

  @Test
  public void testDeferredCommitSurvivesRecoveryAndRunsOnTheLastSlice() throws Exception {
    final String loadId = "recovered-deferred-commit";
    final byte[] source = writeSourceTsFile(new File(tempDir, "source.tsfile"));
    final TTimePartitionSlot slot = new TTimePartitionSlot(0L);
    final int firstSliceLength = source.length / 2;

    final LoadTsFileManager beforeRestart = new LoadTsFileManager(dataRegion);
    beforeRestart.prepare(prepareNode(loadId, source.length, slot, true), Collections.emptyMap());
    beforeRestart.writePiece(remotePieceNode(loadId, source, 0, firstSliceLength, 1L));
    Assert.assertTrue(
        beforeRestart.loadAll(
            commitNode(loadId, slot, source.length, true), Collections.emptyMap()));
    closeRetainingStagedFiles(beforeRestart);

    final LoadTsFileManager manager = new LoadTsFileManager(dataRegion);
    // Recovery replays the kept PREPARE and COMMIT but cannot import without the second slice.
    Mockito.verify(dataRegion, Mockito.never())
        .loadNewTsFile(
            Mockito.any(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.any());

    manager.writePiece(
        remotePieceNode(loadId, source, firstSliceLength, source.length - firstSliceLength, 2L));
    Mockito.verify(dataRegion, Mockito.times(1))
        .loadNewTsFile(
            Mockito.any(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.any());
  }

  @Test
  public void testMissingDeletionPieceKeepsTheCommitDeferred() throws Exception {
    final String loadId = "deletion-piece-never-arrives";
    final LoadTsFileManager manager = new LoadTsFileManager(dataRegion);
    final byte[] source = writeSourceTsFile(new File(tempDir, "source.tsfile"));
    final TTimePartitionSlot slot = new TTimePartitionSlot(0L);

    // PREPARE announces two pieces; only the TsFile slice is ever applied.
    Assert.assertTrue(
        manager.prepare(prepareNode(loadId, source.length, slot, true), Collections.emptyMap()));
    manager.writePiece(remotePieceNode(loadId, source, 0, source.length, 1L));
    Assert.assertTrue(
        manager.loadAll(commitNode(loadId, slot, source.length, true), Collections.emptyMap()));

    // The deletion PIECE never arrives: the COMMIT must stay recorded, and nothing is imported.
    Mockito.verify(dataRegion, Mockito.never())
        .loadNewTsFile(
            Mockito.any(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.anyBoolean(),
            Mockito.any());
    final File taskDir = new File(new File(tempDir, DATABASE + "-0"), loadId);
    final LoadTsFileProgress progress = LoadTsFileProgress.forTask(taskDir);
    progress.readAllRecordsRepairingTornTail();
    Assert.assertNotNull(
        "the COMMIT must be kept until the deletion piece arrives", progress.getCommitCommand());
    Assert.assertEquals(0L, progress.getMaxAppliedPieceIndex());
  }

  @Test
  public void testWritePeerCommitWithoutAPreparedStagingFails() throws Exception {
    final String loadId = "unprepared-commit";
    final LoadTsFileManager manager = new LoadTsFileManager(dataRegion);
    final byte[] source = writeSourceTsFile(new File(tempDir, "source.tsfile"));
    final TTimePartitionSlot slot = new TTimePartitionSlot(0L);
    manager.writePiece(pieceNode(loadId, source, 0, source.length / 2, 1L));

    try {
      manager.loadAll(commitNode(loadId, slot, source.length, false), Collections.emptyMap());
      Assert.fail("a write peer must not commit an unprepared staging");
    } catch (final Exception expected) {
      // expected: the coordinator has to abort instead of importing a prefix
    } finally {
      manager.deleteAll(abortNode(loadId));
    }
  }

  @Test
  public void testPrepareExecutedOnTheWritePeerStillFailsOnAnIncompleteStaging() throws Exception {
    final String loadId = "leader-whole-file";
    final LoadTsFileManager manager = new LoadTsFileManager(dataRegion);
    final byte[] source = writeSourceTsFile(new File(tempDir, "source.tsfile"));
    final TTimePartitionSlot slot = new TTimePartitionSlot(0L);
    manager.writePiece(pieceNode(loadId, source, 0, source.length / 2, 1L));

    final LoadTsFileConsensusNode prepare = prepareNode(loadId, source.length, slot, false);
    // Not replayed from the WAL: this is the coordinator's own PREPARE on the write peer.
    Assert.assertFalse(prepare.isGeneratedByRemoteConsensusLeader());
    try {
      manager.prepare(prepare, Collections.emptyMap());
      Assert.fail("the write peer must not accept an incomplete PREPARE");
    } catch (final Exception expected) {
      // expected: the coordinator has to abort instead of importing a short file
      // A failed PREPARE has no result to keep: no task-level progress may be written.
      final File taskDir = new File(new File(tempDir, DATABASE + "-0"), loadId);
      Assert.assertFalse(new File(taskDir, "task.progress").isFile());
    } finally {
      manager.deleteAll(abortNode(loadId));
    }
  }

  private static LoadTsFileConsensusNode remotePieceNode(
      final String loadId,
      final byte[] source,
      final int offset,
      final int length,
      final long searchIndex) {
    final LoadTsFileConsensusNode node = pieceNode(loadId, source, offset, length, searchIndex);
    node.markAsGeneratedByRemoteConsensusLeader();
    return node;
  }

  private static LoadTsFileConsensusNode commitNode(
      final String loadId,
      final TTimePartitionSlot slot,
      final long sourceLength,
      final boolean fromLeader)
      throws Exception {
    final ByteArrayOutputStream index = new ByteArrayOutputStream();
    MinimumProgressIndex.INSTANCE.serialize(index);
    final LoadTsFileConsensusNode node =
        LoadTsFileConsensusNode.commit(
            new PlanNodeId("deferred-commit"),
            loadId,
            false,
            Collections.singletonMap(slot, index.toByteArray()),
            Collections.singletonMap(slot, sourceLength));
    if (fromLeader) {
      node.markAsGeneratedByRemoteConsensusLeader();
    }
    return node;
  }

  private static LoadTsFileConsensusNode deletionPieceNode(
      final String loadId, final long searchIndex) throws Exception {
    final DeletionData deletion =
        new DeletionData(new TreeDeletionEntry(new MeasurementPath("root.sg.d1.s1"), 1L, 1L));
    final LoadTsFileConsensusNode node =
        LoadTsFileConsensusNode.piece(
            new PlanNodeId("deletion-piece"),
            loadId,
            "source.tsfile",
            1L,
            Collections.singletonList(deletion));
    node.setSearchIndex(searchIndex);
    node.markAsGeneratedByRemoteConsensusLeader();
    return node;
  }

  private static LoadTsFileConsensusNode prepareNode(
      final String loadId,
      final long sourceLength,
      final TTimePartitionSlot slot,
      final boolean fromLeader)
      throws Exception {
    return prepareNode(loadId, sourceLength, slot, fromLeader, 2);
  }

  private static LoadTsFileConsensusNode prepareNode(
      final String loadId,
      final long sourceLength,
      final TTimePartitionSlot slot,
      final boolean fromLeader,
      final int pieceCount)
      throws Exception {
    final ByteArrayOutputStream index = new ByteArrayOutputStream();
    MinimumProgressIndex.INSTANCE.serialize(index);
    final Map<TTimePartitionSlot, byte[]> progressIndexes =
        Collections.singletonMap(slot, index.toByteArray());
    final Map<TTimePartitionSlot, Long> expectedDataEnds =
        Collections.singletonMap(slot, sourceLength);
    final LoadTsFileConsensusNode node =
        LoadTsFileConsensusNode.prepare(
            new PlanNodeId("deferred-prepare"),
            loadId,
            pieceCount,
            sourceLength,
            false,
            progressIndexes,
            expectedDataEnds);
    if (fromLeader) {
      // The command arrived through the WAL, exactly as a replica applies the leader's PREPARE.
      node.markAsGeneratedByRemoteConsensusLeader();
    }
    return node;
  }

  private static LoadTsFileConsensusNode abortNode(final String loadId) {
    return LoadTsFileConsensusNode.abort(new PlanNodeId("deferred-abort"), loadId, false);
  }

  private static LoadTsFileConsensusNode pieceNode(
      final String loadId,
      final byte[] source,
      final int offset,
      final int length,
      final long searchIndex) {
    final byte[] payload = Arrays.copyOfRange(source, offset, offset + length);
    final CRC32C crc32c = new CRC32C();
    crc32c.update(payload, 0, payload.length);
    final WholeFileData data =
        new WholeFileData(offset, source.length, 0L, false, crc32c.getValue(), payload);
    final LoadTsFileConsensusNode node =
        LoadTsFileConsensusNode.piece(
            new PlanNodeId("piece-" + offset),
            loadId,
            "source.tsfile",
            offset,
            Collections.singletonList(data));
    node.setSearchIndex(searchIndex);
    return node;
  }

  @SuppressWarnings("unchecked")
  private static void closeRetainingStagedFiles(final LoadTsFileManager manager) throws Exception {
    final Field field = LoadTsFileManager.class.getDeclaredField("uuid2WriterManager");
    field.setAccessible(true);
    final Map<String, TsFileWriterManager> writers =
        (Map<String, TsFileWriterManager>) field.get(manager);
    for (final TsFileWriterManager writer : writers.values()) {
      writer.close(true);
    }
    writers.clear();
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
