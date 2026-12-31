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
package org.apache.iotdb.db.storageengine.dataregion.wal.node;

import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.exception.IllegalPathException;
import org.apache.iotdb.commons.path.MeasurementPath;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNode;
import org.apache.iotdb.commons.queryengine.plan.planner.plan.node.PlanNodeId;
import org.apache.iotdb.commons.request.IConsensusRequest;
import org.apache.iotdb.consensus.common.request.IndexedConsensusRequest;
import org.apache.iotdb.consensus.iot.log.ConsensusReqReader;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.consensus.statemachine.dataregion.DataExecutionVisitor;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.load.LoadPieceConsensusRequest;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.load.LoadTsFileConsensusNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.ContinuousSameSearchIndexSeparatorNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.DeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertRowsNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.InsertTabletNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.ObjectNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.RelationalDeleteDataNode;
import org.apache.iotdb.db.queryengine.plan.planner.plan.node.write.SearchNode;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.memtable.TsFileProcessor;
import org.apache.iotdb.db.storageengine.dataregion.modification.DeletionPredicate;
import org.apache.iotdb.db.storageengine.dataregion.modification.TableDeletionEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntry;
import org.apache.iotdb.db.storageengine.dataregion.wal.buffer.WALEntryType;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileStatus;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALFileUtils;
import org.apache.iotdb.db.storageengine.dataregion.wal.utils.WALMode;
import org.apache.iotdb.db.utils.EnvironmentUtils;
import org.apache.iotdb.db.utils.constant.TestConstant;
import org.apache.iotdb.rpc.TSStatusCode;

import org.apache.tsfile.common.conf.TSFileConfig;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.TimeRange;
import org.apache.tsfile.utils.Binary;
import org.apache.tsfile.utils.BitMap;
import org.apache.tsfile.write.schema.MeasurementSchema;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class ConsensusReqReaderTest {
  private static final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
  private static final String identifier = String.valueOf(Integer.MAX_VALUE);
  private static final String logDirectory = TestConstant.BASE_OUTPUT_PATH.concat("wal-test");
  private static final String devicePath = "root.test_sg.test_d";
  private WALMode prevMode;
  private boolean prevWalFileListCacheEnabled;
  private int prevWalBufferSize;
  private int prevWalEntrySizeLimit;
  private WALNode walNode;

  @Before
  public void setUp() throws Exception {
    EnvironmentUtils.cleanDir(logDirectory);
    prevMode = config.getWalMode();
    prevWalFileListCacheEnabled = config.isWalFileListCacheEnabled();
    prevWalBufferSize = config.getWalBufferSize();
    // The public getter resolves a non-positive limit to the current buffer size. Restoring that
    // value would permanently disconnect the entry limit from later buffer size changes.
    final Field entryLimit = IoTDBConfig.class.getDeclaredField("walEntrySizeLimitInByte");
    entryLimit.setAccessible(true);
    prevWalEntrySizeLimit = entryLimit.getInt(config);
    config.setWalMode(WALMode.SYNC);
    config.setWalFileListCacheEnabled(true);
    walNode = new WALNode(identifier, logDirectory);
  }

  @After
  public void tearDown() throws Exception {
    try {
      walNode.close();
    } finally {
      config.setWalBufferSize(prevWalBufferSize);
      config.setWalEntrySizeLimitInByte(prevWalEntrySizeLimit);
      config.setWalMode(prevMode);
      config.setWalFileListCacheEnabled(prevWalFileListCacheEnabled);
      EnvironmentUtils.cleanDir(logDirectory);
    }
  }

  /** Verifies that reader access publishes an incrementally maintained file snapshot. */
  @Test
  public void testIncrementallyUpdateCachedWalFilesAfterRoll() throws IOException {
    Assert.assertNull(walNode.getCachedSortedWalFiles());

    Assert.assertFalse(walNode.getReqIterator(0).hasNext());
    File[] initialCachedWalFiles = walNode.getCachedSortedWalFiles();
    Assert.assertEquals(1, initialCachedWalFiles.length);
    Assert.assertEquals(0, WALFileUtils.parseVersionId(initialCachedWalFiles[0].getName()));

    // A directory rescan would incorrectly add this external sentinel to the cached snapshot.
    Assert.assertTrue(new File(logDirectory, "_100-100-1.wal").createNewFile());
    walNode.rollWALFile();
    Assert.assertArrayEquals(initialCachedWalFiles, walNode.getCachedSortedWalFiles());

    Assert.assertFalse(walNode.getReqIterator(0).hasNext());
    File[] cachedWalFilesAfterFirstRoll = walNode.getCachedSortedWalFiles();
    Assert.assertEquals(2, cachedWalFilesAfterFirstRoll.length);
    Assert.assertEquals(
        WALFileStatus.CONTAINS_NONE_SEARCH_INDEX,
        WALFileUtils.parseStatusCode(cachedWalFilesAfterFirstRoll[0].getName()));
    Assert.assertEquals(1, WALFileUtils.parseVersionId(cachedWalFilesAfterFirstRoll[1].getName()));

    walNode.rollWALFile();
    Assert.assertArrayEquals(cachedWalFilesAfterFirstRoll, walNode.getCachedSortedWalFiles());

    Assert.assertFalse(walNode.getReqIterator(0).hasNext());
    File[] cachedWalFilesAfterSecondRoll = walNode.getCachedSortedWalFiles();
    Assert.assertEquals(3, cachedWalFilesAfterSecondRoll.length);
    for (int i = 0; i < cachedWalFilesAfterSecondRoll.length; i++) {
      Assert.assertEquals(
          i, WALFileUtils.parseVersionId(cachedWalFilesAfterSecondRoll[i].getName()));
    }
  }

  private void recreateWalNodeWithoutFileListCache() throws IOException {
    // These corruption tests replace WAL files outside WALNode, so use the directory-scanning mode
    // that is designed to observe such external test-fixture mutations.
    walNode.close();
    config.setWalFileListCacheEnabled(false);
    walNode = new WALNode(identifier, logDirectory);
  }

  /**
   * Generate wal files as below: <br>
   * _0-0-1.wal: 1,-1 <br>
   * _1-1-1.wal: 2,2,2 <br>
   * _2-2-1.wal: 3,3 <br>
   * _3-3-1.wal: 3,4 <br>
   * _4-4-1.wal: 4 <br>
   * _5-4-1.wal: 4,4,5 <br>
   * _6-5-1.wal: empty <br>
   * 1 - InsertRowNode, 2 - InsertRowsOfOneDeviceNode, 3 - InsertRowsNode, 4 -
   * InsertMultiTabletsNode, 5 - InsertTabletNode, 6 - InsertRowNode
   */
  private void simulateFileScenario01() throws IllegalPathException {
    InsertTabletNode insertTabletNode;
    InsertRowNode insertRowNode;
    InsertRowsNode insertRowsNode;
    // _0-0-1.wal
    insertRowNode = getInsertRowNode(devicePath);
    insertRowNode.setSearchIndex(1);
    walNode.log(0, insertRowNode); // 1
    insertTabletNode = getInsertTabletNode(devicePath, new long[] {2});
    walNode.log(
        0,
        insertTabletNode,
        Collections.singletonList(new int[] {0, insertTabletNode.getRowCount()})); // -1
    walNode.rollWALFile();
    // _1-1-1.wal
    insertRowsNode = getInsertRowsNode(devicePath);
    insertRowsNode.setSearchIndex(2);
    insertRowsNode.setLastFragment(false);
    walNode.log(0, insertRowsNode); // 2
    walNode.log(0, insertRowsNode); // 2
    insertRowsNode.setLastFragment(true);
    walNode.log(0, insertRowsNode); // 2
    walNode.rollWALFile();
    // _2-2-1.wal
    insertRowNode = getInsertRowNode(devicePath);
    insertRowNode.setSearchIndex(3);
    insertRowNode.setLastFragment(false);
    walNode.log(0, insertRowNode); // 3
    walNode.log(0, insertRowNode); // 3
    walNode.rollWALFile();
    // _3-3-1.wal
    insertRowNode.setTargetPath(new PartialPath(devicePath + "test"));
    insertRowNode.setLastFragment(true);
    walNode.log(0, insertRowNode); // 3
    insertTabletNode = getInsertTabletNode(devicePath, new long[] {4});
    insertTabletNode.setSearchIndex(4);
    insertTabletNode.setLastFragment(false);
    walNode.log(
        0,
        insertTabletNode,
        Collections.singletonList(new int[] {0, insertTabletNode.getRowCount()})); // 4
    walNode.rollWALFile();
    // _4-4-1.wal
    walNode.log(
        0,
        insertTabletNode,
        Collections.singletonList(new int[] {0, insertTabletNode.getRowCount()})); // 4
    walNode.rollWALFile();
    // _5-4-1.wal
    walNode.log(
        0,
        insertTabletNode,
        Collections.singletonList(new int[] {0, insertTabletNode.getRowCount()})); // 4
    insertTabletNode.setLastFragment(true);
    walNode.log(
        0,
        insertTabletNode,
        Collections.singletonList(new int[] {0, insertTabletNode.getRowCount()})); // 4
    insertTabletNode = getInsertTabletNode(devicePath, new long[] {5});
    insertTabletNode.setSearchIndex(5);
    insertTabletNode.setLastFragment(false);
    walNode.log(
        0,
        insertTabletNode,
        Collections.singletonList(new int[] {0, insertTabletNode.getRowCount()})); // 5
    walNode.rollWALFile();
  }

  private void logLastInsertTabletFragmentForSearchIndex5() throws IllegalPathException {
    InsertTabletNode insertTabletNode = getInsertTabletNode(devicePath, new long[] {5});
    insertTabletNode.setSearchIndex(5);
    walNode.log(
        0,
        insertTabletNode,
        Collections.singletonList(new int[] {0, insertTabletNode.getRowCount()}));
  }

  @Test
  public void scenario01TestGetReqIterator01() throws Exception {
    simulateFileScenario01();
    logLastInsertTabletFragmentForSearchIndex5();
    walNode.rollWALFile();

    IndexedConsensusRequest request;
    PlanNode planNode;
    ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);

    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(1, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof InsertRowNode);
      Assert.assertEquals(1, ((InsertRowNode) planNode).getSearchIndex());
    }
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(3, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof InsertRowsNode);
      Assert.assertEquals(2, ((InsertRowsNode) planNode).getSearchIndex());
    }
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(3, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof InsertRowNode);
      Assert.assertEquals(3, ((InsertRowNode) planNode).getSearchIndex());
    }
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(4, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof InsertTabletNode);
      Assert.assertEquals(4, ((InsertTabletNode) planNode).getSearchIndex());
    }
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(2, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof InsertTabletNode);
      Assert.assertEquals(5, ((InsertTabletNode) planNode).getSearchIndex());
    }
    Assert.assertFalse(iterator.hasNext());
  }

  @Test
  public void scenario01TestGetReqIterator02() throws Exception {
    simulateFileScenario01();

    IndexedConsensusRequest request;
    PlanNode planNode;
    ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(4);

    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(4, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof InsertTabletNode);
      Assert.assertEquals(4, ((InsertTabletNode) planNode).getSearchIndex());
    }
    Assert.assertFalse(iterator.hasNext());

    // wait for next
    ExecutorService checkThread = Executors.newSingleThreadExecutor();
    Future<Boolean> future =
        checkThread.submit(
            () -> {
              iterator.waitForNextReady();
              Assert.assertTrue(iterator.hasNext());
              IndexedConsensusRequest req = iterator.next();
              Assert.assertEquals(2, req.getRequests().size());
              for (IConsensusRequest innerRequest : req.getRequests()) {
                PlanNode node =
                    WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
                Assert.assertTrue(node instanceof InsertTabletNode);
                Assert.assertEquals(5, ((InsertTabletNode) node).getSearchIndex());
              }
              return true;
            });

    Thread.sleep(500);
    walNode.rollWALFile();
    logLastInsertTabletFragmentForSearchIndex5();
    InsertRowNode insertRowNode = getInsertRowNode(devicePath);
    insertRowNode.setSearchIndex(6);
    insertRowNode.setLastFragment(true);
    walNode.log(0, insertRowNode);
    walNode.rollWALFile();
    Assert.assertTrue(future.get());
    checkThread.shutdown();
  }

  @Test
  public void testReqIteratorCarriesWriterMetadata() throws Exception {
    final InsertRowNode insertRowNode = getInsertRowNode(devicePath);
    insertRowNode.setSearchIndex(1).setPhysicalTime(123456789L).setNodeId(7);
    walNode.log(0, insertRowNode);
    walNode.rollWALFile();
    walNode.rollWALFile();

    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    Assert.assertTrue(iterator.hasNext());
    final IndexedConsensusRequest request = iterator.next();

    Assert.assertEquals(1L, request.getSearchIndex());
    Assert.assertEquals(123456789L, request.getPhysicalTime());
    Assert.assertEquals(7, request.getNodeId());
    Assert.assertTrue(request.containsUserData());
  }

  /** Two partition fragments must stay together even if the first exceeds the batch limit. */
  @Test
  public void testReqIteratorCollectsAllFragmentsBeforeApplyingBufferLimit() throws Exception {
    final long partitionBoundary =
        CommonDescriptor.getInstance().getConfig().getTimePartitionInterval();
    final InsertTabletNode insertTabletNode =
        getInsertTabletNode(devicePath, new long[] {partitionBoundary - 1, partitionBoundary});
    insertTabletNode.setSearchIndex(1);
    insertTabletNode.setLastFragment(false);
    walNode.log(0, insertTabletNode, Collections.singletonList(new int[] {0, 1}));
    insertTabletNode.setLastFragment(true);
    walNode.log(0, insertTabletNode, Collections.singletonList(new int[] {1, 2}));

    final InsertRowNode followingInsertRowNode = getInsertRowNode(devicePath);
    followingInsertRowNode.setSearchIndex(2);
    walNode.log(0, followingInsertRowNode);
    walNode.rollWALFile();

    config.setWalBufferSize(1);
    config.setWalEntrySizeLimitInByte(1024 * 1024);
    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    Assert.assertTrue(iterator.hasNext());
    final IndexedConsensusRequest fragmentedRequest = iterator.next();
    Assert.assertEquals(1L, fragmentedRequest.getSearchIndex());
    Assert.assertEquals(2, fragmentedRequest.getRequests().size());
    final PlanNode firstFragment =
        WALEntry.deserializeForConsensus(
            fragmentedRequest.getRequests().get(0).serializeToByteBuffer());
    final PlanNode secondFragment =
        WALEntry.deserializeForConsensus(
            fragmentedRequest.getRequests().get(1).serializeToByteBuffer());
    Assert.assertTrue(firstFragment instanceof InsertTabletNode);
    Assert.assertEquals(partitionBoundary - 1, ((InsertTabletNode) firstFragment).getTimes()[0]);
    Assert.assertTrue(secondFragment instanceof InsertTabletNode);
    Assert.assertEquals(partitionBoundary, ((InsertTabletNode) secondFragment).getTimes()[0]);

    Assert.assertTrue(iterator.hasNext());
    Assert.assertEquals(2L, iterator.next().getSearchIndex());
    Assert.assertFalse(iterator.hasNext());
  }

  /** The first partition stays pending until the last fragment is sealed in a later WAL. */
  @Test
  public void testReqIteratorRetainsIncompleteFragmentsBetweenBatches() throws Exception {
    final long partitionBoundary =
        CommonDescriptor.getInstance().getConfig().getTimePartitionInterval();
    final InsertTabletNode firstFragment =
        getInsertTabletNode(devicePath, new long[] {partitionBoundary - 1, partitionBoundary});
    firstFragment.setSearchIndex(1);
    firstFragment.setLastFragment(false);
    walNode.log(0, firstFragment, Collections.singletonList(new int[] {0, 1}));
    walNode.rollWALFile();

    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    Assert.assertFalse(iterator.hasNext());

    final InsertTabletNode lastFragment =
        getInsertTabletNode(devicePath, new long[] {partitionBoundary - 1, partitionBoundary});
    lastFragment.setSearchIndex(1);
    walNode.log(0, lastFragment, Collections.singletonList(new int[] {1, 2}));
    walNode.rollWALFile();

    Assert.assertTrue(iterator.hasNext());
    final IndexedConsensusRequest request = iterator.next();
    Assert.assertEquals(1L, request.getSearchIndex());
    Assert.assertEquals(2, request.getRequests().size());
    final PlanNode firstPlanNode =
        WALEntry.deserializeForConsensus(request.getRequests().get(0).serializeToByteBuffer());
    final PlanNode lastPlanNode =
        WALEntry.deserializeForConsensus(request.getRequests().get(1).serializeToByteBuffer());
    Assert.assertTrue(firstPlanNode instanceof InsertTabletNode);
    Assert.assertEquals(partitionBoundary - 1, ((InsertTabletNode) firstPlanNode).getTimes()[0]);
    Assert.assertTrue(lastPlanNode instanceof InsertTabletNode);
    Assert.assertEquals(partitionBoundary, ((InsertTabletNode) lastPlanNode).getTimes()[0]);
    Assert.assertFalse(iterator.hasNext());
  }

  /** A new WAL sealed before the next poll must complete the split tablet on that first poll. */
  @Test
  public void testResumeIncompleteTabletAfterRollBetweenBatches() throws Exception {
    final InsertRowNode first = getInsertRowNode(devicePath);
    first.setSearchIndex(1);
    walNode.log(0, first);
    final long partition = CommonDescriptor.getInstance().getConfig().getTimePartitionInterval();
    final InsertTabletNode tablet =
        getInsertTabletNode(devicePath, new long[] {1, partition + 1, 2 * partition + 1});
    tablet.setSearchIndex(2).setLastFragment(false);
    walNode.log(0, tablet, Collections.singletonList(new int[] {0, 1}));
    walNode.log(1, tablet, Collections.singletonList(new int[] {1, 2}));
    walNode.rollWALFile();

    config.setWalEntrySizeLimitInByte(1024 * 1024);
    config.setWalBufferSize(1);
    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    Assert.assertEquals(1L, iterator.next().getSearchIndex());
    tablet.setLastFragment(true);
    walNode.log(2, tablet, Collections.singletonList(new int[] {2, 3}));
    walNode.rollWALFile();

    iterator.skipTo(2);
    Assert.assertTrue(iterator.hasNext());
    final IndexedConsensusRequest request = iterator.next();
    Assert.assertEquals(2L, request.getSearchIndex());
    Assert.assertEquals(3, request.getRequests().size());
    for (int i = 0; i < 3; i++) {
      final InsertTabletNode fragment =
          (InsertTabletNode)
              WALEntry.deserializeForConsensus(
                  request.getRequests().get(i).serializeToByteBuffer());
      Assert.assertEquals(i * partition + 1, fragment.getTimes()[0]);
    }
    Assert.assertFalse(iterator.hasNext());
  }

  /** The next entry exceeds the first batch's entry limit. Only its header is needed to stop. */
  @Test
  public void testBatchDefersLargeFollowingEntry() throws Exception {
    final InsertRowNode first = getInsertRowNode(devicePath);
    first.setSearchIndex(1);
    walNode.log(0, first);
    final InsertRowNode second = getInsertRowNode(devicePath);
    second.setSearchIndex(2).setPhysicalTime(200);
    second.getValues()[5] = new Binary(new byte[1024]);
    walNode.log(0, second);
    walNode.rollWALFile();

    config.setWalBufferSize(1);
    config.setWalEntrySizeLimitInByte(512);
    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    Assert.assertEquals(1L, iterator.next().getSearchIndex());
    config.setWalEntrySizeLimitInByte(4096);
    final IndexedConsensusRequest request = iterator.next();
    Assert.assertEquals(2L, request.getSearchIndex());
    Assert.assertEquals(200L, request.getPhysicalTime());
    Assert.assertFalse(iterator.hasNext());
  }

  /** Reopen at index 2 even when the new entry size limit would reject a rescan of index 1. */
  @Test
  public void testSequentialSkipToResumesWithinFile() throws Exception {
    final InsertRowNode first = getInsertRowNode(devicePath);
    first.setSearchIndex(1);
    first.getValues()[5] = new Binary(new byte[1024]);
    walNode.log(0, first);
    final InsertRowNode second = getInsertRowNode(devicePath);
    second.setSearchIndex(2).setPhysicalTime(200).setNodeId(2);
    walNode.log(0, second);
    final InsertRowNode third = getInsertRowNode(devicePath);
    third.setSearchIndex(3).setPhysicalTime(300).setNodeId(3);
    walNode.log(0, third);
    walNode.rollWALFile();

    config.setWalBufferSize(512);
    config.setWalEntrySizeLimitInByte(4096);
    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    Assert.assertEquals(1L, iterator.next().getSearchIndex());
    config.setWalEntrySizeLimitInByte(512);
    iterator.skipTo(2);
    for (int index = 2; index <= 3; index++) {
      final IndexedConsensusRequest request = iterator.next();
      Assert.assertEquals(index, request.getSearchIndex());
      Assert.assertEquals(100L * index, request.getPhysicalTime());
      Assert.assertEquals(index, request.getNodeId());
    }
    Assert.assertFalse(iterator.hasNext());
  }

  /**
   * A legacy insert ends in a separate WAL. A redundant separator after a marked row adds nothing.
   */
  @Test
  public void testLegacyInsertAndMarkedRowAcrossFiles() throws Exception {
    final InsertRowNode legacy = getInsertRowNode(devicePath);
    legacy.setSearchIndex(1).setLastFragment(false);
    walNode.log(0, legacy);
    walNode.rollWALFile();
    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    Assert.assertFalse(iterator.hasNext());
    walNode.log(0, new ContinuousSameSearchIndexSeparatorNode());
    walNode.rollWALFile();
    iterator.skipTo(1);
    Assert.assertEquals(1L, iterator.next().getSearchIndex());

    final InsertRowNode marked = getInsertRowNode(devicePath);
    marked.setSearchIndex(2);
    walNode.log(0, marked);
    walNode.log(0, new ContinuousSameSearchIndexSeparatorNode());
    walNode.rollWALFile();
    Assert.assertEquals(2L, iterator.next().getSearchIndex());
    Assert.assertFalse(iterator.hasNext());
  }

  /** A final tree deletion must survive cleanup of its separator even without a later index. */
  @Test
  public void testLastTreeDeleteSurvivesSeparatorCleanup() throws Exception {
    walNode.setSafelyDeletedSearchIndex(0);
    final DataRegion region =
        new DataRegion("root.test_sg", identifier) {
          @Override
          public Optional<IWALNode> getWALNode() {
            return Optional.of(ConsensusReqReaderTest.this.walNode);
          }

          @Override
          public void insertSeparatorToWAL(SearchNode sourceNode) {
            final WALNode node = ConsensusReqReaderTest.this.walNode;
            node.rollWALFile();
            node.log(
                TsFileProcessor.MEMTABLE_NOT_EXIST, new ContinuousSameSearchIndexSeparatorNode());
          }
        };
    final List<MeasurementPath> paths =
        List.of(new MeasurementPath(devicePath + ".s1"), new MeasurementPath(devicePath + ".s2"));
    final DeleteDataNode deletion =
        new DeleteDataNode(new PlanNodeId(""), paths, Long.MIN_VALUE, Long.MAX_VALUE);
    deletion.setSearchIndex(1);
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        new DataExecutionVisitor().visitDeleteData(deletion, region).getCode());
    walNode.rollWALFile();
    final File separatorFile = walNode.getSortedWalFilesSnapshot()[1];
    Assert.assertTrue(separatorFile.exists());
    walNode.deleteOutdatedFiles();
    Assert.assertFalse(separatorFile.exists());

    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    final IndexedConsensusRequest request = iterator.next();
    Assert.assertEquals(1L, request.getSearchIndex());
    Assert.assertEquals(paths.size(), request.getRequests().size());
    for (int i = 0; i < paths.size(); i++) {
      final DeleteDataNode fragment =
          (DeleteDataNode)
              WALEntry.deserializeForConsensus(
                  request.getRequests().get(i).serializeToByteBuffer());
      Assert.assertEquals(paths.get(i).getFullPath(), fragment.getPathList().get(0).getFullPath());
      Assert.assertEquals(i == paths.size() - 1, fragment.isLastFragment());
    }
    Assert.assertFalse(iterator.hasNext());
  }

  /** An unmarked tree delete spans files. Only the separator in the last file closes the group. */
  @Test
  public void testTreeDeleteWaitsForSeparateWalSeparator() throws Exception {
    final DeleteDataNode first = getDeleteDataNode(devicePath + "1");
    first.setSearchIndex(1).setLastFragment(false);
    walNode.log(0, first);
    walNode.rollWALFile();

    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    Assert.assertFalse(iterator.hasNext());

    // A replicated write has no local index and cannot complete a local deletion.
    walNode.log(0, getInsertRowNode(devicePath));
    walNode.rollWALFile();
    Assert.assertFalse(iterator.hasNext());

    final DeleteDataNode last = getDeleteDataNode(devicePath + "2");
    last.setSearchIndex(1).setPhysicalTime(123L).setNodeId(7).setLastFragment(false);
    walNode.log(0, last);
    walNode.rollWALFile();
    Assert.assertFalse(iterator.hasNext());

    walNode.log(0, new ContinuousSameSearchIndexSeparatorNode());
    walNode.rollWALFile();
    Assert.assertTrue(iterator.hasNext());
    final IndexedConsensusRequest request = iterator.next();
    Assert.assertEquals(1L, request.getSearchIndex());
    Assert.assertFalse(request.containsUserData());
    Assert.assertEquals(123L, request.getPhysicalTime());
    Assert.assertEquals(7, request.getNodeId());
    Assert.assertEquals(2, request.getRequests().size());
    for (int i = 0; i < 2; i++) {
      final DeleteDataNode fragment =
          (DeleteDataNode)
              WALEntry.deserializeForConsensus(
                  request.getRequests().get(i).serializeToByteBuffer());
      Assert.assertEquals(
          devicePath + (i + 1) + ".**", fragment.getPathList().get(0).getFullPath());
    }
    Assert.assertFalse(iterator.hasNext());
  }

  /** If the separator was reclaimed, the next index closes the delete and starts the next batch. */
  @Test
  public void testTreeDeleteKeepsFollowingIndexAcrossBatchBoundary() throws Exception {
    final DeleteDataNode deletion = getDeleteDataNode(devicePath);
    deletion.setSearchIndex(1).setLastFragment(false);
    walNode.log(0, deletion);
    walNode.rollWALFile();
    final InsertRowNode row = getInsertRowNode(devicePath);
    row.setSearchIndex(2);
    walNode.log(0, row);
    walNode.rollWALFile();

    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    Assert.assertTrue(iterator.hasNext());
    Assert.assertEquals(1L, iterator.next().getSearchIndex());
    Assert.assertTrue(iterator.hasNext());
    final IndexedConsensusRequest following = iterator.next();
    Assert.assertEquals(2L, following.getSearchIndex());
    Assert.assertTrue(following.containsUserData());
    Assert.assertEquals(1, following.getRequests().size());
    Assert.assertFalse(iterator.hasNext());
  }

  /**
   * Each processor logs the whole table deletion. An unmarked LOAD at the tail needs no lookahead.
   */
  @Test
  public void testUnmarkedTableDeleteAndLoadAreComplete() throws Exception {
    final RelationalDeleteDataNode deletion =
        new RelationalDeleteDataNode(
            new PlanNodeId("delete"),
            Collections.singletonList(
                new TableDeletionEntry(new DeletionPredicate("table1"), new TimeRange(1, 2))),
            "db");
    deletion.setSearchIndex(1);
    walNode.log(0, deletion);
    walNode.log(1, deletion);
    final LoadTsFileConsensusNode load =
        LoadTsFileConsensusNode.abort(new PlanNodeId("abort"), "load-1", false);
    load.setSearchIndex(2);
    walNode.log(0, load);
    walNode.rollWALFile();

    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    Assert.assertTrue(iterator.hasNext());
    final IndexedConsensusRequest tableRequest = iterator.next();
    Assert.assertEquals(1L, tableRequest.getSearchIndex());
    Assert.assertEquals(1, tableRequest.getRequests().size());
    Assert.assertTrue(
        WALEntry.deserializeForConsensus(tableRequest.getRequests().get(0).serializeToByteBuffer())
            instanceof RelationalDeleteDataNode);
    Assert.assertTrue(iterator.hasNext());
    final IndexedConsensusRequest loadRequest = iterator.next();
    Assert.assertEquals(2L, loadRequest.getSearchIndex());
    Assert.assertEquals(1, loadRequest.getRequests().size());
    Assert.assertTrue(loadRequest.getRequests().get(0) instanceof LoadPieceConsensusRequest);
    Assert.assertFalse(iterator.hasNext());
  }

  /** A non-EOF object chunk owns an index even when the historical WAL has no last-fragment bit. */
  @Test
  public void testUnmarkedObjectChunkCompletesItsIndex() {
    final ObjectNode chunk = new ObjectNode(false, 0, new byte[1], null);
    chunk.setSearchIndex(1);
    Assert.assertTrue(
        WALNode.isLastFragment(WALEntryType.OBJECT_FILE_NODE, chunk.getEncodedSearchIndex()));
  }

  /** A higher index releases even an unmarked insert without leaking its metadata to the delete. */
  @Test
  public void testHigherIndexReleasesIncompleteInsert() throws Exception {
    final InsertRowNode fragment = getInsertRowNode(devicePath);
    fragment.setSearchIndex(1).setLastFragment(false);
    walNode.log(0, fragment);
    final DeleteDataNode deletion = getDeleteDataNode(devicePath);
    deletion.setSearchIndex(2).setLastFragment(false);
    walNode.log(0, deletion);
    walNode.log(0, new ContinuousSameSearchIndexSeparatorNode());
    walNode.rollWALFile();

    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    Assert.assertTrue(iterator.hasNext());
    final IndexedConsensusRequest insert = iterator.next();
    Assert.assertEquals(1L, insert.getSearchIndex());
    Assert.assertTrue(insert.containsUserData());
    Assert.assertEquals(1, insert.getRequests().size());
    Assert.assertTrue(iterator.hasNext());
    final IndexedConsensusRequest request = iterator.next();
    Assert.assertEquals(2L, request.getSearchIndex());
    Assert.assertFalse(request.containsUserData());
    Assert.assertEquals(1, request.getRequests().size());
    Assert.assertFalse(iterator.hasNext());
  }

  /** A retry sealed between batches must replace the old file's last group at the same index. */
  @Test
  public void testRetrySealedBetweenBatchesReplacesTail() throws Exception {
    for (int index = 1; index <= 2; index++) {
      final InsertRowNode row = getInsertRowNode(devicePath);
      row.setSearchIndex(index);
      walNode.log(0, row);
    }
    final DeleteDataNode failed = getDeleteDataNode(devicePath);
    failed.setSearchIndex(3).setPhysicalTime(300);
    walNode.log(0, failed);
    walNode.rollWALFile();

    config.setWalEntrySizeLimitInByte(1024 * 1024);
    config.setWalBufferSize(1);
    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    // The first batch stops at the header of index 2, before the failed write at index 3.
    Assert.assertEquals(1L, iterator.next().getSearchIndex());
    final InsertRowNode retry = getInsertRowNode(devicePath);
    retry.setSearchIndex(3).setPhysicalTime(400).setNodeId(7);
    walNode.log(0, retry);
    walNode.rollWALFile();

    iterator.skipTo(2);
    Assert.assertEquals(2L, iterator.next().getSearchIndex());
    iterator.skipTo(3);
    final IndexedConsensusRequest request = iterator.next();
    Assert.assertEquals(3L, request.getSearchIndex());
    Assert.assertEquals(400L, request.getPhysicalTime());
    Assert.assertEquals(7, request.getNodeId());
    Assert.assertEquals(1, request.getRequests().size());
    Assert.assertTrue(
        WALEntry.deserializeForConsensus(request.getRequests().get(0).serializeToByteBuffer())
            instanceof InsertRowNode);
    Assert.assertFalse(iterator.hasNext());
  }

  /** Cleanup of a newly sealed separator must not stall an already marked tail at index 2. */
  @Test
  public void testMarkedTailAfterInterveningFileCleanup() throws Exception {
    walNode.setSafelyDeletedSearchIndex(0);
    for (int index = 1; index <= 2; index++) {
      final InsertRowNode row = getInsertRowNode(devicePath);
      row.setSearchIndex(index);
      walNode.log(0, row);
    }
    walNode.rollWALFile();
    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    Assert.assertEquals(1L, iterator.next().getSearchIndex());

    walNode.log(TsFileProcessor.MEMTABLE_NOT_EXIST, new ContinuousSameSearchIndexSeparatorNode());
    walNode.rollWALFile();
    final File separator = walNode.getSortedWalFilesSnapshot()[1];
    Assert.assertTrue(separator.exists());
    walNode.deleteOutdatedFiles();
    Assert.assertFalse(separator.exists());
    Assert.assertEquals(2L, iterator.next().getSearchIndex());
    Assert.assertFalse(iterator.hasNext());
  }

  /** Even across files and a tiny batch limit, a retry replaces the entire earlier group. */
  @Test
  public void testRetryReplacesMarkedGroupAcrossFiles() throws Exception {
    final DeleteDataNode failed = getDeleteDataNode(devicePath);
    failed.setSearchIndex(1).setPhysicalTime(10).setNodeId(3);
    walNode.log(0, failed);
    walNode.rollWALFile();
    final InsertRowNode first = getInsertRowNode(devicePath);
    first.setSearchIndex(1).setLastFragment(false).setPhysicalTime(20).setNodeId(5);
    first.setTime(100);
    walNode.log(0, first);
    walNode.rollWALFile();
    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    Assert.assertFalse(iterator.hasNext());
    final InsertRowNode last = getInsertRowNode(devicePath);
    last.setSearchIndex(1).setPhysicalTime(20).setNodeId(5);
    last.setTime(101);
    walNode.log(0, last);
    walNode.log(0, new ContinuousSameSearchIndexSeparatorNode());
    final InsertRowNode following = getInsertRowNode(devicePath);
    following.setSearchIndex(2);
    walNode.log(0, following);
    walNode.rollWALFile();

    config.setWalEntrySizeLimitInByte(1024 * 1024);
    config.setWalBufferSize(1);
    final IndexedConsensusRequest request = iterator.next();
    Assert.assertEquals(1L, request.getSearchIndex());
    Assert.assertEquals(20L, request.getPhysicalTime());
    Assert.assertEquals(5, request.getNodeId());
    Assert.assertTrue(request.containsUserData());
    Assert.assertEquals(2, request.getRequests().size());
    for (int i = 0; i < 2; i++) {
      final InsertRowNode row =
          (InsertRowNode)
              WALEntry.deserializeForConsensus(
                  request.getRequests().get(i).serializeToByteBuffer());
      Assert.assertEquals(100L + i, row.getTime());
    }
    iterator.skipTo(2);
    Assert.assertEquals(2L, iterator.next().getSearchIndex());
    Assert.assertFalse(iterator.hasNext());
  }

  /** A separator closes an unmarked attempt. Only the last attempt supplies data and metadata. */
  @Test
  public void testSeparatorDelimitedRetryAtTail() throws Exception {
    final InsertRowNode failed = getInsertRowNode(devicePath);
    failed.setSearchIndex(1).setLastFragment(false).setPhysicalTime(11).setNodeId(2);
    walNode.log(0, failed);
    walNode.log(0, new ContinuousSameSearchIndexSeparatorNode());
    final DeleteDataNode retry = getDeleteDataNode(devicePath);
    retry.setSearchIndex(1).setLastFragment(false).setPhysicalTime(11).setNodeId(7);
    walNode.log(0, retry);
    walNode.log(0, new ContinuousSameSearchIndexSeparatorNode());
    walNode.rollWALFile();
    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    final IndexedConsensusRequest request = iterator.next();
    Assert.assertEquals(1L, request.getSearchIndex());
    Assert.assertEquals(7, request.getNodeId());
    Assert.assertFalse(request.containsUserData());
    Assert.assertEquals(1, request.getRequests().size());
    Assert.assertTrue(
        WALEntry.deserializeForConsensus(request.getRequests().get(0).serializeToByteBuffer())
            instanceof DeleteDataNode);
    Assert.assertFalse(iterator.hasNext());
  }

  /** A separator-only file can be removed while the lagging peer still needs the legacy insert. */
  @Test
  public void testLegacyInsertAfterSeparatorCleanup() throws Exception {
    walNode.setSafelyDeletedSearchIndex(0);
    final InsertRowNode legacy = getInsertRowNode(devicePath);
    legacy.setSearchIndex(1).setLastFragment(false);
    walNode.log(0, legacy);
    walNode.rollWALFile();
    walNode.log(TsFileProcessor.MEMTABLE_NOT_EXIST, new ContinuousSameSearchIndexSeparatorNode());
    walNode.rollWALFile();
    final File separator = walNode.getSortedWalFilesSnapshot()[1];
    Assert.assertTrue(separator.exists());
    walNode.deleteOutdatedFiles();
    Assert.assertFalse(separator.exists());
    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    Assert.assertFalse(iterator.hasNext());
    final InsertRowNode next = getInsertRowNode(devicePath);
    next.setSearchIndex(2);
    walNode.log(0, next);
    walNode.rollWALFile();
    Assert.assertEquals(1L, iterator.next().getSearchIndex());
    Assert.assertEquals(2L, iterator.next().getSearchIndex());
    Assert.assertFalse(iterator.hasNext());
  }

  /** Copies of the last path in different processors belong to one multi-path deletion. */
  @Test
  @SuppressWarnings("unchecked")
  public void testTreeDeleteAcrossProcessorsKeepsAllPaths() throws Exception {
    final DataRegion region =
        new DataRegion("root.test_sg", identifier) {
          @Override
          public Optional<IWALNode> getWALNode() {
            return Optional.of(ConsensusReqReaderTest.this.walNode);
          }
        };
    final Field field = DataRegion.class.getDeclaredField("workSequenceTsFileProcessors");
    field.setAccessible(true);
    final Map<Long, TsFileProcessor> processors = (Map<Long, TsFileProcessor>) field.get(region);
    for (long partition = 0; partition < 2; partition++) {
      final long memTableId = partition;
      final TsFileProcessor processor = Mockito.mock(TsFileProcessor.class);
      Mockito.when(processor.logDeleteDataNodeInWAL(Mockito.any(DeleteDataNode.class)))
          .thenAnswer(call -> walNode.log(memTableId, call.<DeleteDataNode>getArgument(0)));
      processors.put(partition, processor);
    }
    final List<MeasurementPath> paths =
        List.of(new MeasurementPath(devicePath + ".s1"), new MeasurementPath(devicePath + ".s2"));
    final DeleteDataNode deletion =
        new DeleteDataNode(new PlanNodeId(""), paths, Long.MIN_VALUE, Long.MAX_VALUE);
    deletion.setSearchIndex(1);
    Assert.assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        new DataExecutionVisitor().visitDeleteData(deletion, region).getCode());
    walNode.rollWALFile();
    final ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    final IndexedConsensusRequest request = iterator.next();
    Assert.assertEquals(4, request.getRequests().size());
    for (int i = 0; i < request.getRequests().size(); i++) {
      final DeleteDataNode fragment =
          (DeleteDataNode)
              WALEntry.deserializeForConsensus(
                  request.getRequests().get(i).serializeToByteBuffer());
      Assert.assertEquals(
          paths.get(i / 2).getFullPath(), fragment.getPathList().get(0).getFullPath());
      Assert.assertEquals(i == 3, fragment.isLastFragment());
    }
    Assert.assertFalse(iterator.hasNext());
  }

  @Test
  public void scenario01TestGetReqIterator03() throws Exception {
    simulateFileScenario01();
    ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(5);

    Assert.assertFalse(iterator.hasNext());

    // wait for next
    ExecutorService checkThread = Executors.newSingleThreadExecutor();
    Future<Boolean> future =
        checkThread.submit(
            () -> {
              iterator.waitForNextReady();
              IndexedConsensusRequest request;
              PlanNode planNode;
              Assert.assertTrue(iterator.hasNext());
              request = iterator.next();
              Assert.assertEquals(2, request.getRequests().size());
              for (IConsensusRequest innerRequest : request.getRequests()) {
                planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
                Assert.assertTrue(planNode instanceof InsertTabletNode);
                Assert.assertEquals(5, ((InsertTabletNode) planNode).getSearchIndex());
              }
              iterator.waitForNextReady();
              Assert.assertTrue(iterator.hasNext());
              request = iterator.next();
              Assert.assertEquals(1, request.getRequests().size());
              for (IConsensusRequest innerRequest : request.getRequests()) {
                planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
                Assert.assertTrue(planNode instanceof InsertRowNode);
                Assert.assertEquals(6, ((InsertRowNode) planNode).getSearchIndex());
              }
              return true;
            });

    Thread.sleep(500);
    walNode.rollWALFile();
    logLastInsertTabletFragmentForSearchIndex5();
    InsertRowNode insertRowNode = getInsertRowNode(devicePath);
    insertRowNode.setSearchIndex(6);
    insertRowNode.setLastFragment(true);
    walNode.log(0, insertRowNode);
    walNode.rollWALFile();
    Assert.assertTrue(future.get());
    checkThread.shutdown();
  }

  @Test
  public void scenario01TestGetReqIterator04() throws Exception {
    simulateFileScenario01();
    logLastInsertTabletFragmentForSearchIndex5();
    walNode.rollWALFile();

    IndexedConsensusRequest request;
    PlanNode planNode;
    ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);

    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(1, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof InsertRowNode);
      Assert.assertEquals(1, ((InsertRowNode) planNode).getSearchIndex());
    }
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(3, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof InsertRowsNode);
      Assert.assertEquals(2, ((InsertRowsNode) planNode).getSearchIndex());
    }

    iterator.skipTo(4);

    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(4, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof InsertTabletNode);
      Assert.assertEquals(4, ((InsertTabletNode) planNode).getSearchIndex());
    }
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(2, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof InsertTabletNode);
      Assert.assertEquals(5, ((InsertTabletNode) planNode).getSearchIndex());
    }
    Assert.assertFalse(iterator.hasNext());
  }

  @Test
  public void scenario01TestGetReqIterator05() throws Exception {
    simulateFileScenario01();
    logLastInsertTabletFragmentForSearchIndex5();
    walNode.rollWALFile();

    IndexedConsensusRequest request;
    PlanNode planNode;
    ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(5);

    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(2, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof InsertTabletNode);
      Assert.assertEquals(5, ((InsertTabletNode) planNode).getSearchIndex());
    }

    iterator.skipTo(2);

    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(3, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof InsertRowsNode);
      Assert.assertEquals(2, ((InsertRowsNode) planNode).getSearchIndex());
    }
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(3, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof InsertRowNode);
      Assert.assertEquals(3, ((InsertRowNode) planNode).getSearchIndex());
    }
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(4, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof InsertTabletNode);
      Assert.assertEquals(4, ((InsertTabletNode) planNode).getSearchIndex());
    }
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(2, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof InsertTabletNode);
      Assert.assertEquals(5, ((InsertTabletNode) planNode).getSearchIndex());
    }
    Assert.assertFalse(iterator.hasNext());
  }

  @Test
  public void scenario01TestGetReqIterator06() throws Exception {
    simulateFileScenario01();
    ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(5);
    Assert.assertFalse(iterator.hasNext());
  }

  @Test
  public void scenario01TestGetReqIterator07() throws Exception {
    simulateFileScenario01();
    ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(6);
    Assert.assertFalse(iterator.hasNext());
  }

  /**
   * Generate wal files as below: <br>
   * _0-0-0.wal: -1,-1 <br>
   * _1-0-0.wal: -1 <br>
   * _2-0-1.wal: -1,1 <br>
   * _3-1-0.wal: -1 <br>
   * 1 - DeleteDataNode
   */
  private void simulateFileScenario02() throws IllegalPathException {
    InsertRowNode insertRowNode = getInsertRowNode(devicePath);
    // _0-0-0.wal
    walNode.log(0, insertRowNode); // -1
    walNode.log(0, insertRowNode); // -1
    walNode.rollWALFile();
    // _1-0-0.wal
    walNode.log(0, insertRowNode); // -1
    walNode.rollWALFile();
    // _2-0-1.wal
    walNode.log(0, insertRowNode); // -1
    DeleteDataNode deleteDataNode = getDeleteDataNode(devicePath);
    deleteDataNode.setSearchIndex(1);
    walNode.log(0, deleteDataNode); // 1
    walNode.rollWALFile();
    // _3-1-0.wal
    walNode.log(0, insertRowNode); // -1
  }

  @Test
  public void scenario02TestGetReqIterator01() throws Exception {
    simulateFileScenario02();
    walNode.rollWALFile();
    ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    IndexedConsensusRequest request;
    PlanNode planNode;
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertFalse(request.containsUserData());
    Assert.assertEquals(1, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof DeleteDataNode);
      Assert.assertEquals(1, ((DeleteDataNode) planNode).getSearchIndex());
    }
  }

  /**
   * Generate wal files as below: <br>
   * _0-0-1.wal: broken <br>
   * _1-0-1.wal: 1,-1 <br>
   * _2-1-1.wal: 2,2,2 <br>
   * _3-2-1.wal: 3,3 <br>
   * _4-3-1.wal: broken <br>
   * _5-3-1.wal: 3,5 <br>
   * _6-5-1.wal: broken <br>
   * _7-5-1.wal: broken <br>
   * _8-5-1.wal: broken <br>
   * _9-8-1.wal: 8 <br>
   * 1,2,3,5,8 - DeleteDataNode
   */
  private void simulateFileScenario03() throws IllegalPathException, IOException {
    // _0-0-1.wal
    walNode.rollWALFile();
    new File(logDirectory, "_0-0-0.wal").delete();
    new File(logDirectory, "_0-0-1.wal").createNewFile();
    // _1-0-1.wal
    DeleteDataNode deleteDataNode = getDeleteDataNode(devicePath);
    deleteDataNode.setSearchIndex(1);
    walNode.log(0, deleteDataNode); // 1
    deleteDataNode = getDeleteDataNode(devicePath);
    deleteDataNode.setSearchIndex(-1);
    walNode.log(0, deleteDataNode); // -1
    walNode.rollWALFile();
    // _2-1-1.wal
    deleteDataNode = getDeleteDataNode(devicePath);
    deleteDataNode.setSearchIndex(2);
    deleteDataNode.setLastFragment(false);
    walNode.log(0, deleteDataNode); // 2
    walNode.log(0, deleteDataNode); // 2
    deleteDataNode.setLastFragment(true);
    walNode.log(0, deleteDataNode); // 2
    walNode.rollWALFile();
    // _3-2-1.wal
    deleteDataNode = getDeleteDataNode(devicePath);
    deleteDataNode.setSearchIndex(3);
    deleteDataNode.setLastFragment(false);
    walNode.log(0, deleteDataNode); // 3
    walNode.log(0, deleteDataNode); // 3
    walNode.rollWALFile();
    // _4-3-1.wal
    walNode.rollWALFile();
    new File(logDirectory, "_4-3-0.wal").delete();
    new File(logDirectory, "_4-3-1.wal").createNewFile();
    // _5-3-1.wal
    deleteDataNode = getDeleteDataNode(devicePath);
    deleteDataNode.setSearchIndex(3);
    deleteDataNode.setLastFragment(true);
    walNode.log(0, deleteDataNode); // 3
    deleteDataNode = getDeleteDataNode(devicePath);
    deleteDataNode.setSearchIndex(5);
    walNode.log(0, deleteDataNode); // 5
    walNode.rollWALFile();
    // _6-5-1.wal
    deleteDataNode = getDeleteDataNode(devicePath);
    deleteDataNode.setSearchIndex(6);
    walNode.log(0, deleteDataNode); // 6
    deleteDataNode = getDeleteDataNode(devicePath);
    deleteDataNode.setSearchIndex(7);
    walNode.log(0, deleteDataNode); // 7
    deleteDataNode = getDeleteDataNode(devicePath);
    deleteDataNode.setSearchIndex(8);
    deleteDataNode.setLastFragment(false);
    walNode.log(0, deleteDataNode); // 8
    walNode.rollWALFile();
    new File(logDirectory, "_6-5-1.wal").delete();
    new File(logDirectory, "_6-5-1.wal").createNewFile();
    // _7-5-1.wal
    walNode.rollWALFile();
    new File(logDirectory, "_7-5-0.wal").delete();
    new File(logDirectory, "_7-5-1.wal").createNewFile();
    // _8-5-1.wal
    walNode.rollWALFile();
    new File(logDirectory, "_8-5-0.wal").delete();
    new File(logDirectory, "_8-5-1.wal").createNewFile();
    // _9-8-1.wal
    deleteDataNode = getDeleteDataNode(devicePath);
    deleteDataNode.setSearchIndex(8);
    deleteDataNode.setLastFragment(false);
    walNode.log(0, deleteDataNode); // 8
  }

  @Test
  public void scenario03TestGetReqIterator01() throws Exception {
    recreateWalNodeWithoutFileListCache();
    simulateFileScenario03();
    walNode.rollWALFile();

    ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(1);
    IndexedConsensusRequest request;
    PlanNode planNode;

    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(1, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof DeleteDataNode);
      Assert.assertEquals(1, ((DeleteDataNode) planNode).getSearchIndex());
    }
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(3, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof DeleteDataNode);
      Assert.assertEquals(2, ((DeleteDataNode) planNode).getSearchIndex());
    }
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(3, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof DeleteDataNode);
      Assert.assertEquals(3, ((DeleteDataNode) planNode).getSearchIndex());
    }
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(1, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof DeleteDataNode);
      Assert.assertEquals(5, ((DeleteDataNode) planNode).getSearchIndex());
    }
    Assert.assertFalse(iterator.hasNext());
    DeleteDataNode lastDeleteDataNode = getDeleteDataNode(devicePath);
    lastDeleteDataNode.setSearchIndex(8);
    walNode.log(0, lastDeleteDataNode);
    walNode.rollWALFile();
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(2, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof DeleteDataNode);
      Assert.assertEquals(8, ((DeleteDataNode) planNode).getSearchIndex());
    }
    Assert.assertFalse(iterator.hasNext());
  }

  @Test
  public void scenario03TestGetReqIterator02() throws Exception {
    recreateWalNodeWithoutFileListCache();
    simulateFileScenario03();
    walNode.rollWALFile();

    ConsensusReqReader.ReqIterator iterator = walNode.getReqIterator(6);
    IndexedConsensusRequest request;
    PlanNode planNode;

    Assert.assertFalse(iterator.hasNext());
    DeleteDataNode lastDeleteDataNode = getDeleteDataNode(devicePath);
    lastDeleteDataNode.setSearchIndex(8);
    walNode.log(0, lastDeleteDataNode);
    walNode.rollWALFile();
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(2, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof DeleteDataNode);
      Assert.assertEquals(8, ((DeleteDataNode) planNode).getSearchIndex());
    }
    Assert.assertFalse(iterator.hasNext());

    iterator.skipTo(3);

    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(3, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof DeleteDataNode);
      Assert.assertEquals(3, ((DeleteDataNode) planNode).getSearchIndex());
    }
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(1, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof DeleteDataNode);
      Assert.assertEquals(5, ((DeleteDataNode) planNode).getSearchIndex());
    }
    Assert.assertTrue(iterator.hasNext());
    request = iterator.next();
    Assert.assertEquals(2, request.getRequests().size());
    for (IConsensusRequest innerRequest : request.getRequests()) {
      planNode = WALEntry.deserializeForConsensus(innerRequest.serializeToByteBuffer());
      Assert.assertTrue(planNode instanceof DeleteDataNode);
      Assert.assertEquals(8, ((DeleteDataNode) planNode).getSearchIndex());
    }
    Assert.assertFalse(iterator.hasNext());
  }

  private static InsertRowNode getInsertRowNode(String devicePath) throws IllegalPathException {
    long time = 110L;
    TSDataType[] dataTypes =
        new TSDataType[] {
          TSDataType.DOUBLE,
          TSDataType.FLOAT,
          TSDataType.INT64,
          TSDataType.INT32,
          TSDataType.BOOLEAN,
          TSDataType.TEXT
        };

    Object[] columns = new Object[6];
    columns[0] = 1.0;
    columns[1] = 2.0f;
    columns[2] = 10000L;
    columns[3] = 100;
    columns[4] = false;
    columns[5] = new Binary("hh" + 0, TSFileConfig.STRING_CHARSET);

    InsertRowNode insertRowNode =
        new InsertRowNode(
            new PlanNodeId(""),
            new PartialPath(devicePath),
            false,
            new String[] {"s1", "s2", "s3", "s4", "s5", "s6"},
            dataTypes,
            time,
            columns,
            false);

    insertRowNode.setMeasurementSchemas(
        new MeasurementSchema[] {
          new MeasurementSchema("s1", TSDataType.DOUBLE),
          new MeasurementSchema("s2", TSDataType.FLOAT),
          new MeasurementSchema("s3", TSDataType.INT64),
          new MeasurementSchema("s4", TSDataType.INT32),
          new MeasurementSchema("s5", TSDataType.BOOLEAN),
          new MeasurementSchema("s6", TSDataType.TEXT)
        });
    insertRowNode.setLastFragment(true);
    return insertRowNode;
  }

  private static InsertRowsNode getInsertRowsNode(String devicePath) throws IllegalPathException {
    InsertRowsNode insertRowsNode = new InsertRowsNode(new PlanNodeId(""));
    long time = 111L;
    TSDataType[] dataTypes =
        new TSDataType[] {
          TSDataType.DOUBLE,
          TSDataType.FLOAT,
          TSDataType.INT64,
          TSDataType.INT32,
          TSDataType.BOOLEAN,
          TSDataType.TEXT
        };

    Object[] columns = new Object[6];
    columns[0] = 1.0;
    columns[1] = 2.0f;
    columns[2] = 10000L;
    columns[3] = 100;
    columns[4] = false;
    columns[5] = new Binary("hh" + 0, TSFileConfig.STRING_CHARSET);

    InsertRowNode insertRowNode =
        new InsertRowNode(
            new PlanNodeId(""),
            new PartialPath(devicePath),
            false,
            new String[] {"s1", "s2", "s3", "s4", "s5", "s6"},
            dataTypes,
            time,
            columns,
            false);

    MeasurementSchema[] schemas =
        new MeasurementSchema[] {
          new MeasurementSchema("s1", dataTypes[0]),
          new MeasurementSchema("s2", dataTypes[1]),
          new MeasurementSchema("s3", dataTypes[2]),
          new MeasurementSchema("s4", dataTypes[3]),
          new MeasurementSchema("s5", dataTypes[4]),
          new MeasurementSchema("s6", dataTypes[5]),
        };
    insertRowNode.setMeasurementSchemas(schemas);
    insertRowsNode.addOneInsertRowNode(insertRowNode, 0);

    time = 112L;
    insertRowNode =
        new InsertRowNode(
            new PlanNodeId(""),
            new PartialPath(devicePath),
            false,
            new String[] {"s1", "s2", "s3", "s4", "s5", "s6"},
            dataTypes,
            time,
            columns,
            false);

    insertRowNode.setMeasurementSchemas(schemas);

    insertRowsNode.addOneInsertRowNode(insertRowNode, 1);

    insertRowsNode.setLastFragment(true);
    return insertRowsNode;
  }

  private InsertTabletNode getInsertTabletNode(String devicePath, long[] times)
      throws IllegalPathException {
    TSDataType[] dataTypes =
        new TSDataType[] {
          TSDataType.DOUBLE,
          TSDataType.FLOAT,
          TSDataType.INT64,
          TSDataType.INT32,
          TSDataType.BOOLEAN,
          TSDataType.TEXT
        };

    Object[] columns = new Object[6];
    columns[0] = new double[times.length];
    columns[1] = new float[times.length];
    columns[2] = new long[times.length];
    columns[3] = new int[times.length];
    columns[4] = new boolean[times.length];
    columns[5] = new Binary[times.length];

    for (int r = 0; r < times.length; r++) {
      ((double[]) columns[0])[r] = 1.0 + r;
      ((float[]) columns[1])[r] = 2 + r;
      ((long[]) columns[2])[r] = 10000 + r;
      ((int[]) columns[3])[r] = 100 + r;
      ((boolean[]) columns[4])[r] = (r % 2 == 0);
      ((Binary[]) columns[5])[r] = new Binary("hh" + r, TSFileConfig.STRING_CHARSET);
    }

    BitMap[] bitMaps = new BitMap[dataTypes.length];
    for (int i = 0; i < dataTypes.length; i++) {
      if (bitMaps[i] == null) {
        bitMaps[i] = new BitMap(times.length);
      }
      bitMaps[i].mark(i % times.length);
    }

    InsertTabletNode insertTabletNode =
        new InsertTabletNode(
            new PlanNodeId(""),
            new PartialPath(devicePath),
            false,
            new String[] {"s1", "s2", "s3", "s4", "s5", "s6"},
            dataTypes,
            new MeasurementSchema[] {
              new MeasurementSchema("s1", TSDataType.DOUBLE),
              new MeasurementSchema("s2", TSDataType.FLOAT),
              new MeasurementSchema("s3", TSDataType.INT64),
              new MeasurementSchema("s4", TSDataType.INT32),
              new MeasurementSchema("s5", TSDataType.BOOLEAN),
              new MeasurementSchema("s6", TSDataType.TEXT)
            },
            times,
            bitMaps,
            columns,
            times.length);
    insertTabletNode.setLastFragment(true);
    return insertTabletNode;
  }

  private DeleteDataNode getDeleteDataNode(String devicePath) throws IllegalPathException {
    DeleteDataNode deleteDataNode =
        new DeleteDataNode(
            new PlanNodeId(""),
            Collections.singletonList(new MeasurementPath(devicePath, "**")),
            Long.MIN_VALUE,
            Long.MAX_VALUE);
    deleteDataNode.setLastFragment(true);
    return deleteDataNode;
  }
}
