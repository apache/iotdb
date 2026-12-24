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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.iotdb.db.protocol.thrift.impl;

import org.apache.iotdb.common.rpc.thrift.TConsensusGroupId;
import org.apache.iotdb.common.rpc.thrift.TConsensusGroupType;
import org.apache.iotdb.common.rpc.thrift.TRegionReplicaSet;
import org.apache.iotdb.common.rpc.thrift.TSStatus;
import org.apache.iotdb.commons.conf.CommonDescriptor;
import org.apache.iotdb.commons.consensus.ConsensusGroupId;
import org.apache.iotdb.commons.consensus.DataRegionId;
import org.apache.iotdb.commons.consensus.SchemaRegionId;
import org.apache.iotdb.commons.path.PartialPath;
import org.apache.iotdb.commons.schema.SchemaConstant;
import org.apache.iotdb.consensus.ConsensusFactory;
import org.apache.iotdb.consensus.IConsensus;
import org.apache.iotdb.consensus.exception.ConsensusException;
import org.apache.iotdb.db.conf.IoTDBConfig;
import org.apache.iotdb.db.conf.IoTDBDescriptor;
import org.apache.iotdb.db.consensus.DataRegionConsensusImpl;
import org.apache.iotdb.db.consensus.SchemaRegionConsensusImpl;
import org.apache.iotdb.db.exception.DataRegionException;
import org.apache.iotdb.db.exception.metadata.SchemaDirCreationFailureException;
import org.apache.iotdb.db.schemaengine.SchemaEngine;
import org.apache.iotdb.db.schemaengine.SchemaEngineMode;
import org.apache.iotdb.db.schemaengine.metric.SchemaMetricManager;
import org.apache.iotdb.db.schemaengine.rescon.CachedSchemaEngineStatistics;
import org.apache.iotdb.db.schemaengine.rescon.ISchemaEngineStatistics;
import org.apache.iotdb.db.schemaengine.rescon.SchemaResourceManager;
import org.apache.iotdb.db.schemaengine.schemaregion.SchemaRegionLoader;
import org.apache.iotdb.db.schemaengine.schemaregion.SchemaRegionParams;
import org.apache.iotdb.db.schemaengine.schemaregion.impl.SchemaRegionMemoryImpl;
import org.apache.iotdb.db.schemaengine.schemaregion.impl.SchemaRegionPBTreeImpl;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.mem.MTreeBelowDatabaseMemoryImpl;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.memory.ReleaseFlushMonitor;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.schemafile.SchemaFile;
import org.apache.iotdb.db.schemaengine.schemaregion.mtree.impl.pbtree.schemafile.SchemaFileConfig;
import org.apache.iotdb.db.storageengine.StorageEngine;
import org.apache.iotdb.db.storageengine.dataregion.DataRegion;
import org.apache.iotdb.db.storageengine.dataregion.flush.TsFileFlushPolicy;
import org.apache.iotdb.db.storageengine.rescon.disk.TierManager;
import org.apache.iotdb.db.storageengine.rescon.memory.SystemInfo;
import org.apache.iotdb.db.utils.EnvironmentUtils;
import org.apache.iotdb.rpc.TSStatusCode;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

public class DataNodeRegionManagerDirectBufferLeakTest {

  private static final int SCHEMA_REGION_ID = 9101;
  private static final int DATA_REGION_ID = 9102;
  private static final String DATABASE = "root.direct_buffer_leak";
  private static final DataNodeRegionManager REGION_MANAGER = DataNodeRegionManager.getInstance();

  private IConsensus originalSchemaConsensus;
  private IConsensus originalDataConsensus;

  @BeforeClass
  public static void setUpClass() {
    EnvironmentUtils.envSetUp();
    REGION_MANAGER.init();
  }

  @AfterClass
  public static void tearDownClass() throws Exception {
    REGION_MANAGER.clear();
    EnvironmentUtils.cleanEnv();
  }

  @Before
  public void setUp() {
    originalSchemaConsensus = SchemaRegionConsensusImpl.getInstance();
    originalDataConsensus = DataRegionConsensusImpl.getInstance();
  }

  @After
  public void tearDown() {
    SchemaRegionConsensusImpl.setInstance(originalSchemaConsensus);
    DataRegionConsensusImpl.setInstance(originalDataConsensus);
    final SchemaRegionId schemaRegionId = new SchemaRegionId(SCHEMA_REGION_ID);
    if (SchemaEngine.getInstance().getSchemaRegion(schemaRegionId) != null) {
      REGION_MANAGER.deleteSchemaRegion(schemaRegionId);
    }
    final DataRegionId dataRegionId = new DataRegionId(DATA_REGION_ID);
    if (StorageEngine.getInstance().getDataRegion(dataRegionId) != null) {
      REGION_MANAGER.deleteDataRegion(dataRegionId);
    }
  }

  @Test
  public void rollsBackNewSchemaRegionAfterConsensusFailure() throws Exception {
    final SchemaRegionId regionId = new SchemaRegionId(SCHEMA_REGION_ID);
    final IConsensus consensus = mock(IConsensus.class);
    doThrow(new ConsensusException("injected failure"))
        .doNothing()
        .when(consensus)
        .createLocalPeer(eq(regionId), anyList());
    SchemaRegionConsensusImpl.setInstance(consensus);
    final long baseline = SystemInfo.getInstance().getDirectBufferMemoryCost();

    assertEquals(
        TSStatusCode.CREATE_REGION_ERROR.getStatusCode(),
        REGION_MANAGER.createSchemaRegion(schemaRegionReplicaSet(), DATABASE).getCode());

    assertNull(SchemaEngine.getInstance().getSchemaRegion(regionId));
    assertNull(REGION_MANAGER.getRegionLock(regionId));
    assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
    verify(consensus).deleteLocalPeer(regionId);

    assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        REGION_MANAGER.createSchemaRegion(schemaRegionReplicaSet(), DATABASE).getCode());
    assertNotNull(SchemaEngine.getInstance().getSchemaRegion(regionId));
    assertNotNull(REGION_MANAGER.getRegionLock(regionId));
    assertTrue(SystemInfo.getInstance().getDirectBufferMemoryCost() > baseline);

    assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        REGION_MANAGER.deleteSchemaRegion(regionId).getCode());
    assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
  }

  @Test
  public void rollsBackNewDataRegionAfterConsensusFailure() throws ConsensusException {
    final DataRegionId regionId = new DataRegionId(DATA_REGION_ID);
    final IConsensus consensus = mock(IConsensus.class);
    doThrow(new ConsensusException("injected failure"))
        .doNothing()
        .when(consensus)
        .createLocalPeer(eq(regionId), anyList());
    DataRegionConsensusImpl.setInstance(consensus);
    final long baseline = SystemInfo.getInstance().getDirectBufferMemoryCost();

    assertEquals(
        TSStatusCode.CREATE_REGION_ERROR.getStatusCode(),
        REGION_MANAGER.createDataRegion(dataRegionReplicaSet(), DATABASE).getCode());

    assertNull(StorageEngine.getInstance().getDataRegion(regionId));
    assertNull(REGION_MANAGER.getRegionLock(regionId));
    assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
    verify(consensus).deleteLocalPeer(regionId);

    assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        REGION_MANAGER.createDataRegion(dataRegionReplicaSet(), DATABASE).getCode());
    assertNotNull(StorageEngine.getInstance().getDataRegion(regionId));
    assertNotNull(REGION_MANAGER.getRegionLock(regionId));
    assertTrue(SystemInfo.getInstance().getDirectBufferMemoryCost() > baseline);

    assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        REGION_MANAGER.deleteDataRegion(regionId).getCode());
    assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
  }

  @Test
  public void doesNotDeleteRegionThatExistedBeforeConsensusFailure() throws Exception {
    final SchemaRegionId schemaRegionId = new SchemaRegionId(SCHEMA_REGION_ID);
    final DataRegionId dataRegionId = new DataRegionId(DATA_REGION_ID);
    SchemaEngine.getInstance().createSchemaRegion(DATABASE, schemaRegionId);
    StorageEngine.getInstance().createDataRegion(dataRegionId, DATABASE);
    REGION_MANAGER.init();
    final Object schemaRegion = SchemaEngine.getInstance().getSchemaRegion(schemaRegionId);
    final Object dataRegion = StorageEngine.getInstance().getDataRegion(dataRegionId);
    final ReentrantReadWriteLock schemaRegionLock = REGION_MANAGER.getRegionLock(schemaRegionId);
    final ReentrantReadWriteLock dataRegionLock = REGION_MANAGER.getRegionLock(dataRegionId);
    final long allocated = SystemInfo.getInstance().getDirectBufferMemoryCost();

    final IConsensus schemaConsensus = mock(IConsensus.class);
    doThrow(new ConsensusException("injected failure"))
        .when(schemaConsensus)
        .createLocalPeer(eq(schemaRegionId), anyList());
    SchemaRegionConsensusImpl.setInstance(schemaConsensus);
    final IConsensus dataConsensus = mock(IConsensus.class);
    doThrow(new ConsensusException("injected failure"))
        .when(dataConsensus)
        .createLocalPeer(eq(dataRegionId), anyList());
    DataRegionConsensusImpl.setInstance(dataConsensus);

    assertEquals(
        TSStatusCode.CREATE_REGION_ERROR.getStatusCode(),
        REGION_MANAGER.createSchemaRegion(schemaRegionReplicaSet(), DATABASE).getCode());
    assertEquals(
        TSStatusCode.CREATE_REGION_ERROR.getStatusCode(),
        REGION_MANAGER.createDataRegion(dataRegionReplicaSet(), DATABASE).getCode());

    assertSame(schemaRegion, SchemaEngine.getInstance().getSchemaRegion(schemaRegionId));
    assertSame(dataRegion, StorageEngine.getInstance().getDataRegion(dataRegionId));
    assertSame(schemaRegionLock, REGION_MANAGER.getRegionLock(schemaRegionId));
    assertSame(dataRegionLock, REGION_MANAGER.getRegionLock(dataRegionId));
    assertEquals(allocated, SystemInfo.getInstance().getDirectBufferMemoryCost());

    assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        REGION_MANAGER.deleteSchemaRegion(schemaRegionId).getCode());
    assertEquals(
        TSStatusCode.SUCCESS_STATUS.getStatusCode(),
        REGION_MANAGER.deleteDataRegion(dataRegionId).getCode());
  }

  @Test
  public void preservesRegionsWhenConsensusPeerCleanupFails() throws Exception {
    final SchemaRegionId schemaRegionId = new SchemaRegionId(SCHEMA_REGION_ID);
    final IConsensus schemaConsensus = mock(IConsensus.class);
    final CountDownLatch releasePeerCreation = new CountDownLatch(1);
    final CountDownLatch peerCreationFinished = new CountDownLatch(1);
    final AtomicBoolean peerCreated = new AtomicBoolean();
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    doAnswer(
            invocation -> {
              executor.submit(
                  () -> {
                    try {
                      releasePeerCreation.await();
                      peerCreated.set(true);
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    } finally {
                      peerCreationFinished.countDown();
                    }
                  });
              throw new ConsensusException("injected interrupted peer creation");
            })
        .when(schemaConsensus)
        .createLocalPeer(eq(schemaRegionId), anyList());
    doThrow(new ConsensusException("injected peer cleanup failure"))
        .when(schemaConsensus)
        .deleteLocalPeer(schemaRegionId);
    SchemaRegionConsensusImpl.setInstance(schemaConsensus);

    final DataRegionId dataRegionId = new DataRegionId(DATA_REGION_ID);
    final IConsensus dataConsensus = mock(IConsensus.class);
    doThrow(new ConsensusException("injected peer creation failure"))
        .when(dataConsensus)
        .createLocalPeer(eq(dataRegionId), anyList());
    doThrow(new ConsensusException("injected peer cleanup failure"))
        .when(dataConsensus)
        .deleteLocalPeer(dataRegionId);
    DataRegionConsensusImpl.setInstance(dataConsensus);

    try {
      assertEquals(
          TSStatusCode.CREATE_REGION_ERROR.getStatusCode(),
          REGION_MANAGER.createSchemaRegion(schemaRegionReplicaSet(), DATABASE).getCode());
      assertNotNull(SchemaEngine.getInstance().getSchemaRegion(schemaRegionId));
      assertNotNull(REGION_MANAGER.getRegionLock(schemaRegionId));
      assertFalse(peerCreated.get());

      releasePeerCreation.countDown();
      assertTrue(peerCreationFinished.await(10, TimeUnit.SECONDS));
      assertTrue(peerCreated.get());
      assertNotNull(SchemaEngine.getInstance().getSchemaRegion(schemaRegionId));

      assertEquals(
          TSStatusCode.CREATE_REGION_ERROR.getStatusCode(),
          REGION_MANAGER.createDataRegion(dataRegionReplicaSet(), DATABASE).getCode());
      assertNotNull(StorageEngine.getInstance().getDataRegion(dataRegionId));
      assertNotNull(REGION_MANAGER.getRegionLock(dataRegionId));
      verify(schemaConsensus).deleteLocalPeer(schemaRegionId);
      verify(dataConsensus).deleteLocalPeer(dataRegionId);
    } finally {
      releasePeerCreation.countDown();
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test
  public void rollsBackNewDataRegionWhenPeerCreationFails() throws ConsensusException {
    final DataRegionId regionId = new DataRegionId(DATA_REGION_ID);
    final IConsensus consensus = mock(IConsensus.class);
    doThrow(new ConsensusException("injected peer creation failure"))
        .when(consensus)
        .createLocalPeer(eq(regionId), anyList());
    DataRegionConsensusImpl.setInstance(consensus);
    final long baseline = SystemInfo.getInstance().getDirectBufferMemoryCost();

    final TSStatus status =
        REGION_MANAGER.createNewRegionAndCreatePeer(
            regionId, DATABASE, () -> createPeerAndReturnMigrationFailure(consensus, regionId));

    assertEquals(TSStatusCode.MIGRATE_REGION_ERROR.getStatusCode(), status.getCode());
    assertNull(StorageEngine.getInstance().getDataRegion(regionId));
    assertNull(REGION_MANAGER.getRegionLock(regionId));
    assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
    verify(consensus).deleteLocalPeer(regionId);
  }

  @Test
  public void rollsBackNewSchemaRegionWhenPeerCreationFails() throws ConsensusException {
    final SchemaRegionId regionId = new SchemaRegionId(SCHEMA_REGION_ID);
    final IConsensus consensus = mock(IConsensus.class);
    doThrow(new ConsensusException("injected peer creation failure"))
        .when(consensus)
        .createLocalPeer(eq(regionId), anyList());
    SchemaRegionConsensusImpl.setInstance(consensus);
    final long baseline = SystemInfo.getInstance().getDirectBufferMemoryCost();

    final TSStatus status =
        REGION_MANAGER.createNewRegionAndCreatePeer(
            regionId, DATABASE, () -> createPeerAndReturnMigrationFailure(consensus, regionId));

    assertEquals(TSStatusCode.MIGRATE_REGION_ERROR.getStatusCode(), status.getCode());
    assertNull(SchemaEngine.getInstance().getSchemaRegion(regionId));
    assertNull(REGION_MANAGER.getRegionLock(regionId));
    assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
    verify(consensus).deleteLocalPeer(regionId);
  }

  @Test
  public void rollsBackRegionsWhenPeerCreationThrowsRuntimeException() throws ConsensusException {
    final SchemaRegionId schemaRegionId = new SchemaRegionId(SCHEMA_REGION_ID);
    final IConsensus schemaConsensus = mock(IConsensus.class);
    doThrow(new IllegalStateException("injected unchecked failure"))
        .when(schemaConsensus)
        .createLocalPeer(eq(schemaRegionId), anyList());
    SchemaRegionConsensusImpl.setInstance(schemaConsensus);
    final DataRegionId dataRegionId = new DataRegionId(DATA_REGION_ID);
    final IConsensus dataConsensus = mock(IConsensus.class);
    doThrow(new IllegalStateException("injected unchecked failure"))
        .when(dataConsensus)
        .createLocalPeer(eq(dataRegionId), anyList());
    DataRegionConsensusImpl.setInstance(dataConsensus);
    final long baseline = SystemInfo.getInstance().getDirectBufferMemoryCost();

    try {
      REGION_MANAGER.createSchemaRegion(schemaRegionReplicaSet(), DATABASE);
      fail("Expected schema peer creation to throw");
    } catch (IllegalStateException expected) {
      // The unchecked consensus failure is rethrown after rollback.
    }
    try {
      REGION_MANAGER.createDataRegion(dataRegionReplicaSet(), DATABASE);
      fail("Expected data peer creation to throw");
    } catch (IllegalStateException expected) {
      // The unchecked consensus failure is rethrown after rollback.
    }

    assertNull(SchemaEngine.getInstance().getSchemaRegion(schemaRegionId));
    assertNull(StorageEngine.getInstance().getDataRegion(dataRegionId));
    assertNull(REGION_MANAGER.getRegionLock(schemaRegionId));
    assertNull(REGION_MANAGER.getRegionLock(dataRegionId));
    assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
    verify(schemaConsensus).deleteLocalPeer(schemaRegionId);
    verify(dataConsensus).deleteLocalPeer(dataRegionId);
  }

  @Test
  public void failedDataRegionRecoveryReleasesDirectBufferMemory() throws Exception {
    final int regionId = 9106;
    final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
    final String originalConsensus = config.getDataRegionConsensusProtocolClass();
    final Path regionDataDir =
        Path.of(
            TierManager.getInstance().getAllLocalSequenceFileFolders().get(0),
            DATABASE,
            Integer.toString(regionId));
    final long baseline = SystemInfo.getInstance().getDirectBufferMemoryCost();
    config.setDataRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS);
    try {
      final long futureFileTime = System.currentTimeMillis() + 60_000;
      final Path partitionDir = regionDataDir.resolve("0");
      Files.createDirectories(partitionDir);
      Files.createFile(partitionDir.resolve(futureFileTime + "-1-0-0.tsfile"));
      try {
        new DataRegion(
            Path.of(config.getSystemDir(), "databases", DATABASE).toString(),
            Integer.toString(regionId),
            new TsFileFlushPolicy.DirectFlushPolicy(),
            DATABASE);
        fail("Expected region recovery to fail on an invalid time partition");
      } catch (DataRegionException expected) {
        // The malformed compaction-recovery directory triggers this failure after reservation.
      }
      assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
      assertNull(StorageEngine.getInstance().getDataRegion(new DataRegionId(regionId)));
    } finally {
      config.setDataRegionConsensusProtocolClass(originalConsensus);
      EnvironmentUtils.recursiveDeleteFolder(regionDataDir.toString());
      EnvironmentUtils.recursiveDeleteFolder(
          Path.of(config.getSystemDir(), "databases", DATABASE, Integer.toString(regionId))
              .toString());
    }
  }

  @Test
  public void failedSchemaRegionInitializationReleasesDirectBufferMemory() throws Exception {
    final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
    final String originalConsensus = config.getSchemaRegionConsensusProtocolClass();
    final String originalSchemaDir = config.getSchemaDir();
    final Path schemaDirBlocker = Files.createTempFile("schema-region-init-blocker", ".tmp");
    final long baseline = SystemInfo.getInstance().getDirectBufferMemoryCost();
    config.setSchemaRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS);
    config.setSchemaDir(schemaDirBlocker.toString());
    try {
      try {
        new SchemaRegionMemoryImpl(
            new SchemaRegionParams(
                new PartialPath(DATABASE),
                new SchemaRegionId(9107),
                SchemaEngine.getInstance().getSchemaEngineStatistics()));
        fail("Expected schema directory initialization to fail");
      } catch (SchemaDirCreationFailureException expected) {
        // A file used as the schema root prevents creation after the reservation.
      }
      assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());

      try {
        new SchemaRegionPBTreeImpl(
            new SchemaRegionParams(
                new PartialPath(DATABASE),
                new SchemaRegionId(9108),
                new CachedSchemaEngineStatistics()));
        fail("Expected PBTree schema directory initialization to fail");
      } catch (SchemaDirCreationFailureException expected) {
        // A file used as the schema root prevents creation after the reservation.
      }
      assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
    } finally {
      config.setSchemaRegionConsensusProtocolClass(originalConsensus);
      config.setSchemaDir(originalSchemaDir);
      Files.deleteIfExists(schemaDirBlocker);
    }
  }

  @Test
  public void failedSchemaRegionMetricRegistrationCleansUpRegion() throws Exception {
    final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
    final String originalConsensus = config.getSchemaRegionConsensusProtocolClass();
    final long baseline = SystemInfo.getInstance().getDirectBufferMemoryCost();
    final long bufferSize = config.getSchemaRatisConsensusLogAppenderBufferSizeMax();
    final SchemaRegionId schemaRegionId = new SchemaRegionId(9111);
    final SchemaEngine schemaEngine = SchemaEngine.getInstance();
    final Field metricManagerField = SchemaEngine.class.getDeclaredField("schemaMetricManager");
    metricManagerField.setAccessible(true);
    final SchemaMetricManager originalMetricManager =
        (SchemaMetricManager) metricManagerField.get(schemaEngine);
    final SchemaMetricManager failingMetricManager = spy(originalMetricManager);
    final IllegalStateException failure =
        new IllegalStateException("injected schema region metric registration failure");
    config.setSchemaRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS);
    metricManagerField.set(schemaEngine, failingMetricManager);
    doAnswer(
            invocation -> {
              invocation.callRealMethod();
              throw failure;
            })
        .when(failingMetricManager)
        .addSchemaRegionMetric(eq(schemaRegionId.getId()), any());
    try {
      try {
        schemaEngine.createSchemaRegionAndReportNew(DATABASE, schemaRegionId);
        fail("Expected schema region metric registration to fail");
      } catch (IllegalStateException expected) {
        assertSame(failure, expected);
      }

      assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
      assertNull(schemaEngine.getSchemaRegion(schemaRegionId));
      assertNull(schemaEngine.getSchemaRegionMetric(schemaRegionId.getId()));
      verify(failingMetricManager).removeSchemaRegionMetric(schemaRegionId.getId());
    } finally {
      metricManagerField.set(schemaEngine, originalMetricManager);
      config.setSchemaRegionConsensusProtocolClass(originalConsensus);
    }
  }

  @Test
  public void failedRecoveredSchemaRegionMetricRegistrationPreservesRegionFiles() throws Exception {
    final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
    final String originalConsensus = config.getSchemaRegionConsensusProtocolClass();
    final String originalSchemaDir = config.getSchemaDir();
    final String originalSchemaFolder = SchemaFileConfig.SCHEMA_FOLDER;
    final String originalSchemaEngineMode =
        CommonDescriptor.getInstance().getConfig().getSchemaEngineMode();
    final Path schemaRoot = Files.createTempDirectory("schema-region-recovery-metrics-test");
    final SchemaRegionId schemaRegionId = new SchemaRegionId(9112);
    final Path existingSchemaFile =
        schemaRoot
            .resolve(DATABASE)
            .resolve(String.valueOf(schemaRegionId.getId()))
            .resolve(SchemaConstant.PBTREE_FILE_NAME);

    final SchemaEngine schemaEngine = SchemaEngine.getInstance();
    final Field schemaEngineStatisticsField =
        SchemaEngine.class.getDeclaredField("schemaEngineStatistics");
    schemaEngineStatisticsField.setAccessible(true);
    final ISchemaEngineStatistics originalSchemaEngineStatistics =
        (ISchemaEngineStatistics) schemaEngineStatisticsField.get(schemaEngine);
    final Field schemaRegionLoaderField = SchemaEngine.class.getDeclaredField("schemaRegionLoader");
    schemaRegionLoaderField.setAccessible(true);
    final SchemaRegionLoader schemaRegionLoader =
        (SchemaRegionLoader) schemaRegionLoaderField.get(schemaEngine);
    final Field metricManagerField = SchemaEngine.class.getDeclaredField("schemaMetricManager");
    metricManagerField.setAccessible(true);
    final SchemaMetricManager originalMetricManager =
        (SchemaMetricManager) metricManagerField.get(schemaEngine);
    final SchemaMetricManager failingMetricManager = spy(originalMetricManager);
    final CachedSchemaEngineStatistics cachedSchemaEngineStatistics =
        new CachedSchemaEngineStatistics();
    final IllegalStateException failure =
        new IllegalStateException("injected recovered schema region metric failure");
    config.setSchemaRegionConsensusProtocolClass(ConsensusFactory.SIMPLE_CONSENSUS);
    config.setSchemaDir(schemaRoot.toString());
    SchemaFileConfig.SCHEMA_FOLDER = schemaRoot.toString();
    CommonDescriptor.getInstance()
        .getConfig()
        .setSchemaEngineMode(SchemaEngineMode.PBTree.toString());
    schemaEngineStatisticsField.set(schemaEngine, cachedSchemaEngineStatistics);
    schemaRegionLoader.init(SchemaEngineMode.PBTree.toString());
    SchemaResourceManager.initSchemaResource(cachedSchemaEngineStatistics);
    metricManagerField.set(schemaEngine, failingMetricManager);
    final SchemaFile schemaFile = SchemaFile.initSchemaFile(DATABASE, schemaRegionId.getId());
    schemaFile.close();
    final byte[] existingSchemaContents = Files.readAllBytes(existingSchemaFile);
    doAnswer(
            invocation -> {
              invocation.callRealMethod();
              throw failure;
            })
        .when(failingMetricManager)
        .addSchemaRegionMetric(eq(schemaRegionId.getId()), any());
    try {
      final Method recoverSchemaRegionTaskMethod =
          SchemaEngine.class.getDeclaredMethod(
              "recoverSchemaRegionTask", PartialPath.class, SchemaRegionId.class);
      recoverSchemaRegionTaskMethod.setAccessible(true);
      final Callable<?> recoverSchemaRegionTask =
          (Callable<?>)
              recoverSchemaRegionTaskMethod.invoke(
                  schemaEngine, new PartialPath(DATABASE), schemaRegionId);
      try {
        recoverSchemaRegionTask.call();
        fail("Expected recovered schema region metric registration to fail");
      } catch (IllegalStateException expected) {
        assertSame(failure, expected);
      }

      assertTrue(Files.exists(existingSchemaFile));
      assertArrayEquals(existingSchemaContents, Files.readAllBytes(existingSchemaFile));
      assertNull(schemaEngine.getSchemaRegion(schemaRegionId));
      assertNull(schemaEngine.getSchemaRegionMetric(schemaRegionId.getId()));
      verify(failingMetricManager).removeSchemaRegionMetric(schemaRegionId.getId());
    } finally {
      metricManagerField.set(schemaEngine, originalMetricManager);
      SchemaResourceManager.clearSchemaResource();
      CommonDescriptor.getInstance().getConfig().setSchemaEngineMode(originalSchemaEngineMode);
      schemaEngineStatisticsField.set(schemaEngine, originalSchemaEngineStatistics);
      schemaRegionLoader.init(originalSchemaEngineMode);
      if (originalSchemaEngineMode.equals(SchemaEngineMode.PBTree.toString())) {
        SchemaResourceManager.initSchemaResource(originalSchemaEngineStatistics);
      }
      config.setSchemaRegionConsensusProtocolClass(originalConsensus);
      config.setSchemaDir(originalSchemaDir);
      SchemaFileConfig.SCHEMA_FOLDER = originalSchemaFolder;
      EnvironmentUtils.recursiveDeleteFolder(schemaRoot.toString());
    }
  }

  @Test
  public void failedPBTreeReinitializationKeepsExistingDirectBufferReservation() throws Exception {
    final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
    final String originalConsensus = config.getSchemaRegionConsensusProtocolClass();
    final String originalSchemaDir = config.getSchemaDir();
    final Path schemaRoot = Files.createTempDirectory("pbtree-reinitialization-test");
    final Path databaseDir = schemaRoot.resolve(DATABASE);
    final long baseline = SystemInfo.getInstance().getDirectBufferMemoryCost();
    final long bufferSize = config.getSchemaRatisConsensusLogAppenderBufferSizeMax();
    final SchemaRegionId schemaRegionId = new SchemaRegionId(9109);
    SchemaRegionPBTreeImpl schemaRegion = null;
    config.setSchemaRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS);
    config.setSchemaDir(schemaRoot.toString());
    try {
      ReleaseFlushMonitor.getInstance().clear();
      ReleaseFlushMonitor.getInstance().init(new CachedSchemaEngineStatistics());
      schemaRegion =
          new SchemaRegionPBTreeImpl(
              new SchemaRegionParams(
                  new PartialPath(DATABASE), schemaRegionId, new CachedSchemaEngineStatistics()));
      final long reservedMemory = SystemInfo.getInstance().getDirectBufferMemoryCost();
      assertEquals(baseline + bufferSize, reservedMemory);

      schemaRegion.clear();
      EnvironmentUtils.recursiveDeleteFolder(databaseDir.toString());
      Files.createFile(databaseDir);
      try {
        new SchemaRegionPBTreeImpl(
            new SchemaRegionParams(
                new PartialPath(DATABASE), schemaRegionId, new CachedSchemaEngineStatistics()));
        fail("Expected PBTree reinitialization to fail");
      } catch (SchemaDirCreationFailureException expected) {
        // The database path is a file, so init cannot create the schema region directory.
      }

      assertEquals(reservedMemory, SystemInfo.getInstance().getDirectBufferMemoryCost());
    } finally {
      try {
        if (schemaRegion != null) {
          if (Files.isRegularFile(databaseDir)) {
            Files.delete(databaseDir);
          }
          releaseRatisLogAppenderBuffer(schemaRegion);
        }
      } finally {
        try {
          ReleaseFlushMonitor.getInstance().clear();
        } finally {
          config.setSchemaRegionConsensusProtocolClass(originalConsensus);
          config.setSchemaDir(originalSchemaDir);
          EnvironmentUtils.recursiveDeleteFolder(schemaRoot.toString());
        }
      }
    }
    assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
  }

  private static void releaseRatisLogAppenderBuffer(SchemaRegionPBTreeImpl schemaRegion)
      throws Exception {
    final Method releaseMethod =
        SchemaRegionPBTreeImpl.class.getDeclaredMethod("releaseRatisLogAppenderBuffer");
    releaseMethod.setAccessible(true);
    releaseMethod.invoke(schemaRegion);
  }

  @Test
  public void failedMemoryRegionReinitializationClearsComponentsAndKeepsBufferReservation()
      throws Exception {
    final IoTDBConfig config = IoTDBDescriptor.getInstance().getConfig();
    final String originalConsensus = config.getSchemaRegionConsensusProtocolClass();
    final String originalSchemaDir = config.getSchemaDir();
    final Path schemaRoot = Files.createTempDirectory("memory-region-reinitialization-test");
    final Path databaseDir = schemaRoot.resolve(DATABASE);
    final long baseline = SystemInfo.getInstance().getDirectBufferMemoryCost();
    final long bufferSize = config.getSchemaRatisConsensusLogAppenderBufferSizeMax();
    final SchemaRegionId schemaRegionId = new SchemaRegionId(9110);
    SchemaRegionMemoryImpl schemaRegion = null;
    config.setSchemaRegionConsensusProtocolClass(ConsensusFactory.RATIS_CONSENSUS);
    config.setSchemaDir(schemaRoot.toString());
    try {
      schemaRegion =
          new SchemaRegionMemoryImpl(
              new SchemaRegionParams(
                  new PartialPath(DATABASE),
                  schemaRegionId,
                  SchemaEngine.getInstance().getSchemaEngineStatistics()));
      final long reservedMemory = SystemInfo.getInstance().getDirectBufferMemoryCost();
      assertEquals(baseline + bufferSize, reservedMemory);

      final Field mTreeField = SchemaRegionMemoryImpl.class.getDeclaredField("mtree");
      mTreeField.setAccessible(true);
      final MTreeBelowDatabaseMemoryImpl mTree =
          spy((MTreeBelowDatabaseMemoryImpl) mTreeField.get(schemaRegion));
      mTreeField.set(schemaRegion, mTree);

      final Field initializedField = SchemaRegionMemoryImpl.class.getDeclaredField("initialized");
      initializedField.setAccessible(true);
      initializedField.setBoolean(schemaRegion, false);
      schemaRegion.clear();
      clearInvocations(mTree);
      EnvironmentUtils.recursiveDeleteFolder(databaseDir.toString());
      Files.createFile(databaseDir);
      try {
        schemaRegion.init();
        fail("Expected schema directory initialization to fail");
      } catch (SchemaDirCreationFailureException expected) {
        // The database path is a file, so init cannot create the schema region directory.
      }

      verify(mTree).clear();
      assertEquals(reservedMemory, SystemInfo.getInstance().getDirectBufferMemoryCost());
    } finally {
      try {
        if (schemaRegion != null) {
          if (Files.isRegularFile(databaseDir)) {
            Files.delete(databaseDir);
          }
          Files.createDirectories(databaseDir.resolve(String.valueOf(schemaRegionId.getId())));
          schemaRegion.deleteSchemaRegion();
        }
      } finally {
        config.setSchemaRegionConsensusProtocolClass(originalConsensus);
        config.setSchemaDir(originalSchemaDir);
        EnvironmentUtils.recursiveDeleteFolder(schemaRoot.toString());
      }
    }
    assertEquals(baseline, SystemInfo.getInstance().getDirectBufferMemoryCost());
  }

  @Test
  public void operationsForUnrelatedRegionsUseIndependentLocks() throws Exception {
    final DataRegionId firstRegionId = new DataRegionId(DATA_REGION_ID);
    final DataRegionId secondRegionId = new DataRegionId(DATA_REGION_ID + 64);
    assertEquals(
        Math.floorMod(firstRegionId.hashCode(), 64), Math.floorMod(secondRegionId.hashCode(), 64));
    final CountDownLatch firstPeerCreationStarted = new CountDownLatch(1);
    final CountDownLatch releaseFirstPeerCreation = new CountDownLatch(1);
    final CountDownLatch secondPeerCreationStarted = new CountDownLatch(1);
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    final Future<TSStatus> firstOperation =
        executor.submit(
            () ->
                REGION_MANAGER.createNewRegionAndCreatePeer(
                    firstRegionId,
                    DATABASE,
                    () -> {
                      firstPeerCreationStarted.countDown();
                      awaitLatch(releaseFirstPeerCreation);
                      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
                    }));
    Future<TSStatus> secondOperation = null;
    try {
      assertTrue(firstPeerCreationStarted.await(10, TimeUnit.SECONDS));
      secondOperation =
          executor.submit(
              () ->
                  REGION_MANAGER.createNewRegionAndCreatePeer(
                      secondRegionId,
                      DATABASE,
                      () -> {
                        secondPeerCreationStarted.countDown();
                        return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
                      }));

      assertTrue(secondPeerCreationStarted.await(10, TimeUnit.SECONDS));
      assertEquals(
          TSStatusCode.SUCCESS_STATUS.getStatusCode(),
          secondOperation.get(10, TimeUnit.SECONDS).getCode());
    } finally {
      releaseFirstPeerCreation.countDown();
      firstOperation.get(10, TimeUnit.SECONDS);
      if (secondOperation != null) {
        secondOperation.get(10, TimeUnit.SECONDS);
      }
      executor.shutdownNow();
      executor.awaitTermination(10, TimeUnit.SECONDS);
      if (StorageEngine.getInstance().getDataRegion(secondRegionId) != null) {
        REGION_MANAGER.deleteDataRegion(secondRegionId);
      }
    }
  }

  private TSStatus createPeerAndReturnMigrationFailure(
      final IConsensus consensus, final ConsensusGroupId regionId) {
    try {
      consensus.createLocalPeer(regionId, Collections.emptyList());
      return new TSStatus(TSStatusCode.SUCCESS_STATUS.getStatusCode());
    } catch (ConsensusException e) {
      final TSStatus status = new TSStatus(TSStatusCode.MIGRATE_REGION_ERROR.getStatusCode());
      status.setMessage(e.getMessage());
      return status;
    }
  }

  private static void awaitLatch(final CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private TRegionReplicaSet schemaRegionReplicaSet() {
    return new TRegionReplicaSet(
        new TConsensusGroupId(TConsensusGroupType.SchemaRegion, SCHEMA_REGION_ID),
        Collections.emptyList());
  }

  private TRegionReplicaSet dataRegionReplicaSet() {
    return new TRegionReplicaSet(
        new TConsensusGroupId(TConsensusGroupType.DataRegion, DATA_REGION_ID),
        Collections.emptyList());
  }
}
